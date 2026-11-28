// Command protocol-basic runs a sandbox protocol server and client in one
// process over loopback. It demonstrates binary encoding, custom message
// registration, session establishment with UDP association, reliable and
// unreliable messaging, and a graceful disconnect.
package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/session"
	"github.com/williamsebastianliman/sandbox-networking/protocol/transport"
)

// ChatType is the application message type of ChatMessage.
const ChatType protocol.MessageType = 0x8001

// ChatMessage is a custom application message carrying a line of text.
type ChatMessage struct {
	// From names the sender.
	From string
	// Text is the message text.
	Text string
}

// Type returns ChatType.
func (*ChatMessage) Type() protocol.MessageType { return ChatType }

// AppendPayload appends From and Text as length-prefixed strings.
func (m *ChatMessage) AppendPayload(b []byte) ([]byte, error) {
	e := protocol.NewEncoder(b)
	e.String(m.From)
	e.String(m.Text)
	return e.Finish()
}

// DecodePayload reads From and Text.
func (m *ChatMessage) DecodePayload(d *protocol.Decoder) error {
	m.From = d.String()
	m.Text = d.String()
	return d.Err()
}

// newRegistry returns the built-in registry extended with ChatMessage.
func newRegistry() *protocol.Registry {
	reg := protocol.NewRegistry()
	if err := reg.Register(ChatType, func() protocol.Message { return &ChatMessage{} }); err != nil {
		log.Fatal(err)
	}
	return reg
}

// demonstrateEncoding encodes and decodes an INPUT_COMMANDS frame and prints it.
func demonstrateEncoding() error {
	msg := &protocol.InputCommands{LastSnapshotTick: 100, Commands: []protocol.InputCommand{{Tick: 120, Data: []byte{1, 2}}, {Tick: 119, Data: []byte{3}}}}
	frame, err := protocol.EncodeMessage(protocol.Header{SessionID: 0x1122334455667788, Sequence: 7}, msg)
	if err != nil {
		return err
	}
	fmt.Printf("INPUT_COMMANDS frame (%d bytes): %s\n", len(frame), hex.EncodeToString(frame))
	p, err := protocol.DecodeMessage(frame)
	if err != nil {
		return err
	}
	fmt.Printf("decoded %s: %d commands, newest tick %d\n", p.Header.Type, len(p.Message.(*protocol.InputCommands).Commands), p.Message.(*protocol.InputCommands).Commands[0].Tick)
	return nil
}

// serve answers client messages until the client disconnects.
func serve(ctx context.Context, srv *session.Server, done chan<- error) {
	for {
		select {
		case ev := <-srv.Events():
			fmt.Printf("server: event %s session=%x\n", ev.Kind, ev.Session.ID())
			if ev.Kind == session.EventDisconnected {
				fmt.Printf("server: disconnect reason %s\n", ev.Reason)
				done <- nil
				return
			}
		case in := <-srv.Inbox():
			switch m := in.Message.(type) {
			case *ChatMessage:
				fmt.Printf("server: reliable chat from %s: %q\n", m.From, m.Text)
				if err := in.Session.Send(ctx, &ChatMessage{From: "server", Text: "welcome, " + m.From}); err != nil {
					done <- err
					return
				}
			case *protocol.InputCommands:
				fmt.Printf("server: unreliable input (seq %d, class %s) for tick %d\n", in.Header.Sequence, in.Class, m.Commands[0].Tick)
				snap := &protocol.WorldSnapshot{WorldID: 1, Tick: m.Commands[0].Tick, PartCount: 1, LastProcessedInputTick: m.Commands[0].Tick, Entries: []protocol.EntityEntry{{EntityID: 1, TypeID: 1, Flags: protocol.EntryFull, State: []byte{0xAB}}}}
				if err := in.Session.SendUnreliable(ctx, snap); err != nil {
					done <- err
					return
				}
			}
		case <-ctx.Done():
			done <- ctx.Err()
			return
		}
	}
}

// run executes the demonstration and returns the first error.
func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := demonstrateEncoding(); err != nil {
		return err
	}
	network := transport.NewSocketNetwork(transport.TCPConfig{}, transport.UDPConfig{})
	common := session.Config{Network: network, Registry: newRegistry(), HeartbeatInterval: 200 * time.Millisecond}
	srv, err := session.Listen(ctx, session.ServerConfig{Config: common, ListenAddr: "127.0.0.1:0", PacketAddr: "127.0.0.1:0"})
	if err != nil {
		return err
	}
	defer srv.Close(context.Background())
	fmt.Printf("server: listening tcp=%s udp=%s\n", srv.Addr(), srv.PacketAddr())
	serverDone := make(chan error, 1)
	go serve(ctx, srv, serverDone)
	common.Registry = newRegistry()
	cl, err := session.Dial(ctx, session.ClientConfig{Config: common, ServerAddr: srv.Addr().String(), PacketAddr: "127.0.0.1:0", ClientName: "protocol-basic"})
	if err != nil {
		return err
	}
	fmt.Printf("client: connected session=%x version=%d caps=%#x\n", cl.ID(), cl.Session().Version(), cl.Session().Capabilities())
	if err := cl.WaitUDPBound(ctx); err != nil {
		return fmt.Errorf("udp bind: %w", err)
	}
	fmt.Printf("client: udp bound local=%s server=%s\n", cl.LocalPacketAddr(), cl.Session().UDPAddr())
	if err := cl.Send(ctx, &ChatMessage{From: "alice", Text: "hello over TCP"}); err != nil {
		return err
	}
	if err := cl.SendUnreliable(ctx, &protocol.InputCommands{LastSnapshotTick: 0, Commands: []protocol.InputCommand{{Tick: 42, Data: []byte{1}}}}); err != nil {
		return err
	}
	gotChat, gotSnap := false, false
	for !gotChat || !gotSnap {
		select {
		case in := <-cl.Inbox():
			switch m := in.Message.(type) {
			case *ChatMessage:
				fmt.Printf("client: reliable chat from %s: %q\n", m.From, m.Text)
				gotChat = true
			case *protocol.WorldSnapshot:
				fmt.Printf("client: unreliable snapshot tick %d with %d entities\n", m.Tick, len(m.Entries))
				gotSnap = true
			}
		case <-ctx.Done():
			return errors.New("timed out waiting for server replies")
		}
	}
	st := cl.Stats()
	fmt.Printf("client: stats reliable sent=%d recv=%d datagrams sent=%d recv=%d\n", st.ReliableSent, st.ReliableReceived, st.DatagramsSent, st.DatagramsReceived)
	if err := cl.Close(); err != nil {
		return err
	}
	fmt.Println("client: disconnected")
	if err := <-serverDone; err != nil {
		return err
	}
	if err := srv.Close(ctx); err != nil {
		return err
	}
	fmt.Println("server: shut down")
	return nil
}

// main runs the demonstration and exits non-zero on failure.
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
