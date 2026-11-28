package session

import (
	"context"
	"errors"
	"net"
	"runtime"
	"testing"
	"time"

	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/netsim"
	"github.com/williamsebastianliman/sandbox-networking/protocol/transport"
)

const chatType protocol.MessageType = 0x8001

// testRegistry returns a registry with the raw chat message registered.
func testRegistry(t testing.TB) *protocol.Registry {
	r := protocol.NewRegistry()
	if err := r.RegisterRaw(chatType); err != nil {
		t.Fatal(err)
	}
	return r
}

// baseConfig returns fast timings for tests over network n.
func baseConfig(t testing.TB, n transport.Network) Config {
	return Config{
		Network:           n,
		Registry:          testRegistry(t),
		HeartbeatInterval: 50 * time.Millisecond,
		InactivityTimeout: 3 * time.Second,
		HandshakeTimeout:  2 * time.Second,
		ResumeGrace:       5 * time.Second,
	}
}

// socketNet returns a real socket network.
func socketNet() transport.Network {
	return transport.NewSocketNetwork(transport.TCPConfig{}, transport.UDPConfig{})
}

// waitEvent waits for an event of kind on ch, discarding others.
func waitEvent(t *testing.T, ch <-chan Event, kind EventKind) Event {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case ev := <-ch:
			if ev.Kind == kind {
				return ev
			}
		case <-timeout:
			t.Fatalf("timed out waiting for %s", kind)
		}
	}
}

// waitInbound waits for an inbound message of type typ on ch, discarding others.
func waitInbound(t *testing.T, ch <-chan Inbound, typ protocol.MessageType) Inbound {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case in := <-ch:
			if in.Header.Type == typ {
				return in
			}
		case <-timeout:
			t.Fatalf("timed out waiting for %s", typ)
		}
	}
}

// eventually polls cond until it holds or fails after 5s.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("condition not met: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// checkGoroutines fails when the goroutine count does not return to base.
func checkGoroutines(t *testing.T, base int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > base {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<16)
			t.Fatalf("goroutine leak: %d > %d\n%s", runtime.NumGoroutine(), base, buf[:runtime.Stack(buf, true)])
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// startServer starts a loopback server with optional config changes.
func startServer(t *testing.T, n transport.Network, tcp, udp string, mod func(*ServerConfig)) *Server {
	t.Helper()
	cfg := ServerConfig{Config: baseConfig(t, n), ListenAddr: tcp, PacketAddr: udp}
	if mod != nil {
		mod(&cfg)
	}
	srv, err := Listen(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

// dialClient connects a client to srv with optional config changes.
func dialClient(t *testing.T, n transport.Network, srv *Server, local string, mod func(*ClientConfig)) *Client {
	t.Helper()
	cfg := ClientConfig{Config: baseConfig(t, n), ServerAddr: srv.Addr().String(), PacketAddr: local, ClientName: "test", BindInterval: 50 * time.Millisecond}
	if mod != nil {
		mod(&cfg)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Dial(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestSessionOverLoopback(t *testing.T) {
	base := runtime.NumGoroutine()
	n := socketNet()
	srv := startServer(t, n, "127.0.0.1:0", "127.0.0.1:0", func(c *ServerConfig) { c.Capabilities = protocol.CapUDP | protocol.CapResume | protocol.CapAuthTag })
	cl := dialClient(t, n, srv, "127.0.0.1:0", func(c *ClientConfig) { c.Capabilities = protocol.CapUDP | protocol.CapResume | protocol.CapAuthTag })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ev := waitEvent(t, srv.Events(), EventConnected)
	ss := ev.Session
	if ss.ID() != cl.ID() || ss.ID() == 0 {
		t.Fatalf("session ids %d %d", ss.ID(), cl.ID())
	}
	if ss.Capabilities()&protocol.CapAuthTag == 0 || cl.Session().Version() != 1 {
		t.Fatal("capabilities or version not negotiated")
	}
	waitEvent(t, cl.Events(), EventConnected)
	if err := cl.WaitUDPBound(ctx); err != nil {
		t.Fatal(err)
	}
	waitEvent(t, srv.Events(), EventUDPBound)
	if ss.State() != protocol.StateActive || cl.Session().State() != protocol.StateActive {
		t.Fatalf("states %s %s", ss.State(), cl.Session().State())
	}
	if err := cl.Send(ctx, &protocol.InteractionRequest{RequestID: 1, Kind: "open", Data: []byte{1}}); err != nil {
		t.Fatal(err)
	}
	in := waitInbound(t, srv.Inbox(), protocol.MsgInteractionRequest)
	if in.Channel != protocol.ChannelReliable || in.Session != ss || in.Message.(*protocol.InteractionRequest).Kind != "open" {
		t.Fatalf("reliable inbound %+v", in)
	}
	if err := cl.SendUnreliable(ctx, &protocol.InputCommands{LastSnapshotTick: 5, Commands: []protocol.InputCommand{{Tick: 6, Data: []byte{9}}}}); err != nil {
		t.Fatal(err)
	}
	in = waitInbound(t, srv.Inbox(), protocol.MsgInputCommands)
	if in.Channel != protocol.ChannelUnreliable || in.Class != protocol.SeqNew || !in.Header.Flags.Has(protocol.FlagAuthTag) {
		t.Fatalf("unreliable inbound %+v", in)
	}
	if err := ss.Send(ctx, &protocol.RawMessage{MsgType: chatType, Payload: []byte("hello")}); err != nil {
		t.Fatal(err)
	}
	in = waitInbound(t, cl.Inbox(), chatType)
	if string(in.Message.(*protocol.RawMessage).Payload) != "hello" {
		t.Fatal("custom message payload")
	}
	snap := &protocol.WorldSnapshot{WorldID: 1, Tick: 10, PartCount: 1, Entries: []protocol.EntityEntry{{EntityID: 1, Flags: protocol.EntryFull, State: []byte{1, 2}}}}
	if err := ss.SendUnreliable(ctx, snap); err != nil {
		t.Fatal(err)
	}
	in = waitInbound(t, cl.Inbox(), protocol.MsgWorldSnapshot)
	if in.Message.(*protocol.WorldSnapshot).Tick != 10 {
		t.Fatal("snapshot payload")
	}
	big := &protocol.RegionSnapshot{Data: make([]byte, 2000)}
	if err := cl.SendUnreliable(ctx, big); !errors.Is(err, protocol.ErrMessageTooLarge) {
		t.Fatalf("oversize datagram: %v", err)
	}
	if err := cl.Send(ctx, big); err != nil {
		t.Fatal(err)
	}
	waitInbound(t, srv.Inbox(), protocol.MsgRegionSnapshot)
	eventually(t, "heartbeat rtt", func() bool { return cl.Stats().RTT > 0 && ss.Stats().RTT > 0 })
	eventually(t, "udp acks", func() bool { return cl.Stats().PacketsAcked > 0 && ss.Stats().PacketsAcked > 0 })
	st := cl.Stats()
	if st.ReliableSent < 2 || st.DatagramsSent < 2 || st.DatagramsReceived < 2 || st.ReliableBytesSent == 0 {
		t.Fatalf("client stats %+v", st)
	}
	cl.Close()
	ev = waitEvent(t, srv.Events(), EventDisconnected)
	if ev.Reason != protocol.DisconnectNormal {
		t.Fatalf("server saw reason %s", ev.Reason)
	}
	if ev := waitEvent(t, cl.Events(), EventDisconnected); ev.Reason != protocol.DisconnectNormal {
		t.Fatalf("client saw reason %s", ev.Reason)
	}
	eventually(t, "session removed", func() bool { return srv.Stats().Sessions == 0 })
	if err := cl.Send(ctx, &protocol.Heartbeat{}); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("send after close: %v", err)
	}
	if err := srv.Close(ctx); err != nil {
		t.Fatal(err)
	}
	checkGoroutines(t, base)
}

// rawHandshake dials addr and completes a CONNECT exchange by hand.
func rawHandshake(t *testing.T, n transport.Network, addr string, req *protocol.Connect) (transport.Conn, protocol.Message) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := n.Dial(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := protocol.EncodeMessage(protocol.Header{}, req)
	if err := c.Send(ctx, b); err != nil {
		t.Fatal(err)
	}
	rb, err := c.Recv(ctx)
	if err != nil {
		t.Fatal(err)
	}
	p, err := protocol.DecodeMessage(rb)
	if err != nil {
		t.Fatal(err)
	}
	return c, p.Message
}

func TestHandshakeRejections(t *testing.T) {
	n := socketNet()
	srv := startServer(t, n, "127.0.0.1:0", "", func(c *ServerConfig) {
		c.MaxSessions = 1
		c.Authenticate = func(ctx context.Context, req *protocol.Connect, remote net.Addr) error {
			if string(req.AuthData) == "bad" {
				return errors.New("bad credentials")
			}
			if string(req.AuthData) == "app" {
				return &RejectError{Code: protocol.RejectApplication, Message: "banned"}
			}
			return nil
		}
	})
	defer srv.Close(context.Background())
	c, m := rawHandshake(t, n, srv.Addr().String(), &protocol.Connect{MinVersion: 2, MaxVersion: 3})
	rej, ok := m.(*protocol.ConnectReject)
	if !ok || rej.Code != protocol.RejectUnsupportedVersion || rej.MinVersion != 1 || rej.MaxVersion != 1 {
		t.Fatalf("version rejection %+v", m)
	}
	c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := Dial(ctx, ClientConfig{Config: baseConfig(t, n), ServerAddr: srv.Addr().String(), AuthData: []byte("bad")})
	var re *RejectError
	if !errors.As(err, &re) || re.Code != protocol.RejectAuthFailed {
		t.Fatalf("auth rejection: %v", err)
	}
	_, err = Dial(ctx, ClientConfig{Config: baseConfig(t, n), ServerAddr: srv.Addr().String(), AuthData: []byte("app")})
	if !errors.As(err, &re) || re.Code != protocol.RejectApplication || re.Message != "banned" {
		t.Fatalf("application rejection: %v", err)
	}
	first, err := Dial(ctx, ClientConfig{Config: baseConfig(t, n), ServerAddr: srv.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	if first.Session().Capabilities()&protocol.CapUDP != 0 || first.LocalPacketAddr() != nil {
		t.Fatal("UDP negotiated although server has no UDP endpoint")
	}
	_, err = Dial(ctx, ClientConfig{Config: baseConfig(t, n), ServerAddr: srv.Addr().String()})
	if !errors.As(err, &re) || re.Code != protocol.RejectServerFull {
		t.Fatalf("server full: %v", err)
	}
	c, m = rawHandshake(t, n, srv.Addr().String(), &protocol.Connect{MinVersion: 1, MaxVersion: 1, Resume: true, PreviousSessionID: first.ID()})
	if rej, ok := m.(*protocol.ConnectReject); !ok || rej.Code != protocol.RejectInvalidResume {
		t.Fatalf("resume with wrong token: %+v", m)
	}
	c.Close()
	first.Close()
	if st := srv.Stats(); st.Rejected != 5 || st.Accepted != 1 {
		t.Fatalf("server stats %+v", st)
	}
}

func TestUDPBindRejectsWrongProofAndSpoofedSource(t *testing.T) {
	n := socketNet()
	srv := startServer(t, n, "127.0.0.1:0", "127.0.0.1:0", nil)
	defer srv.Close(context.Background())
	cl := dialClient(t, n, srv, "127.0.0.1:0", nil)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cl.WaitUDPBound(ctx); err != nil {
		t.Fatal(err)
	}
	ss := waitEvent(t, srv.Events(), EventUDPBound).Session
	bound := ss.UDPAddr().String()
	if bound != cl.LocalPacketAddr().String() {
		t.Fatalf("bound %s, client %s", bound, cl.LocalPacketAddr())
	}
	attacker, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer attacker.Close()
	srvUDP, _ := net.ResolveUDPAddr("udp", srv.PacketAddr().String())
	id := cl.ID()
	nonce, _ := protocol.NewNonce()
	wrong, _ := protocol.EncodeMessage(protocol.Header{SessionID: id}, &protocol.UDPBind{SessionID: id, Nonce: nonce})
	attacker.WriteTo(wrong, srvUDP)
	eventually(t, "wrong proof rejected", func() bool { return srv.Stats().BindFailures >= 1 })
	cs := cl.Session()
	cs.mu.Lock()
	key := cs.udpKey
	cs.mu.Unlock()
	ss.mu.Lock()
	used := ss.lastNonce
	ss.mu.Unlock()
	replay, _ := protocol.EncodeMessage(protocol.Header{SessionID: id}, &protocol.UDPBind{SessionID: id, Nonce: used, Proof: protocol.BindProof(key, id, used)})
	attacker.WriteTo(replay, srvUDP)
	eventually(t, "replayed proof rejected", func() bool { return srv.Stats().BindFailures >= 2 })
	spoof, _ := protocol.EncodeMessage(protocol.Header{SessionID: id, Sequence: 1000}, &protocol.InputCommands{Commands: []protocol.InputCommand{{Tick: 1}}})
	attacker.WriteTo(spoof, srvUDP)
	eventually(t, "spoofed datagram dropped", func() bool { return srv.Stats().UnboundDrops >= 1 })
	attacker.WriteTo([]byte("junk"), srvUDP)
	eventually(t, "malformed datagram dropped", func() bool { return srv.Stats().MalformedDatagrams >= 1 })
	if ss.UDPAddr().String() != bound {
		t.Fatalf("binding hijacked: %s", ss.UDPAddr())
	}
	select {
	case in := <-srv.Inbox():
		t.Fatalf("attacker datagram delivered: %+v", in)
	case <-time.After(100 * time.Millisecond):
	}
	if err := cl.SendUnreliable(ctx, &protocol.SnapshotAcknowledgment{Tick: 3}); err != nil {
		t.Fatal(err)
	}
	if in := waitInbound(t, srv.Inbox(), protocol.MsgSnapshotAcknowledgment); in.Session != ss {
		t.Fatal("legitimate datagram not delivered")
	}
	if err := cl.RequestBindChallenge(ctx); err != nil {
		t.Fatal(err)
	}
	waitEvent(t, srv.Events(), EventUDPBound)
	if err := cl.WaitUDPBound(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestInactivityTimeout(t *testing.T) {
	n := socketNet()
	srv := startServer(t, n, "127.0.0.1:0", "", func(c *ServerConfig) { c.InactivityTimeout = 300 * time.Millisecond })
	defer srv.Close(context.Background())
	c, m := rawHandshake(t, n, srv.Addr().String(), &protocol.Connect{MinVersion: 1, MaxVersion: 1})
	defer c.Close()
	acc, ok := m.(*protocol.ConnectAccept)
	if !ok || acc.InactivityTimeoutMs != 300 || acc.HeartbeatIntervalMs != 50 {
		t.Fatalf("accept %+v", m)
	}
	start := time.Now()
	ev := waitEvent(t, srv.Events(), EventDisconnected)
	if ev.Reason != protocol.DisconnectTimeout {
		t.Fatalf("reason %s", ev.Reason)
	}
	if el := time.Since(start); el < 250*time.Millisecond || el > 2*time.Second {
		t.Fatalf("timeout after %v", el)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sawHeartbeat := false
	for {
		b, err := c.Recv(ctx)
		if err != nil {
			t.Fatalf("connection ended without DISCONNECT: %v", err)
		}
		p, err := protocol.DecodeMessage(b)
		if err != nil {
			t.Fatal(err)
		}
		if p.Header.Type == protocol.MsgHeartbeat {
			sawHeartbeat = true
		}
		if d, ok := p.Message.(*protocol.Disconnect); ok {
			if d.Reason != protocol.DisconnectTimeout || !sawHeartbeat {
				t.Fatalf("disconnect %+v heartbeat %v", d, sawHeartbeat)
			}
			return
		}
	}
}

func TestProtocolViolationDisconnects(t *testing.T) {
	n := socketNet()
	srv := startServer(t, n, "127.0.0.1:0", "", nil)
	defer srv.Close(context.Background())
	c, m := rawHandshake(t, n, srv.Addr().String(), &protocol.Connect{MinVersion: 1, MaxVersion: 1})
	defer c.Close()
	id := m.(*protocol.ConnectAccept).SessionID
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	unknown := protocol.AppendHeader(nil, protocol.Header{Version: 1, Type: 0x0077, SessionID: id, Sequence: 1})
	c.Send(ctx, unknown)
	bad := protocol.AppendHeader(nil, protocol.Header{Version: 1, Type: protocol.MsgInputCommands, SessionID: id, Sequence: 2, PayloadLength: 2})
	c.Send(ctx, append(bad, 0xFF, 0xFF))
	var codes []protocol.ErrorCode
	for {
		b, err := c.Recv(ctx)
		if err != nil {
			t.Fatalf("stream ended: %v (errors %v)", err, codes)
		}
		p, _ := protocol.DecodeMessage(b)
		if e, ok := p.Message.(*protocol.ErrorMessage); ok {
			codes = append(codes, e.Code)
		}
		if d, ok := p.Message.(*protocol.Disconnect); ok {
			if d.Reason != protocol.DisconnectProtocolError {
				t.Fatalf("reason %s", d.Reason)
			}
			break
		}
	}
	if len(codes) != 2 || codes[0] != protocol.ErrorUnsupportedType || codes[1] != protocol.ErrorMalformed {
		t.Fatalf("error codes %v", codes)
	}
	if ev := waitEvent(t, srv.Events(), EventDisconnected); ev.Reason != protocol.DisconnectProtocolError {
		t.Fatalf("event reason %s", ev.Reason)
	}
}

func TestServerShutdownNotifiesClients(t *testing.T) {
	base := runtime.NumGoroutine()
	n := socketNet()
	srv := startServer(t, n, "127.0.0.1:0", "127.0.0.1:0", nil)
	a := dialClient(t, n, srv, "127.0.0.1:0", nil)
	b := dialClient(t, n, srv, "127.0.0.1:0", func(c *ClientConfig) { c.DisableUDP = true })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a.WaitUDPBound(ctx)
	if err := srv.Close(ctx); err != nil {
		t.Fatal(err)
	}
	for _, c := range []*Client{a, b} {
		if ev := waitEvent(t, c.Events(), EventDisconnected); ev.Reason != protocol.DisconnectServerShutdown {
			t.Fatalf("reason %s", ev.Reason)
		}
		c.Close()
	}
	checkGoroutines(t, base)
}

func TestResumeAfterTransportLoss(t *testing.T) {
	base := runtime.NumGoroutine()
	n := netsim.NewNetwork(nil, 7, netsim.Config{})
	n.SetStreamConditions(netsim.Conditions{Latency: 2 * time.Millisecond})
	n.SetPacketConditions(netsim.Conditions{Latency: 2 * time.Millisecond})
	srv := startServer(t, n.Host("server"), "server:7000", "server:7001", nil)
	cl := dialClient(t, n.Host("client"), srv, ":0", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := cl.WaitUDPBound(ctx); err != nil {
		t.Fatal(err)
	}
	ss := waitEvent(t, srv.Events(), EventConnected).Session
	waitEvent(t, srv.Events(), EventUDPBound)
	cl.Session().mu.Lock()
	oldToken := cl.Session().token
	cl.Session().mu.Unlock()
	if got := n.SeverStreams("client"); got != 2 {
		t.Fatalf("severed %d", got)
	}
	waitEvent(t, cl.Events(), EventSuspended)
	waitEvent(t, srv.Events(), EventSuspended)
	if ss.State() != protocol.StateResuming || cl.Session().State() != protocol.StateResuming {
		t.Fatalf("states %s %s", ss.State(), cl.Session().State())
	}
	if err := cl.Send(ctx, &protocol.Heartbeat{}); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("send while suspended: %v", err)
	}
	if err := cl.Reconnect(ctx); err != nil {
		t.Fatal(err)
	}
	waitEvent(t, cl.Events(), EventResumed)
	if ev := waitEvent(t, srv.Events(), EventResumed); ev.Session != ss {
		t.Fatal("resumed a different session")
	}
	cl.Session().mu.Lock()
	newToken := cl.Session().token
	cl.Session().mu.Unlock()
	if newToken == oldToken {
		t.Fatal("token not rotated on resume")
	}
	if err := cl.WaitUDPBound(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cl.SendUnreliable(ctx, &protocol.InputCommands{Commands: []protocol.InputCommand{{Tick: 1}}}); err != nil {
		t.Fatal(err)
	}
	if in := waitInbound(t, srv.Inbox(), protocol.MsgInputCommands); in.Session.ID() != cl.ID() || in.Header.Sequence == 0 && in.Class != protocol.SeqNew {
		t.Fatalf("post-resume datagram %+v", in)
	}
	if err := ss.Send(ctx, &protocol.StateResyncRequest{WorldID: 1}); err != nil {
		t.Fatal(err)
	}
	waitInbound(t, cl.Inbox(), protocol.MsgStateResyncRequest)
	if srv.Stats().Resumed != 1 || srv.Stats().Sessions != 1 {
		t.Fatalf("server stats %+v", srv.Stats())
	}
	c, m := rawHandshake(t, n.Host("evil"), "server:7000", &protocol.Connect{MinVersion: 1, MaxVersion: 1, Capabilities: protocol.CapResume, Resume: true, PreviousSessionID: cl.ID(), ResumeToken: oldToken})
	if rej, ok := m.(*protocol.ConnectReject); !ok || rej.Code != protocol.RejectInvalidResume {
		t.Fatalf("resume with stale token: %+v", m)
	}
	c.Close()
	cl.Close()
	srv.Close(ctx)
	checkGoroutines(t, base)
}

func TestResumeGraceExpiry(t *testing.T) {
	n := netsim.NewNetwork(nil, 1, netsim.Config{})
	srv := startServer(t, n.Host("server"), "server:7000", "server:7001", func(c *ServerConfig) { c.ResumeGrace = 200 * time.Millisecond })
	defer srv.Close(context.Background())
	cl := dialClient(t, n.Host("client"), srv, ":0", nil)
	defer cl.Close()
	waitEvent(t, srv.Events(), EventConnected)
	n.SeverStreams("client")
	if ev := waitEvent(t, srv.Events(), EventDisconnected); ev.Reason != protocol.DisconnectResumeExpired {
		t.Fatalf("server reason %s", ev.Reason)
	}
	if ev := waitEvent(t, cl.Events(), EventDisconnected); ev.Reason != protocol.DisconnectResumeExpired {
		t.Fatalf("client reason %s", ev.Reason)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := cl.Reconnect(ctx); !errors.Is(err, ErrNotResumable) {
		t.Fatalf("reconnect after expiry: %v", err)
	}
}

func TestResumeRejectedAfterServerForgets(t *testing.T) {
	n := netsim.NewNetwork(nil, 1, netsim.Config{})
	srv := startServer(t, n.Host("server"), "server:7000", "", nil)
	defer srv.Close(context.Background())
	cl := dialClient(t, n.Host("client"), srv, ":0", func(c *ClientConfig) { c.ResumeGrace = 5 * time.Second })
	defer cl.Close()
	ss := waitEvent(t, srv.Events(), EventConnected).Session
	n.SeverStreams("client")
	waitEvent(t, cl.Events(), EventSuspended)
	ss.Close(protocol.DisconnectKicked, "kicked")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var re *RejectError
	if err := cl.Reconnect(ctx); !errors.As(err, &re) || re.Code != protocol.RejectInvalidResume {
		t.Fatalf("reconnect to forgotten session: %v", err)
	}
	waitEvent(t, cl.Events(), EventDisconnected)
}

func TestUnreliableStatsUnderLoss(t *testing.T) {
	n := netsim.NewNetwork(nil, 99, netsim.Config{})
	n.SetPacketConditions(netsim.Conditions{Latency: 3 * time.Millisecond, Jitter: 2 * time.Millisecond})
	srv := startServer(t, n.Host("server"), "server:7000", "server:7001", nil)
	defer srv.Close(context.Background())
	cl := dialClient(t, n.Host("client"), srv, ":0", nil)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := cl.WaitUDPBound(ctx); err != nil {
		t.Fatal(err)
	}
	ss := waitEvent(t, srv.Events(), EventUDPBound).Session
	n.SetPacketConditions(netsim.Conditions{Latency: 3 * time.Millisecond, Jitter: 2 * time.Millisecond, Loss: 0.3, Duplicate: 0.2, Reorder: 0.2, ReorderDelay: 4 * time.Millisecond})
	received := 0
	for i := 0; i < 300; i++ {
		if err := cl.SendUnreliable(ctx, &protocol.InputCommands{LastSnapshotTick: uint64(i)}); err != nil {
			t.Fatal(err)
		}
		if err := ss.SendUnreliable(ctx, &protocol.SnapshotAcknowledgment{Tick: uint64(i)}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	drain:
		for {
			select {
			case in := <-srv.Inbox():
				if in.Header.Type == protocol.MsgInputCommands {
					received++
					if in.Class == protocol.SeqDuplicate {
						t.Fatal("duplicate delivered")
					}
				}
			default:
				break drain
			}
		}
	}
	eventually(t, "loss accounted", func() bool { return cl.Stats().PacketsLost > 0 && cl.Stats().PacketsAcked > 0 })
	st := ss.Stats()
	if received == 0 || received >= 300 {
		t.Fatalf("received %d of 300 under 30%% loss", received)
	}
	if st.Duplicates == 0 || st.OutOfOrder == 0 {
		t.Fatalf("server stats %+v", st)
	}
	cs := cl.Stats()
	if cs.LossRate <= 0 || cs.UDPRTT <= 0 {
		t.Fatalf("client stats %+v", cs)
	}
}

func TestHandlerDelivery(t *testing.T) {
	n := netsim.NewNetwork(nil, 3, netsim.Config{})
	got := make(chan Inbound, 16)
	events := make(chan Event, 16)
	srv := startServer(t, n.Host("server"), "server:7000", "", func(c *ServerConfig) {
		c.Handler = func(in Inbound) { got <- in }
		c.EventHandler = func(ev Event) { events <- ev }
	})
	defer srv.Close(context.Background())
	cl := dialClient(t, n.Host("client"), srv, ":0", func(c *ClientConfig) { c.UnreliableFallback = true })
	defer cl.Close()
	waitEvent(t, events, EventConnected)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cl.SendUnreliable(ctx, &protocol.InputEvents{}); err != nil {
		t.Fatalf("fallback send: %v", err)
	}
	if in := waitInbound(t, got, protocol.MsgInputEvents); in.Channel != protocol.ChannelReliable {
		t.Fatal("fallback did not use the reliable channel")
	}
}
