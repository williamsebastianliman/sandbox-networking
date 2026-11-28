// Package session implements the client and server session runtime of the
// sandbox protocol on top of the transport interfaces: the CONNECT
// handshake with version and capability negotiation, the UDP bind
// challenge-response, heartbeats, inactivity detection, DISCONNECT,
// resumption within a grace period, per-session reliable and unreliable
// sending with sequence and acknowledgment tracking, bounded inbound
// delivery and session events.
//
// Every goroutine is bound to a context and exits on Close; all queues are
// bounded and all timing uses the injected clock.
package session

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
	"github.com/williamsebastianliman/sandbox-networking/protocol/transport"
)

// Errors returned by the session runtime.
var (
	// ErrNotConnected reports a send on a session that is not usable.
	ErrNotConnected = errors.New("session: not connected")
	// ErrUDPNotBound reports an unreliable send before the UDP association exists.
	ErrUDPNotBound = errors.New("session: udp not bound")
	// ErrClosed reports an operation on a closed session, client or server.
	ErrClosed = errors.New("session: closed")
	// ErrNotResumable reports a Reconnect on a session that cannot be resumed.
	ErrNotResumable = errors.New("session: not resumable")
	// ErrHandshake reports an invalid handshake response.
	ErrHandshake = errors.New("session: handshake failed")
)

// RejectError is a connection rejection. An Authenticate hook may return it
// to choose the code sent to the client; Dial returns it when the server
// rejects the client.
type RejectError struct {
	// Code is the rejection code.
	Code protocol.RejectCode
	// Message is the human-readable explanation.
	Message string
}

// Error returns a description of the rejection.
func (e *RejectError) Error() string {
	return fmt.Sprintf("session: connection rejected (code %d): %s", e.Code, e.Message)
}

// InboundPolicy selects what happens when the inbound queue is full.
type InboundPolicy uint8

// Inbound backpressure policies.
const (
	// InboundBlock blocks the reliable reader until there is room, which
	// propagates backpressure to the peer through the transport. Unreliable
	// datagrams are dropped when the queue is full.
	InboundBlock InboundPolicy = iota
	// InboundDrop drops any message that does not fit and counts it.
	InboundDrop
)

// Config holds settings shared by Client and Server. Zero fields select
// defaults.
type Config struct {
	// Network creates transports; required.
	Network transport.Network
	// Clock drives heartbeats, timeouts and timestamps (default clock.Real()).
	Clock clock.Clock
	// Registry resolves message types (default protocol.NewRegistry()).
	Registry *protocol.Registry
	// Limits bounds message sizes.
	Limits protocol.Limits
	// Capabilities is the supported capability set (default CapUDP|CapResume).
	Capabilities uint32
	// HeartbeatInterval is the heartbeat period (default 1s). The server's value is authoritative.
	HeartbeatInterval time.Duration
	// InactivityTimeout closes a session that received nothing for this long (default 10s).
	InactivityTimeout time.Duration
	// HandshakeTimeout bounds the CONNECT exchange (default 5s).
	HandshakeTimeout time.Duration
	// ResumeGrace is how long a session whose transport failed stays resumable (default 30s).
	ResumeGrace time.Duration
	// InboundQueue is the inbound message queue capacity (default 1024).
	InboundQueue int
	// InboundPolicy selects the inbound backpressure policy.
	InboundPolicy InboundPolicy
	// Handler, when set, receives inbound messages synchronously on the
	// reader goroutine instead of the inbound channel.
	Handler func(Inbound)
	// EventQueue is the event channel capacity (default 256).
	EventQueue int
	// EventHandler, when set, receives events synchronously instead of the event channel.
	EventHandler func(Event)
	// ReceiveWindow is the UDP duplicate-detection window in packets (default 1024).
	ReceiveWindow int
	// UnreliableFallback sends unreliable messages over the reliable channel while UDP is not bound.
	UnreliableFallback bool
}

// normalize returns c with defaults applied.
func (c Config) normalize() (Config, error) {
	if c.Network == nil {
		return c, errors.New("session: Config.Network is required")
	}
	if c.Clock == nil {
		c.Clock = clock.Real()
	}
	if c.Registry == nil {
		c.Registry = protocol.NewRegistry()
	}
	c.Limits = c.Limits.Normalize()
	if c.Capabilities == 0 {
		c.Capabilities = protocol.CapUDP | protocol.CapResume
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = time.Second
	}
	if c.InactivityTimeout <= 0 {
		c.InactivityTimeout = 10 * time.Second
	}
	if c.HandshakeTimeout <= 0 {
		c.HandshakeTimeout = 5 * time.Second
	}
	if c.ResumeGrace <= 0 {
		c.ResumeGrace = 30 * time.Second
	}
	if c.InboundQueue <= 0 {
		c.InboundQueue = 1024
	}
	if c.EventQueue <= 0 {
		c.EventQueue = 256
	}
	if c.ReceiveWindow <= 0 {
		c.ReceiveWindow = protocol.DefaultReceiveWindow
	}
	return c, nil
}

// Inbound is a message delivered to the application.
type Inbound struct {
	// Session is the session the message arrived on.
	Session *Session
	// Header is the frame header.
	Header protocol.Header
	// Message is the decoded message.
	Message protocol.Message
	// Channel is the channel the message arrived on.
	Channel protocol.Channel
	// Class is the sequence classification for unreliable messages; SeqNew for reliable ones.
	Class protocol.SeqClass
	// ReceivedAt is the clock time of arrival.
	ReceivedAt time.Time
}

// EventKind identifies a session event.
type EventKind uint8

// Session event kinds.
const (
	// EventConnected reports a completed handshake.
	EventConnected EventKind = iota + 1
	// EventUDPBound reports a completed UDP association.
	EventUDPBound
	// EventUDPBindFailed reports that UDP association attempts were exhausted.
	EventUDPBindFailed
	// EventSuspended reports a transport loss; the session awaits resumption.
	EventSuspended
	// EventResumed reports a resumed session. Unreliable state was reset and
	// the application should resynchronise game state.
	EventResumed
	// EventDisconnected reports the final termination of a session.
	EventDisconnected
)

var eventNames = map[EventKind]string{
	EventConnected:     "connected",
	EventUDPBound:      "udp-bound",
	EventUDPBindFailed: "udp-bind-failed",
	EventSuspended:     "suspended",
	EventResumed:       "resumed",
	EventDisconnected:  "disconnected",
}

// String returns the event kind name.
func (k EventKind) String() string {
	if n, ok := eventNames[k]; ok {
		return n
	}
	return "event(" + strconv.Itoa(int(k)) + ")"
}

// Event is a session lifecycle notification.
type Event struct {
	// Kind is the event kind.
	Kind EventKind
	// Session is the affected session.
	Session *Session
	// Reason is the disconnect reason for EventDisconnected.
	Reason protocol.DisconnectReason
	// Message is the peer-supplied or local explanation.
	Message string
	// Err is the underlying error, if any.
	Err error
	// At is the clock time of the event.
	At time.Time
}

// withClockTimeout returns a context cancelled when parent is done or when
// d elapses on clk. The caller must call the returned cancel function.
func withClockTimeout(parent context.Context, clk clock.Clock, d time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	t := clk.NewTimer(d)
	go func() {
		select {
		case <-t.C():
			cancel()
		case <-ctx.Done():
		}
		t.Stop()
	}()
	return ctx, cancel
}

// addrPort extracts the port of a "host:port" address.
func addrPort(a net.Addr) (uint16, error) {
	_, p, err := net.SplitHostPort(a.String())
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseUint(p, 10, 16)
	if err != nil {
		return 0, err
	}
	return uint16(n), nil
}

// ms converts d to whole milliseconds saturated to uint32.
func ms(d time.Duration) uint32 {
	v := d.Milliseconds()
	if v < 0 {
		return 0
	}
	if v > int64(^uint32(0)) {
		return ^uint32(0)
	}
	return uint32(v)
}
