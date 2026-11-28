// Package transport defines the message-oriented transport interfaces used by
// the session layer and implements them over real TCP and UDP sockets.
//
// A Conn carries complete encoded protocol frames reliably and in order; a
// PacketConn carries single-frame datagrams without delivery guarantees. A
// Network creates both, so the session layer runs unchanged over sockets or
// over the netsim simulator.
package transport

import (
	"context"
	"errors"
	"fmt"
	"net"

	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
)

// Errors returned by transports.
var (
	// ErrClosed reports an operation on a closed transport.
	ErrClosed = errors.New("transport: closed")
	// ErrQueueFull reports a full send queue in a non-blocking send.
	ErrQueueFull = errors.New("transport: send queue full")
	// ErrDatagramTooLarge reports a datagram above the configured budget. It wraps protocol.ErrMessageTooLarge.
	ErrDatagramTooLarge = fmt.Errorf("transport: datagram exceeds budget: %w", protocol.ErrMessageTooLarge)
	// ErrInvalidFrame reports a message passed to Send that is not exactly one valid frame.
	ErrInvalidFrame = errors.New("transport: invalid frame")
)

// Conn is a reliable, ordered, message-oriented connection.
type Conn interface {
	// Send queues one complete encoded frame. It blocks while the send queue
	// is full until ctx is done (backpressure). The message is copied.
	Send(ctx context.Context, msg []byte) error
	// Recv returns the next complete frame, blocking until one arrives, the
	// connection fails or ctx is done.
	Recv(ctx context.Context) ([]byte, error)
	// Close gracefully closes the connection, draining queued sends within a timeout.
	Close() error
	// LocalAddr returns the local address.
	LocalAddr() net.Addr
	// RemoteAddr returns the remote address.
	RemoteAddr() net.Addr
}

// NonBlockingSender is implemented by connections that support sending
// without blocking.
type NonBlockingSender interface {
	// TrySend queues msg or returns ErrQueueFull immediately.
	TrySend(msg []byte) error
}

// TrySend sends msg on c without blocking when c implements
// NonBlockingSender, otherwise with an already cancelled context so that a
// full queue reports an error instead of blocking.
func TrySend(c Conn, msg []byte) error {
	if nb, ok := c.(NonBlockingSender); ok {
		return nb.TrySend(msg)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.Send(ctx, msg); err != nil {
		if errors.Is(err, context.Canceled) {
			return ErrQueueFull
		}
		return err
	}
	return nil
}

// Listener accepts reliable connections.
type Listener interface {
	// Accept waits for the next connection or until ctx is done.
	Accept(ctx context.Context) (Conn, error)
	// Close stops listening; pending and future Accept calls fail with ErrClosed.
	Close() error
	// Addr returns the listening address.
	Addr() net.Addr
}

// PacketConn sends and receives unreliable datagrams of one frame each.
type PacketConn interface {
	// SendTo sends b to addr. Datagrams above the budget fail with ErrDatagramTooLarge.
	SendTo(ctx context.Context, b []byte, addr net.Addr) error
	// RecvFrom returns the next datagram and its source address.
	RecvFrom(ctx context.Context) ([]byte, net.Addr, error)
	// Close closes the endpoint.
	Close() error
	// LocalAddr returns the local address.
	LocalAddr() net.Addr
}

// Network creates transports. Implementations exist for real sockets
// (NewSocketNetwork) and for the netsim simulator.
type Network interface {
	// Listen starts a reliable listener on address ("host:port").
	Listen(ctx context.Context, address string) (Listener, error)
	// Dial opens a reliable connection to address.
	Dial(ctx context.Context, address string) (Conn, error)
	// ListenPacket opens a datagram endpoint on address.
	ListenPacket(ctx context.Context, address string) (PacketConn, error)
	// ResolvePacketAddr converts "host:port" into a datagram address usable with SendTo.
	ResolvePacketAddr(address string) (net.Addr, error)
}
