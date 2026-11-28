package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
)

// UDPConfig configures UDP endpoints. Zero fields select defaults.
type UDPConfig struct {
	// Limits supplies MaxDatagramSize, the datagram budget.
	Limits protocol.Limits
	// RecvQueue is the inbound queue capacity in datagrams (default 1024); excess datagrams are dropped.
	RecvQueue int
	// WriteTimeout bounds each send (default 1s).
	WriteTimeout time.Duration
	// MaxConsecutiveErrors ends the reader after this many consecutive read errors (default 1000).
	MaxConsecutiveErrors int
}

// normalize returns c with defaults applied.
func (c UDPConfig) normalize() UDPConfig {
	c.Limits = c.Limits.Normalize()
	if c.RecvQueue <= 0 {
		c.RecvQueue = 1024
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = time.Second
	}
	if c.MaxConsecutiveErrors <= 0 {
		c.MaxConsecutiveErrors = 1000
	}
	return c
}

type datagram struct {
	b    []byte
	addr net.Addr
}

// UDPStats counts UDP endpoint events.
type UDPStats struct {
	// Received counts datagrams queued for RecvFrom.
	Received uint64
	// Dropped counts datagrams dropped because the inbound queue was full.
	Dropped uint64
	// Oversize counts received datagrams above the budget, which are dropped.
	Oversize uint64
	// Sent counts datagrams written.
	Sent uint64
}

// UDPConn is a datagram endpoint over a net.PacketConn that enforces the
// datagram budget in both directions. Datagrams above the budget are never
// sent, so delivery never relies on IP fragmentation. It is safe for
// concurrent use.
type UDPConn struct {
	c       net.PacketConn
	cfg     UDPConfig
	recvq   chan datagram
	closing chan struct{}
	done    chan struct{}
	once    sync.Once
	mu      sync.Mutex
	readErr error

	received atomic.Uint64
	dropped  atomic.Uint64
	oversize atomic.Uint64
	sent     atomic.Uint64
}

// NewUDPConn wraps c and starts its reader goroutine.
func NewUDPConn(c net.PacketConn, cfg UDPConfig) *UDPConn {
	cfg = cfg.normalize()
	u := &UDPConn{c: c, cfg: cfg, recvq: make(chan datagram, cfg.RecvQueue), closing: make(chan struct{}), done: make(chan struct{})}
	go u.readLoop()
	return u
}

// readLoop reads datagrams into the inbound queue, dropping oversize
// datagrams and datagrams that do not fit the queue. Transient read errors,
// such as ICMP port-unreachable reports surfaced by Windows, are skipped.
func (u *UDPConn) readLoop() {
	defer close(u.done)
	buf := make([]byte, 64<<10)
	consecutive := 0
	for {
		n, addr, err := u.c.ReadFrom(buf)
		if err != nil {
			select {
			case <-u.closing:
				u.setErr(ErrClosed)
				return
			default:
			}
			if errors.Is(err, net.ErrClosed) {
				u.setErr(ErrClosed)
				return
			}
			consecutive++
			if consecutive >= u.cfg.MaxConsecutiveErrors {
				u.setErr(err)
				return
			}
			continue
		}
		consecutive = 0
		if n > u.cfg.Limits.MaxDatagramSize {
			u.oversize.Add(1)
			continue
		}
		d := datagram{b: append([]byte(nil), buf[:n]...), addr: addr}
		select {
		case u.recvq <- d:
			u.received.Add(1)
		default:
			u.dropped.Add(1)
		}
	}
}

// setErr records the terminal read error.
func (u *UDPConn) setErr(err error) {
	u.mu.Lock()
	u.readErr = err
	u.mu.Unlock()
}

// SendTo writes b to addr. It returns ErrDatagramTooLarge when b exceeds the
// budget, ErrClosed after Close, or ctx.Err() when ctx is already done.
func (u *UDPConn) SendTo(ctx context.Context, b []byte, addr net.Addr) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(b) > u.cfg.Limits.MaxDatagramSize {
		return fmt.Errorf("%w: %d bytes, budget %d", ErrDatagramTooLarge, len(b), u.cfg.Limits.MaxDatagramSize)
	}
	select {
	case <-u.closing:
		return ErrClosed
	default:
	}
	deadline := time.Now().Add(u.cfg.WriteTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	u.c.SetWriteDeadline(deadline)
	if _, err := u.c.WriteTo(b, addr); err != nil {
		if errors.Is(err, net.ErrClosed) {
			return ErrClosed
		}
		return err
	}
	u.sent.Add(1)
	return nil
}

// RecvFrom returns the next datagram and its source.
func (u *UDPConn) RecvFrom(ctx context.Context) ([]byte, net.Addr, error) {
	select {
	case d := <-u.recvq:
		return d.b, d.addr, nil
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case <-u.done:
		select {
		case d := <-u.recvq:
			return d.b, d.addr, nil
		default:
		}
		u.mu.Lock()
		defer u.mu.Unlock()
		return nil, nil, u.readErr
	}
}

// Close closes the socket and waits for the reader goroutine to exit.
func (u *UDPConn) Close() error {
	var err error
	u.once.Do(func() {
		close(u.closing)
		err = u.c.Close()
		<-u.done
	})
	return err
}

// LocalAddr returns the local address.
func (u *UDPConn) LocalAddr() net.Addr { return u.c.LocalAddr() }

// Stats returns endpoint counters.
func (u *UDPConn) Stats() UDPStats {
	return UDPStats{Received: u.received.Load(), Dropped: u.dropped.Load(), Oversize: u.oversize.Load(), Sent: u.sent.Load()}
}
