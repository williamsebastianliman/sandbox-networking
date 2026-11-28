package transport

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
)

// TCPConfig configures framed TCP connections. Zero fields select defaults.
type TCPConfig struct {
	// Limits bounds frame sizes.
	Limits protocol.Limits
	// SendQueue is the outbound queue capacity in messages (default 256).
	SendQueue int
	// RecvQueue is the inbound queue capacity in messages (default 64).
	RecvQueue int
	// WriteTimeout bounds each socket write (default 10s).
	WriteTimeout time.Duration
	// ReadIdleTimeout fails the connection when no frame arrives within it (0 disables).
	ReadIdleTimeout time.Duration
	// CloseTimeout bounds draining queued sends on Close (default 2s).
	CloseTimeout time.Duration
	// LingerTimeout bounds waiting for the peer to finish after the local
	// half-close, which avoids resetting the connection while the peer still
	// sends (default 250ms).
	LingerTimeout time.Duration
	// BufferSize is the read and write buffer size (default 64 KiB).
	BufferSize int
}

// normalize returns c with defaults applied.
func (c TCPConfig) normalize() TCPConfig {
	c.Limits = c.Limits.Normalize()
	if c.SendQueue <= 0 {
		c.SendQueue = 256
	}
	if c.RecvQueue <= 0 {
		c.RecvQueue = 64
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = 10 * time.Second
	}
	if c.CloseTimeout <= 0 {
		c.CloseTimeout = 2 * time.Second
	}
	if c.LingerTimeout <= 0 {
		c.LingerTimeout = 250 * time.Millisecond
	}
	if c.BufferSize <= 0 {
		c.BufferSize = 64 << 10
	}
	return c
}

// TCPConn is a framed protocol connection over a net.Conn with a bounded
// outbound queue drained by a writer goroutine and a bounded inbound queue
// filled by a reader goroutine. It is safe for concurrent use.
type TCPConn struct {
	c        net.Conn
	cfg      TCPConfig
	sendq    chan []byte
	recvq    chan []byte
	closing  chan struct{}
	failed   chan struct{}
	readDone chan struct{}
	wrDone   chan struct{}
	wg       sync.WaitGroup

	closeOnce sync.Once
	failOnce  sync.Once
	mu        sync.Mutex
	readErr   error
	writeErr  error
}

// NewTCPConn wraps c and starts its reader and writer goroutines.
func NewTCPConn(c net.Conn, cfg TCPConfig) *TCPConn {
	cfg = cfg.normalize()
	t := &TCPConn{
		c:        c,
		cfg:      cfg,
		sendq:    make(chan []byte, cfg.SendQueue),
		recvq:    make(chan []byte, cfg.RecvQueue),
		closing:  make(chan struct{}),
		failed:   make(chan struct{}),
		readDone: make(chan struct{}),
		wrDone:   make(chan struct{}),
	}
	t.wg.Add(2)
	go t.readLoop()
	go t.writeLoop()
	return t
}

// fail records a write error and tears down the socket.
func (t *TCPConn) fail(err error) {
	t.failOnce.Do(func() {
		t.mu.Lock()
		t.writeErr = err
		t.mu.Unlock()
		close(t.failed)
		t.c.Close()
	})
}

// readLoop reads frames into the inbound queue until the stream ends.
func (t *TCPConn) readLoop() {
	defer t.wg.Done()
	defer close(t.readDone)
	defer close(t.recvq)
	fr := NewFrameReader(t.c, t.cfg.Limits, t.cfg.BufferSize)
	for {
		if t.cfg.ReadIdleTimeout > 0 {
			t.c.SetReadDeadline(time.Now().Add(t.cfg.ReadIdleTimeout))
		}
		frame, err := fr.ReadFrame()
		if err != nil {
			mapped := t.mapErr(err)
			t.mu.Lock()
			t.readErr = mapped
			t.mu.Unlock()
			if !errors.Is(err, io.EOF) {
				t.fail(err)
			}
			return
		}
		select {
		case t.recvq <- frame:
		case <-t.closing:
		case <-t.failed:
			return
		}
	}
}

// mapErr converts closed-socket errors into ErrClosed.
func (t *TCPConn) mapErr(err error) error {
	if errors.Is(err, net.ErrClosed) {
		select {
		case <-t.closing:
			return ErrClosed
		case <-t.failed:
			return t.err()
		default:
		}
	}
	return err
}

// writeLoop drains the outbound queue to the socket.
func (t *TCPConn) writeLoop() {
	defer t.wg.Done()
	defer close(t.wrDone)
	w := bufio.NewWriterSize(t.c, t.cfg.BufferSize)
	write := func(m []byte, deadline time.Time) bool {
		t.c.SetWriteDeadline(deadline)
		if _, err := w.Write(m); err != nil {
			t.fail(err)
			return false
		}
		return true
	}
	flush := func(deadline time.Time) bool {
		t.c.SetWriteDeadline(deadline)
		if err := w.Flush(); err != nil {
			t.fail(err)
			return false
		}
		return true
	}
	for {
		select {
		case m := <-t.sendq:
			if !write(m, time.Now().Add(t.cfg.WriteTimeout)) {
				return
			}
			for more := true; more; {
				select {
				case m := <-t.sendq:
					if !write(m, time.Now().Add(t.cfg.WriteTimeout)) {
						return
					}
				default:
					more = false
				}
			}
			if !flush(time.Now().Add(t.cfg.WriteTimeout)) {
				return
			}
		case <-t.closing:
			deadline := time.Now().Add(t.cfg.CloseTimeout)
			for more := true; more; {
				select {
				case m := <-t.sendq:
					if !write(m, deadline) {
						return
					}
				default:
					more = false
				}
			}
			if !flush(deadline) {
				return
			}
			t.shutdown(time.Now().Add(t.cfg.LingerTimeout))
			return
		case <-t.failed:
			return
		}
	}
}

// shutdown half-closes the socket, waits for the peer to finish until
// deadline so unread inbound data does not reset the connection, then closes it.
func (t *TCPConn) shutdown(deadline time.Time) {
	if cw, ok := t.c.(interface{ CloseWrite() error }); ok {
		if cw.CloseWrite() == nil {
			timer := time.NewTimer(time.Until(deadline))
			select {
			case <-t.readDone:
			case <-timer.C:
			case <-t.failed:
			}
			timer.Stop()
		}
	}
	t.fail(ErrClosed)
}

// Send queues one complete frame, blocking while the queue is full until ctx
// is done. It returns ErrInvalidFrame for malformed input, ErrClosed after
// Close and the write error after a failure.
func (t *TCPConn) Send(ctx context.Context, msg []byte) error {
	if err := checkFrame(msg, t.cfg.Limits, protocol.ChannelReliable); err != nil {
		return err
	}
	if err := t.state(); err != nil {
		return err
	}
	cp := append([]byte(nil), msg...)
	select {
	case t.sendq <- cp:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-t.closing:
		return ErrClosed
	case <-t.failed:
		return t.err()
	}
}

// TrySend queues one complete frame or returns ErrQueueFull without blocking.
func (t *TCPConn) TrySend(msg []byte) error {
	if err := checkFrame(msg, t.cfg.Limits, protocol.ChannelReliable); err != nil {
		return err
	}
	if err := t.state(); err != nil {
		return err
	}
	cp := append([]byte(nil), msg...)
	select {
	case t.sendq <- cp:
		return nil
	default:
		return ErrQueueFull
	}
}

// state returns ErrClosed or the failure error when the connection is unusable.
func (t *TCPConn) state() error {
	select {
	case <-t.closing:
		return ErrClosed
	case <-t.failed:
		return t.err()
	default:
		return nil
	}
}

// err returns the recorded write error or ErrClosed.
func (t *TCPConn) err() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.writeErr != nil && !errors.Is(t.writeErr, ErrClosed) {
		return t.writeErr
	}
	return ErrClosed
}

// Recv returns the next frame. After the stream ends it returns io.EOF for
// an orderly remote close, ErrClosed after a local Close, or the read error.
func (t *TCPConn) Recv(ctx context.Context) ([]byte, error) {
	select {
	case m, ok := <-t.recvq:
		if ok {
			return m, nil
		}
		t.mu.Lock()
		err := t.readErr
		t.mu.Unlock()
		if err == nil {
			err = ErrClosed
		}
		return nil, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Close drains queued frames within CloseTimeout, half-closes the socket,
// waits up to LingerTimeout for the peer, closes the socket and waits for
// the internal goroutines to exit. A writer still blocked when the timeouts
// elapse is aborted by closing the socket. It is idempotent.
func (t *TCPConn) Close() error {
	t.closeOnce.Do(func() { close(t.closing) })
	timer := time.NewTimer(t.cfg.CloseTimeout + t.cfg.LingerTimeout)
	select {
	case <-t.wrDone:
	case <-timer.C:
		t.fail(ErrClosed)
	}
	timer.Stop()
	t.wg.Wait()
	return nil
}

// LocalAddr returns the local address.
func (t *TCPConn) LocalAddr() net.Addr { return t.c.LocalAddr() }

// RemoteAddr returns the remote address.
func (t *TCPConn) RemoteAddr() net.Addr { return t.c.RemoteAddr() }

// TCPListener accepts TCP connections and wraps them as TCPConn.
type TCPListener struct {
	l       net.Listener
	cfg     TCPConfig
	conns   chan net.Conn
	done    chan struct{}
	stopped chan struct{}
	once    sync.Once
	mu      sync.Mutex
	err     error
}

// NewTCPListener wraps l and starts its accept goroutine.
func NewTCPListener(l net.Listener, cfg TCPConfig) *TCPListener {
	tl := &TCPListener{l: l, cfg: cfg.normalize(), conns: make(chan net.Conn, 16), done: make(chan struct{}), stopped: make(chan struct{})}
	go tl.acceptLoop()
	return tl
}

// acceptLoop accepts sockets into the pending queue until the listener closes.
func (tl *TCPListener) acceptLoop() {
	defer close(tl.stopped)
	for {
		c, err := tl.l.Accept()
		if err != nil {
			tl.mu.Lock()
			tl.err = err
			tl.mu.Unlock()
			return
		}
		select {
		case tl.conns <- c:
		case <-tl.done:
			c.Close()
			return
		}
	}
}

// Accept returns the next connection, blocking until one arrives, ctx is
// done or the listener closes.
func (tl *TCPListener) Accept(ctx context.Context) (Conn, error) {
	select {
	case c := <-tl.conns:
		return NewTCPConn(c, tl.cfg), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-tl.done:
		return nil, ErrClosed
	case <-tl.stopped:
		select {
		case c := <-tl.conns:
			return NewTCPConn(c, tl.cfg), nil
		default:
		}
		select {
		case <-tl.done:
			return nil, ErrClosed
		default:
		}
		tl.mu.Lock()
		defer tl.mu.Unlock()
		if tl.err != nil && !errors.Is(tl.err, net.ErrClosed) {
			return nil, tl.err
		}
		return nil, ErrClosed
	}
}

// Close stops the listener, closes connections not yet accepted and waits
// for the accept goroutine to exit.
func (tl *TCPListener) Close() error {
	var err error
	tl.once.Do(func() {
		close(tl.done)
		err = tl.l.Close()
		<-tl.stopped
		for {
			select {
			case c := <-tl.conns:
				c.Close()
				continue
			default:
			}
			break
		}
	})
	return err
}

// Addr returns the listening address.
func (tl *TCPListener) Addr() net.Addr { return tl.l.Addr() }
