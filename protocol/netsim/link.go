package netsim

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
	"github.com/williamsebastianliman/sandbox-networking/protocol/transport"
)

// errClosed is returned by blocking receives on a closed endpoint.
var errClosed = transport.ErrClosed

// Link is a one-direction simulated pipe of byte slices. Send applies the
// link conditions; Poll, TryRecv and Recv return packets whose delivery time
// has been reached, in delivery order. It is safe for concurrent use; for
// deterministic results drive it from one goroutine with a manual clock.
type Link struct {
	clk    clock.Clock
	mu     sync.Mutex
	sh     *shaper
	q      *queue[[]byte]
	closed chan struct{}
	once   sync.Once
}

// NewLink returns a lossy link with conditions c whose randomness is seeded
// by seed.
func NewLink(clk clock.Clock, seed uint64, c Conditions) *Link {
	return newLink(clk, seed, c, false)
}

// NewReliableLink returns an ordered, lossless link emulating a stream
// transport. Only Latency, Jitter, Bandwidth and DownWindows apply; packets
// sent inside a down window are held until it ends.
func NewReliableLink(clk clock.Clock, seed uint64, c Conditions) *Link {
	return newLink(clk, seed, c, true)
}

// newLink constructs a link in the given mode.
func newLink(clk clock.Clock, seed uint64, c Conditions, reliable bool) *Link {
	if clk == nil {
		clk = clock.Real()
	}
	return &Link{clk: clk, sh: newShaper(seed, c, reliable), q: newQueue[[]byte](clk), closed: make(chan struct{})}
}

// Send offers a copy of b to the link and reports whether at least one copy
// was scheduled for delivery. Sends after Close are dropped.
func (l *Link) Send(b []byte) bool {
	select {
	case <-l.closed:
		return false
	default:
	}
	cp := append([]byte(nil), b...)
	l.mu.Lock()
	times := l.sh.plan(l.clk.Now(), len(b))
	l.mu.Unlock()
	for i, at := range times {
		if i == 0 {
			l.q.push(at, cp)
		} else {
			l.q.push(at, append([]byte(nil), cp...))
		}
	}
	return len(times) > 0
}

// delivered accounts for packets handed to the receiver.
func (l *Link) delivered(ps ...[]byte) {
	l.mu.Lock()
	for _, p := range ps {
		l.sh.stats.Delivered++
		l.sh.stats.BytesDelivered += uint64(len(p))
	}
	l.mu.Unlock()
}

// Poll returns every packet due at the current clock time in delivery order.
func (l *Link) Poll() [][]byte {
	ps := l.q.popDue()
	l.delivered(ps...)
	return ps
}

// TryRecv returns the next due packet without blocking.
func (l *Link) TryRecv() ([]byte, bool) {
	p, ok := l.q.tryPop()
	if ok {
		l.delivered(p)
	}
	return p, ok
}

// Recv blocks until a packet is due, ctx is done or the link is closed.
func (l *Link) Recv(ctx context.Context) ([]byte, error) {
	p, err := l.q.wait(ctx, l.closed)
	if err != nil {
		if errors.Is(err, errClosed) {
			return nil, transport.ErrClosed
		}
		return nil, err
	}
	l.delivered(p)
	return p, nil
}

// NextDelivery returns the delivery time of the earliest queued packet.
func (l *Link) NextDelivery() (time.Time, bool) { return l.q.next() }

// Pending returns the number of packets in flight.
func (l *Link) Pending() int { return l.q.len() }

// SetConditions replaces the link conditions; packets already in flight keep
// their schedule.
func (l *Link) SetConditions(c Conditions) {
	l.mu.Lock()
	l.sh.cond = c
	l.mu.Unlock()
}

// Conditions returns the current conditions.
func (l *Link) Conditions() Conditions {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sh.cond
}

// Stats returns the link counters.
func (l *Link) Stats() LinkStats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sh.stats
}

// Close stops the link; blocked Recv calls return transport.ErrClosed.
func (l *Link) Close() {
	l.once.Do(func() { close(l.closed) })
}
