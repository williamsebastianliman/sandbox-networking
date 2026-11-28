package netsim

import (
	"context"
	"sync"
	"time"

	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
)

type entry[T any] struct {
	at  time.Time
	seq uint64
	v   T
}

// queue is a delivery-time ordered queue whose entries become visible once
// the clock reaches their time. It is safe for concurrent use.
type queue[T any] struct {
	mu      sync.Mutex
	clk     clock.Clock
	h       []entry[T]
	seq     uint64
	changed chan struct{}
}

// newQueue returns an empty queue on clk.
func newQueue[T any](clk clock.Clock) *queue[T] {
	return &queue[T]{clk: clk, changed: make(chan struct{})}
}

// less orders entries by time, then insertion order.
func (q *queue[T]) less(i, j int) bool {
	if q.h[i].at.Equal(q.h[j].at) {
		return q.h[i].seq < q.h[j].seq
	}
	return q.h[i].at.Before(q.h[j].at)
}

// signalLocked wakes all waiters; the caller holds q.mu.
func (q *queue[T]) signalLocked() {
	close(q.changed)
	q.changed = make(chan struct{})
}

// push inserts v for delivery at time at.
func (q *queue[T]) push(at time.Time, v T) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.seq++
	q.h = append(q.h, entry[T]{at: at, seq: q.seq, v: v})
	for i := len(q.h) - 1; i > 0; {
		p := (i - 1) / 2
		if !q.less(i, p) {
			break
		}
		q.h[i], q.h[p] = q.h[p], q.h[i]
		i = p
	}
	q.signalLocked()
}

// popLocked removes the earliest entry; the caller holds q.mu and ensures it exists.
func (q *queue[T]) popLocked() T {
	v := q.h[0].v
	n := len(q.h) - 1
	q.h[0] = q.h[n]
	var zero entry[T]
	q.h[n] = zero
	q.h = q.h[:n]
	for i := 0; ; {
		l, r, m := 2*i+1, 2*i+2, i
		if l < n && q.less(l, m) {
			m = l
		}
		if r < n && q.less(r, m) {
			m = r
		}
		if m == i {
			break
		}
		q.h[i], q.h[m] = q.h[m], q.h[i]
		i = m
	}
	q.signalLocked()
	return v
}

// tryPop returns the earliest entry when it is due.
func (q *queue[T]) tryPop() (T, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.h) > 0 && !q.h[0].at.After(q.clk.Now()) {
		return q.popLocked(), true
	}
	var zero T
	return zero, false
}

// popDue removes and returns every due entry in delivery order.
func (q *queue[T]) popDue() []T {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.clk.Now()
	var out []T
	for len(q.h) > 0 && !q.h[0].at.After(now) {
		out = append(out, q.popLocked())
	}
	return out
}

// next returns the earliest delivery time.
func (q *queue[T]) next() (time.Time, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.h) == 0 {
		return time.Time{}, false
	}
	return q.h[0].at, true
}

// len returns the number of queued entries, due or not.
func (q *queue[T]) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.h)
}

// changes returns a channel closed at the next push or pop.
func (q *queue[T]) changes() <-chan struct{} {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.changed
}

// wait blocks until an entry is due, ctx is done or done is closed. It
// sleeps on clock timers, so with a manual clock it wakes when the clock is
// advanced past the earliest entry. It returns errClosed when done closes.
func (q *queue[T]) wait(ctx context.Context, done <-chan struct{}) (T, error) {
	var zero T
	for {
		q.mu.Lock()
		now := q.clk.Now()
		if len(q.h) > 0 && !q.h[0].at.After(now) {
			v := q.popLocked()
			q.mu.Unlock()
			return v, nil
		}
		has := len(q.h) > 0
		var nextAt time.Time
		if has {
			nextAt = q.h[0].at
		}
		ch := q.changed
		q.mu.Unlock()
		var timer clock.Timer
		var tc <-chan time.Time
		if has {
			timer = q.newTimerUntil(nextAt)
			tc = timer.C()
		}
		select {
		case <-ch:
		case <-tc:
		case <-ctx.Done():
			stopTimer(timer)
			return zero, ctx.Err()
		case <-done:
			stopTimer(timer)
			return zero, errClosed
		}
		stopTimer(timer)
	}
}

// newTimerUntil returns a timer firing when the clock reaches at, retrying
// when the clock moves while the timer is created so that a concurrently
// advanced manual clock cannot push the deadline past at.
func (q *queue[T]) newTimerUntil(at time.Time) clock.Timer {
	for attempt := 0; ; attempt++ {
		now := q.clk.Now()
		t := q.clk.NewTimer(at.Sub(now))
		if attempt >= 2 || !q.clk.Now().After(now) {
			return t
		}
		t.Stop()
	}
}

// stopTimer stops t when non-nil.
func stopTimer(t clock.Timer) {
	if t != nil {
		t.Stop()
	}
}
