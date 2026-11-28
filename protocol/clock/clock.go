// Package clock provides an injectable monotonic clock abstraction with a
// real implementation and a manually advanced implementation for tests.
package clock

import (
	"container/heap"
	"sync"
	"time"
)

// Clock is a source of monotonic time and timers.
type Clock interface {
	// Now returns the current time. Only differences between values returned
	// by the same Clock are meaningful.
	Now() time.Time
	// NewTimer returns a one-shot timer that fires after duration d.
	NewTimer(d time.Duration) Timer
	// NewTicker returns a ticker that fires every interval d; d must be positive.
	NewTicker(d time.Duration) Ticker
}

// Timer is a one-shot timer with the semantics of *time.Timer.
type Timer interface {
	// C returns the channel on which the expiry time is delivered.
	C() <-chan time.Time
	// Stop prevents the timer from firing and reports whether it was active.
	Stop() bool
	// Reset reschedules the timer to fire after d and reports whether it was active.
	Reset(d time.Duration) bool
}

// Ticker is a periodic timer with the semantics of *time.Ticker; ticks that
// are not received in time are dropped.
type Ticker interface {
	// C returns the channel on which ticks are delivered.
	C() <-chan time.Time
	// Stop turns the ticker off.
	Stop()
	// Reset changes the tick interval to d; d must be positive.
	Reset(d time.Duration)
}

// Since returns the duration elapsed on clock c since time t.
func Since(c Clock, t time.Time) time.Duration { return c.Now().Sub(t) }

type realClock struct{}

// Real returns a Clock backed by the standard time package.
func Real() Clock { return realClock{} }

// Now returns the current monotonic-carrying time.
func (realClock) Now() time.Time { return time.Now() }

// NewTimer returns a real timer that fires after d.
func (realClock) NewTimer(d time.Duration) Timer { return &realTimer{t: time.NewTimer(d)} }

// NewTicker returns a real ticker with interval d.
func (realClock) NewTicker(d time.Duration) Ticker { return &realTicker{t: time.NewTicker(d)} }

type realTimer struct{ t *time.Timer }

// C returns the timer channel.
func (r *realTimer) C() <-chan time.Time { return r.t.C }

// Stop stops the timer and reports whether it was active.
func (r *realTimer) Stop() bool { return r.t.Stop() }

// Reset reschedules the timer after d and reports whether it was active.
func (r *realTimer) Reset(d time.Duration) bool { return r.t.Reset(d) }

type realTicker struct{ t *time.Ticker }

// C returns the ticker channel.
func (r *realTicker) C() <-chan time.Time { return r.t.C }

// Stop turns the ticker off.
func (r *realTicker) Stop() { r.t.Stop() }

// Reset changes the tick interval to d.
func (r *realTicker) Reset(d time.Duration) { r.t.Reset(d) }

// Manual is a virtual Clock that only advances when Advance or Set is called.
// Timers fire synchronously inside Advance in deadline order using
// non-blocking sends on single-buffered channels. It is safe for concurrent use.
type Manual struct {
	mu     sync.Mutex
	now    time.Time
	seq    uint64
	timers manualHeap
}

// NewManual returns a Manual clock starting at start; a zero start selects a
// fixed reproducible epoch.
func NewManual(start time.Time) *Manual {
	if start.IsZero() {
		start = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	return &Manual{now: start}
}

// Now returns the current virtual time.
func (m *Manual) Now() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.now
}

// Advance moves virtual time forward by d, firing every due timer in deadline
// order. Negative durations are ignored.
func (m *Manual) Advance(d time.Duration) {
	if d < 0 {
		d = 0
	}
	m.mu.Lock()
	target := m.now.Add(d)
	m.mu.Unlock()
	m.advanceTo(target)
}

// Set moves virtual time to t when t is after the current time, firing due timers.
func (m *Manual) Set(t time.Time) { m.advanceTo(t) }

// advanceTo fires due timers up to target and leaves the clock at target.
func (m *Manual) advanceTo(target time.Time) {
	for {
		m.mu.Lock()
		if len(m.timers) == 0 || m.timers[0].deadline.After(target) {
			if target.After(m.now) {
				m.now = target
			}
			m.mu.Unlock()
			return
		}
		t := heap.Pop(&m.timers).(*manualTimer)
		t.index = -1
		if t.deadline.After(m.now) {
			m.now = t.deadline
		}
		now := m.now
		if t.period > 0 {
			t.deadline = t.deadline.Add(t.period)
			m.push(t)
		} else {
			t.active = false
		}
		m.mu.Unlock()
		select {
		case t.ch <- now:
		default:
		}
	}
}

// PendingTimers returns the number of active timers and tickers.
func (m *Manual) PendingTimers() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.timers)
}

// push schedules timer t; the caller must hold m.mu.
func (m *Manual) push(t *manualTimer) {
	m.seq++
	t.seq = m.seq
	heap.Push(&m.timers, t)
}

// NewTimer returns a virtual timer that fires after d.
func (m *Manual) NewTimer(d time.Duration) Timer {
	t := &manualTimer{m: m, ch: make(chan time.Time, 1), index: -1}
	t.Reset(d)
	return t
}

// NewTicker returns a virtual ticker with interval d. It panics if d is not positive.
func (m *Manual) NewTicker(d time.Duration) Ticker {
	if d <= 0 {
		panic("clock: non-positive interval for NewTicker")
	}
	t := &manualTimer{m: m, ch: make(chan time.Time, 1), index: -1}
	t.resetPeriodic(d)
	return &manualTicker{t: t}
}

type manualTimer struct {
	m        *Manual
	ch       chan time.Time
	deadline time.Time
	period   time.Duration
	active   bool
	index    int
	seq      uint64
}

// C returns the timer channel.
func (t *manualTimer) C() <-chan time.Time { return t.ch }

// Stop stops the timer and reports whether it was active.
func (t *manualTimer) Stop() bool {
	t.m.mu.Lock()
	defer t.m.mu.Unlock()
	return t.stopLocked()
}

// stopLocked removes the timer from the schedule and reports whether it was
// active; the caller must hold the clock mutex.
func (t *manualTimer) stopLocked() bool {
	was := t.active
	if t.index >= 0 {
		heap.Remove(&t.m.timers, t.index)
		t.index = -1
	}
	t.active = false
	return was
}

// Reset reschedules the timer to fire after d and reports whether it was active.
func (t *manualTimer) Reset(d time.Duration) bool {
	t.m.mu.Lock()
	was := t.stopLocked()
	if d < 0 {
		d = 0
	}
	t.period = 0
	t.deadline = t.m.now.Add(d)
	t.active = true
	t.m.push(t)
	t.m.mu.Unlock()
	if d == 0 {
		t.m.advanceTo(t.m.Now())
	}
	return was
}

// resetPeriodic schedules the timer to fire every d.
func (t *manualTimer) resetPeriodic(d time.Duration) {
	t.m.mu.Lock()
	t.stopLocked()
	t.period = d
	t.deadline = t.m.now.Add(d)
	t.active = true
	t.m.push(t)
	t.m.mu.Unlock()
}

type manualTicker struct{ t *manualTimer }

// C returns the ticker channel.
func (k *manualTicker) C() <-chan time.Time { return k.t.ch }

// Stop turns the ticker off.
func (k *manualTicker) Stop() { k.t.Stop() }

// Reset changes the tick interval to d. It panics if d is not positive.
func (k *manualTicker) Reset(d time.Duration) {
	if d <= 0 {
		panic("clock: non-positive interval for Ticker.Reset")
	}
	k.t.resetPeriodic(d)
}

type manualHeap []*manualTimer

// Len returns the number of scheduled timers.
func (h manualHeap) Len() int { return len(h) }

// Less orders timers by deadline, then by scheduling order.
func (h manualHeap) Less(i, j int) bool {
	if h[i].deadline.Equal(h[j].deadline) {
		return h[i].seq < h[j].seq
	}
	return h[i].deadline.Before(h[j].deadline)
}

// Swap exchanges the timers at i and j.
func (h manualHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

// Push appends timer x to the heap.
func (h *manualHeap) Push(x any) {
	t := x.(*manualTimer)
	t.index = len(*h)
	*h = append(*h, t)
}

// Pop removes and returns the last timer of the heap.
func (h *manualHeap) Pop() any {
	old := *h
	n := len(old)
	t := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	t.index = -1
	return t
}
