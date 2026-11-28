// Package stats provides small bounded-memory statistical helpers used by the
// netcode algorithm packages: an exponentially weighted moving average and a
// fixed-capacity sliding window of samples.
package stats

import (
	"math"
	"sort"
)

// EWMA is an exponentially weighted moving average. The zero value with a
// positive Alpha is ready to use; the first sample initializes the average.
type EWMA struct {
	// Alpha is the weight of each new sample in (0, 1].
	Alpha float64
	value float64
	init  bool
}

// NewEWMA returns an EWMA with sample weight alpha.
func NewEWMA(alpha float64) EWMA { return EWMA{Alpha: alpha} }

// Add folds sample x into the average and returns the new average.
func (e *EWMA) Add(x float64) float64 {
	if !e.init {
		e.value = x
		e.init = true
		return x
	}
	e.value += e.Alpha * (x - e.value)
	return e.value
}

// Value returns the current average, or 0 before the first sample.
func (e *EWMA) Value() float64 { return e.value }

// Initialized reports whether at least one sample has been added.
func (e *EWMA) Initialized() bool { return e.init }

// Reset discards all samples.
func (e *EWMA) Reset() { e.value, e.init = 0, false }

// Window is a fixed-capacity sliding window of float64 samples; adding to a
// full window evicts the oldest sample.
type Window struct {
	buf   []float64
	next  int
	count int
}

// NewWindow returns a window that retains at most capacity samples; a
// non-positive capacity selects 1.
func NewWindow(capacity int) *Window {
	if capacity < 1 {
		capacity = 1
	}
	return &Window{buf: make([]float64, capacity)}
}

// Add appends sample x, evicting the oldest sample when full.
func (w *Window) Add(x float64) {
	w.buf[w.next] = x
	w.next = (w.next + 1) % len(w.buf)
	if w.count < len(w.buf) {
		w.count++
	}
}

// Len returns the number of retained samples.
func (w *Window) Len() int { return w.count }

// Cap returns the window capacity.
func (w *Window) Cap() int { return len(w.buf) }

// Reset discards all samples.
func (w *Window) Reset() { w.next, w.count = 0, 0 }

// At returns the i-th retained sample, oldest first; i must be in [0, Len()).
func (w *Window) At(i int) float64 {
	start := (w.next - w.count + len(w.buf)) % len(w.buf)
	return w.buf[(start+i)%len(w.buf)]
}

// Last returns the newest sample, or 0 when empty.
func (w *Window) Last() float64 {
	if w.count == 0 {
		return 0
	}
	return w.buf[(w.next-1+len(w.buf))%len(w.buf)]
}

// Min returns the smallest retained sample, or 0 when empty.
func (w *Window) Min() float64 {
	if w.count == 0 {
		return 0
	}
	m := math.Inf(1)
	for i := 0; i < w.count; i++ {
		m = math.Min(m, w.At(i))
	}
	return m
}

// Max returns the largest retained sample, or 0 when empty.
func (w *Window) Max() float64 {
	if w.count == 0 {
		return 0
	}
	m := math.Inf(-1)
	for i := 0; i < w.count; i++ {
		m = math.Max(m, w.At(i))
	}
	return m
}

// Mean returns the arithmetic mean of the retained samples, or 0 when empty.
func (w *Window) Mean() float64 {
	if w.count == 0 {
		return 0
	}
	s := 0.0
	for i := 0; i < w.count; i++ {
		s += w.At(i)
	}
	return s / float64(w.count)
}

// StdDev returns the population standard deviation of the retained samples,
// or 0 with fewer than two samples.
func (w *Window) StdDev() float64 {
	if w.count < 2 {
		return 0
	}
	m := w.Mean()
	s := 0.0
	for i := 0; i < w.count; i++ {
		d := w.At(i) - m
		s += d * d
	}
	return math.Sqrt(s / float64(w.count))
}

// Percentile returns the p-th percentile (p in [0, 1]) of the retained
// samples using nearest-rank selection, or 0 when empty.
func (w *Window) Percentile(p float64) float64 {
	if w.count == 0 {
		return 0
	}
	s := make([]float64, w.count)
	for i := range s {
		s[i] = w.At(i)
	}
	sort.Float64s(s)
	idx := int(math.Ceil(p*float64(len(s)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(s) {
		idx = len(s) - 1
	}
	return s[idx]
}
