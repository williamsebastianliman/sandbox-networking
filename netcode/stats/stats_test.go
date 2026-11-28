package stats

import (
	"math"
	"testing"
)

// TestEWMA verifies initialization by the first sample and exponential weighting.
func TestEWMA(t *testing.T) {
	e := NewEWMA(0.25)
	if e.Add(8) != 8 || !e.Initialized() {
		t.Fatal("first sample")
	}
	if e.Add(0) != 6 {
		t.Fatalf("value %v", e.Value())
	}
	e.Reset()
	if e.Initialized() || e.Value() != 0 {
		t.Fatal("reset")
	}
}

// TestWindow verifies eviction and summary statistics.
func TestWindow(t *testing.T) {
	w := NewWindow(4)
	for _, x := range []float64{100, 1, 2, 3, 4} {
		w.Add(x)
	}
	if w.Len() != 4 || w.At(0) != 1 || w.Last() != 4 {
		t.Fatalf("len %d first %v last %v", w.Len(), w.At(0), w.Last())
	}
	if w.Min() != 1 || w.Max() != 4 || w.Mean() != 2.5 {
		t.Fatalf("min %v max %v mean %v", w.Min(), w.Max(), w.Mean())
	}
	if math.Abs(w.StdDev()-math.Sqrt(1.25)) > 1e-12 {
		t.Fatalf("stddev %v", w.StdDev())
	}
	if w.Percentile(0.5) != 2 || w.Percentile(1) != 4 || w.Percentile(0) != 1 {
		t.Fatalf("percentiles %v %v %v", w.Percentile(0.5), w.Percentile(1), w.Percentile(0))
	}
	w.Reset()
	if w.Len() != 0 || w.Min() != 0 || w.Mean() != 0 {
		t.Fatal("reset")
	}
}
