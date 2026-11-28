package tick

import (
	"context"
	"errors"
	"math/rand"
	"testing"
	"time"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
)

// TestRateExact verifies exact rational conversions for integer and
// fractional frequencies.
func TestRateExact(t *testing.T) {
	r := NewRate(60)
	if r.Count(time.Second) != 60 {
		t.Fatalf("Count(1s) = %d, want 60", r.Count(time.Second))
	}
	if r.Count(time.Second-1) != 59 {
		t.Fatalf("Count(1s-1ns) = %d, want 59", r.Count(time.Second-1))
	}
	if got := r.At(1); got != 16666667 {
		t.Fatalf("At(1) = %d, want 16666667", got)
	}
	if got := r.At(60); got != time.Second {
		t.Fatalf("At(60) = %v, want 1s", got)
	}
	ntsc := NewRate(59.94)
	if got := ntsc.Count(100 * time.Second); got != 5994 {
		t.Fatalf("59.94Hz Count(100s) = %d, want 5994", got)
	}
	if !NewRate(0).IsZero() || !NewRate(-1).IsZero() {
		t.Fatal("non-positive rates must be zero")
	}
	n, d := NewRate(25).Divide(NewRate(60))
	if n != 5 || d != 12 {
		t.Fatalf("25/60 = %d/%d, want 5/12", n, d)
	}
}

// TestSchedulerDriftFree verifies that ten minutes of rounded 16.666667 ms
// frames produce exactly floor(total*60) steps.
func TestSchedulerDriftFree(t *testing.T) {
	s := New(Config{Rate: 60})
	frame := 16666667 * time.Nanosecond
	steps := 0
	total := time.Duration(0)
	for i := 0; i < 36000; i++ {
		steps += s.Advance(frame)
		total += frame
	}
	want := int(NewRate(60).Count(total))
	if steps != want || steps != 36000 {
		t.Fatalf("steps = %d, want %d (36000)", steps, want)
	}
	if s.Tick() != 36000 {
		t.Fatalf("Tick = %d, want 36000", s.Tick())
	}
	s2 := New(Config{Rate: 60})
	frame2 := 16 * time.Millisecond
	steps2 := 0
	for i := 0; i < 37500; i++ {
		steps2 += s2.Advance(frame2)
	}
	if steps2 != 36000 {
		t.Fatalf("16ms frames for 600s produced %d steps, want 36000", steps2)
	}
	if s2.Stats().Overruns != 0 {
		t.Fatalf("unexpected overruns: %d", s2.Stats().Overruns)
	}
}

// TestSchedulerRandomFrames verifies exact step totals under jittery frame times.
func TestSchedulerRandomFrames(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	s := New(Config{Rate: 60, MaxStepsPerUpdate: 1000})
	total := time.Duration(0)
	steps := 0
	for total < 30*time.Second {
		d := time.Duration(rng.Int63n(int64(40 * time.Millisecond)))
		total += d
		steps += s.Advance(d)
	}
	if want := int(NewRate(60).Count(total)); steps != want {
		t.Fatalf("steps = %d, want %d", steps, want)
	}
}

// TestSchedulerBoundedCatchUp verifies that a long stall is truncated to the
// step bound, the excess is counted as overrun and the fraction is kept.
func TestSchedulerBoundedCatchUp(t *testing.T) {
	s := New(Config{Rate: 60, MaxStepsPerUpdate: 5, StartTick: 100})
	dt := s.DT()
	n := s.Advance(time.Second + dt/2)
	if n != 5 {
		t.Fatalf("steps = %d, want 5", n)
	}
	st := s.Stats()
	if st.Overruns != 1 || st.DroppedTicks != 55 {
		t.Fatalf("overruns=%d dropped=%d, want 1 and 55", st.Overruns, st.DroppedTicks)
	}
	if st.SlowFrames != 1 {
		t.Fatalf("slow frames = %d, want 1", st.SlowFrames)
	}
	if a := s.Alpha(); a < 0.49 || a > 0.51 {
		t.Fatalf("alpha = %v, want about 0.5", a)
	}
	if s.Tick() != 105 {
		t.Fatalf("tick = %d, want 105", s.Tick())
	}
	if n := s.Advance(0); n != 0 {
		t.Fatalf("Advance(0) = %d, want 0", n)
	}
	if n := s.Advance(dt / 2); n != 1 {
		t.Fatalf("Advance(dt/2) after half step = %d, want 1", n)
	}
	if d := st.DroppedTime; d < 55*dt-time.Microsecond || d > 55*dt+time.Microsecond {
		t.Fatalf("dropped time = %v, want about %v", d, 55*dt)
	}
}

// TestSchedulerAlphaAndManual verifies render alpha and manual stepping.
func TestSchedulerAlphaAndManual(t *testing.T) {
	s := New(Config{Rate: 50})
	if n := s.Advance(5 * time.Millisecond); n != 0 {
		t.Fatalf("steps = %d, want 0", n)
	}
	if a := s.Alpha(); a < 0.2499 || a > 0.2501 {
		t.Fatalf("alpha = %v, want 0.25", a)
	}
	if tk := s.Step(); tk != 1 {
		t.Fatalf("manual tick = %d, want 1", tk)
	}
	if n := s.Advance(10 * time.Millisecond); n != 0 {
		t.Fatalf("Advance after manual step = %d, want 0", n)
	}
	if n := s.Advance(10 * time.Millisecond); n != 1 {
		t.Fatalf("Advance = %d, want 1", n)
	}
	if s.Tick() != 2 || s.Stats().ManualSteps != 1 {
		t.Fatalf("tick=%d manual=%d", s.Tick(), s.Stats().ManualSteps)
	}
	var ticks []sim.Tick
	s.Run(40*time.Millisecond, func(tk sim.Tick) { ticks = append(ticks, tk) })
	if len(ticks) != 2 || ticks[0] != 3 || ticks[1] != 4 {
		t.Fatalf("Run ticks = %v, want [3 4]", ticks)
	}
}

// TestIndependentSchedules verifies exact 30 Hz input and 20 Hz snapshot
// counts derived from a 60 Hz simulation, plus a non-integer 25 Hz ratio.
func TestIndependentSchedules(t *testing.T) {
	sched := New(Config{Rate: 60})
	input := NewDivider(60, 30)
	snap := NewDivider(60, 20)
	odd := NewDivider(60, 25)
	inputs, snaps, odds := 0, 0, 0
	var oddTicks []sim.Tick
	rng := rand.New(rand.NewSource(3))
	for sched.Tick() < 600 {
		d := time.Duration(1 + rng.Int63n(int64(30*time.Millisecond)))
		sched.Run(d, func(tk sim.Tick) {
			if tk > 600 {
				return
			}
			inputs += input.Count(tk)
			snaps += snap.Count(tk)
			odds += odd.Count(tk)
			if odd.Due(tk) && tk <= 12 {
				oddTicks = append(oddTicks, tk)
			}
		})
	}
	if inputs != 300 || snaps != 200 || odds != 250 {
		t.Fatalf("10s counts input=%d snap=%d odd=%d, want 300 200 250", inputs, snaps, odds)
	}
	want := []sim.Tick{3, 5, 8, 10, 12}
	if len(oddTicks) != len(want) {
		t.Fatalf("25Hz ticks = %v, want %v", oddTicks, want)
	}
	for i := range want {
		if oddTicks[i] != want[i] {
			t.Fatalf("25Hz ticks = %v, want %v", oddTicks, want)
		}
	}
	for tk := sim.Tick(1); tk <= 6; tk++ {
		if input.Due(tk) != (tk%2 == 0) || snap.Due(tk) != (tk%3 == 0) {
			t.Fatalf("divider phase wrong at tick %d", tk)
		}
	}
	fast := NewDivider(20, 60)
	if fast.Count(1) != 3 || fast.Total(10) != 30 {
		t.Fatalf("upsampling divider wrong: %d %d", fast.Count(1), fast.Total(10))
	}
}

// TestEveryTimeBased verifies a time-based 20 Hz schedule fires exactly 200
// times in 10 s of jittery frames and coalesces bursts.
func TestEveryTimeBased(t *testing.T) {
	e := NewEvery(20, 100)
	rng := rand.New(rand.NewSource(11))
	total := time.Duration(0)
	for total < 10*time.Second {
		d := time.Duration(rng.Int63n(int64(25 * time.Millisecond)))
		if total+d > 10*time.Second {
			d = 10*time.Second - total
		}
		total += d
		e.Advance(d)
	}
	if e.Fired() != 200 {
		t.Fatalf("fired = %d, want 200", e.Fired())
	}
	c := NewEvery(30, 1)
	if n := c.Advance(time.Second); n != 1 || c.Coalesced() != 29 {
		t.Fatalf("burst = %d coalesced = %d, want 1 and 29", n, c.Coalesced())
	}
}

// waitFor polls cond until it holds or the test deadline of two seconds passes.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(50 * time.Microsecond)
	}
}

// TestRunnerManualClock verifies the real-time runner with a manual clock
// executes one step per elapsed period and stops on cancellation.
func TestRunnerManualClock(t *testing.T) {
	clk := clock.NewManual(time.Time{})
	s := New(Config{Rate: 60})
	frames := make(chan int, 256)
	var ticks []sim.Tick
	r := &Runner{
		Clock:     clk,
		Scheduler: s,
		Step:      func(tk sim.Tick) { ticks = append(ticks, tk) },
		Frame:     func(n int, alpha float64) { frames <- n },
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	rate := NewRate(60)
	waitFor(t, func() bool { return clk.PendingTimers() == 1 })
	for i := uint64(0); i < 60; i++ {
		clk.Advance(rate.At(i+1) - rate.At(i))
		if n := <-frames; n != 1 {
			t.Fatalf("frame %d ran %d steps, want 1", i, n)
		}
		waitFor(t, func() bool { return clk.PendingTimers() == 1 })
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v", err)
	}
	if len(ticks) != 60 || ticks[0] != 1 || ticks[59] != 60 {
		t.Fatalf("ticks len=%d", len(ticks))
	}
	if err := (&Runner{}).Run(context.Background()); !errors.Is(err, ErrRunnerConfig) {
		t.Fatalf("incomplete runner returned %v", err)
	}
}

// BenchmarkSchedulerAdvance measures the cost of one Advance call.
func BenchmarkSchedulerAdvance(b *testing.B) {
	s := New(Config{Rate: 60})
	for i := 0; i < b.N; i++ {
		s.Advance(16 * time.Millisecond)
	}
}
