package clock

import (
	"testing"
	"time"
)

func TestManualTimerFiresInOrder(t *testing.T) {
	m := NewManual(time.Time{})
	start := m.Now()
	a := m.NewTimer(30 * time.Millisecond)
	b := m.NewTimer(10 * time.Millisecond)

	m.Advance(5 * time.Millisecond)
	select {
	case <-a.C():
		t.Fatal("a fired early")
	case <-b.C():
		t.Fatal("b fired early")
	default:
	}

	m.Advance(10 * time.Millisecond)
	select {
	case at := <-b.C():
		if got := at.Sub(start); got != 10*time.Millisecond {
			t.Fatalf("b fired at %v, want 10ms", got)
		}
	default:
		t.Fatal("b did not fire")
	}
	if !a.Stop() {
		t.Fatal("a should have been active")
	}
	m.Advance(time.Second)
	select {
	case <-a.C():
		t.Fatal("stopped timer fired")
	default:
	}
	if m.PendingTimers() != 0 {
		t.Fatalf("pending timers = %d", m.PendingTimers())
	}
}

func TestManualTickerDropsUnreadTicks(t *testing.T) {
	m := NewManual(time.Time{})
	tk := m.NewTicker(10 * time.Millisecond)
	defer tk.Stop()
	m.Advance(55 * time.Millisecond)
	n := 0
	for {
		select {
		case <-tk.C():
			n++
			continue
		default:
		}
		break
	}
	if n != 1 {
		t.Fatalf("got %d buffered ticks, want 1", n)
	}
	m.Advance(5 * time.Millisecond)
	select {
	case <-tk.C():
	default:
		t.Fatal("ticker stopped firing")
	}
}

func TestManualResetAndSince(t *testing.T) {
	m := NewManual(time.Time{})
	t0 := m.Now()
	tm := m.NewTimer(time.Hour)
	if !tm.Reset(time.Millisecond) {
		t.Fatal("Reset should report active timer")
	}
	m.Advance(time.Millisecond)
	select {
	case <-tm.C():
	default:
		t.Fatal("reset timer did not fire")
	}
	if Since(m, t0) != time.Millisecond {
		t.Fatalf("Since = %v", Since(m, t0))
	}
	m.Advance(-time.Second)
	if Since(m, t0) != time.Millisecond {
		t.Fatal("negative advance moved the clock")
	}
}

func TestRealClockMonotonic(t *testing.T) {
	c := Real()
	a := c.Now()
	b := c.Now()
	if b.Before(a) {
		t.Fatal("real clock went backwards")
	}
	tm := c.NewTimer(time.Millisecond)
	<-tm.C()
}
