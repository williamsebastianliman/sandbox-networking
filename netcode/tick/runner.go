package tick

import (
	"context"
	"errors"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
)

// Runner drives a Scheduler in real time: it sleeps on a clock timer until
// the next step is due (no busy waiting) and calls Step for each due tick.
type Runner struct {
	// Clock is the time source; nil selects clock.Real().
	Clock clock.Clock
	// Scheduler produces the due steps; required.
	Scheduler *Scheduler
	// Step is called once per due tick in order; required.
	Step func(t sim.Tick)
	// Frame, when set, is called after each wake-up with the number of steps
	// executed and the render alpha.
	Frame func(steps int, alpha float64)
}

// ErrRunnerConfig reports a Runner without a Scheduler or Step callback.
var ErrRunnerConfig = errors.New("tick: runner requires Scheduler and Step")

// Run executes steps until ctx is done and returns ctx.Err(), or
// ErrRunnerConfig when the runner is incomplete. Steps run on the calling
// goroutine.
func (r *Runner) Run(ctx context.Context) error {
	if r.Scheduler == nil || r.Step == nil {
		return ErrRunnerConfig
	}
	clk := r.Clock
	if clk == nil {
		clk = clock.Real()
	}
	last := clk.Now()
	timer := clk.NewTimer(r.Scheduler.UntilNext())
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C():
		}
		now := clk.Now()
		n := r.Scheduler.Run(now.Sub(last), r.Step)
		last = now
		if r.Frame != nil {
			r.Frame(n, r.Scheduler.Alpha())
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		timer.Reset(r.Scheduler.UntilNext())
	}
}
