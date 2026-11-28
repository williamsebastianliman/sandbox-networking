// Command movement is a headless multiplayer movement demo built on
// sandbox-netcode. Three players with different simulated network paths
// walk, change direction, jump and collide with a wall and a platform while
// the framework predicts, reconciles, interpolates and smooths automatically.
//
// It prints the authoritative, predicted and presented positions together
// with networking statistics, and exits with status 1 if any client fails to
// converge on the authoritative state.
package main

import (
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"time"

	netcode "github.com/williamsebastianliman/sandbox-networking/netcode"
	"github.com/williamsebastianliman/sandbox-networking/netcode/examples/platformer"
	"github.com/williamsebastianliman/sandbox-networking/netcode/interest"
	"github.com/williamsebastianliman/sandbox-networking/netcode/interp"
	"github.com/williamsebastianliman/sandbox-networking/netcode/nettest"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/smoothing"
	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
	"github.com/williamsebastianliman/sandbox-networking/protocol/netsim"
)

type (
	state = platformer.State
	input = platformer.Input
)

var blockedByWall state

type player struct {
	id     sim.PlayerID
	name   string
	path   nettest.Path
	client *netcode.Client[state, input]
	jumps  int
}

// main parses flags, runs the demo and exits with status 1 on failure.
func main() {
	duration := flag.Duration("duration", 8*time.Second, "simulated duration")
	seed := flag.Uint64("seed", 42, "network impairment seed")
	flag.Parse()
	if err := run(*duration, *seed, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// run executes the demo for the simulated duration d with impairment seed
// and writes the report to out. It returns an error if a client diverges.
func run(d time.Duration, seed uint64, out io.Writer) error {
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	clk := clock.NewManual(time.Time{})

	var solid [][2]int64
	for y := int64(0); y < 3; y++ {
		solid = append(solid, [2]int64{30, y})
	}
	for x := int64(14); x <= 18; x++ {
		solid = append(solid, [2]int64{x, 1})
	}
	w, err := platformer.NewWorld(1, 4, 2, solid)
	if err != nil {
		return err
	}
	srv, err := netcode.NewServer(netcode.ServerConfig[state, input]{
		Simulation: platformer.Sim{},
		StateCodec: platformer.StateCodec{},
		InputCodec: platformer.InputCodec{},
		NewPlayer:  func(p sim.PlayerID, _ sim.WorldID) state { return state{X: float64(4 * p)} },
		Position:   platformer.Point,
		Interest:   interest.Config{Mode: interest.ModeRadius, Radius: 64, RegionRadius: 24},
		Input:      netcode.InputPolicy[input]{Missing: sim.MissingRepeatLast, MissingTimeout: 8},
		Clock:      clk,
		Logger:     quiet,
	})
	if err != nil {
		return err
	}
	if err := srv.RegisterWorld(w); err != nil {
		return err
	}
	h := nettest.New(nettest.Config{Seed: seed}, clk, srv)

	players := []*player{
		{id: 1, name: "ana", path: nettest.Symmetric(netsim.Conditions{Latency: 30 * time.Millisecond, Loss: 0.10})},
		{id: 2, name: "ben", path: nettest.Symmetric(netsim.Conditions{Latency: 50 * time.Millisecond, Jitter: 30 * time.Millisecond, Duplicate: 0.05})},
		{id: 3, name: "cy", path: nettest.Symmetric(netsim.Conditions{Latency: 10 * time.Millisecond})},
	}
	for _, p := range players {
		c, err := netcode.NewClient(netcode.ClientConfig[state, input]{
			Simulation:       platformer.Sim{},
			StateCodec:       platformer.StateCodec{},
			InputCodec:       platformer.InputCodec{},
			StateOps:         sim.StateOps[state]{Error: platformer.Error},
			Tolerance:        1e-6,
			Position:         platformer.Position,
			Interpolate:      platformer.Interpolate,
			Underrun:         interp.Extrapolate,
			Extrapolate:      extrapolate,
			MaxExtrapolation: 150 * time.Millisecond,
			Smoothing:        smoothing.Config{Mode: smoothing.Exponential, HalfLife: 60 * time.Millisecond, Tolerance: 0.01, SnapThreshold: 4},
			RegionFactory:    platformer.DecodeTiles,
			Partition:        platformer.Grid,
			Clock:            clk,
			Logger:           quiet,
		})
		if err != nil {
			return err
		}
		p.client = c
		h.AddClient(p.id, c, p.path)
		if err := c.JoinWorld(1); err != nil {
			return err
		}
	}
	if !h.RunUntil(5*time.Second, func() bool {
		for _, p := range players {
			if p.client.Stats().PredictedTick == 0 {
				return false
			}
		}
		return true
	}) {
		return fmt.Errorf("clients did not start predicting")
	}
	fmt.Fprintf(out, "all clients synchronised after %v of simulated time\n\n", h.Elapsed().Round(time.Millisecond))

	start := h.Elapsed()
	nextReport := time.Duration(0)
	jitterRaised := false
	for h.Elapsed()-start < d {
		t := h.Elapsed() - start
		for i, p := range players {
			p.client.SubmitInput(script(i, t))
			if t%(1100*time.Millisecond) < 5*time.Millisecond && t > 0 {
				if _, err := p.client.SubmitEvent(platformer.EventJump, nil); err == nil {
					p.jumps++
				}
			}
		}
		if !jitterRaised && t >= d/2 {
			jitterRaised = true
			worse := nettest.Symmetric(netsim.Conditions{Latency: 50 * time.Millisecond, Jitter: 90 * time.Millisecond, Loss: 0.05})
			h.SetPath(1, worse)
			fmt.Fprintf(out, ">>> t=%v: ben's network degrades to 50 ms + 90 ms jitter + 5%% loss\n\n", t.Round(time.Millisecond))
		}
		if t >= nextReport {
			report(out, t, srv, players)
			nextReport += time.Second
		}
		h.Run(5 * time.Millisecond)
	}
	for _, p := range players {
		p.client.SubmitInput(input{})
	}
	h.Run(3 * time.Second)
	fmt.Fprintln(out, "after stopping input and letting the network settle:")
	report(out, h.Elapsed()-start, srv, players)
	return verify(out, srv, players)
}

// script returns the input of player i at time t. Player 2 first walks
// into the wall at x = 30 before zigzagging.
func script(i int, t time.Duration) input {
	if i == 2 && t < 4*time.Second {
		return input{Move: 1}
	}
	period := []time.Duration{900 * time.Millisecond, 1300 * time.Millisecond, 700 * time.Millisecond}[i]
	if (t/period)%2 == 0 {
		return input{Move: 1}
	}
	return input{Move: -1}
}

// extrapolate is the velocity extrapolator for remote players.
func extrapolate(h []interp.Snapshot[state], ahead, dt float64) state {
	return platformer.Extrapolate(h[len(h)-1].Value, ahead*dt)
}

// report prints one status table.
func report(out io.Writer, t time.Duration, srv *netcode.Server[state, input], players []*player) {
	fmt.Fprintf(out, "t=%-6v server tick %d\n", t.Round(time.Millisecond), srv.Tick())
	fmt.Fprintf(out, "  %-4s %16s %16s %16s %9s %6s %6s %6s %8s %8s\n", "who", "authoritative", "predicted", "presented", "rtt", "lead", "delay", "loss", "correct", "replayed")
	for _, p := range players {
		auth, _ := srv.PlayerState(p.id)
		pr := p.client.Presentation()
		st := p.client.Stats()
		var pred, pres string
		if pr.Local != nil {
			pred = fmt.Sprintf("(%6.2f,%5.2f)", pr.Local.State.X, pr.Local.State.Y)
			pres = fmt.Sprintf("(%6.2f,%5.2f)", pr.Local.Position.X, pr.Local.Position.Y)
		}
		fmt.Fprintf(out, "  %-4s %16s %16s %16s %9v %6.1f %6.1f %5.1f%% %8d %8d\n", p.name,
			fmt.Sprintf("(%6.2f,%5.2f)", auth.X, auth.Y), pred, pres, st.RTT.Round(time.Millisecond),
			st.PredictionLead, st.InterpolationDelay, 100*st.Link.Loss, st.Prediction.Corrections, st.Prediction.ReplayedTicks)
	}
	view := players[2].client.Presentation()
	for _, r := range view.Remote {
		if s, ok := netcode.RemoteState[state](r); ok {
			mode := "interp"
			if r.Info.Extrapolated {
				mode = "extrap"
			}
			fmt.Fprintf(out, "  cy sees entity %d at (%6.2f,%5.2f) [%s alpha=%.2f render tick %.2f]\n", r.ID, s.X, s.Y, mode, r.Info.Alpha, view.InterpolationTick)
		}
	}
	if cy, ok := srv.PlayerState(3); ok && cy.X > blockedByWall.X {
		blockedByWall = cy
	}
	ss := srv.Stats()
	fmt.Fprintf(out, "  server: inputs=%d redundant=%d late=%d missing=%d snapshots=%d delta=%d full=%d\n\n",
		ss.InputsReceived, ss.DuplicateInputs, ss.LateInputs, ss.MissingInputs, ss.SnapshotsSent, ss.DeltaEntries, ss.FullEntries)
}

// verify checks that every client predicts exactly the authoritative state
// and that every submitted jump executed exactly once.
func verify(out io.Writer, srv *netcode.Server[state, input], players []*player) error {
	for _, p := range players {
		auth, _ := srv.PlayerState(p.id)
		local := p.client.Presentation().Local
		if local == nil {
			return fmt.Errorf("%s has no local player", p.name)
		}
		if d := platformer.Error(local.State, auth); d > 1e-6 {
			return fmt.Errorf("%s diverged: predicted %+v, authoritative %+v", p.name, local.State, auth)
		}
		if int(auth.Jumps) != p.jumps {
			return fmt.Errorf("%s: %d jumps submitted, %d executed", p.name, p.jumps, auth.Jumps)
		}
		if math.Abs(local.Offset.Length()) > 1e-3 {
			return fmt.Errorf("%s: visual correction offset %v did not decay", p.name, local.Offset)
		}
		st := p.client.Stats()
		if p.id == 3 && blockedByWall.X < 29 {
			return fmt.Errorf("cy never reached the wall")
		}
		fmt.Fprintf(out, "%s converged: x=%.3f jumps=%d (exactly once), %d reconciliations, %d corrections, %d replayed ticks, %d underruns\n",
			p.name, auth.X, auth.Jumps, st.Prediction.Reconciliations, st.Prediction.Corrections, st.Prediction.ReplayedTicks, st.Interpolation.Underruns)
	}
	fmt.Fprintf(out, "wall collision: cy's furthest authoritative x was %.2f (wall face at %.2f)\n", blockedByWall.X, 30-platformer.HalfWidth)
	return nil
}
