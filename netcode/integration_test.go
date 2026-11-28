package netcode_test

import (
	"fmt"
	"io"
	"log/slog"
	"math"
	"testing"
	"time"

	netcode "github.com/williamsebastianliman/sandbox-networking/netcode"
	"github.com/williamsebastianliman/sandbox-networking/netcode/examples/platformer"
	"github.com/williamsebastianliman/sandbox-networking/netcode/interaction"
	"github.com/williamsebastianliman/sandbox-networking/netcode/interest"
	"github.com/williamsebastianliman/sandbox-networking/netcode/nettest"
	"github.com/williamsebastianliman/sandbox-networking/netcode/prediction"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
	"github.com/williamsebastianliman/sandbox-networking/protocol/netsim"
)

type (
	state = platformer.State
	inp   = platformer.Input
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// fixture is a server and clients connected through a simulated network.
type fixture struct {
	t       *testing.T
	clk     *clock.Manual
	h       *nettest.Harness[state, inp]
	srv     *netcode.Server[state, inp]
	clients []*netcode.Client[state, inp]
	fx      [][]sim.Effect
	corr    [][]netcode.Correction
}

// newFixture creates a server with one 4x2-region world and the given
// solid tiles.
func newFixture(t *testing.T, seed uint64, solid [][2]int64, configure func(*netcode.ServerConfig[state, inp])) *fixture {
	t.Helper()
	clk := clock.NewManual(time.Time{})
	w, err := platformer.NewWorld(1, 4, 2, solid)
	if err != nil {
		t.Fatal(err)
	}
	cfg := netcode.ServerConfig[state, inp]{
		Simulation: platformer.Sim{},
		StateCodec: platformer.StateCodec{},
		InputCodec: platformer.InputCodec{},
		NewPlayer:  func(p sim.PlayerID, _ sim.WorldID) state { return state{X: 2 + float64(p)} },
		Position:   platformer.Point,
		Interest:   interest.Config{Mode: interest.ModeRadius, Radius: 40, RegionRadius: 20},
		Input:      netcode.InputPolicy[inp]{Missing: sim.MissingRepeatLast, MissingTimeout: 10, DisconnectTimeout: 30},
		Clock:      clk,
		Logger:     quiet,
	}
	if configure != nil {
		configure(&cfg)
	}
	srv, err := netcode.NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.RegisterWorld(w); err != nil {
		t.Fatal(err)
	}
	if err := srv.RegisterInteraction("break", interaction.HandlerFunc(platformer.BreakHandler), nil); err != nil {
		t.Fatal(err)
	}
	if err := srv.RegisterInteraction("place", interaction.HandlerFunc(platformer.PlaceHandler), nil); err != nil {
		t.Fatal(err)
	}
	return &fixture{t: t, clk: clk, srv: srv, h: nettest.New(nettest.Config{Seed: seed}, clk, srv)}
}

// addClient connects a new client over path and joins world 1.
func (f *fixture) addClient(id sim.PlayerID, path nettest.Path) *netcode.Client[state, inp] {
	f.t.Helper()
	idx := len(f.clients)
	f.fx = append(f.fx, nil)
	f.corr = append(f.corr, nil)
	c, err := netcode.NewClient(netcode.ClientConfig[state, inp]{
		Simulation:    platformer.Sim{},
		StateCodec:    platformer.StateCodec{},
		InputCodec:    platformer.InputCodec{},
		StateOps:      sim.StateOps[state]{Error: platformer.Error},
		Tolerance:     1e-6,
		Position:      platformer.Position,
		Interpolate:   platformer.Interpolate,
		RegionFactory: platformer.DecodeTiles,
		Partition:     platformer.Grid,
		Clock:         f.clk,
		Logger:        quiet,
		OnEffect:      func(e sim.Effect) { f.fx[idx] = append(f.fx[idx], e) },
		OnCorrection:  func(c netcode.Correction) { f.corr[idx] = append(f.corr[idx], c) },
	})
	if err != nil {
		f.t.Fatal(err)
	}
	f.h.AddClient(id, c, path)
	f.clients = append(f.clients, c)
	if err := c.JoinWorld(1); err != nil {
		f.t.Fatal(err)
	}
	return c
}

// waitReady runs until every client predicts its own player.
func (f *fixture) waitReady() {
	f.t.Helper()
	ok := f.h.RunUntil(5*time.Second, func() bool {
		for _, c := range f.clients {
			if c.Stats().PredictedTick == 0 {
				return false
			}
		}
		return true
	})
	if !ok {
		f.t.Fatalf("clients not ready: %+v", f.clients[0].Stats())
	}
}

// serverState returns the authoritative state of player id.
func (f *fixture) serverState(id sim.PlayerID) state {
	st, ok := f.srv.PlayerState(id)
	if !ok {
		f.t.Fatalf("player %d not in world", id)
	}
	return st
}

// settle stops all input and runs until every client's prediction has been
// confirmed by the server, then returns.
func (f *fixture) settle() {
	for _, c := range f.clients {
		c.SubmitInput(inp{})
	}
	f.h.Run(3 * time.Second)
}

// assertConverged checks that client idx predicts exactly the authoritative
// state of player id once input stopped.
func (f *fixture) assertConverged(idx int, id sim.PlayerID) {
	f.t.Helper()
	srv := f.serverState(id)
	p := f.clients[idx].Presentation()
	if p.Local == nil {
		f.t.Fatalf("client %d has no local player", idx)
	}
	if d := platformer.Error(p.Local.State, srv); d > 1e-6 {
		f.t.Fatalf("client %d diverged: predicted %+v server %+v (err %g)", idx, p.Local.State, srv, d)
	}
}

// drive applies a scripted input sequence over d.
func (f *fixture) drive(c *netcode.Client[state, inp], d time.Duration, script func(elapsed time.Duration) inp) {
	start := f.h.Elapsed()
	for f.h.Elapsed()-start < d {
		c.SubmitInput(script(f.h.Elapsed() - start))
		f.h.Run(5 * time.Millisecond)
	}
}

// zigzag walks right, then left, alternating every 400 ms.
func zigzag(e time.Duration) inp {
	if (e/(400*time.Millisecond))%2 == 0 {
		return inp{Move: 1}
	}
	return inp{Move: -1}
}

func TestPredictionWithoutCorrectionAtZeroLatency(t *testing.T) {
	f := newFixture(t, 1, nil, nil)
	c := f.addClient(1, nettest.Path{})
	f.waitReady()
	f.h.Run(500 * time.Millisecond)
	missingBefore := f.srv.Stats().MissingInputs
	f.drive(c, 2*time.Second, zigzag)
	missingDuring := f.srv.Stats().MissingInputs - missingBefore
	f.settle()
	f.assertConverged(0, 1)
	st := c.Stats()
	if st.Prediction.Corrections != 0 || st.Prediction.HardResyncs != 0 {
		t.Fatalf("perfect network should need no corrections: %+v", st.Prediction)
	}
	if st.Prediction.Matches == 0 {
		t.Fatalf("no successful reconciliations: %+v", st.Prediction)
	}
	if missingDuring != 0 {
		t.Fatalf("server simulated %d ticks without input", missingDuring)
	}
}

func TestNetworkConditionsConverge(t *testing.T) {
	cases := []struct {
		name     string
		path     netsim.Conditions
		lossless bool
	}{
		{"zero", netsim.Conditions{}, true},
		{"rtt100", netsim.Conditions{Latency: 50 * time.Millisecond}, true},
		{"rtt200", netsim.Conditions{Latency: 100 * time.Millisecond}, true},
		{"loss10", netsim.Conditions{Latency: 50 * time.Millisecond, Loss: 0.10}, false},
		{"burst", netsim.Conditions{Latency: 50 * time.Millisecond, Burst: netsim.GilbertElliott{PGoodToBad: 0.05, PBadToGood: 0.3, BadLoss: 0.9}}, false},
		{"jitter", netsim.Conditions{Latency: 40 * time.Millisecond, Jitter: 60 * time.Millisecond}, false},
		{"duplicate", netsim.Conditions{Latency: 50 * time.Millisecond, Duplicate: 0.3}, true},
		{"reorder", netsim.Conditions{Latency: 50 * time.Millisecond, Reorder: 0.2, ReorderDelay: 30 * time.Millisecond}, false},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, uint64(10+i), nil, nil)
			a := f.addClient(1, nettest.Symmetric(tc.path))
			f.addClient(2, nettest.Symmetric(tc.path))
			f.waitReady()
			f.h.Run(time.Second)
			missing0 := f.srv.Stats().MissingInputs
			corr0 := a.Stats().Prediction.Corrections
			jumps := 0
			start := f.h.Elapsed()
			for f.h.Elapsed()-start < 3*time.Second {
				a.SubmitInput(zigzag(f.h.Elapsed() - start))
				if (f.h.Elapsed()-start)%(700*time.Millisecond) < 5*time.Millisecond {
					if _, err := a.SubmitEvent(platformer.EventJump, nil); err == nil {
						jumps++
					}
				}
				f.h.Run(5 * time.Millisecond)
			}
			missing := f.srv.Stats().MissingInputs - missing0
			corrections := a.Stats().Prediction.Corrections - corr0
			f.settle()
			f.assertConverged(0, 1)
			f.assertConverged(1, 2)
			if tc.lossless && (missing != 0 || corrections != 0) {
				t.Fatalf("lossless path after warm-up: %d missing inputs, %d corrections", missing, corrections)
			}
			if got := f.serverState(1).Jumps; got != uint32(jumps) {
				t.Fatalf("server executed %d jumps, client submitted %d", got, jumps)
			}
			if n := len(f.fx[0]); n > jumps {
				t.Fatalf("jump effects emitted %d times for %d jumps (replay must not re-emit)", n, jumps)
			}
			ss := f.srv.Stats()
			st := a.Stats()
			t.Logf("rtt=%v lead=%.1f delay=%.1f missingAfterWarmup=%d late=%d dupInputs=%d correctionsAfterWarmup=%d underruns=%d extrapolation=%v",
				st.RTT, st.PredictionLead, st.InterpolationDelay, missing, ss.LateInputs, ss.DuplicateInputs,
				corrections, st.Interpolation.Underruns, st.Interpolation.ExtrapolationTime)
			if tc.name == "rtt200" && (st.RTT < 180*time.Millisecond || st.RTT > 230*time.Millisecond) {
				t.Fatalf("RTT estimate %v for 200 ms path", st.RTT)
			}
		})
	}
}

func TestInputRedundancyRecoversLoss(t *testing.T) {
	f := newFixture(t, 3, nil, nil)
	c := f.addClient(1, nettest.Path{Up: netsim.Conditions{Latency: 30 * time.Millisecond, Loss: 0.25}, Down: netsim.Conditions{Latency: 30 * time.Millisecond}})
	f.waitReady()
	f.h.Run(500 * time.Millisecond)
	missingBefore := f.srv.Stats().MissingInputs
	f.drive(c, 3*time.Second, func(time.Duration) inp { return inp{Move: 1} })
	ss := f.srv.Stats()
	ss.MissingInputs -= missingBefore
	up, _ := f.h.LinkStats(0)
	if up.DroppedLoss == 0 {
		t.Fatal("network dropped nothing")
	}
	if ss.DuplicateInputs == 0 {
		t.Fatal("redundant input copies were not sent")
	}
	if ss.MissingInputs > 3 {
		t.Fatalf("redundancy should recover 25%% loss: %d missing ticks, %d datagrams lost", ss.MissingInputs, up.DroppedLoss)
	}
	f.settle()
	f.assertConverged(0, 1)
}

func TestRemoteInterpolationTracksAuthority(t *testing.T) {
	f := newFixture(t, 4, nil, nil)
	cond := netsim.Conditions{Latency: 40 * time.Millisecond, Jitter: 10 * time.Millisecond}
	a := f.addClient(1, nettest.Symmetric(cond))
	b := f.addClient(2, nettest.Symmetric(cond))
	f.waitReady()
	lastX, samples, interpolatedSamples := -1.0, 0, 0
	start := f.h.Elapsed()
	for f.h.Elapsed()-start < 2*time.Second {
		a.SubmitInput(inp{Move: 1})
		f.h.Run(5 * time.Millisecond)
		for _, r := range b.Presentation().Remote {
			st, ok := netcode.RemoteState[state](r)
			if !ok || r.ID == 0 {
				continue
			}
			samples++
			if st.X < lastX-1e-9 {
				t.Fatalf("remote presentation moved backwards: %v -> %v", lastX, st.X)
			}
			lastX = st.X
			if r.Info.Interpolated && r.Info.Alpha > 0 && r.Info.Alpha < 1 {
				interpolatedSamples++
			}
		}
	}
	if samples == 0 || interpolatedSamples == 0 {
		t.Fatalf("remote player presented %d times, %d interpolated", samples, interpolatedSamples)
	}
	st := b.Stats()
	if lag := st.EstimatedServerTick - st.InterpolationTick; lag < 2 || lag > 20 {
		t.Fatalf("interpolation lag %.1f ticks outside expected range", lag)
	}
	f.settle()
	for _, r := range b.Presentation().Remote {
		if st, ok := netcode.RemoteState[state](r); ok {
			if math.Abs(st.X-f.serverState(1).X) > 1e-6 {
				t.Fatalf("settled remote x=%v server x=%v", st.X, f.serverState(1).X)
			}
			return
		}
	}
	t.Fatal("remote player not presented after settling")
}

func TestDuplicateJumpEventsExecuteOnce(t *testing.T) {
	f := newFixture(t, 5, nil, nil)
	c := f.addClient(1, nettest.Symmetric(netsim.Conditions{Latency: 30 * time.Millisecond, Duplicate: 0.9, Loss: 0.1}))
	f.waitReady()
	for i := 0; i < 5; i++ {
		if _, err := c.SubmitEvent(platformer.EventJump, nil); err != nil {
			t.Fatal(err)
		}
		f.h.Run(900 * time.Millisecond)
	}
	f.settle()
	if got := f.serverState(1).Jumps; got != 5 {
		t.Fatalf("server executed %d jumps, want 5", got)
	}
	if ss := f.srv.Stats(); ss.EventDuplicates == 0 {
		t.Fatal("no duplicate event copies observed; test is not exercising deduplication")
	}
	if len(f.fx[0]) != 5 {
		t.Fatalf("client emitted %d jump effects, want 5", len(f.fx[0]))
	}
	f.assertConverged(0, 1)
}

func TestMissingInputFallbackAndTimeouts(t *testing.T) {
	f := newFixture(t, 6, nil, nil)
	c := f.addClient(1, nettest.Path{})
	f.waitReady()
	f.drive(c, 500*time.Millisecond, func(time.Duration) inp { return inp{Move: 1} })
	f.h.SetPath(0, nettest.Path{Up: netsim.Conditions{Down: true}})
	x0 := f.serverState(1).X
	missing0 := f.srv.Stats().MissingInputs
	f.h.Run(time.Second)
	x1 := f.serverState(1).X
	f.h.Run(time.Second)
	if x2 := f.serverState(1).X; x2 != x1 {
		t.Fatalf("silent player kept moving after the missing-input timeout: %v -> %v", x1, x2)
	}
	moved := x1 - x0
	minMove := platformer.Speed * 10.0 / 60
	maxMove := platformer.Speed * (10.0 + 32 + 1) / 60
	if moved < minMove-1e-9 || moved > maxMove+1e-9 {
		t.Fatalf("repeat-last moved %v, want between %v and %v", moved, minMove, maxMove)
	}
	if f.srv.Stats().MissingInputs-missing0 < 60 {
		t.Fatalf("missing inputs not counted: %d", f.srv.Stats().MissingInputs-missing0)
	}

	f.h.SetPath(0, nettest.Path{})
	f.drive(c, 500*time.Millisecond, func(time.Duration) inp { return inp{Move: -1} })
	f.h.Disconnect(0)
	f.h.Run(50 * time.Millisecond)
	x3 := f.serverState(1).X
	f.h.Run(time.Second)
	if x4 := f.serverState(1).X; x4 != x3 {
		t.Fatalf("detached player kept moving: %v -> %v", x3, x4)
	}
	f.h.Reconnect(0)
	f.h.Run(500 * time.Millisecond)
	f.drive(c, 500*time.Millisecond, func(time.Duration) inp { return inp{Move: 1} })
	f.settle()
	f.assertConverged(0, 1)
}

func TestWorldAwareReconciliation(t *testing.T) {
	for _, tc := range []struct {
		name string
		cond netsim.Conditions
	}{
		{"steady", netsim.Conditions{Latency: 60 * time.Millisecond}},
		{"jitter", netsim.Conditions{Latency: 50 * time.Millisecond, Jitter: 40 * time.Millisecond}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var srv *netcode.Server[state, inp]
			placed := sim.Tick(0)
			f := newFixture(t, 7, nil, func(cfg *netcode.ServerConfig[state, inp]) {
				cfg.OnTick = func(tc *netcode.TickContext) {
					st, ok := srv.PlayerState(1)
					if placed != 0 || !ok || st.X < 6.6 {
						return
					}
					for _, ty := range []int64{0, 1} {
						rid, idx := platformer.TileAddress(8, ty)
						if _, err := tc.ApplyPatch(1, rid, platformer.SetPatch(idx, 1)); err != nil {
							t.Errorf("patch: %v", err)
						}
					}
					placed = tc.Tick()
				}
			})
			srv = f.srv
			walker := f.addClient(1, nettest.Symmetric(tc.cond))
			f.waitReady()
			f.drive(walker, 2*time.Second, func(time.Duration) inp { return inp{Move: 1} })
			f.settle()
			if placed == 0 {
				t.Fatal("wall was never placed")
			}
			if x := f.serverState(1).X; math.Abs(x-(8-platformer.HalfWidth)) > 0.2 {
				t.Fatalf("server walker should stop at the wall, x=%v", x)
			}
			f.assertConverged(0, 1)
			var replayed int
			for _, c := range f.corr[0] {
				if c.Outcome == prediction.Corrected {
					replayed += c.ReplayedTicks
				}
			}
			st := walker.Stats()
			t.Logf("placed at tick %d, corrections %+v, world %+v", placed, st.Prediction, st.World)
			if replayed == 0 {
				t.Fatalf("walker predicted through the wall without a replayed correction: %+v", f.corr[0])
			}
			if st.World.Applied < 2 || st.World.ReplaysBegun == 0 {
				t.Fatalf("world-aware replay did not run: %+v", st.World)
			}
		})
	}
}

func TestInteractionsAreAtomicAndIdempotent(t *testing.T) {
	f := newFixture(t, 8, [][2]int64{{20, 0}, {21, 0}}, nil)
	c := f.addClient(1, nettest.Symmetric(netsim.Conditions{Latency: 20 * time.Millisecond}))
	f.waitReady()
	id, err := c.Interact("break", platformer.BreakRequest(20, 0))
	if err != nil {
		t.Fatal(err)
	}
	f.h.Run(200 * time.Millisecond)
	if err := c.Resend(id, "break", platformer.BreakRequest(20, 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Interact("break", platformer.BreakRequest(20, 0)); err != nil {
		t.Fatal(err)
	}
	f.h.Run(300 * time.Millisecond)
	res := c.Results()
	if len(res) != 3 {
		t.Fatalf("results = %+v", res)
	}
	if res[0].Status != protocol.ResultCommitted || res[1].Status != protocol.ResultDuplicate || res[1].Tick != res[0].Tick || res[2].Status != protocol.ResultRejected {
		t.Fatalf("unexpected statuses: %+v", res)
	}
	if fmt.Sprint(res[0].Data) != fmt.Sprint(res[1].Data) {
		t.Fatal("duplicate must return the original result payload")
	}
	rep := c.Replica()
	rid, idx := platformer.TileAddress(20, 0)
	if tiles, _ := rep.LiveRegion(rid).(*platformer.Tiles); tiles == nil || tiles.Cells[idx] != 0 {
		t.Fatal("client replica still shows the broken tile")
	}
	if r, _, _ := f.srv.World(1).Region(rid); r.(*platformer.Tiles).Cells[idx] != 0 {
		t.Fatal("server world still has the tile")
	}
}
