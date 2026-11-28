// Command sandbox demonstrates mutable sandbox world synchronisation with
// sandbox-netcode: two players join a world streamed region by region, a
// server-driven NPC and a static sign are replicated as entities, one player
// mines blocks for inventory rewards (with a duplicate request that must not
// pay twice) and builds a wall in front of the other player, whose client
// predicted walking through the empty space and must reconcile against the
// changed collision geometry.
//
// It exits with status 1 if the final world or player state differs between
// the server and the clients.
package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"time"

	netcode "github.com/williamsebastianliman/sandbox-networking/netcode"
	"github.com/williamsebastianliman/sandbox-networking/netcode/examples/platformer"
	"github.com/williamsebastianliman/sandbox-networking/netcode/interaction"
	"github.com/williamsebastianliman/sandbox-networking/netcode/interest"
	"github.com/williamsebastianliman/sandbox-networking/netcode/nettest"
	"github.com/williamsebastianliman/sandbox-networking/netcode/prediction"
	"github.com/williamsebastianliman/sandbox-networking/netcode/replication"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/store"
	"github.com/williamsebastianliman/sandbox-networking/netcode/world"
	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
	"github.com/williamsebastianliman/sandbox-networking/protocol/netsim"
)

type (
	state = platformer.State
	input = platformer.Input
)

const (
	slimeType sim.EntityTypeID = 10
	signType  sim.EntityTypeID = 11
)

// main runs the scenario and exits with status 1 on failure.
func main() {
	if err := run(os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// encodeFloat encodes a slime position.
func encodeFloat(x float64) []byte { return binary.BigEndian.AppendUint64(nil, math.Float64bits(x)) }

// decodeFloat decodes a slime position.
func decodeFloat(b []byte) (any, error) {
	if len(b) != 8 {
		return nil, fmt.Errorf("bad slime state")
	}
	return math.Float64frombits(binary.BigEndian.Uint64(b)), nil
}

// lerpFloat interpolates slime positions.
func lerpFloat(a, b any, alpha float64) any {
	return a.(float64) + (b.(float64)-a.(float64))*alpha
}

// decodeSign decodes the sign text.
func decodeSign(b []byte) (any, error) { return string(b), nil }

// run executes the scenario and writes a narrated log to out.
func run(out io.Writer) error {
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	clk := clock.NewManual(time.Time{})
	st := store.NewMemory()

	var hill [][2]int64
	for x := int64(10); x <= 11; x++ {
		hill = append(hill, [2]int64{x, 0})
	}
	w, err := platformer.NewWorld(1, 8, 1, hill)
	if err != nil {
		return err
	}

	var (
		srv      *netcode.Server[state, input]
		slimeID  sim.EntityID
		slimeX   = 40.0
		slimeDir = 1.0
	)
	srv, err = netcode.NewServer(netcode.ServerConfig[state, input]{
		Simulation:     platformer.Sim{},
		StateCodec:     platformer.StateCodec{},
		InputCodec:     platformer.InputCodec{},
		NewPlayer:      func(p sim.PlayerID, _ sim.WorldID) state { return state{X: 8 - 6*float64(p-1)} },
		Position:       platformer.Point,
		Interest:       interest.Config{Mode: interest.ModeRegion, RegionRadius: 10, Hysteresis: 4},
		Store:          st,
		PersistRegions: true,
		Clock:          clk,
		Logger:         quiet,
		OnTick: func(tc *netcode.TickContext) {
			if slimeID == 0 {
				id, err := tc.SpawnEntity(slimeType, 1, 0, encodeFloat(slimeX))
				if err == nil {
					slimeID = id
				}
				_, _ = tc.SpawnEntity(signType, 1, 0, []byte("welcome to the sandbox"))
				return
			}
			slimeX += slimeDir * 2.0 / 60
			if slimeX > 60 || slimeX < 30 {
				slimeDir = -slimeDir
			}
			_ = tc.SetEntityState(slimeID, encodeFloat(slimeX), false)
		},
	})
	if err != nil {
		return err
	}
	if err := srv.RegisterWorld(w); err != nil {
		return err
	}
	slimePos := func(b []byte) world.Point {
		v, _ := decodeFloat(b)
		x, _ := v.(float64)
		return world.Point{X: x}
	}
	signPos := func([]byte) world.Point { return world.Point{X: 20} }
	if err := srv.RegisterEntityType(netcode.EntityType{Type: replication.Type{ID: slimeType, Name: "slime", Mode: replication.ModeInterpolated}, Position: slimePos}); err != nil {
		return err
	}
	if err := srv.RegisterEntityType(netcode.EntityType{Type: replication.Type{ID: signType, Name: "sign", Mode: replication.ModeOnChange}, Position: signPos}); err != nil {
		return err
	}
	if err := srv.RegisterInteraction("break", interaction.HandlerFunc(platformer.BreakHandler), nil); err != nil {
		return err
	}
	if err := srv.RegisterInteraction("place", interaction.HandlerFunc(platformer.PlaceHandler), nil); err != nil {
		return err
	}

	h := nettest.New(nettest.Config{Seed: 7}, clk, srv)
	var corrections []netcode.Correction
	newClient := func(onCorr func(netcode.Correction)) (*netcode.Client[state, input], error) {
		return netcode.NewClient(netcode.ClientConfig[state, input]{
			Simulation:    platformer.Sim{},
			StateCodec:    platformer.StateCodec{},
			InputCodec:    platformer.InputCodec{},
			StateOps:      sim.StateOps[state]{Error: platformer.Error},
			Tolerance:     1e-6,
			Position:      platformer.Position,
			Interpolate:   platformer.Interpolate,
			RegionFactory: platformer.DecodeTiles,
			Partition:     platformer.Grid,
			RemoteTypes: []netcode.RemoteType{
				{Type: replication.Type{ID: slimeType, Name: "slime", Mode: replication.ModeInterpolated}, Decode: decodeFloat, Interpolate: lerpFloat},
				{Type: replication.Type{ID: signType, Name: "sign", Mode: replication.ModeOnChange}, Decode: decodeSign},
			},
			Clock:        clk,
			Logger:       quiet,
			OnCorrection: onCorr,
		})
	}
	bea, err := newClient(nil)
	if err != nil {
		return err
	}
	dan, err := newClient(func(c netcode.Correction) { corrections = append(corrections, c) })
	if err != nil {
		return err
	}
	h.AddClient(1, bea, nettest.Symmetric(netsim.Conditions{Latency: 15 * time.Millisecond}))
	h.AddClient(2, dan, nettest.Symmetric(netsim.Conditions{Latency: 70 * time.Millisecond, Jitter: 10 * time.Millisecond}))
	for _, c := range []*netcode.Client[state, input]{bea, dan} {
		if err := c.JoinWorld(1); err != nil {
			return err
		}
	}
	if !h.RunUntil(5*time.Second, func() bool { return bea.Stats().PredictedTick > 0 && dan.Stats().PredictedTick > 0 }) {
		return fmt.Errorf("clients did not join")
	}
	h.Run(300 * time.Millisecond)
	fmt.Fprintf(out, "[%5v] bea and dan joined world 1; regions loaded: bea %v, dan %v\n", h.Elapsed().Round(time.Millisecond), regions(bea), regions(dan))
	describeEntities(out, h.Elapsed(), "bea", bea)

	results := map[uint64]netcode.Result{}
	collect := func() {
		for _, r := range bea.Results() {
			results[r.RequestID] = r
			detail := r.Reason
			if len(r.Data) == 8 {
				detail = fmt.Sprintf("inventory now %d block(s)", count(r.Data))
			}
			fmt.Fprintf(out, "[%5v] bea request #%d %s at tick %d: %s\n", h.Elapsed().Round(time.Millisecond), r.RequestID, status(r.Status), r.Tick, detail)
		}
	}
	first, err := bea.Interact("break", platformer.BreakRequest(10, 0))
	if err != nil {
		return err
	}
	h.Run(100 * time.Millisecond)
	if err := bea.Resend(first, "break", platformer.BreakRequest(10, 0)); err != nil {
		return err
	}
	if _, err := bea.Interact("break", platformer.BreakRequest(11, 0)); err != nil {
		return err
	}
	if _, err := bea.Interact("break", platformer.BreakRequest(10, 0)); err != nil {
		return err
	}
	h.Run(200 * time.Millisecond)
	collect()

	fmt.Fprintf(out, "[%5v] dan starts walking right\n", h.Elapsed().Round(time.Millisecond))
	built, sawSlime := false, false
	var stuckSince time.Duration
	start := h.Elapsed()
	for h.Elapsed()-start < 12*time.Second {
		t := h.Elapsed() - start
		dan.SubmitInput(input{Move: 1})
		local := dan.Presentation().Local
		if built && local != nil && local.State.X > 17 && local.State.X < 18 && local.State.OnGround {
			if stuckSince == 0 {
				stuckSince = t
			}
			if t-stuckSince > 300*time.Millisecond && t%(200*time.Millisecond) < 5*time.Millisecond {
				_, _ = dan.SubmitEvent(platformer.EventJump, nil)
			}
		}
		if !built && local != nil {
			for _, r := range bea.Presentation().Remote {
				if s, ok := netcode.RemoteState[state](r); ok && r.Owner == 2 && s.X >= 16.4 {
					fmt.Fprintf(out, "[%5v] bea sees dan at x=%.2f and builds a wall at x=18 (dan's own client already predicts x=%.2f)\n", h.Elapsed().Round(time.Millisecond), s.X, local.State.X)
					_, _ = bea.Interact("place", platformer.PlaceRequest(18, 0))
					_, _ = bea.Interact("place", platformer.PlaceRequest(18, 1))
					built = true
				}
			}
		}
		before := len(corrections)
		h.Run(5 * time.Millisecond)
		for _, c := range corrections[before:] {
			fmt.Fprintf(out, "[%5v] dan reconciled snapshot %d: %s, prediction error %.2f, replayed %d ticks, visual correction %.2f\n",
				h.Elapsed().Round(time.Millisecond), c.AuthTick, c.Outcome, c.Error, c.ReplayedTicks, c.Magnitude)
		}
		collect()
		if !sawSlime {
			for _, r := range dan.Presentation().Remote {
				if _, ok := r.Value.(float64); ok {
					sawSlime = true
					describeEntities(out, h.Elapsed(), "dan", dan)
				}
			}
		}
		if t%time.Second < 5*time.Millisecond {
			auth, _ := srv.PlayerState(2)
			fmt.Fprintf(out, "[%5v] dan authoritative x=%.2f y=%.2f; dan regions %v\n", h.Elapsed().Round(time.Millisecond), auth.X, auth.Y, regions(dan))
		}
		if auth, _ := srv.PlayerState(2); auth.X > 46 {
			break
		}
	}
	dan.SubmitInput(input{})
	h.Run(2 * time.Second)
	collect()
	describeEntities(out, h.Elapsed(), "dan", dan)
	return verify(out, srv, st, bea, dan, results, corrections)
}

// regions formats a client's loaded regions with their revisions.
func regions(c *netcode.Client[state, input]) string {
	rep := c.Replica()
	if rep == nil {
		return "-"
	}
	s := ""
	for _, id := range rep.Loaded() {
		cx, _, _ := interest.GridCell(id)
		rev, _ := rep.Revision(id)
		s += fmt.Sprintf("[%d..%d)@r%d ", cx*platformer.RegionSize, (cx+1)*platformer.RegionSize, rev)
	}
	return s
}

// describeEntities prints the non-player entities a client presents.
func describeEntities(out io.Writer, t time.Duration, who string, c *netcode.Client[state, input]) {
	for _, r := range c.Presentation().Remote {
		switch v := r.Value.(type) {
		case float64:
			fmt.Fprintf(out, "[%5v] %s sees slime %d at x=%.2f (interpolated=%v)\n", t.Round(time.Millisecond), who, r.ID, v, r.Interpolated)
		case string:
			fmt.Fprintf(out, "[%5v] %s sees sign %d: %q\n", t.Round(time.Millisecond), who, r.ID, v)
		}
	}
}

// status names an interaction result status.
func status(s protocol.ResultStatus) string {
	switch s {
	case protocol.ResultCommitted:
		return "committed"
	case protocol.ResultRejected:
		return "rejected"
	case protocol.ResultDuplicate:
		return "duplicate"
	}
	return "error"
}

// count decodes the inventory count returned by the handlers.
func count(b []byte) int64 {
	if len(b) != 8 {
		return -1
	}
	return int64(binary.BigEndian.Uint64(b))
}

// verify checks the final state of the scenario.
func verify(out io.Writer, srv *netcode.Server[state, input], st store.Store, bea, dan *netcode.Client[state, input], results map[uint64]netcode.Result, corrections []netcode.Correction) error {
	inv, err := store.Repository{Store: st}.LoadInventory(context.Background(), "1")
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "\nbea's persisted inventory: %d block(s)\n", inv.Count("block"))
	if inv.Count("block") != 0 {
		return fmt.Errorf("inventory should be 0 after mining 2 and placing 2, got %d", inv.Count("block"))
	}
	if results[1].Status != protocol.ResultDuplicate {
		return fmt.Errorf("the re-sent break request must be answered as a duplicate, got %+v", results[1])
	}
	w := srv.World(1)
	for _, c := range []struct {
		name string
		cl   *netcode.Client[state, input]
	}{{"bea", bea}, {"dan", dan}} {
		rep := c.cl.Replica()
		for _, id := range rep.Loaded() {
			rev, _ := rep.Revision(id)
			if rev != w.Revision(id) {
				return fmt.Errorf("%s region %d at revision %d, server %d", c.name, id, rev, w.Revision(id))
			}
			want, _, _ := w.Snapshot(id)
			got, _ := rep.LiveRegion(id).MarshalBinary()
			if string(want) != string(got) {
				return fmt.Errorf("%s region %d content differs from server", c.name, id)
			}
		}
		fmt.Fprintf(out, "%s's %d loaded regions match the server's revisions and content\n", c.name, len(rep.Loaded()))
	}
	auth, _ := srv.PlayerState(2)
	local := dan.Presentation().Local
	if local == nil || platformer.Error(local.State, auth) > 1e-6 {
		return fmt.Errorf("dan diverged: %+v vs %+v", local, auth)
	}
	replayed := 0
	for _, c := range corrections {
		if c.Outcome == prediction.Corrected {
			replayed += c.ReplayedTicks
		}
	}
	if replayed == 0 {
		return fmt.Errorf("dan never had to reconcile against the new wall")
	}
	ws := dan.Stats().World
	fmt.Fprintf(out, "dan converged at x=%.2f after %d corrections (%d replayed ticks, %d world-aware replays, %d deferrals)\n",
		auth.X, len(corrections), replayed, ws.ReplaysBegun, dan.Stats().Prediction.Deferrals)
	return nil
}
