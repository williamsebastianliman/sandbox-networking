package netcode_test

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	netcode "github.com/williamsebastianliman/sandbox-networking/netcode"
	"github.com/williamsebastianliman/sandbox-networking/netcode/examples/platformer"
	"github.com/williamsebastianliman/sandbox-networking/netcode/nettest"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/world"
	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
)

// TestRuntimeWorldRegistration enqueues registrations concurrently and verifies atomic duplicate rejection.
func TestRuntimeWorldRegistration(t *testing.T) {
	srv, err := netcode.NewServer(netcode.ServerConfig[state, inp]{
		Simulation: platformer.Sim{}, StateCodec: platformer.StateCodec{}, InputCodec: platformer.InputCodec{},
		Logger: quiet,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv.Step()
	const count = 8
	var wg sync.WaitGroup
	done := make(chan error, count)
	for id := 1; id <= count; id++ {
		w, err := world.New(world.Config{ID: sim.WorldID(id)})
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := srv.Do(func(ctx *netcode.TickContext) { done <- ctx.RegisterWorlds(w) }); err != nil {
				done <- err
			}
		}()
	}
	srv.Step()
	wg.Wait()
	srv.Step()
	for range count {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	extra, err := world.New(world.Config{ID: 9, Name: "extra"})
	if err != nil {
		t.Fatal(err)
	}
	duplicate, err := world.New(world.Config{ID: 10, Name: "extra"})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Do(func(ctx *netcode.TickContext) {
		if err := ctx.RegisterWorlds(extra, duplicate); err == nil || ctx.World(9) != nil || ctx.World(10) != nil {
			t.Error("rejected batch partly registered its worlds")
		}
		for id := 1; id <= count; id++ {
			if ctx.World(sim.WorldID(id)) == nil {
				t.Errorf("world %d missing after runtime registration", id)
			}
		}
	}); err != nil {
		t.Fatal(err)
	}
	srv.Step()
}

// TestNamedWorldResolution verifies runtime resolution, repeat visits and rejection delivery over the wire.
func TestNamedWorldResolution(t *testing.T) {
	clk := clock.NewManual(time.Unix(0, 0))
	var resolved []string
	srv, err := netcode.NewServer(netcode.ServerConfig[state, inp]{
		Simulation: platformer.Sim{}, StateCodec: platformer.StateCodec{}, InputCodec: platformer.InputCodec{},
		Clock: clk, Logger: quiet,
		ResolveWorld: func(ctx *netcode.TickContext, name string) (*world.World, error) {
			resolved = append(resolved, name)
			if name != "Farm" {
				return nil, errors.New("unknown test world")
			}
			house, err := world.New(world.Config{ID: 2, Name: "Farm/House"})
			if err != nil {
				return nil, err
			}
			if err := ctx.RegisterWorlds(house); err != nil {
				return nil, err
			}
			return world.New(world.Config{ID: 1, Name: name, Metadata: []byte("test metadata")})
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h := nettest.New(nettest.Config{}, clk, srv)
	var a, b protocol.WorldJoinAccept
	var rejected protocol.WorldJoinReject
	c1 := namedTestClient(t, clk, &a, &rejected)
	c2 := namedTestClient(t, clk, &b, nil)
	h.AddClient(1, c1, nettest.Path{})
	h.AddClient(2, c2, nettest.Path{})
	h.Run(60 * time.Millisecond)
	id, err := c1.JoinWorldName("Farm")
	if err != nil {
		t.Fatal(err)
	}
	if !h.RunUntil(time.Second, func() bool { return a.RequestID == id }) || a.WorldID != 1 || string(a.Metadata) != "test metadata" {
		t.Fatalf("first join = %+v", a)
	}
	id, err = c2.JoinWorldName("Farm")
	if err != nil {
		t.Fatal(err)
	}
	if !h.RunUntil(time.Second, func() bool { return b.RequestID == id }) || b.WorldID != a.WorldID {
		t.Fatalf("repeat join = %+v", b)
	}
	id, err = c2.JoinWorldName("Farm/House")
	if err != nil {
		t.Fatal(err)
	}
	if !h.RunUntil(time.Second, func() bool { return b.RequestID == id }) || b.WorldID != 2 {
		t.Fatalf("related world join = %+v", b)
	}
	id, err = c1.JoinWorldName("Missing")
	if err != nil {
		t.Fatal(err)
	}
	if !h.RunUntil(time.Second, func() bool { return rejected.RequestID == id }) || rejected.Message != "unknown test world" {
		t.Fatalf("rejection = %+v", rejected)
	}
	if id, _, joined := c1.Joined(); !joined || id != 1 {
		t.Fatalf("rejected join lost membership in world %d", id)
	}
	if !slices.Equal(resolved, []string{"Farm", "Missing"}) {
		t.Fatalf("resolution calls = %v", resolved)
	}
}

// namedTestClient creates a client that records named join replies in accept and reject.
func namedTestClient(t *testing.T, clk clock.Clock, accept *protocol.WorldJoinAccept, reject *protocol.WorldJoinReject) *netcode.Client[state, inp] {
	t.Helper()
	c, err := netcode.NewClient(netcode.ClientConfig[state, inp]{
		Simulation: platformer.Sim{}, StateCodec: platformer.StateCodec{}, InputCodec: platformer.InputCodec{},
		StateOps: sim.StateOps[state]{Error: platformer.Error},
		Clock:    clk, Logger: quiet,
		OnWorldJoinAccept: func(value protocol.WorldJoinAccept) { *accept = value },
		OnWorldJoinReject: func(value protocol.WorldJoinReject) {
			if reject != nil {
				*reject = value
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}
