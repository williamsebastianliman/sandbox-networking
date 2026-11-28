package netcode_test

import (
	"bytes"
	"testing"
	"time"

	netcode "github.com/williamsebastianliman/sandbox-networking/netcode"
	"github.com/williamsebastianliman/sandbox-networking/netcode/examples/platformer"
	"github.com/williamsebastianliman/sandbox-networking/netcode/nettest"
	"github.com/williamsebastianliman/sandbox-networking/netcode/replication"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/world"
	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/netsim"
)

func TestInteractionRequiresMembershipOfThatWorld(t *testing.T) {
	f := newFixture(t, 21, [][2]int64{{20, 0}}, nil)
	w2, err := platformer.NewWorld(2, 2, 1, [][2]int64{{3, 0}})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.srv.RegisterWorld(w2); err != nil {
		t.Fatal(err)
	}
	c := f.addClient(1, nettest.Path{})
	f.waitReady()
	rid, idx := platformer.TileAddress(3, 0)
	_ = f.srv.Deliver(1, &protocol.InteractionRequest{RequestID: 50, WorldID: 2, Kind: "break", Data: platformer.BreakRequest(3, 0)}, protocol.ChannelReliable)
	f.h.Run(100 * time.Millisecond)
	res := c.Results()
	if len(res) != 1 || res[0].Status != protocol.ResultRejected {
		t.Fatalf("cross-world interaction result = %+v", res)
	}
	if r, _, _ := w2.Region(rid); r.(*platformer.Tiles).Cells[idx] == 0 {
		t.Fatal("cross-world interaction modified world 2")
	}
	if err := f.srv.Attach(9, discardLink{}); err != nil {
		t.Fatal(err)
	}
	_ = f.srv.Deliver(9, &protocol.InteractionRequest{RequestID: 1, WorldID: 2, Kind: "break", Data: platformer.BreakRequest(3, 0)}, protocol.ChannelReliable)
	f.h.Run(100 * time.Millisecond)
	if r, _, _ := w2.Region(rid); r.(*platformer.Tiles).Cells[idx] == 0 {
		t.Fatal("player outside any world modified world 2")
	}
}

type discardLink struct{}

// Send discards m.
func (discardLink) Send(protocol.Message, protocol.Channel) error { return nil }

func TestExplicitRegionSubscriptionDeniedByDefault(t *testing.T) {
	f := newFixture(t, 22, nil, nil)
	c := f.addClient(1, nettest.Path{})
	f.waitReady()
	far := world.RegionRevision{Region: 3}
	_ = f.srv.Deliver(1, &protocol.RegionSubscribe{WorldID: 1, Regions: []protocol.RegionRevision{{Region: uint64(far.Region)}}}, protocol.ChannelReliable)
	f.h.Run(300 * time.Millisecond)
	for _, id := range c.Replica().Loaded() {
		if id == far.Region {
			t.Fatal("explicit subscription granted without AllowRegionSubscribe")
		}
	}
}

func TestOversizedEntityReplicatesWithoutBaselineCorruption(t *testing.T) {
	const bigType sim.EntityTypeID = 20
	var big sim.EntityID
	size := 100
	f := newFixture(t, 23, nil, func(cfg *netcode.ServerConfig[state, inp]) {
		cfg.OnTick = func(tc *netcode.TickContext) {
			if big == 0 {
				big, _ = tc.SpawnEntity(bigType, 1, 0, bytes.Repeat([]byte{1}, size))
				return
			}
			if tc.Tick()%20 == 0 && size < 2400 {
				size += 300
			}
			st := bytes.Repeat([]byte{byte(tc.Tick())}, size)
			_ = tc.SetEntityState(big, st, false)
		}
	})
	if err := f.srv.RegisterEntityType(netcode.EntityType{Type: replication.Type{ID: bigType, Name: "big", Mode: replication.ModeLatestOnly, Delta: replication.ByteDelta{}}}); err != nil {
		t.Fatal(err)
	}
	c, err := netcode.NewClient(netcode.ClientConfig[state, inp]{
		Simulation: platformer.Sim{}, StateCodec: platformer.StateCodec{}, InputCodec: platformer.InputCodec{},
		StateOps:      sim.ComparableOps[state](),
		RegionFactory: platformer.DecodeTiles, Partition: platformer.Grid, Clock: f.clk, Logger: quiet,
		RemoteTypes: []netcode.RemoteType{{Type: replication.Type{ID: bigType, Name: "big", Mode: replication.ModeLatestOnly, Delta: replication.ByteDelta{}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	f.h.AddClient(1, c, nettest.Symmetric(netsim.Conditions{Latency: 20 * time.Millisecond}))
	_ = c.JoinWorld(1)
	bad := 0
	for i := 0; i < 400; i++ {
		f.h.Run(10 * time.Millisecond)
		for _, r := range c.Presentation().Remote {
			if r.Type != bigType {
				continue
			}
			b := r.Value.([]byte)
			if len(b) == 0 || !bytes.Equal(b, bytes.Repeat(b[:1], len(b))) {
				bad++
			}
		}
	}
	if bad != 0 {
		t.Fatalf("%d corrupted presentations of the oversized entity", bad)
	}
	if mb := c.Stats().MissingBaselines; mb > 2 {
		t.Fatalf("oversized entity caused %d missing-baseline resyncs", mb)
	}
	f.h.Run(500 * time.Millisecond)
	for _, r := range c.Presentation().Remote {
		if r.Type == bigType && len(r.Value.([]byte)) != size {
			t.Fatalf("final size %d, server %d", len(r.Value.([]byte)), size)
		}
	}
}

func TestDespawnedEntityDoesNotReturnAsGhost(t *testing.T) {
	const npcType sim.EntityTypeID = 21
	var npc sim.EntityID
	var despawnAt sim.Tick
	f := newFixture(t, 24, nil, func(cfg *netcode.ServerConfig[state, inp]) {
		cfg.OnTick = func(tc *netcode.TickContext) {
			switch {
			case npc == 0:
				npc, _ = tc.SpawnEntity(npcType, 1, 0, []byte{byte(tc.Tick())})
			case despawnAt == 0 && tc.Tick() > 120:
				_ = tc.DespawnEntity(npc)
				despawnAt = tc.Tick()
			case despawnAt == 0:
				_ = tc.SetEntityState(npc, []byte{byte(tc.Tick())}, false)
			}
		}
	})
	if err := f.srv.RegisterEntityType(netcode.EntityType{Type: replication.Type{ID: npcType, Name: "npc", Mode: replication.ModeLatestOnly}}); err != nil {
		t.Fatal(err)
	}
	c, err := netcode.NewClient(netcode.ClientConfig[state, inp]{
		Simulation: platformer.Sim{}, StateCodec: platformer.StateCodec{}, InputCodec: platformer.InputCodec{},
		StateOps:      sim.ComparableOps[state](),
		RegionFactory: platformer.DecodeTiles, Partition: platformer.Grid, Clock: f.clk, Logger: quiet,
		RemoteTypes: []netcode.RemoteType{{Type: replication.Type{ID: npcType, Name: "npc", Mode: replication.ModeLatestOnly}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	f.h.AddClient(1, c, nettest.Path{Up: netsim.Conditions{Latency: 20 * time.Millisecond}, Down: netsim.Conditions{Latency: 20 * time.Millisecond, Reorder: 0.5, ReorderDelay: 80 * time.Millisecond}})
	_ = c.JoinWorld(1)
	f.h.Run(4 * time.Second)
	if despawnAt == 0 {
		t.Fatal("npc never despawned")
	}
	for _, r := range c.Presentation().Remote {
		if r.ID == npc {
			t.Fatalf("despawned npc still presented: %+v", r)
		}
	}
}

func TestRejoinKeepsSendingInputsAndEvents(t *testing.T) {
	f := newFixture(t, 25, nil, nil)
	c := f.addClient(1, nettest.Symmetric(netsim.Conditions{Latency: 30 * time.Millisecond}))
	f.waitReady()
	f.drive(c, time.Second, func(time.Duration) inp { return inp{Move: 1} })
	if err := c.LeaveWorld(); err != nil {
		t.Fatal(err)
	}
	f.h.Run(300 * time.Millisecond)
	if err := c.JoinWorld(1); err != nil {
		t.Fatal(err)
	}
	f.waitReady()
	f.h.Run(time.Second)
	missing0 := f.srv.Stats().MissingInputs
	for i := 0; i < 3; i++ {
		if _, err := c.SubmitEvent(platformer.EventJump, nil); err != nil {
			t.Fatal(err)
		}
		f.drive(c, 800*time.Millisecond, func(time.Duration) inp { return inp{Move: 1} })
	}
	if d := f.srv.Stats().MissingInputs - missing0; d != 0 {
		t.Fatalf("%d missing inputs after rejoin", d)
	}
	f.settle()
	if j := f.serverState(1).Jumps; j != 3 {
		t.Fatalf("jumps after rejoin = %d, want 3", j)
	}
	f.assertConverged(0, 1)
}

func TestManyEventAcksAreChunked(t *testing.T) {
	f := newFixture(t, 26, nil, nil)
	c := f.addClient(1, nettest.Symmetric(netsim.Conditions{Latency: 20 * time.Millisecond}))
	f.waitReady()
	n := 0
	for i := 0; i < 120; i++ {
		if _, err := c.SubmitEvent(platformer.EventJump, nil); err == nil {
			n++
		}
		f.h.Run(5 * time.Millisecond)
	}
	f.settle()
	if got := int(f.serverState(1).Jumps); got != n {
		t.Fatalf("executed %d of %d events", got, n)
	}
	if p := c.Stats().PendingEvents; p != 0 {
		t.Fatalf("%d events still pending acknowledgment", p)
	}
	f.assertConverged(0, 1)
}
