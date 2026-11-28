package replication

import (
	"bytes"
	"math/rand/v2"
	"testing"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// testRegistry returns a registry with a delta-enabled interpolated type 1,
// an on-change type 2 and a type 3 without delta support.
func testRegistry(t *testing.T) *Registry {
	t.Helper()
	r := NewRegistry()
	for _, ty := range []Type{
		{ID: 1, Name: "player", Mode: ModeInterpolated, Delta: ByteDelta{}},
		{ID: 2, Name: "chest", Mode: ModeOnChange, Delta: ByteDelta{}},
		{ID: 3, Name: "npc", Mode: ModeLatestOnly},
	} {
		if err := r.Register(ty); err != nil {
			t.Fatal(err)
		}
	}
	return r
}

func TestRegistryValidation(t *testing.T) {
	r := testRegistry(t)
	bad := []Type{
		{ID: 0, Name: "x", Mode: ModeReliable},
		{ID: 9, Name: "", Mode: ModeReliable},
		{ID: 1, Name: "dup-id", Mode: ModeReliable},
		{ID: 9, Name: "player", Mode: ModeReliable},
		{ID: 9, Name: "badmode", Mode: 99},
	}
	for _, ty := range bad {
		if err := r.Register(ty); err == nil {
			t.Fatalf("accepted invalid type %+v", ty)
		}
	}
	if ty, ok := r.Lookup("chest"); !ok || ty.ID != 2 {
		t.Fatal("lookup by name failed")
	}
}

func TestSetLifecycle(t *testing.T) {
	s := NewSet(testRegistry(t))
	if _, err := s.Spawn(77, 1, 0, nil, 1); err == nil {
		t.Fatal("spawned unregistered type")
	}
	a, _ := s.Spawn(1, 1, 5, []byte{1}, 10)
	b, _ := s.Spawn(3, 2, 0, []byte{2}, 10)
	if a.ID == b.ID || a.ID == 0 {
		t.Fatal("ids not unique")
	}
	_ = s.SetState(a.ID, []byte{1}, false)
	if a.Version != 1 {
		t.Fatal("unchanged state bumped version")
	}
	_ = s.SetState(a.ID, []byte{9}, true)
	if a.Version != 2 || !a.Teleport {
		t.Fatalf("version %d teleport %v", a.Version, a.Teleport)
	}
	s.ClearTeleports()
	if a.Teleport {
		t.Fatal("teleport not cleared")
	}
	if len(s.InWorld(1)) != 1 || s.Len() != 2 {
		t.Fatal("world filtering")
	}
	if _, err := s.Despawn(a.ID); err != nil || s.Get(a.ID) != nil {
		t.Fatal("despawn failed")
	}
	if _, err := s.Despawn(a.ID); err == nil {
		t.Fatal("double despawn accepted")
	}
}

func TestByteDeltaRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 2000; i++ {
		base := make([]byte, rng.IntN(200))
		for j := range base {
			base[j] = byte(rng.IntN(4))
		}
		cur := append([]byte(nil), base...)
		switch rng.IntN(3) {
		case 0:
			cur = cur[:rng.IntN(len(cur)+1)]
		case 1:
			for k := rng.IntN(20); k > 0; k-- {
				cur = append(cur, byte(rng.IntN(256)))
			}
		}
		for k := rng.IntN(10); k > 0 && len(cur) > 0; k-- {
			cur[rng.IntN(len(cur))] = byte(rng.IntN(256))
		}
		d, ok := ByteDelta{}.Diff(base, cur)
		if !ok {
			continue
		}
		if len(d) >= len(cur) {
			t.Fatalf("delta not smaller: %d >= %d", len(d), len(cur))
		}
		got, err := ByteDelta{}.Apply(base, d)
		if err != nil || !bytes.Equal(got, cur) {
			t.Fatalf("round trip %d failed: %v\nbase %v\ncur  %v\ngot  %v", i, err, base, cur, got)
		}
	}
	big := bytes.Repeat([]byte{7}, 1000)
	changed := append([]byte(nil), big...)
	changed[500] = 8
	d, ok := ByteDelta{}.Diff(big, changed)
	if !ok || len(d) > 12 {
		t.Fatalf("single-byte change delta size %d ok=%v", len(d), ok)
	}
}

func FuzzByteDeltaApply(f *testing.F) {
	f.Add([]byte{1, 2, 3}, []byte{0, 3, 0, 1, 0, 1, 9})
	f.Add([]byte{}, []byte{0xFF, 0xFF})
	f.Fuzz(func(t *testing.T, base, delta []byte) {
		out, err := ByteDelta{}.Apply(base, delta)
		if err == nil && len(delta) >= 2 && len(out) != int(delta[0])<<8|int(delta[1]) {
			t.Fatalf("length mismatch")
		}
	})
}

// entity returns an entity of type typ with the given state.
func entity(id sim.EntityID, typ sim.EntityTypeID, state ...byte) *Entity {
	return &Entity{ID: id, Type: typ, State: state}
}

func TestBaselineDeltaOnlyAgainstAckedSnapshots(t *testing.T) {
	reg := testRegistry(t)
	srv := NewBaselines(8)
	cli := NewReceiver(8)
	state := bytes.Repeat([]byte{1}, 64)

	base, entries := srv.Build(10, []*Entity{entity(1, 1, state...)}, reg)
	if base != 0 || entries[0].Flags&EntryDelta != 0 {
		t.Fatal("first snapshot must be full")
	}
	got, missing := cli.Decode(10, base, entries, reg)
	if missing || !bytes.Equal(got[1], state) {
		t.Fatal("full decode failed")
	}

	state2 := append([]byte(nil), state...)
	state2[3] = 9
	base, entries = srv.Build(11, []*Entity{entity(1, 1, state2...)}, reg)
	if base != 0 || entries[0].Flags&EntryDelta != 0 {
		t.Fatal("delta built against an unacknowledged snapshot")
	}
	_, _ = cli.Decode(11, base, entries, reg)

	if !srv.Ack(10) {
		t.Fatal("ack of retained snapshot rejected")
	}
	if srv.Ack(10) || srv.Ack(5) {
		t.Fatal("stale ack accepted")
	}
	state3 := append([]byte(nil), state2...)
	state3[60] = 4
	base, entries = srv.Build(12, []*Entity{entity(1, 1, state3...)}, reg)
	if base != 10 || entries[0].Flags&EntryDelta == 0 || len(entries[0].Data) >= len(state3) {
		t.Fatalf("expected delta against tick 10, got base %d flags %d", base, entries[0].Flags)
	}
	got, missing = cli.Decode(12, base, entries, reg)
	if missing || !bytes.Equal(got[1], state3) {
		t.Fatal("delta decode mismatch")
	}
}

func TestMissingBaselineTriggersRecovery(t *testing.T) {
	reg := testRegistry(t)
	srv := NewBaselines(8)
	cli := NewReceiver(2)
	st := bytes.Repeat([]byte{5}, 40)
	srv.Build(1, []*Entity{entity(1, 1, st...)}, reg)
	srv.Ack(1)
	st[0] = 6
	base, entries := srv.Build(2, []*Entity{entity(1, 1, st...)}, reg)
	_, missing := cli.Decode(2, base, entries, reg)
	if !missing || cli.Stats().MissingBaseline != 1 {
		t.Fatal("missing baseline not reported")
	}
	srv.Reset()
	base, entries = srv.Build(3, []*Entity{entity(1, 1, st...)}, reg)
	if base != 0 || entries[0].Flags&EntryDelta != 0 {
		t.Fatal("reset did not force a full snapshot")
	}
	if got, missing := cli.Decode(3, base, entries, reg); missing || !bytes.Equal(got[1], st) {
		t.Fatal("recovery snapshot failed")
	}
}

func TestOnChangeOmissionCarriesBaseline(t *testing.T) {
	reg := testRegistry(t)
	srv := NewBaselines(8)
	cli := NewReceiver(8)
	chest := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	npc := []byte{1}
	deliver := func(tick sim.Tick, ents ...*Entity) []Entry {
		base, entries := srv.Build(tick, ents, reg)
		if _, missing := cli.Decode(tick, base, entries, reg); missing {
			t.Fatalf("tick %d: missing baseline", tick)
		}
		srv.Ack(tick)
		return entries
	}
	deliver(1, entity(1, 2, chest...), entity(2, 3, npc...))
	entries := deliver(2, entity(1, 2, chest...), entity(2, 3, 2))
	if len(entries) != 1 || entries[0].Entity != 2 {
		t.Fatalf("unchanged chest should be omitted: %+v", entries)
	}
	if srv.Stats().Unchanged != 1 {
		t.Fatalf("stats = %+v", srv.Stats())
	}
	chest2 := append([]byte(nil), chest...)
	chest2[9] = 99
	base, entries := srv.Build(3, []*Entity{entity(1, 2, chest2...), entity(2, 3, 2)}, reg)
	if base != 2 {
		t.Fatalf("base = %d", base)
	}
	got, missing := cli.Decode(3, base, entries, reg)
	if missing || !bytes.Equal(got[1], chest2) {
		t.Fatalf("on-change delta across omitted snapshot failed: %v %v", got[1], missing)
	}
	cli.Drop(1)
	if _, ok := cli.states[3][1]; ok {
		t.Fatal("drop did not remove entity")
	}
}

func TestBaselineRetentionBounded(t *testing.T) {
	reg := testRegistry(t)
	srv := NewBaselines(4)
	for tick := sim.Tick(1); tick <= 100; tick++ {
		srv.Build(tick, []*Entity{entity(1, 3, byte(tick))}, reg)
	}
	if len(srv.sent) != 4 {
		t.Fatalf("retained %d", len(srv.sent))
	}
	if srv.Ack(50) {
		t.Fatal("ack of evicted snapshot accepted")
	}
	if !srv.Ack(98) || srv.Stats().UnknownAcks != 1 {
		t.Fatalf("stats = %+v", srv.Stats())
	}
}
