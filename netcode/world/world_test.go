package world

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"testing"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

type cellRegion struct{ cells map[uint16]byte }

// newCellRegion returns an empty test region.
func newCellRegion() *cellRegion { return &cellRegion{cells: map[uint16]byte{}} }

// setPatch encodes a patch setting cell to value.
func setPatch(cell uint16, value byte) []byte {
	return []byte{byte(cell >> 8), byte(cell), value}
}

// ApplyPatch sets one cell; a 0xFF value is rejected.
func (c *cellRegion) ApplyPatch(p []byte) error {
	if len(p) != 3 || p[2] == 0xFF {
		return fmt.Errorf("bad patch")
	}
	cell := binary.BigEndian.Uint16(p)
	if p[2] == 0 {
		delete(c.cells, cell)
	} else {
		c.cells[cell] = p[2]
	}
	return nil
}

// Clone returns a deep copy.
func (c *cellRegion) Clone() Region {
	n := newCellRegion()
	for k, v := range c.cells {
		n.cells[k] = v
	}
	return n
}

// MarshalBinary encodes cells sorted by index.
func (c *cellRegion) MarshalBinary() ([]byte, error) {
	keys := make([]int, 0, len(c.cells))
	for k := range c.cells {
		keys = append(keys, int(k))
	}
	sort.Ints(keys)
	var b []byte
	for _, k := range keys {
		b = append(b, setPatch(uint16(k), c.cells[uint16(k)])...)
	}
	return b, nil
}

// decodeCells is the test RegionFactory.
func decodeCells(_ sim.WorldID, _ sim.RegionID, data []byte) (Region, error) {
	if len(data)%3 != 0 {
		return nil, fmt.Errorf("bad region")
	}
	r := newCellRegion()
	for i := 0; i < len(data); i += 3 {
		if err := r.ApplyPatch(data[i : i+3]); err != nil {
			return nil, err
		}
	}
	return r, nil
}

// cellAt returns the cell value of region id in view v.
func cellAt(v *View, id sim.RegionID, cell uint16) byte {
	r, _ := v.Region(id).(*cellRegion)
	if r == nil {
		return 0
	}
	return r.cells[cell]
}

func TestWorldPatchHistory(t *testing.T) {
	w, err := New(Config{ID: 1, MaxPatchHistory: 3})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.AddRegion(5, newCellRegion()); err != nil {
		t.Fatal(err)
	}
	if err := w.AddRegion(5, newCellRegion()); err == nil {
		t.Fatal("duplicate region accepted")
	}
	for i := 0; i < 5; i++ {
		p, err := w.ApplyPatch(5, sim.Tick(10+i), setPatch(uint16(i), 1))
		if err != nil {
			t.Fatal(err)
		}
		if p.Base != uint64(1+i) || p.Revision != uint64(2+i) {
			t.Fatalf("patch %d revisions %d->%d", i, p.Base, p.Revision)
		}
	}
	if _, err := w.ApplyPatch(5, 20, []byte{0, 0, 0xFF}); err == nil {
		t.Fatal("invalid patch accepted")
	}
	if w.Revision(5) != 6 {
		t.Fatalf("revision = %d", w.Revision(5))
	}
	ps, ok := w.PatchesSince(5, 4)
	if !ok || len(ps) != 2 || ps[0].Base != 4 || ps[1].Revision != 6 {
		t.Fatalf("PatchesSince(4) = %+v %v", ps, ok)
	}
	if _, ok := w.PatchesSince(5, 1); ok {
		t.Fatal("history beyond retention reported available")
	}
	if ps, ok := w.PatchesSince(5, 6); !ok || len(ps) != 0 {
		t.Fatal("up-to-date client should need nothing")
	}
	if _, err := w.ApplyPatch(9, 1, setPatch(0, 1)); !errors.Is(err, ErrUnknownRegion) {
		t.Fatalf("unknown region error = %v", err)
	}
	deps := w.Deps([]sim.RegionID{5, 77})
	if len(deps) != 1 || deps[0].Revision != 6 {
		t.Fatalf("deps = %+v", deps)
	}
}

// newTestReplica returns a replica with region 1 loaded at revision 1, tick 1.
func newTestReplica(t *testing.T) *Replica {
	t.Helper()
	r, err := NewReplica(ReplicaConfig{World: 1, Factory: decodeCells, MaxPendingPerRegion: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.ApplySnapshot(1, 1, 1, nil); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestReplicaGapDetectionAndRecovery(t *testing.T) {
	r := newTestReplica(t)
	out, err := r.ApplyPatch(Patch{Region: 1, Base: 1, Revision: 2, Tick: 5, Data: setPatch(1, 7)})
	if err != nil || out != PatchApplied {
		t.Fatalf("apply: %v %v", out, err)
	}
	if out, _ := r.ApplyPatch(Patch{Region: 1, Base: 1, Revision: 2, Tick: 5, Data: setPatch(1, 7)}); out != PatchDuplicate {
		t.Fatalf("duplicate outcome = %v", out)
	}
	if out, _ := r.ApplyPatch(Patch{Region: 1, Base: 3, Revision: 4, Tick: 8, Data: setPatch(2, 9)}); out != PatchBuffered {
		t.Fatalf("gap outcome = %v", out)
	}
	need := r.ResyncNeeded()
	if len(need) != 1 || need[0].Region != 1 || need[0].Revision != 2 {
		t.Fatalf("ResyncNeeded = %+v", need)
	}
	r.MarkResyncRequested(1)
	if len(r.ResyncNeeded()) != 0 {
		t.Fatal("resync requested twice")
	}
	if r.Satisfies([]RegionRevision{{Region: 1, Revision: 2}}) {
		t.Fatal("region with a gap reported satisfied")
	}
	if out, _ := r.ApplyPatch(Patch{Region: 1, Base: 2, Revision: 3, Tick: 7, Data: setPatch(3, 4)}); out != PatchApplied {
		t.Fatalf("gap fill outcome = %v", out)
	}
	if rev, _ := r.Revision(1); rev != 4 {
		t.Fatalf("revision after drain = %d", rev)
	}
	if !r.Satisfies([]RegionRevision{{Region: 1, Revision: 4}}) {
		t.Fatal("gap not resolved after drain")
	}
	if cellAt(r.View(), 1, 2) != 9 || cellAt(r.View(), 1, 3) != 4 {
		t.Fatal("drained patch content missing")
	}
	if out, _ := r.ApplyPatch(Patch{Region: 2, Base: 1, Revision: 2}); out != PatchNotLoaded {
		t.Fatalf("unloaded outcome = %v", out)
	}
}

func TestReplicaSnapshotResolvesGap(t *testing.T) {
	r := newTestReplica(t)
	_, _ = r.ApplyPatch(Patch{Region: 1, Base: 5, Revision: 6, Tick: 10, Data: setPatch(1, 1)})
	_, _ = r.ApplyPatch(Patch{Region: 1, Base: 6, Revision: 7, Tick: 11, Data: setPatch(2, 2)})
	if out, _ := r.ApplyPatch(Patch{Region: 1, Base: 7, Revision: 8, Tick: 12, Data: setPatch(3, 3)}); out != PatchDropped {
		t.Fatalf("overflow outcome = %v", out)
	}
	snap, _ := decodeCells(1, 1, setPatch(9, 9))
	data, _ := snap.MarshalBinary()
	if err := r.ApplySnapshot(1, 5, 10, data); err != nil {
		t.Fatal(err)
	}
	if rev, _ := r.Revision(1); rev != 7 {
		t.Fatalf("revision after snapshot = %d, want 7 (held patches applied)", rev)
	}
	if cellAt(r.View(), 1, 9) != 9 || cellAt(r.View(), 1, 2) != 2 {
		t.Fatal("snapshot or held patch content missing")
	}
	if len(r.ResyncNeeded()) != 0 {
		t.Fatal("gap should be resolved")
	}
}

func TestReplicaHistoricalReplayView(t *testing.T) {
	r := newTestReplica(t)
	_, _ = r.ApplyPatch(Patch{Region: 1, Base: 1, Revision: 2, Tick: 105, Data: setPatch(1, 1)})
	_, _ = r.ApplyPatch(Patch{Region: 1, Base: 2, Revision: 3, Tick: 108, Data: setPatch(1, 2)})
	_, _ = r.ApplyPatch(Patch{Region: 1, Base: 3, Revision: 4, Tick: 111, Data: setPatch(1, 0)})
	r.SetReplayScope([]RegionRevision{{Region: 1, Revision: 2}})

	vAny, err := r.BeginReplay(106)
	if err != nil {
		t.Fatal(err)
	}
	v := vAny.(*View)
	want := map[sim.Tick]byte{107: 1, 108: 2, 109: 2, 110: 2, 111: 0, 112: 0}
	for tick := sim.Tick(107); tick <= 112; tick++ {
		r.ViewAt(tick)
		if got := cellAt(v, 1, 1); got != want[tick] {
			t.Fatalf("tick %d: cell = %d, want %d", tick, got, want[tick])
		}
	}
	r.EndReplay()
	if cellAt(r.View(), 1, 1) != 0 {
		t.Fatal("live view not restored")
	}
	if live := r.LiveRegion(1).(*cellRegion); len(live.cells) != 0 {
		t.Fatal("replay mutated live region")
	}
}

func TestReplicaReplayUnavailable(t *testing.T) {
	r := newTestReplica(t)
	for i := 0; i < 4; i++ {
		_, _ = r.ApplyPatch(Patch{Region: 1, Base: uint64(1 + i), Revision: uint64(2 + i), Tick: sim.Tick(100 + i), Data: setPatch(1, byte(i+1))})
	}
	r.SetReplayScope([]RegionRevision{{Region: 1, Revision: 5}})
	if _, err := r.BeginReplay(101); err != nil {
		t.Fatalf("replay with full history failed: %v", err)
	}
	r.EndReplay()
	r.Prune(102)
	if _, err := r.BeginReplay(101); !errors.Is(err, sim.ErrWorldHistoryUnavailable) {
		t.Fatalf("pruned history error = %v", err)
	}
	if _, err := r.BeginReplay(102); err != nil {
		t.Fatalf("replay at pruned boundary failed: %v", err)
	}
	r.EndReplay()
	r.SetReplayScope([]RegionRevision{{Region: 1, Revision: 9}})
	if _, err := r.BeginReplay(103); !errors.Is(err, sim.ErrWorldHistoryUnavailable) {
		t.Fatalf("unsatisfied dependency error = %v", err)
	}
	r.SetReplayScope([]RegionRevision{{Region: 3, Revision: 1}})
	if _, err := r.BeginReplay(103); !errors.Is(err, sim.ErrWorldHistoryUnavailable) {
		t.Fatalf("missing region error = %v", err)
	}
	_ = r.ApplySnapshot(4, 1, 200, nil)
	r.SetReplayScope([]RegionRevision{{Region: 4, Revision: 1}})
	if _, err := r.BeginReplay(150); !errors.Is(err, sim.ErrWorldHistoryUnavailable) {
		t.Fatalf("late-loaded region error = %v", err)
	}
	if st := r.Stats(); st.ReplaysUnavailable != 4 || st.ReplaysBegun != 2 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestReplicaHistoryBounded(t *testing.T) {
	r, _ := NewReplica(ReplicaConfig{World: 1, Factory: decodeCells, MaxHistoryPerRegion: 8})
	_ = r.ApplySnapshot(1, 1, 1, nil)
	for i := 0; i < 100; i++ {
		_, _ = r.ApplyPatch(Patch{Region: 1, Base: uint64(1 + i), Revision: uint64(2 + i), Tick: sim.Tick(10 + i), Data: setPatch(uint16(i%5), byte(i%200+1))})
	}
	if n := len(r.regions[1].history); n != 8 {
		t.Fatalf("history length = %d", n)
	}
	r.SetReplayScope([]RegionRevision{{Region: 1, Revision: 101}})
	v, err := r.BeginReplay(102)
	if err != nil {
		t.Fatal(err)
	}
	r.ViewAt(109)
	live := r.LiveRegion(1).(*cellRegion)
	replayed := v.(*View).Region(1).(*cellRegion)
	for k, val := range live.cells {
		if replayed.cells[k] != val {
			t.Fatalf("cell %d: replay %d live %d", k, replayed.cells[k], val)
		}
	}
	r.EndReplay()
}
