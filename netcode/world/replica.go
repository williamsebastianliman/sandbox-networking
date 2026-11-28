package world

import (
	"fmt"
	"sort"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// PatchOutcome classifies the result of applying a patch to a replica.
type PatchOutcome uint8

// Patch outcomes.
const (
	// PatchApplied means the patch advanced the region revision.
	PatchApplied PatchOutcome = iota + 1
	// PatchDuplicate means the patch revision was already applied.
	PatchDuplicate
	// PatchBuffered means a revision gap was detected and the patch was held.
	PatchBuffered
	// PatchNotLoaded means the region is not loaded in the replica.
	PatchNotLoaded
	// PatchDropped means the patch could not be held and a resync is required.
	PatchDropped
)

// String returns the outcome name.
func (o PatchOutcome) String() string {
	switch o {
	case PatchApplied:
		return "applied"
	case PatchDuplicate:
		return "duplicate"
	case PatchBuffered:
		return "buffered"
	case PatchNotLoaded:
		return "not-loaded"
	case PatchDropped:
		return "dropped"
	}
	return fmt.Sprintf("PatchOutcome(%d)", uint8(o))
}

// ReplicaConfig configures a client-side world replica.
type ReplicaConfig struct {
	// World is the world identifier.
	World sim.WorldID
	// Factory decodes region snapshots; required.
	Factory RegionFactory
	// Partition maps positions to regions; optional.
	Partition Partitioner
	// MaxHistoryPerRegion bounds retained applied patches per region (default 512).
	MaxHistoryPerRegion int
	// MaxPendingPerRegion bounds out-of-order patches held per region (default 64).
	MaxPendingPerRegion int
}

type replicaRegion struct {
	live       Region
	revision   uint64
	loadedTick sim.Tick
	base       Region
	baseTick   sim.Tick
	history    []Patch
	pending    map[uint64]Patch
	gap        bool
	requested  bool
}

// ReplicaStats are cumulative replica counters.
type ReplicaStats struct {
	// Snapshots counts applied region snapshots.
	Snapshots uint64
	// Applied counts applied patches.
	Applied uint64
	// Duplicates counts ignored duplicate patches.
	Duplicates uint64
	// Gaps counts detected revision gaps.
	Gaps uint64
	// Dropped counts patches discarded because the pending buffer was full.
	Dropped uint64
	// ReplaysBegun counts successful BeginReplay calls.
	ReplaysBegun uint64
	// ReplaysUnavailable counts BeginReplay calls that lacked history.
	ReplaysUnavailable uint64
}

// Replica is a client's synchronised copy of a world. It is owned by the
// client simulation goroutine and is not safe for concurrent use. It
// implements sim.WorldTimeline.
type Replica struct {
	cfg     ReplicaConfig
	regions map[sim.RegionID]*replicaRegion
	scope   []RegionRevision
	stats   ReplicaStats

	replaying bool
	from      sim.Tick
	cursor    sim.Tick
	scratch   map[sim.RegionID]Region
	view      *View
}

// NewReplica returns an empty replica configured by cfg.
func NewReplica(cfg ReplicaConfig) (*Replica, error) {
	if cfg.Factory == nil {
		return nil, fmt.Errorf("world: replica requires a region factory")
	}
	if cfg.MaxHistoryPerRegion <= 0 {
		cfg.MaxHistoryPerRegion = 512
	}
	if cfg.MaxPendingPerRegion <= 0 {
		cfg.MaxPendingPerRegion = 64
	}
	r := &Replica{cfg: cfg, regions: make(map[sim.RegionID]*replicaRegion)}
	r.view = &View{world: cfg.World, src: r, partition: cfg.Partition}
	return r, nil
}

// World returns the world identifier.
func (r *Replica) World() sim.WorldID { return r.cfg.World }

// Stats returns the cumulative counters.
func (r *Replica) Stats() ReplicaStats { return r.stats }

// LiveRegion returns the newest known content of region id, or nil.
func (r *Replica) LiveRegion(id sim.RegionID) Region {
	if rr, ok := r.regions[id]; ok {
		return rr.live
	}
	return nil
}

// Revision returns the applied revision of region id and whether it is loaded.
func (r *Replica) Revision(id sim.RegionID) (uint64, bool) {
	rr, ok := r.regions[id]
	if !ok {
		return 0, false
	}
	return rr.revision, true
}

// Loaded returns the loaded region identifiers in ascending order.
func (r *Replica) Loaded() []sim.RegionID {
	ids := make([]sim.RegionID, 0, len(r.regions))
	for id := range r.regions {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// View returns the view passed to simulation steps; it shows historical
// content while a replay is active and live content otherwise.
func (r *Replica) View() *View { return r.view }

// ApplySnapshot replaces region id with the decoded data at revision rev,
// observed at authoritative tick. Held patches that continue from rev are
// applied. It returns an error if decoding fails.
func (r *Replica) ApplySnapshot(id sim.RegionID, rev uint64, tick sim.Tick, data []byte) error {
	reg, err := r.cfg.Factory(r.cfg.World, id, data)
	if err != nil {
		return err
	}
	old := r.regions[id]
	rr := &replicaRegion{live: reg, revision: rev, loadedTick: tick, baseTick: tick, pending: make(map[uint64]Patch)}
	if old != nil {
		for base, p := range old.pending {
			if p.Revision > rev {
				rr.pending[base] = p
			}
		}
	}
	r.regions[id] = rr
	r.stats.Snapshots++
	r.drainPending(rr)
	return nil
}

// Unload removes region id from the replica.
func (r *Replica) Unload(id sim.RegionID) { delete(r.regions, id) }

// ApplyPatch applies an authoritative patch and returns how it was handled.
// A patch whose base is ahead of the applied revision is held and the region
// is flagged for resynchronisation.
func (r *Replica) ApplyPatch(p Patch) (PatchOutcome, error) {
	rr, ok := r.regions[p.Region]
	if !ok {
		return PatchNotLoaded, nil
	}
	if p.Revision <= p.Base {
		return 0, fmt.Errorf("world: patch revision %d does not follow base %d", p.Revision, p.Base)
	}
	if p.Revision <= rr.revision {
		r.stats.Duplicates++
		return PatchDuplicate, nil
	}
	if p.Base != rr.revision {
		if !rr.gap {
			rr.gap = true
			r.stats.Gaps++
		}
		if len(rr.pending) >= r.cfg.MaxPendingPerRegion {
			r.stats.Dropped++
			return PatchDropped, nil
		}
		rr.pending[p.Base] = p
		return PatchBuffered, nil
	}
	if err := r.applyLive(rr, p); err != nil {
		return 0, err
	}
	r.drainPending(rr)
	return PatchApplied, nil
}

// applyLive applies p to the live region and records it in history.
func (r *Replica) applyLive(rr *replicaRegion, p Patch) error {
	if len(rr.history) == 0 {
		rr.base = rr.live.Clone()
	}
	if err := rr.live.ApplyPatch(p.Data); err != nil {
		if len(rr.history) == 0 {
			rr.base = nil
		}
		return err
	}
	p.Data = append([]byte(nil), p.Data...)
	rr.history = append(rr.history, p)
	rr.revision = p.Revision
	r.stats.Applied++
	for len(rr.history) > r.cfg.MaxHistoryPerRegion {
		r.pruneOne(rr)
	}
	return nil
}

// drainPending applies held patches that now continue the revision chain.
func (r *Replica) drainPending(rr *replicaRegion) {
	for {
		p, ok := rr.pending[rr.revision]
		if !ok {
			break
		}
		delete(rr.pending, rr.revision)
		if err := r.applyLive(rr, p); err != nil {
			rr.gap = true
			return
		}
	}
	for base, p := range rr.pending {
		if p.Revision <= rr.revision {
			delete(rr.pending, base)
		}
	}
	if len(rr.pending) == 0 {
		rr.gap = false
		rr.requested = false
	}
}

// pruneOne folds the oldest history entry into the base state.
func (r *Replica) pruneOne(rr *replicaRegion) {
	p := rr.history[0]
	if rr.base != nil {
		if err := rr.base.ApplyPatch(p.Data); err != nil {
			rr.base = nil
		}
	}
	if p.Tick > rr.baseTick {
		rr.baseTick = p.Tick
	}
	rr.history = rr.history[1:]
	if len(rr.history) == 0 {
		rr.base = nil
	}
}

// Prune discards history no longer needed for replays starting at or after
// tick from, bounding memory as the reconciliation baseline advances.
func (r *Replica) Prune(from sim.Tick) {
	for _, rr := range r.regions {
		for len(rr.history) > 0 && rr.history[0].Tick <= from {
			r.pruneOne(rr)
		}
	}
}

// ResyncNeeded returns the regions with an unresolved revision gap that have
// not yet been marked as requested, with their applied revisions.
func (r *Replica) ResyncNeeded() []RegionRevision {
	var out []RegionRevision
	for id, rr := range r.regions {
		if rr.gap && !rr.requested {
			out = append(out, RegionRevision{Region: id, Revision: rr.revision})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Region < out[j].Region })
	return out
}

// MarkResyncRequested records that a resync was requested for region id.
func (r *Replica) MarkResyncRequested(id sim.RegionID) {
	if rr, ok := r.regions[id]; ok {
		rr.requested = true
	}
}

// RequestResync flags region id for resynchronisation, for example after a
// dependency remained unsatisfied for too long.
func (r *Replica) RequestResync(id sim.RegionID) {
	if rr, ok := r.regions[id]; ok && !rr.gap {
		rr.gap = true
		r.stats.Gaps++
	}
}

// Satisfies reports whether every dependency is loaded at an equal or newer
// revision without an unresolved gap.
func (r *Replica) Satisfies(deps []RegionRevision) bool {
	for _, d := range deps {
		rr, ok := r.regions[d.Region]
		if !ok || rr.revision < d.Revision || rr.gap {
			return false
		}
	}
	return true
}

// Missing returns the dependencies that are not satisfied.
func (r *Replica) Missing(deps []RegionRevision) []RegionRevision {
	var out []RegionRevision
	for _, d := range deps {
		rr, ok := r.regions[d.Region]
		if !ok || rr.revision < d.Revision || rr.gap {
			out = append(out, d)
		}
	}
	return out
}

// SetReplayScope sets the regions that the next replay must reconstruct
// historically, normally the region dependencies of the authoritative
// snapshot being reconciled.
func (r *Replica) SetReplayScope(deps []RegionRevision) {
	r.scope = append(r.scope[:0], deps...)
}

// BeginReplay positions the scoped regions at authoritative tick from and
// returns the view for replay. It returns an error wrapping
// sim.ErrWorldHistoryUnavailable when a scoped region is missing, has a gap,
// is older than its dependency, was loaded after from, or no longer has the
// history needed to reconstruct tick from.
func (r *Replica) BeginReplay(from sim.Tick) (any, error) {
	scratch := make(map[sim.RegionID]Region)
	for _, d := range r.scope {
		rr, ok := r.regions[d.Region]
		switch {
		case !ok:
			return r.unavailable("region %d not loaded", d.Region)
		case rr.gap:
			return r.unavailable("region %d has a revision gap", d.Region)
		case rr.revision < d.Revision:
			return r.unavailable("region %d at revision %d, snapshot depends on %d", d.Region, rr.revision, d.Revision)
		case rr.loadedTick > from:
			return r.unavailable("region %d loaded at tick %d after replay start %d", d.Region, rr.loadedTick, from)
		}
		if len(rr.history) == 0 || rr.history[len(rr.history)-1].Tick <= from {
			continue
		}
		if rr.base == nil || rr.baseTick > from {
			return r.unavailable("region %d history pruned past tick %d", d.Region, from)
		}
		reg := rr.base.Clone()
		for _, p := range rr.history {
			if p.Tick > from {
				break
			}
			if err := reg.ApplyPatch(p.Data); err != nil {
				return r.unavailable("region %d history replay failed: %v", d.Region, err)
			}
		}
		scratch[d.Region] = reg
	}
	r.replaying = true
	r.from = from
	r.cursor = from
	r.scratch = scratch
	r.view.overrides = scratch
	r.stats.ReplaysBegun++
	return r.view, nil
}

// unavailable records a failed replay start and returns the wrapped error.
func (r *Replica) unavailable(format string, args ...any) (any, error) {
	r.stats.ReplaysUnavailable++
	return nil, fmt.Errorf("%w: "+format, append([]any{sim.ErrWorldHistoryUnavailable}, args...)...)
}

// ViewAt advances the replay view to tick t by applying the scoped regions'
// patches with tick <= t and returns the view.
func (r *Replica) ViewAt(t sim.Tick) any {
	if !r.replaying || t <= r.cursor {
		return r.view
	}
	for id, reg := range r.scratch {
		rr := r.regions[id]
		if rr == nil {
			continue
		}
		for _, p := range rr.history {
			if p.Tick <= r.cursor {
				continue
			}
			if p.Tick > t {
				break
			}
			_ = reg.ApplyPatch(p.Data)
		}
	}
	r.cursor = t
	return r.view
}

// EndReplay discards the historical view and restores live content.
func (r *Replica) EndReplay() {
	r.replaying = false
	r.scratch = nil
	r.view.overrides = nil
}

var _ sim.WorldTimeline = (*Replica)(nil)
