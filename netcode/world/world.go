// Package world implements mutable sandbox world synchronisation: worlds made
// of game-defined regions, revisioned region patches, bounded patch history,
// a client-side replica with revision gap detection, and historical world
// views for world-aware reconciliation.
//
// Region content and patch encoding are entirely game-defined; the package
// never assumes tiles, voxels or any particular geometry.
package world

import (
	"errors"
	"fmt"
	"sort"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// Region is the game-defined content of one spatial region.
type Region interface {
	// ApplyPatch applies an authoritative patch. It must leave the region
	// unchanged when it returns an error.
	ApplyPatch(patch []byte) error
	// Clone returns an independent deep copy of the region.
	Clone() Region
	// MarshalBinary encodes the full region content.
	MarshalBinary() ([]byte, error)
}

// RegionFactory decodes a region from its full encoding.
type RegionFactory func(world sim.WorldID, id sim.RegionID, data []byte) (Region, error)

// Point is a position in game space; unused axes may be left zero.
type Point struct {
	// X is the first coordinate.
	X float64
	// Y is the second coordinate.
	Y float64
	// Z is the third coordinate.
	Z float64
}

// Partitioner maps game positions to regions.
type Partitioner interface {
	// RegionOf returns the region containing p.
	RegionOf(p Point) sim.RegionID
	// RegionsNear returns the regions intersecting the sphere of radius r around p.
	RegionsNear(p Point, r float64) []sim.RegionID
}

// RegionRevision pairs a region with a revision number.
type RegionRevision struct {
	// Region is the region identifier.
	Region sim.RegionID
	// Revision is the region revision.
	Revision uint64
}

// Patch is an authoritative change to one region.
type Patch struct {
	// World is the world containing the region.
	World sim.WorldID
	// Region is the modified region.
	Region sim.RegionID
	// Base is the revision the patch applies to.
	Base uint64
	// Revision is the revision after applying the patch.
	Revision uint64
	// Tick is the first authoritative tick whose simulation observes the change.
	Tick sim.Tick
	// Data is the game-defined patch encoding.
	Data []byte
}

// Errors returned by worlds and replicas.
var (
	// ErrUnknownRegion is returned for a region that does not exist or is not loaded.
	ErrUnknownRegion = errors.New("world: unknown region")
	// ErrRevisionMismatch is returned when a patch does not apply to the current revision.
	ErrRevisionMismatch = errors.New("world: revision mismatch")
)

// Config configures an authoritative World.
type Config struct {
	// ID is the world identifier.
	ID sim.WorldID
	// Name is a human-readable world name.
	Name string
	// Metadata is the game-defined world metadata.
	Metadata []byte
	// Factory decodes regions; it is required by replicas and resync.
	Factory RegionFactory
	// Partition maps positions to regions; nil disables spatial queries.
	Partition Partitioner
	// MaxPatchHistory bounds the retained patches per region (default 256).
	MaxPatchHistory int
	// ReplicateWhole marks a small world whose regions are all sent to every member.
	ReplicateWhole bool
}

type serverRegion struct {
	region   Region
	revision uint64
	history  []Patch
}

// World is the authoritative state of one world. It is owned by the server
// simulation goroutine and is not safe for concurrent use.
type World struct {
	cfg         Config
	regions     map[sim.RegionID]*serverRegion
	metaRev     uint64
	totalPatchN uint64
}

// New returns an empty authoritative world configured by cfg.
func New(cfg Config) (*World, error) {
	if cfg.ID == 0 {
		return nil, fmt.Errorf("world: id 0 is reserved")
	}
	if cfg.MaxPatchHistory <= 0 {
		cfg.MaxPatchHistory = 256
	}
	return &World{cfg: cfg, regions: make(map[sim.RegionID]*serverRegion), metaRev: 1}, nil
}

// ID returns the world identifier.
func (w *World) ID() sim.WorldID { return w.cfg.ID }

// Name returns the world name.
func (w *World) Name() string { return w.cfg.Name }

// Config returns the world configuration.
func (w *World) Config() Config { return w.cfg }

// Partition returns the world partitioner, or nil.
func (w *World) Partition() Partitioner { return w.cfg.Partition }

// Metadata returns the metadata revision and a copy of the metadata.
func (w *World) Metadata() (uint64, []byte) {
	return w.metaRev, append([]byte(nil), w.cfg.Metadata...)
}

// SetMetadata replaces the metadata and returns the new metadata revision.
func (w *World) SetMetadata(data []byte) uint64 {
	w.cfg.Metadata = append([]byte(nil), data...)
	w.metaRev++
	return w.metaRev
}

// AddRegion registers region id with initial revision 1 and returns an error
// if the id is already registered.
func (w *World) AddRegion(id sim.RegionID, r Region) error {
	if _, ok := w.regions[id]; ok {
		return fmt.Errorf("world: region %d already exists", id)
	}
	w.regions[id] = &serverRegion{region: r, revision: 1}
	return nil
}

// Region returns the live region id, its revision and whether it exists.
func (w *World) Region(id sim.RegionID) (Region, uint64, bool) {
	sr, ok := w.regions[id]
	if !ok {
		return nil, 0, false
	}
	return sr.region, sr.revision, true
}

// Revision returns the revision of region id, or 0 if it does not exist.
func (w *World) Revision(id sim.RegionID) uint64 {
	if sr, ok := w.regions[id]; ok {
		return sr.revision
	}
	return 0
}

// RegionIDs returns all region identifiers in ascending order.
func (w *World) RegionIDs() []sim.RegionID {
	ids := make([]sim.RegionID, 0, len(w.regions))
	for id := range w.regions {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// ApplyPatch applies data to region id at authoritative tick and returns the
// recorded patch. The region revision increases by one.
func (w *World) ApplyPatch(id sim.RegionID, tick sim.Tick, data []byte) (Patch, error) {
	sr, ok := w.regions[id]
	if !ok {
		return Patch{}, ErrUnknownRegion
	}
	if err := sr.region.ApplyPatch(data); err != nil {
		return Patch{}, err
	}
	p := Patch{World: w.cfg.ID, Region: id, Base: sr.revision, Revision: sr.revision + 1, Tick: tick, Data: append([]byte(nil), data...)}
	sr.revision = p.Revision
	sr.history = append(sr.history, p)
	if over := len(sr.history) - w.cfg.MaxPatchHistory; over > 0 {
		sr.history = append(sr.history[:0:0], sr.history[over:]...)
	}
	w.totalPatchN++
	return p, nil
}

// PatchesSince returns the retained patches that advance region id from
// revision have to its current revision, and false if the history no longer
// covers have and a full snapshot is required.
func (w *World) PatchesSince(id sim.RegionID, have uint64) ([]Patch, bool) {
	sr, ok := w.regions[id]
	if !ok || have > sr.revision {
		return nil, false
	}
	if have == sr.revision {
		return nil, true
	}
	for i, p := range sr.history {
		if p.Base == have {
			return append([]Patch(nil), sr.history[i:]...), true
		}
	}
	return nil, false
}

// Snapshot returns the full encoding and revision of region id.
func (w *World) Snapshot(id sim.RegionID) ([]byte, uint64, error) {
	sr, ok := w.regions[id]
	if !ok {
		return nil, 0, ErrUnknownRegion
	}
	data, err := sr.region.MarshalBinary()
	return data, sr.revision, err
}

// Deps returns the current revisions of the given regions, skipping unknown ones.
func (w *World) Deps(ids []sim.RegionID) []RegionRevision {
	out := make([]RegionRevision, 0, len(ids))
	for _, id := range ids {
		if sr, ok := w.regions[id]; ok {
			out = append(out, RegionRevision{Region: id, Revision: sr.revision})
		}
	}
	return out
}

// PatchCount returns the total number of patches applied.
func (w *World) PatchCount() uint64 { return w.totalPatchN }

// View returns a live view of the world for simulation steps.
func (w *World) View() *View { return &View{world: w.cfg.ID, src: w, partition: w.cfg.Partition} }

// LiveRegion returns the live region id or nil.
func (w *World) LiveRegion(id sim.RegionID) Region {
	if sr, ok := w.regions[id]; ok {
		return sr.region
	}
	return nil
}

type regionSource interface {
	LiveRegion(id sim.RegionID) Region
}

// View is the world context passed to simulation steps as Context.WorldView.
// During reconciliation replay it exposes the region contents as of the
// replayed tick; otherwise it exposes the live regions.
type View struct {
	world     sim.WorldID
	src       regionSource
	partition Partitioner
	overrides map[sim.RegionID]Region
}

// World returns the world identifier.
func (v *View) World() sim.WorldID { return v.world }

// Partition returns the world partitioner, or nil.
func (v *View) Partition() Partitioner { return v.partition }

// Region returns region id as visible at the view's tick, or nil when unknown.
// Callers must treat the returned region as read-only.
func (v *View) Region(id sim.RegionID) Region {
	if r, ok := v.overrides[id]; ok {
		return r
	}
	return v.src.LiveRegion(id)
}

// RegionAt returns the region containing p, or nil when unknown or when the
// world has no partitioner.
func (v *View) RegionAt(p Point) Region {
	if v.partition == nil {
		return nil
	}
	return v.Region(v.partition.RegionOf(p))
}

// ViewOf extracts a *View from a simulation context's WorldView, returning
// nil when absent.
func ViewOf(ctx *sim.Context) *View {
	if ctx == nil {
		return nil
	}
	v, _ := ctx.WorldView.(*View)
	return v
}
