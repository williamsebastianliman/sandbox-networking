// Package interest implements area-of-interest management: it decides which
// entities and regions are relevant to each observing player and reports
// visibility transitions so the server can spawn, update and despawn
// entities and subscribe or unsubscribe regions automatically.
package interest

import (
	"math"
	"sort"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/world"
)

// Mode selects how entity relevancy is computed.
type Mode uint8

// Interest modes.
const (
	// ModeDisabled makes every entity in the observer's world relevant.
	ModeDisabled Mode = iota
	// ModeRadius makes entities within Radius of the observer relevant.
	ModeRadius
	// ModeRegion makes entities inside the observer's subscribed regions relevant.
	ModeRegion
)

// Relevance is the verdict of a custom relevancy callback.
type Relevance uint8

// Relevancy verdicts.
const (
	// RelevanceDefault defers to the configured mode.
	RelevanceDefault Relevance = iota
	// RelevanceAlways forces the entity to be relevant.
	RelevanceAlways
	// RelevanceNever forces the entity to be irrelevant.
	RelevanceNever
)

// Entity describes a candidate entity for relevancy.
type Entity struct {
	// ID is the entity identifier.
	ID sim.EntityID
	// World is the world containing the entity.
	World sim.WorldID
	// Pos is the entity position.
	Pos world.Point
	// Owner is the owning player, or 0.
	Owner sim.PlayerID
	// Global marks an entity relevant to every observer in its world.
	Global bool
}

// Observer describes a player observing a world.
type Observer struct {
	// Player is the observing player.
	Player sim.PlayerID
	// World is the observed world.
	World sim.WorldID
	// Pos is the observer's position.
	Pos world.Point
}

// Config configures a Manager.
type Config struct {
	// Mode selects the entity relevancy rule.
	Mode Mode
	// Radius is the entity interest radius for ModeRadius.
	Radius float64
	// RegionRadius is the radius of subscribed regions around the observer.
	RegionRadius float64
	// Hysteresis is the extra distance before an entity or region leaves interest.
	Hysteresis float64
	// MaxEntities bounds visible entities per observer; 0 means unlimited.
	MaxEntities int
	// MaxRegions bounds subscribed regions per observer; 0 means unlimited.
	MaxRegions int
	// Relevancy is an optional custom relevancy callback.
	Relevancy func(o Observer, e Entity) Relevance
}

// Update is the result of recomputing one observer's interest.
type Update struct {
	// Visible lists the visible entities in ascending order.
	Visible []sim.EntityID
	// Entered lists entities that became visible.
	Entered []sim.EntityID
	// Left lists entities that stopped being visible.
	Left []sim.EntityID
	// Regions lists the subscribed regions in ascending order.
	Regions []sim.RegionID
	// RegionsAdded lists newly subscribed regions.
	RegionsAdded []sim.RegionID
	// RegionsRemoved lists unsubscribed regions.
	RegionsRemoved []sim.RegionID
}

type observerState struct {
	world    sim.WorldID
	entities map[sim.EntityID]struct{}
	regions  map[sim.RegionID]struct{}
}

// Manager tracks interest for all observers. It is owned by the server
// simulation goroutine and is not safe for concurrent use.
type Manager struct {
	cfg       Config
	observers map[sim.PlayerID]*observerState
}

// NewManager returns a Manager configured by cfg.
func NewManager(cfg Config) *Manager {
	return &Manager{cfg: cfg, observers: make(map[sim.PlayerID]*observerState)}
}

// Config returns the manager configuration.
func (m *Manager) Config() Config { return m.cfg }

// Remove forgets observer player and returns the entities and regions it was
// receiving.
func (m *Manager) Remove(player sim.PlayerID) Update {
	st, ok := m.observers[player]
	if !ok {
		return Update{}
	}
	delete(m.observers, player)
	return Update{Left: sortedEntities(st.entities), RegionsRemoved: sortedRegions(st.regions)}
}

// Visible reports whether entity id is visible to player.
func (m *Manager) Visible(player sim.PlayerID, id sim.EntityID) bool {
	st, ok := m.observers[player]
	if !ok {
		return false
	}
	_, ok = st.entities[id]
	return ok
}

// Subscribed reports whether region id is subscribed by player.
func (m *Manager) Subscribed(player sim.PlayerID, id sim.RegionID) bool {
	st, ok := m.observers[player]
	if !ok {
		return false
	}
	_, ok = st.regions[id]
	return ok
}

// Compute recomputes interest for observer o over the candidate entities.
// part maps positions to regions and may be nil; allRegions lists every
// region of a world replicated whole and is nil otherwise. It returns the
// visibility and subscription changes since the previous call.
func (m *Manager) Compute(o Observer, entities []Entity, part world.Partitioner, allRegions []sim.RegionID) Update {
	st := m.observers[o.Player]
	if st == nil || st.world != o.World {
		var prev Update
		if st != nil {
			prev = m.Remove(o.Player)
		}
		st = &observerState{world: o.World, entities: map[sim.EntityID]struct{}{}, regions: map[sim.RegionID]struct{}{}}
		m.observers[o.Player] = st
		up := m.compute(o, st, entities, part, allRegions)
		up.Left = append(prev.Left, up.Left...)
		up.RegionsRemoved = append(prev.RegionsRemoved, up.RegionsRemoved...)
		return up
	}
	return m.compute(o, st, entities, part, allRegions)
}

type candidate struct {
	id     sim.EntityID
	dist   float64
	forced bool
}

// compute performs the relevancy computation for an existing observer state.
func (m *Manager) compute(o Observer, st *observerState, entities []Entity, part world.Partitioner, allRegions []sim.RegionID) Update {
	regions := m.regionSet(o, st, part, allRegions)
	var up Update
	for id := range regions {
		if _, ok := st.regions[id]; !ok {
			up.RegionsAdded = append(up.RegionsAdded, id)
		}
	}
	for id := range st.regions {
		if _, ok := regions[id]; !ok {
			up.RegionsRemoved = append(up.RegionsRemoved, id)
		}
	}
	st.regions = regions

	var cands []candidate
	for _, e := range entities {
		if e.World != o.World {
			continue
		}
		_, wasVisible := st.entities[e.ID]
		d := dist(o.Pos, e.Pos)
		verdict := RelevanceDefault
		if m.cfg.Relevancy != nil {
			verdict = m.cfg.Relevancy(o, e)
		}
		switch {
		case verdict == RelevanceNever:
			continue
		case verdict == RelevanceAlways || e.Global || e.Owner == o.Player:
			cands = append(cands, candidate{id: e.ID, dist: d, forced: true})
			continue
		}
		if m.relevant(e, d, wasVisible, part, regions) {
			cands = append(cands, candidate{id: e.ID, dist: d})
		}
	}
	if m.cfg.MaxEntities > 0 && len(cands) > m.cfg.MaxEntities {
		sort.Slice(cands, func(i, j int) bool {
			if cands[i].forced != cands[j].forced {
				return cands[i].forced
			}
			if cands[i].dist != cands[j].dist {
				return cands[i].dist < cands[j].dist
			}
			return cands[i].id < cands[j].id
		})
		cands = cands[:m.cfg.MaxEntities]
	}
	next := make(map[sim.EntityID]struct{}, len(cands))
	for _, c := range cands {
		next[c.id] = struct{}{}
		if _, ok := st.entities[c.id]; !ok {
			up.Entered = append(up.Entered, c.id)
		}
	}
	for id := range st.entities {
		if _, ok := next[id]; !ok {
			up.Left = append(up.Left, id)
		}
	}
	st.entities = next
	sortIDs(up.Entered)
	sortIDs(up.Left)
	sortRegionIDs(up.RegionsAdded)
	sortRegionIDs(up.RegionsRemoved)
	up.Visible = sortedEntities(next)
	up.Regions = sortedRegions(regions)
	return up
}

// relevant applies the configured mode to entity e at distance d.
func (m *Manager) relevant(e Entity, d float64, wasVisible bool, part world.Partitioner, regions map[sim.RegionID]struct{}) bool {
	switch m.cfg.Mode {
	case ModeDisabled:
		return true
	case ModeRadius:
		limit := m.cfg.Radius
		if wasVisible {
			limit += m.cfg.Hysteresis
		}
		return d <= limit
	case ModeRegion:
		if part == nil {
			return true
		}
		_, ok := regions[part.RegionOf(e.Pos)]
		return ok
	}
	return false
}

// regionSet returns the regions observer o should be subscribed to.
func (m *Manager) regionSet(o Observer, st *observerState, part world.Partitioner, allRegions []sim.RegionID) map[sim.RegionID]struct{} {
	out := make(map[sim.RegionID]struct{})
	if allRegions != nil {
		for _, id := range allRegions {
			out[id] = struct{}{}
		}
		return out
	}
	if part == nil {
		return out
	}
	near := part.RegionsNear(o.Pos, m.cfg.RegionRadius)
	for _, id := range near {
		if m.cfg.MaxRegions > 0 && len(out) >= m.cfg.MaxRegions {
			break
		}
		out[id] = struct{}{}
	}
	if m.cfg.Hysteresis > 0 {
		for _, id := range part.RegionsNear(o.Pos, m.cfg.RegionRadius+m.cfg.Hysteresis) {
			if m.cfg.MaxRegions > 0 && len(out) >= m.cfg.MaxRegions {
				break
			}
			if _, was := st.regions[id]; was {
				out[id] = struct{}{}
			}
		}
	}
	return out
}

// dist returns the Euclidean distance between a and b.
func dist(a, b world.Point) float64 {
	dx, dy, dz := a.X-b.X, a.Y-b.Y, a.Z-b.Z
	return math.Sqrt(dx*dx + dy*dy + dz*dz)
}

// sortedEntities returns the keys of s in ascending order.
func sortedEntities(s map[sim.EntityID]struct{}) []sim.EntityID {
	out := make([]sim.EntityID, 0, len(s))
	for id := range s {
		out = append(out, id)
	}
	sortIDs(out)
	return out
}

// sortedRegions returns the keys of s in ascending order.
func sortedRegions(s map[sim.RegionID]struct{}) []sim.RegionID {
	out := make([]sim.RegionID, 0, len(s))
	for id := range s {
		out = append(out, id)
	}
	sortRegionIDs(out)
	return out
}

// sortIDs sorts entity ids ascending.
func sortIDs(ids []sim.EntityID) { sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] }) }

// sortRegionIDs sorts region ids ascending.
func sortRegionIDs(ids []sim.RegionID) {
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
}

// Grid is a Partitioner that divides space into axis-aligned cubic cells of
// side Size on the axes enabled by Dims (2 for X/Y, 3 for X/Y/Z). Region ids
// pack signed cell coordinates into 21 bits per axis.
type Grid struct {
	// Size is the cell side length; it must be positive.
	Size float64
	// Dims is 2 or 3.
	Dims int
}

// cell returns the cell coordinate of v.
func (g Grid) cell(v float64) int64 { return int64(math.Floor(v / g.Size)) }

// GridRegionID packs cell coordinates into a region id.
func GridRegionID(cx, cy, cz int64) sim.RegionID {
	const mask = (1 << 21) - 1
	return sim.RegionID(uint64(cx&mask) | uint64(cy&mask)<<21 | uint64(cz&mask)<<42)
}

// GridCell unpacks a region id produced by GridRegionID.
func GridCell(id sim.RegionID) (cx, cy, cz int64) {
	const mask = (1 << 21) - 1
	ext := func(v uint64) int64 {
		v &= mask
		if v&(1<<20) != 0 {
			return int64(v) - (1 << 21)
		}
		return int64(v)
	}
	return ext(uint64(id)), ext(uint64(id) >> 21), ext(uint64(id) >> 42)
}

// RegionOf returns the grid cell containing p.
func (g Grid) RegionOf(p world.Point) sim.RegionID {
	cz := int64(0)
	if g.Dims == 3 {
		cz = g.cell(p.Z)
	}
	return GridRegionID(g.cell(p.X), g.cell(p.Y), cz)
}

// RegionsNear returns the cells intersecting the sphere of radius r around p,
// ordered by distance from p and then by id.
func (g Grid) RegionsNear(p world.Point, r float64) []sim.RegionID {
	type rc struct {
		id sim.RegionID
		d  float64
	}
	var out []rc
	x0, x1 := g.cell(p.X-r), g.cell(p.X+r)
	y0, y1 := g.cell(p.Y-r), g.cell(p.Y+r)
	z0, z1 := int64(0), int64(0)
	if g.Dims == 3 {
		z0, z1 = g.cell(p.Z-r), g.cell(p.Z+r)
	}
	for cx := x0; cx <= x1; cx++ {
		for cy := y0; cy <= y1; cy++ {
			for cz := z0; cz <= z1; cz++ {
				d := g.boxDist(p, cx, cy, cz)
				if d <= r {
					out = append(out, rc{id: GridRegionID(cx, cy, cz), d: d})
				}
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].d != out[j].d {
			return out[i].d < out[j].d
		}
		return out[i].id < out[j].id
	})
	ids := make([]sim.RegionID, len(out))
	for i, c := range out {
		ids[i] = c.id
	}
	return ids
}

// boxDist returns the distance from p to the cell (cx, cy, cz).
func (g Grid) boxDist(p world.Point, cx, cy, cz int64) float64 {
	axis := func(v float64, c int64) float64 {
		lo := float64(c) * g.Size
		hi := lo + g.Size
		switch {
		case v < lo:
			return lo - v
		case v > hi:
			return v - hi
		}
		return 0
	}
	dx, dy := axis(p.X, cx), axis(p.Y, cy)
	dz := 0.0
	if g.Dims == 3 {
		dz = axis(p.Z, cz)
	}
	return math.Sqrt(dx*dx + dy*dy + dz*dz)
}

var _ world.Partitioner = Grid{}
