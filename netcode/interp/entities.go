package interp

import (
	"sort"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// EntityBuffers holds one snapshot Buffer per remote entity, sharing a
// configuration and bounding the number of tracked entities.
type EntityBuffers[T any] struct {
	cfg     Config[T]
	max     int
	m       map[sim.EntityID]*Buffer[T]
	ids     []sim.EntityID
	removed Stats
	refused uint64
}

// NewEntityBuffers returns a container creating buffers with cfg and
// tracking at most maxEntities entities (0 means unlimited).
func NewEntityBuffers[T any](cfg Config[T], maxEntities int) *EntityBuffers[T] {
	return &EntityBuffers[T]{cfg: cfg, max: maxEntities, m: make(map[sim.EntityID]*Buffer[T])}
}

// Add stores snapshot s for entity id, creating its buffer when needed. It
// returns Dropped when the entity limit prevents creating a buffer.
func (e *EntityBuffers[T]) Add(id sim.EntityID, s Snapshot[T]) AddResult {
	b, ok := e.m[id]
	if !ok {
		if e.max > 0 && len(e.m) >= e.max {
			e.refused++
			return Dropped
		}
		b = NewBuffer(e.cfg)
		e.m[id] = b
	}
	return b.Add(s)
}

// Get returns the buffer of entity id, or nil.
func (e *EntityBuffers[T]) Get(id sim.EntityID) *Buffer[T] { return e.m[id] }

// Len returns the number of tracked entities.
func (e *EntityBuffers[T]) Len() int { return len(e.m) }

// Sample samples entity id at render tick render; ok is false for unknown entities.
func (e *EntityBuffers[T]) Sample(id sim.EntityID, render float64) (v T, info SampleInfo, ok bool) {
	b, ok := e.m[id]
	if !ok {
		return v, info, false
	}
	v, info = b.Sample(render)
	return v, info, true
}

// SampleAll samples every entity at render tick render in ascending id
// order, calls fn for each, and then removes entities reported as despawned.
func (e *EntityBuffers[T]) SampleAll(render float64, fn func(id sim.EntityID, v T, info SampleInfo)) {
	e.ids = e.ids[:0]
	for id := range e.m {
		e.ids = append(e.ids, id)
	}
	sort.Slice(e.ids, func(i, j int) bool { return e.ids[i] < e.ids[j] })
	for _, id := range e.ids {
		v, info := e.m[id].Sample(render)
		if fn != nil {
			fn(id, v, info)
		}
		if info.Despawned {
			e.Remove(id)
		}
	}
}

// Remove forgets entity id, keeping its counters in the aggregate statistics.
func (e *EntityBuffers[T]) Remove(id sim.EntityID) {
	b, ok := e.m[id]
	if !ok {
		return
	}
	e.removed = addStats(e.removed, b.Stats())
	delete(e.m, id)
}

// Stats returns counters aggregated over current and removed entities;
// Overflow includes snapshots refused by the entity limit and Buffered
// counts snapshots of current entities.
func (e *EntityBuffers[T]) Stats() Stats {
	s := e.removed
	s.Buffered = 0
	for _, b := range e.m {
		s = addStats(s, b.Stats())
	}
	s.Overflow += e.refused
	return s
}

// addStats returns the field-wise aggregate of a and b, taking the maximum
// for MaxExtrapolation.
func addStats(a, b Stats) Stats {
	a.Added += b.Added
	a.Duplicates += b.Duplicates
	a.Late += b.Late
	a.Overflow += b.Overflow
	a.Samples += b.Samples
	a.Underruns += b.Underruns
	a.Recoveries += b.Recoveries
	a.ExtrapolationTime += b.ExtrapolationTime
	a.FrozenTime += b.FrozenTime
	if b.MaxExtrapolation > a.MaxExtrapolation {
		a.MaxExtrapolation = b.MaxExtrapolation
	}
	a.Buffered += b.Buffered
	return a
}
