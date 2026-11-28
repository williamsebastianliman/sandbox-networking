package replication

import (
	"encoding/binary"
	"errors"
	"sort"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// DeltaCodec computes and applies state deltas between encoded states.
type DeltaCodec interface {
	// Diff returns a delta transforming baseline into current, and false when
	// a full state would be smaller or equally small.
	Diff(baseline, current []byte) ([]byte, bool)
	// Apply reconstructs the current state from baseline and delta.
	Apply(baseline, delta []byte) ([]byte, error)
}

// ErrBadDelta is returned when a delta cannot be applied to its baseline.
var ErrBadDelta = errors.New("replication: malformed delta")

// ByteDelta is a generic DeltaCodec over byte strings. A delta is the u16
// target length followed by runs of (u16 skip, u16 count, count literal
// bytes) relative to the baseline; it is effective for fixed-layout encodings.
type ByteDelta struct{}

// Diff returns the run-length delta from baseline to current, and false when
// it is not smaller than current or current exceeds 65535 bytes.
func (ByteDelta) Diff(baseline, current []byte) ([]byte, bool) {
	if len(current) > 0xFFFF {
		return nil, false
	}
	out := binary.BigEndian.AppendUint16(nil, uint16(len(current)))
	i, last := 0, 0
	for i < len(current) {
		if i < len(baseline) && baseline[i] == current[i] {
			i++
			continue
		}
		start := i
		for i < len(current) && i-start < 0xFFFF && !(i < len(baseline) && baseline[i] == current[i] && i+1 < len(current) && i+1 < len(baseline) && baseline[i+1] == current[i+1]) {
			i++
		}
		skip := start - last
		for skip > 0xFFFF {
			out = binary.BigEndian.AppendUint16(out, 0xFFFF)
			out = binary.BigEndian.AppendUint16(out, 0)
			skip -= 0xFFFF
		}
		out = binary.BigEndian.AppendUint16(out, uint16(skip))
		out = binary.BigEndian.AppendUint16(out, uint16(i-start))
		out = append(out, current[start:i]...)
		last = i
		if len(out) >= len(current) {
			return nil, false
		}
	}
	if len(out) >= len(current) {
		return nil, false
	}
	return out, true
}

// Apply reconstructs the target state from baseline and delta.
func (ByteDelta) Apply(baseline, delta []byte) ([]byte, error) {
	if len(delta) < 2 {
		return nil, ErrBadDelta
	}
	n := int(binary.BigEndian.Uint16(delta))
	delta = delta[2:]
	out := make([]byte, n)
	copy(out, baseline)
	pos := 0
	for len(delta) > 0 {
		if len(delta) < 4 {
			return nil, ErrBadDelta
		}
		skip := int(binary.BigEndian.Uint16(delta))
		cnt := int(binary.BigEndian.Uint16(delta[2:]))
		delta = delta[4:]
		pos += skip
		if cnt > len(delta) || pos+cnt > n {
			return nil, ErrBadDelta
		}
		copy(out[pos:], delta[:cnt])
		pos += cnt
		delta = delta[cnt:]
	}
	if n > len(baseline) && pos < n {
		return nil, ErrBadDelta
	}
	return out, nil
}

// EntryFlags describe one entity entry of a world snapshot.
type EntryFlags uint8

// Entry flags.
const (
	// EntryDelta marks Data as a delta against the snapshot baseline.
	EntryDelta EntryFlags = 1 << iota
	// EntryTeleport marks a discontinuity that must not be interpolated.
	EntryTeleport
)

// Entry is one entity's state in a world snapshot.
type Entry struct {
	// Entity is the entity id.
	Entity sim.EntityID
	// Type is the entity type id.
	Type sim.EntityTypeID
	// Flags describe the encoding.
	Flags EntryFlags
	// Data is the full state or the delta.
	Data []byte
}

type sentSnapshot struct {
	tick   sim.Tick
	states map[sim.EntityID][]byte
}

// Baselines tracks, for one client, the snapshots sent to it and the newest
// one it acknowledged, and builds delta-compressed snapshot entries.
type Baselines struct {
	capacity  int
	sent      []sentSnapshot
	ackedTick sim.Tick
	acked     map[sim.EntityID][]byte
	stats     BaselineStats
}

// BaselineStats are cumulative baseline counters.
type BaselineStats struct {
	// FullEntries counts entries sent as full state.
	FullEntries uint64
	// DeltaEntries counts entries sent as deltas.
	DeltaEntries uint64
	// Unchanged counts on-change entries omitted because they matched the baseline.
	Unchanged uint64
	// Acks counts accepted acknowledgments.
	Acks uint64
	// UnknownAcks counts acknowledgments for snapshots no longer retained.
	UnknownAcks uint64
	// Resets counts baseline resets after recovery requests.
	Resets uint64
}

// NewBaselines returns a tracker retaining up to capacity sent snapshots (default 32).
func NewBaselines(capacity int) *Baselines {
	if capacity <= 0 {
		capacity = 32
	}
	return &Baselines{capacity: capacity}
}

// Stats returns the cumulative counters.
func (b *Baselines) Stats() BaselineStats { return b.stats }

// AckedTick returns the newest acknowledged snapshot tick, or 0.
func (b *Baselines) AckedTick() sim.Tick { return b.ackedTick }

// Ack records the client's acknowledgment of the snapshot at tick and reports
// whether it became the new baseline.
func (b *Baselines) Ack(tick sim.Tick) bool {
	if tick <= b.ackedTick {
		return false
	}
	for i, s := range b.sent {
		if s.tick == tick {
			b.ackedTick, b.acked = s.tick, s.states
			b.sent = append(b.sent[:0:0], b.sent[i+1:]...)
			b.stats.Acks++
			return true
		}
	}
	b.stats.UnknownAcks++
	return false
}

// Reset forgets the acknowledged baseline so the next snapshot is full.
func (b *Baselines) Reset() {
	b.ackedTick, b.acked, b.sent = 0, nil, nil
	b.stats.Resets++
}

// Forget removes entity id from the acknowledged baseline and from every
// retained sent snapshot, so it is sent in full the next time it is
// replicated and a late acknowledgment cannot reinstate it.
func (b *Baselines) Forget(id sim.EntityID) {
	b.acked = without(b.acked, id)
	for i := range b.sent {
		b.sent[i].states = without(b.sent[i].states, id)
	}
}

// Exclude removes entity id from the sent snapshot at tick, for entities
// whose state was delivered out of band instead of in that snapshot.
func (b *Baselines) Exclude(tick sim.Tick, id sim.EntityID) {
	for i := range b.sent {
		if b.sent[i].tick == tick {
			b.sent[i].states = without(b.sent[i].states, id)
		}
	}
}

// without returns m without key id, copying m only when it contains id so
// snapshots sharing the map are not modified.
func without(m map[sim.EntityID][]byte, id sim.EntityID) map[sim.EntityID][]byte {
	if _, ok := m[id]; !ok {
		return m
	}
	out := make(map[sim.EntityID][]byte, len(m))
	for k, v := range m {
		if k != id {
			out[k] = v
		}
	}
	return out
}

// Build returns the baseline tick (0 for none) and the entries for a
// snapshot at tick containing ents, and records the snapshot as sent. Types
// with ModeOnChange are omitted when unchanged from the baseline; types with
// a delta codec are delta-encoded when smaller.
func (b *Baselines) Build(tick sim.Tick, ents []*Entity, reg *Registry) (sim.Tick, []Entry) {
	baseTick := b.ackedTick
	entries := make([]Entry, 0, len(ents))
	states := make(map[sim.EntityID][]byte, len(ents))
	for _, e := range ents {
		t, _ := reg.Type(e.Type)
		states[e.ID] = e.State
		var flags EntryFlags
		if e.Teleport {
			flags |= EntryTeleport
		}
		base, hasBase := b.acked[e.ID]
		if hasBase && t.Mode == ModeOnChange && !e.Teleport && string(base) == string(e.State) {
			b.stats.Unchanged++
			continue
		}
		if hasBase && t.Delta != nil {
			if d, ok := t.Delta.Diff(base, e.State); ok {
				entries = append(entries, Entry{Entity: e.ID, Type: e.Type, Flags: flags | EntryDelta, Data: d})
				b.stats.DeltaEntries++
				continue
			}
		}
		entries = append(entries, Entry{Entity: e.ID, Type: e.Type, Flags: flags, Data: e.State})
		b.stats.FullEntries++
	}
	for i := range b.sent {
		if b.sent[i].tick == tick {
			b.sent = append(b.sent[:i], b.sent[i+1:]...)
			break
		}
	}
	b.sent = append(b.sent, sentSnapshot{tick: tick, states: states})
	if over := len(b.sent) - b.capacity; over > 0 {
		b.sent = append(b.sent[:0:0], b.sent[over:]...)
	}
	return baseTick, entries
}

// Receiver reconstructs full entity states on the client from snapshot
// entries and retains recent complete states as delta baselines.
type Receiver struct {
	capacity int
	ticks    []sim.Tick
	states   map[sim.Tick]map[sim.EntityID][]byte
	stats    ReceiverStats
}

// ReceiverStats are cumulative receiver counters.
type ReceiverStats struct {
	// Decoded counts reconstructed entries.
	Decoded uint64
	// MissingBaseline counts delta entries whose baseline was unavailable.
	MissingBaseline uint64
	// BadDelta counts entries whose delta failed to apply.
	BadDelta uint64
}

// NewReceiver returns a receiver retaining up to capacity snapshots (default 32).
func NewReceiver(capacity int) *Receiver {
	if capacity <= 0 {
		capacity = 32
	}
	return &Receiver{capacity: capacity, states: map[sim.Tick]map[sim.EntityID][]byte{}}
}

// Stats returns the cumulative counters.
func (r *Receiver) Stats() ReceiverStats { return r.stats }

// Decode reconstructs the entries of the snapshot at tick encoded against
// baseTick and stores the result, merged with the carried-forward baseline
// states of entities omitted as unchanged, as a future baseline. Several
// parts of one tick may be decoded in turn. It returns the full
// states by entity and whether any entry lacked its baseline, in which case
// the caller must request a full-state recovery and must not acknowledge tick.
func (r *Receiver) Decode(tick, baseTick sim.Tick, entries []Entry, reg *Registry) (map[sim.EntityID][]byte, bool) {
	base := r.states[baseTick]
	out := make(map[sim.EntityID][]byte, len(entries))
	missing := false
	for _, e := range entries {
		if e.Flags&EntryDelta == 0 {
			out[e.Entity] = append([]byte(nil), e.Data...)
			r.stats.Decoded++
			continue
		}
		t, ok := reg.Type(e.Type)
		b, hasBase := base[e.Entity]
		if baseTick == 0 || base == nil || !hasBase || !ok || t.Delta == nil {
			missing = true
			r.stats.MissingBaseline++
			continue
		}
		full, err := t.Delta.Apply(b, e.Data)
		if err != nil {
			missing = true
			r.stats.BadDelta++
			continue
		}
		out[e.Entity] = full
		r.stats.Decoded++
	}
	if !missing {
		stored := r.states[tick]
		if stored == nil {
			stored = make(map[sim.EntityID][]byte, len(out)+len(base))
			for id, st := range base {
				stored[id] = st
			}
		}
		for id, st := range out {
			stored[id] = st
		}
		r.store(tick, stored)
	}
	return out, missing
}

// Drop removes entity id from every retained baseline, typically after its
// despawn.
func (r *Receiver) Drop(id sim.EntityID) {
	for _, m := range r.states {
		delete(m, id)
	}
}

// store retains the complete states of tick, evicting the oldest.
func (r *Receiver) store(tick sim.Tick, states map[sim.EntityID][]byte) {
	if _, ok := r.states[tick]; !ok {
		r.ticks = append(r.ticks, tick)
		sort.Slice(r.ticks, func(i, j int) bool { return r.ticks[i] < r.ticks[j] })
	}
	r.states[tick] = states
	for len(r.ticks) > r.capacity {
		delete(r.states, r.ticks[0])
		r.ticks = r.ticks[1:]
	}
}

// Reset drops all retained baselines.
func (r *Receiver) Reset() {
	r.ticks = nil
	r.states = map[sim.Tick]map[sim.EntityID][]byte{}
}
