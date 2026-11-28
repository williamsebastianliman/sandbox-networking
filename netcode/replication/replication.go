// Package replication implements entity replication: entity type
// registration with synchronisation modes, server-side entity lifecycle,
// per-client spawn tracking, full-state snapshots and acknowledged-baseline
// delta compression with client-side reconstruction.
//
// Entity state is an opaque game-encoded byte string at this layer. A delta
// is only ever built against a snapshot the client has acknowledged, and a
// client lacking a delta's baseline reports it so a full-state recovery can
// be requested.
package replication

import (
	"errors"
	"fmt"
	"sort"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// SyncMode selects how an entity type is synchronised.
type SyncMode uint8

// Synchronisation modes.
const (
	// ModePredictedOwner is predicted by its owner and interpolated by others.
	ModePredictedOwner SyncMode = iota + 1
	// ModeInterpolated is interpolated by every client.
	ModeInterpolated
	// ModeReliable is sent on change over the reliable channel.
	ModeReliable
	// ModeLatestOnly is sent unreliably; clients keep only the newest state.
	ModeLatestOnly
	// ModeOnChange is sent unreliably only when it differs from the acknowledged baseline.
	ModeOnChange
	// ModeOwnerOnly is sent only to the owning player.
	ModeOwnerOnly
)

// String returns the mode name.
func (m SyncMode) String() string {
	switch m {
	case ModePredictedOwner:
		return "predicted-owner"
	case ModeInterpolated:
		return "interpolated"
	case ModeReliable:
		return "reliable"
	case ModeLatestOnly:
		return "latest-only"
	case ModeOnChange:
		return "on-change"
	case ModeOwnerOnly:
		return "owner-only"
	}
	return fmt.Sprintf("SyncMode(%d)", uint8(m))
}

// Unreliable reports whether the mode is carried in unreliable world snapshots.
func (m SyncMode) Unreliable() bool { return m != ModeReliable }

// Type describes a registered entity type.
type Type struct {
	// ID is the wire identifier of the type.
	ID sim.EntityTypeID
	// Name is a unique human-readable name.
	Name string
	// Mode is the synchronisation mode.
	Mode SyncMode
	// Delta is the delta codec; nil disables delta compression for the type.
	Delta DeltaCodec
}

// Registry holds the registered entity types. Register all types before
// starting the server or client; lookups are then safe for concurrent use.
type Registry struct {
	byID   map[sim.EntityTypeID]Type
	byName map[string]sim.EntityTypeID
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{byID: map[sim.EntityTypeID]Type{}, byName: map[string]sim.EntityTypeID{}}
}

// Register adds t and returns an error if its id or name is invalid or taken.
func (r *Registry) Register(t Type) error {
	switch {
	case t.ID == 0:
		return fmt.Errorf("replication: entity type id 0 is reserved")
	case t.Name == "":
		return fmt.Errorf("replication: entity type name is required")
	case t.Mode < ModePredictedOwner || t.Mode > ModeOwnerOnly:
		return fmt.Errorf("replication: invalid sync mode %d", t.Mode)
	}
	if _, ok := r.byID[t.ID]; ok {
		return fmt.Errorf("replication: entity type id %d already registered", t.ID)
	}
	if _, ok := r.byName[t.Name]; ok {
		return fmt.Errorf("replication: entity type %q already registered", t.Name)
	}
	r.byID[t.ID] = t
	r.byName[t.Name] = t.ID
	return nil
}

// Type returns the type with id and whether it exists.
func (r *Registry) Type(id sim.EntityTypeID) (Type, bool) {
	t, ok := r.byID[id]
	return t, ok
}

// Lookup returns the type named name and whether it exists.
func (r *Registry) Lookup(name string) (Type, bool) {
	id, ok := r.byName[name]
	if !ok {
		return Type{}, false
	}
	return r.byID[id], true
}

// Entity is a server-side replicated entity.
type Entity struct {
	// ID is the unique entity id.
	ID sim.EntityID
	// Type is the entity type id.
	Type sim.EntityTypeID
	// World is the world containing the entity.
	World sim.WorldID
	// Owner is the owning player, or 0 for server-owned entities.
	Owner sim.PlayerID
	// State is the latest encoded replicated state.
	State []byte
	// SpawnTick is the tick the entity was spawned.
	SpawnTick sim.Tick
	// Teleport marks a discontinuity in the latest state.
	Teleport bool
	// Version increases on every state change.
	Version uint64
}

// Errors returned by entity sets.
var (
	// ErrUnknownEntity is returned for an entity id that does not exist.
	ErrUnknownEntity = errors.New("replication: unknown entity")
	// ErrUnknownType is returned for an unregistered entity type.
	ErrUnknownType = errors.New("replication: unknown entity type")
)

// Set is the server's collection of live entities. It is owned by the server
// simulation goroutine and is not safe for concurrent use.
type Set struct {
	reg      *Registry
	next     sim.EntityID
	entities map[sim.EntityID]*Entity
}

// NewSet returns an empty entity set using reg for type validation.
func NewSet(reg *Registry) *Set {
	return &Set{reg: reg, next: 1, entities: map[sim.EntityID]*Entity{}}
}

// Spawn creates an entity of type typ in world owned by owner with initial
// state at tick and returns it.
func (s *Set) Spawn(typ sim.EntityTypeID, world sim.WorldID, owner sim.PlayerID, state []byte, tick sim.Tick) (*Entity, error) {
	if _, ok := s.reg.Type(typ); !ok {
		return nil, ErrUnknownType
	}
	e := &Entity{ID: s.next, Type: typ, World: world, Owner: owner, State: append([]byte(nil), state...), SpawnTick: tick, Version: 1}
	s.next++
	s.entities[e.ID] = e
	return e, nil
}

// Despawn removes entity id and returns it.
func (s *Set) Despawn(id sim.EntityID) (*Entity, error) {
	e, ok := s.entities[id]
	if !ok {
		return nil, ErrUnknownEntity
	}
	delete(s.entities, id)
	return e, nil
}

// Get returns entity id or nil.
func (s *Set) Get(id sim.EntityID) *Entity { return s.entities[id] }

// SetState replaces the state of entity id; teleport marks a discontinuity.
func (s *Set) SetState(id sim.EntityID, state []byte, teleport bool) error {
	e, ok := s.entities[id]
	if !ok {
		return ErrUnknownEntity
	}
	if string(e.State) != string(state) {
		e.State = append(e.State[:0:0], state...)
		e.Version++
	}
	e.Teleport = e.Teleport || teleport
	return nil
}

// ClearTeleports resets the teleport flags after a snapshot was generated.
func (s *Set) ClearTeleports() {
	for _, e := range s.entities {
		e.Teleport = false
	}
}

// All returns the entities ordered by id.
func (s *Set) All() []*Entity {
	out := make([]*Entity, 0, len(s.entities))
	for _, e := range s.entities {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// InWorld returns the entities of world ordered by id.
func (s *Set) InWorld(world sim.WorldID) []*Entity {
	var out []*Entity
	for _, e := range s.All() {
		if e.World == world {
			out = append(out, e)
		}
	}
	return out
}

// Len returns the number of live entities.
func (s *Set) Len() int { return len(s.entities) }
