package netcode

import (
	"github.com/williamsebastianliman/sandbox-networking/netcode/replication"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/world"
)

type serverOps interface {
	registerWorlds(...*world.World) error
	spawnEntity(typ sim.EntityTypeID, w sim.WorldID, owner sim.PlayerID, state []byte) (sim.EntityID, error)
	despawnEntity(id sim.EntityID) error
	setEntityState(id sim.EntityID, state []byte, teleport bool) error
	applyPatch(w sim.WorldID, region sim.RegionID, data []byte) (world.Patch, error)
	worldByID(id sim.WorldID) *world.World
	entityByID(id sim.EntityID) *replication.Entity
}

// TickContext gives game code safe access to authoritative state from the
// simulation goroutine (OnTick and Do callbacks). It is valid only during
// the callback that receives it.
type TickContext struct {
	tick sim.Tick
	srv  serverOps
}

// serverHooks returns s as the operations behind a TickContext.
func serverHooks[S any, I any](s *Server[S, I]) serverOps { return s }

// Tick returns the tick being processed.
func (t *TickContext) Tick() sim.Tick { return t.tick }

// RegisterWorlds adds worlds atomically, rejecting duplicate IDs or nonempty names.
func (t *TickContext) RegisterWorlds(worlds ...*world.World) error {
	return t.srv.registerWorlds(worlds...)
}

// SpawnEntity creates an entity of a registered type and returns its id.
func (t *TickContext) SpawnEntity(typ sim.EntityTypeID, w sim.WorldID, owner sim.PlayerID, state []byte) (sim.EntityID, error) {
	return t.srv.spawnEntity(typ, w, owner, state)
}

// DespawnEntity removes entity id and notifies every client that saw it.
func (t *TickContext) DespawnEntity(id sim.EntityID) error { return t.srv.despawnEntity(id) }

// SetEntityState replaces the replicated state of a non-player entity;
// teleport marks a discontinuity that clients must not interpolate across.
func (t *TickContext) SetEntityState(id sim.EntityID, state []byte, teleport bool) error {
	return t.srv.setEntityState(id, state, teleport)
}

// ApplyPatch applies an authoritative region patch observed from this tick
// on and sends it to every subscribed client. It returns the recorded patch.
func (t *TickContext) ApplyPatch(w sim.WorldID, region sim.RegionID, data []byte) (world.Patch, error) {
	return t.srv.applyPatch(w, region, data)
}

// World returns the registered world id, or nil.
func (t *TickContext) World(id sim.WorldID) *world.World { return t.srv.worldByID(id) }

// Entity returns entity id, or nil. The returned entity must be treated as read-only.
func (t *TickContext) Entity(id sim.EntityID) *replication.Entity { return t.srv.entityByID(id) }

// spawnEntity implements serverOps.
func (s *Server[S, I]) spawnEntity(typ sim.EntityTypeID, w sim.WorldID, owner sim.PlayerID, state []byte) (sim.EntityID, error) {
	if typ == s.cfg.PlayerType.ID {
		return 0, errPlayerType
	}
	if s.worlds[w] == nil {
		return 0, world.ErrUnknownRegion
	}
	e, err := s.ents.Spawn(typ, w, owner, state, s.tick)
	if err != nil {
		return 0, err
	}
	return e.ID, nil
}

// despawnEntity implements serverOps.
func (s *Server[S, I]) despawnEntity(id sim.EntityID) error {
	e := s.ents.Get(id)
	if e == nil {
		return replication.ErrUnknownEntity
	}
	if e.Type == s.cfg.PlayerType.ID {
		return errPlayerType
	}
	s.despawnEverywhere(id)
	return nil
}

// setEntityState implements serverOps.
func (s *Server[S, I]) setEntityState(id sim.EntityID, state []byte, teleport bool) error {
	e := s.ents.Get(id)
	if e == nil {
		return replication.ErrUnknownEntity
	}
	if e.Type == s.cfg.PlayerType.ID {
		return errPlayerType
	}
	return s.ents.SetState(id, state, teleport)
}

// applyPatch implements serverOps.
func (s *Server[S, I]) applyPatch(w sim.WorldID, region sim.RegionID, data []byte) (world.Patch, error) {
	wd := s.worlds[w]
	if wd == nil {
		return world.Patch{}, world.ErrUnknownRegion
	}
	t := s.tick + 1
	pt, err := wd.ApplyPatch(region, t, data)
	if err != nil {
		return world.Patch{}, err
	}
	s.broadcastPatches([]world.Patch{pt})
	return pt, nil
}

// worldByID implements serverOps.
func (s *Server[S, I]) worldByID(id sim.WorldID) *world.World { return s.worlds[id] }

// entityByID implements serverOps.
func (s *Server[S, I]) entityByID(id sim.EntityID) *replication.Entity { return s.ents.Get(id) }

type netcodeError string

// Error returns the error text.
func (e netcodeError) Error() string { return string(e) }

const errPlayerType = netcodeError("netcode: player entities are managed by the server")
