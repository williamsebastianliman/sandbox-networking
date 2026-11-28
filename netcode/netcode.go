// Package netcode is a high-level multiplayer networking framework for
// sandbox MMORPGs built on sandbox-protocol.
//
// A Server runs the authoritative fixed-timestep simulation: it buffers
// player inputs per tick, applies missing-input policies, executes the
// game's Simulation, processes idempotent interactions, streams world
// regions and replicates entities to interested clients with
// delta-compressed snapshots.
//
// A Client predicts the local player with the same Simulation, sends inputs
// with redundancy, reconciles automatically against authoritative snapshots
// (replaying against historical world state), interpolates remote entities
// with an adaptive delay and exposes smoothed presentation state for any
// render rate.
//
// Both run sans-IO: network goroutines only decode and enqueue messages into
// bounded inboxes, and all simulation state is owned by the goroutine that
// calls Server.Step / Server.Run or Client.Update. Transports are attached
// through the Link interface, either over real sockets (Server.Listen,
// Client.Dial) or over a deterministic simulated network (package nettest).
package netcode

import (
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// Tick is a simulation tick number.
type Tick = sim.Tick

// EntityID identifies a replicated entity.
type EntityID = sim.EntityID

// EntityTypeID identifies a registered entity type.
type EntityTypeID = sim.EntityTypeID

// WorldID identifies a world.
type WorldID = sim.WorldID

// RegionID identifies a region within a world.
type RegionID = sim.RegionID

// PlayerID identifies a connected player.
type PlayerID = sim.PlayerID

// EventID identifies a one-shot input event.
type EventID = sim.EventID

// Event is a one-shot input event.
type Event = sim.Event

// Effect is a side effect emitted by a simulation step.
type Effect = sim.Effect

// Context is the per-step simulation context.
type Context = sim.Context

// Simulation is the game's deterministic per-entity step rule.
type Simulation[S any, I any] = sim.Simulation[S, I]

// SimulationFunc adapts a function to Simulation.
type SimulationFunc[S any, I any] = sim.SimulationFunc[S, I]

// Codec serialises game values.
type Codec[T any] = sim.Codec[T]

// StateOps copies and compares game state.
type StateOps[S any] = sim.StateOps[S]
