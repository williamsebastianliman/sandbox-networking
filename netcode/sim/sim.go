// Package sim defines the simulation contracts shared by all sandbox-netcode
// subsystems: ticks, identifiers, the Simulation interface, step context,
// one-shot events, codecs and state operations.
//
// State at tick N is the state after the step that consumed the input for
// tick N: State[N] = Step(State[N-1], Input[N], Events[N]).
package sim

import "fmt"

// Tick is an integer simulation tick number; the first simulated tick is 1.
type Tick uint64

// EntityID uniquely identifies a replicated entity; 0 means no entity.
type EntityID uint64

// EntityTypeID identifies a registered entity type; 0 is reserved.
type EntityTypeID uint16

// WorldID identifies a world; 0 is reserved.
type WorldID uint32

// RegionID identifies a game-defined spatial region inside a world.
type RegionID uint64

// PlayerID identifies a connected player by its protocol session id.
type PlayerID uint64

// EventID uniquely identifies a one-shot input event from one client; 0 is reserved.
type EventID uint64

// Phase identifies why a simulation step is executed.
type Phase uint8

// Simulation phases.
const (
	// PhaseAuthoritative is a final server-side step.
	PhaseAuthoritative Phase = iota + 1
	// PhasePredict is the first client-side prediction of a tick.
	PhasePredict
	// PhaseReplay is a client-side re-simulation during reconciliation.
	PhaseReplay
)

// String returns the phase name.
func (p Phase) String() string {
	switch p {
	case PhaseAuthoritative:
		return "authoritative"
	case PhasePredict:
		return "predict"
	case PhaseReplay:
		return "replay"
	}
	return fmt.Sprintf("Phase(%d)", uint8(p))
}

// Event is a one-shot input such as jump, attack or interact. It executes at
// most once and is never repeated by missing-input fallback.
type Event struct {
	// ID is the unique event identity.
	ID EventID
	// Kind is the game-defined event kind.
	Kind uint16
	// Tick is the target simulation tick.
	Tick Tick
	// Expire is the last tick at which the event may execute; 0 selects the default window.
	Expire Tick
	// Data is the game-defined payload.
	Data []byte
}

// Context carries per-step information to a Simulation. It is valid only
// during the Step call that receives it.
type Context struct {
	// Tick is the tick being produced.
	Tick Tick
	// DT is the fixed step length in seconds.
	DT float64
	// Phase is the reason the step is executed.
	Phase Phase
	// Entity is the simulated entity.
	Entity EntityID
	// Player is the owning player, or 0.
	Player PlayerID
	// World is the world containing the entity.
	World WorldID
	// WorldView is the game-defined world context for Tick; during replay it
	// reflects the authoritative world as of Tick.
	WorldView any
	// Missing reports that the input was synthesised by the missing-input policy.
	Missing bool

	effects *[]Effect
}

// IsReplay reports whether the step is a reconciliation replay.
func (c *Context) IsReplay() bool { return c.Phase == PhaseReplay }

// Emit records a side effect of kind with payload data. Effects emitted
// during replay are discarded.
func (c *Context) Emit(kind uint16, data []byte) {
	if c.Phase == PhaseReplay || c.effects == nil {
		return
	}
	*c.effects = append(*c.effects, Effect{Tick: c.Tick, Entity: c.Entity, Kind: kind, Data: data})
}

// SetEffectSink makes Emit append effects to dst.
func (c *Context) SetEffectSink(dst *[]Effect) { c.effects = dst }

// Effect is a side effect emitted by a simulation step.
type Effect struct {
	// Tick is the tick that emitted the effect.
	Tick Tick
	// Entity is the entity that emitted the effect.
	Entity EntityID
	// Kind is the game-defined effect kind.
	Kind uint16
	// Data is the game-defined payload.
	Data []byte
}

// Simulation is the game's deterministic per-entity step rule, shared by the
// authoritative server and the predicting client.
type Simulation[S any, I any] interface {
	// Step returns the state after applying input and events to state for
	// ctx.Tick. It must not mutate memory shared with state or retain ctx.
	Step(ctx *Context, state S, input I, events []Event) S
}

// SimulationFunc adapts a function to the Simulation interface.
type SimulationFunc[S any, I any] func(ctx *Context, state S, input I, events []Event) S

// Step calls f(ctx, state, input, events) and returns its result.
func (f SimulationFunc[S, I]) Step(ctx *Context, state S, input I, events []Event) S {
	return f(ctx, state, input, events)
}

// Codec serialises values of type T. Decode must validate untrusted input.
type Codec[T any] interface {
	// Append appends the encoding of v to dst and returns the extended slice.
	Append(dst []byte, v T) ([]byte, error)
	// Decode parses src and returns the decoded value.
	Decode(src []byte) (T, error)
}

// CodecFuncs adapts a pair of functions to the Codec interface.
type CodecFuncs[T any] struct {
	// AppendFunc implements Append.
	AppendFunc func(dst []byte, v T) ([]byte, error)
	// DecodeFunc implements Decode.
	DecodeFunc func(src []byte) (T, error)
}

// Append appends the encoding of v to dst and returns the extended slice.
func (c CodecFuncs[T]) Append(dst []byte, v T) ([]byte, error) { return c.AppendFunc(dst, v) }

// Decode parses src and returns the decoded value.
func (c CodecFuncs[T]) Decode(src []byte) (T, error) { return c.DecodeFunc(src) }

// StateOps describes how the framework copies and compares game state.
// Nil fields select defaults.
type StateOps[S any] struct {
	// Clone returns an independent deep copy; nil means plain value copy.
	Clone func(S) S
	// Error returns the difference magnitude between a predicted and an
	// authoritative state; 0 means identical.
	Error func(predicted, authoritative S) float64
	// Equal reports exact equality; used when Error is nil.
	Equal func(a, b S) bool
}

// CloneOf returns an independent copy of s.
func (ops StateOps[S]) CloneOf(s S) S {
	if ops.Clone != nil {
		return ops.Clone(s)
	}
	return s
}

// Diff returns the prediction error between predicted and authoritative,
// using Error, then Equal (0 or 1), and 0 when neither is configured.
func (ops StateOps[S]) Diff(predicted, authoritative S) float64 {
	switch {
	case ops.Error != nil:
		return ops.Error(predicted, authoritative)
	case ops.Equal != nil:
		if ops.Equal(predicted, authoritative) {
			return 0
		}
		return 1
	}
	return 0
}

// ComparableOps returns StateOps for a comparable type S using == for equality.
func ComparableOps[S comparable]() StateOps[S] {
	return StateOps[S]{Equal: func(a, b S) bool { return a == b }}
}

// MissingInputPolicy selects the server behaviour for a tick whose continuous
// input did not arrive in time.
type MissingInputPolicy uint8

// Missing-input policies.
const (
	// MissingRepeatLast reuses the last continuous input until the timeout, then neutral.
	MissingRepeatLast MissingInputPolicy = iota
	// MissingNeutral uses the neutral input.
	MissingNeutral
	// MissingCustom calls a developer-provided prediction callback.
	MissingCustom
)

// WorldTimeline provides historical authoritative world state to
// reconciliation replay.
type WorldTimeline interface {
	// BeginReplay positions the world at authoritative tick from and returns
	// its view, or an error wrapping ErrWorldHistoryUnavailable.
	BeginReplay(from Tick) (any, error)
	// ViewAt returns the world view for replaying tick t, including
	// authoritative world changes with tick <= t.
	ViewAt(t Tick) any
	// EndReplay restores the live world context.
	EndReplay()
}

// ErrWorldHistoryUnavailable reports that historical world state required for
// replay is missing.
var ErrWorldHistoryUnavailable = fmt.Errorf("sim: world history unavailable")
