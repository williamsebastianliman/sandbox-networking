package protocol

import (
	"fmt"
	"sync"
)

// SessionState is a state of the session lifecycle.
type SessionState uint8

// Session lifecycle states.
const (
	// StateIdle is the initial state before any transport exists.
	StateIdle SessionState = iota
	// StateConnecting means the reliable transport is being established.
	StateConnecting
	// StateHandshaking means CONNECT was sent (client) or received (server).
	StateHandshaking
	// StateConnected means the handshake completed; the reliable channel is usable.
	StateConnected
	// StateBindingUDP means a UDP association is being established.
	StateBindingUDP
	// StateActive means both the reliable and the UDP channel are usable.
	StateActive
	// StateResuming means the transport was lost and the session awaits resumption.
	StateResuming
	// StateClosing means a graceful shutdown is in progress.
	StateClosing
	// StateClosed is the terminal state.
	StateClosed
)

var stateNames = [...]string{"idle", "connecting", "handshaking", "connected", "binding-udp", "active", "resuming", "closing", "closed"}

// String returns the state name.
func (s SessionState) String() string {
	if int(s) < len(stateNames) {
		return stateNames[s]
	}
	return fmt.Sprintf("state(%d)", uint8(s))
}

var transitions = map[SessionState][]SessionState{
	StateIdle:        {StateConnecting, StateClosed},
	StateConnecting:  {StateHandshaking, StateClosing, StateClosed},
	StateHandshaking: {StateConnected, StateClosing, StateClosed},
	StateConnected:   {StateBindingUDP, StateActive, StateResuming, StateClosing, StateClosed},
	StateBindingUDP:  {StateActive, StateConnected, StateResuming, StateClosing, StateClosed},
	StateActive:      {StateBindingUDP, StateResuming, StateClosing, StateClosed},
	StateResuming:    {StateConnecting, StateHandshaking, StateConnected, StateClosing, StateClosed},
	StateClosing:     {StateClosed},
	StateClosed:      {},
}

// CanTransition reports whether the lifecycle allows moving from s to to.
func (s SessionState) CanTransition(to SessionState) bool {
	for _, t := range transitions[s] {
		if t == to {
			return true
		}
	}
	return false
}

// Usable reports whether messages may be sent in state s.
func (s SessionState) Usable() bool {
	return s == StateConnected || s == StateBindingUDP || s == StateActive
}

// StateMachine holds a session state and enforces valid transitions. It
// performs no I/O and is safe for concurrent use.
type StateMachine struct {
	mu    sync.Mutex
	state SessionState
}

// NewStateMachine returns a machine in StateIdle.
func NewStateMachine() *StateMachine { return &StateMachine{} }

// State returns the current state.
func (m *StateMachine) State() SessionState {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state
}

// Transition moves to state to. It returns an error wrapping
// ErrInvalidTransition when the move is not allowed; the state is unchanged.
func (m *StateMachine) Transition(to SessionState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.state.CanTransition(to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, m.state, to)
	}
	m.state = to
	return nil
}

// TransitionFrom moves to state to only when the current state is one of
// from. It returns the previous state and an error wrapping
// ErrInvalidTransition otherwise.
func (m *StateMachine) TransitionFrom(to SessionState, from ...SessionState) (SessionState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	prev := m.state
	ok := false
	for _, f := range from {
		if f == prev {
			ok = true
			break
		}
	}
	if !ok || !prev.CanTransition(to) {
		return prev, fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, prev, to)
	}
	m.state = to
	return prev, nil
}

// Close moves to StateClosed from any non-closed state and reports whether
// the state changed.
func (m *StateMachine) Close() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state == StateClosed {
		return false
	}
	m.state = StateClosed
	return true
}
