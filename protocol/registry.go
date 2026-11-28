package protocol

import (
	"fmt"
	"sync"
)

// UnknownPolicy selects how a decoder treats unregistered message types.
type UnknownPolicy uint8

// Unknown message type policies.
const (
	// UnknownReject fails decoding with ErrUnknownMessageType.
	UnknownReject UnknownPolicy = iota
	// UnknownSkip decodes the header and returns a Packet with a nil Message.
	UnknownSkip
	// UnknownDeliverRaw returns the payload as a *RawMessage.
	UnknownDeliverRaw
)

// Constructor returns a new zero message of a registered type.
type Constructor func() Message

// Registry maps message types to constructors. It is safe for concurrent use.
type Registry struct {
	mu      sync.RWMutex
	ctors   map[MessageType]Constructor
	unknown UnknownPolicy
}

// NewRegistry returns a registry with every built-in message type registered
// and UnknownReject as policy.
func NewRegistry() *Registry {
	r := &Registry{ctors: make(map[MessageType]Constructor, 64)}
	for t, c := range builtinConstructors {
		r.ctors[t] = c
	}
	return r
}

// Register registers ctor for application type t. t must be in the
// application range and not yet registered, and ctor().Type() must equal t.
// It returns ErrTypeReserved or ErrTypeRegistered on violation.
func (r *Registry) Register(t MessageType, ctor Constructor) error {
	if !t.IsApplication() {
		return fmt.Errorf("%w: %s", ErrTypeReserved, t)
	}
	if ctor == nil {
		return fmt.Errorf("%w: nil constructor for %s", ErrInvalidField, t)
	}
	if got := ctor().Type(); got != t {
		return fmt.Errorf("%w: constructor for %s produces %s", ErrInvalidField, t, got)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.ctors[t]; ok {
		return fmt.Errorf("%w: %s", ErrTypeRegistered, t)
	}
	r.ctors[t] = ctor
	return nil
}

// RegisterRaw registers application type t so that it decodes as a
// *RawMessage holding the opaque payload.
func (r *Registry) RegisterRaw(t MessageType) error {
	return r.Register(t, func() Message { return &RawMessage{MsgType: t} })
}

// New returns a new message of type t and whether t is registered.
func (r *Registry) New(t MessageType) (Message, bool) {
	r.mu.RLock()
	c, ok := r.ctors[t]
	r.mu.RUnlock()
	if !ok {
		return nil, false
	}
	return c(), true
}

// Registered reports whether t has a constructor.
func (r *Registry) Registered(t MessageType) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.ctors[t]
	return ok
}

// SetUnknownPolicy sets the policy for unregistered types.
func (r *Registry) SetUnknownPolicy(p UnknownPolicy) {
	r.mu.Lock()
	r.unknown = p
	r.mu.Unlock()
}

// UnknownPolicy returns the policy for unregistered types.
func (r *Registry) UnknownPolicy() UnknownPolicy {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.unknown
}

// Clone returns an independent copy of r.
func (r *Registry) Clone() *Registry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	c := &Registry{ctors: make(map[MessageType]Constructor, len(r.ctors)), unknown: r.unknown}
	for t, f := range r.ctors {
		c.ctors[t] = f
	}
	return c
}

// RawMessage is an opaque message whose payload is kept as bytes. It serves
// application types registered with RegisterRaw and unknown types under
// UnknownDeliverRaw.
type RawMessage struct {
	// MsgType is the message type code.
	MsgType MessageType
	// Payload is the raw payload.
	Payload []byte
}

// Type returns m.MsgType.
func (m *RawMessage) Type() MessageType { return m.MsgType }

// AppendPayload appends the raw payload to b.
func (m *RawMessage) AppendPayload(b []byte) ([]byte, error) { return append(b, m.Payload...), nil }

// DecodePayload copies the remaining input into m.Payload.
func (m *RawMessage) DecodePayload(d *Decoder) error {
	m.Payload = d.Rest()
	return d.Err()
}

var builtinConstructors = map[MessageType]Constructor{
	MsgConnect:                func() Message { return &Connect{} },
	MsgConnectAccept:          func() Message { return &ConnectAccept{} },
	MsgConnectReject:          func() Message { return &ConnectReject{} },
	MsgUDPBind:                func() Message { return &UDPBind{} },
	MsgUDPBindAck:             func() Message { return &UDPBindAck{} },
	MsgDisconnect:             func() Message { return &Disconnect{} },
	MsgHeartbeat:              func() Message { return &Heartbeat{} },
	MsgHeartbeatAck:           func() Message { return &HeartbeatAck{} },
	MsgUDPBindChallenge:       func() Message { return &UDPBindChallenge{} },
	MsgTimeSyncRequest:        func() Message { return &TimeSyncRequest{} },
	MsgTimeSyncResponse:       func() Message { return &TimeSyncResponse{} },
	MsgTickConfiguration:      func() Message { return &TickConfiguration{} },
	MsgInputCommands:          func() Message { return &InputCommands{} },
	MsgInputEvents:            func() Message { return &InputEvents{} },
	MsgInputAcknowledgment:    func() Message { return &InputAcknowledgment{} },
	MsgEntitySpawn:            func() Message { return &EntitySpawn{} },
	MsgEntityDespawn:          func() Message { return &EntityDespawn{} },
	MsgEntitySnapshot:         func() Message { return &EntitySnapshot{} },
	MsgWorldSnapshot:          func() Message { return &WorldSnapshot{} },
	MsgSnapshotAcknowledgment: func() Message { return &SnapshotAcknowledgment{} },
	MsgWorldJoin:              func() Message { return &WorldJoin{} },
	MsgWorldJoinAccept:        func() Message { return &WorldJoinAccept{} },
	MsgWorldLeave:             func() Message { return &WorldLeave{} },
	MsgWorldMetadata:          func() Message { return &WorldMetadata{} },
	MsgRegionSubscribe:        func() Message { return &RegionSubscribe{} },
	MsgRegionUnsubscribe:      func() Message { return &RegionUnsubscribe{} },
	MsgRegionSnapshot:         func() Message { return &RegionSnapshot{} },
	MsgRegionPatch:            func() Message { return &RegionPatch{} },
	MsgWorldJoinReject:        func() Message { return &WorldJoinReject{} },
	MsgInteractionRequest:     func() Message { return &InteractionRequest{} },
	MsgInteractionResult:      func() Message { return &InteractionResult{} },
	MsgTransactionRequest:     func() Message { return &TransactionRequest{} },
	MsgTransactionResult:      func() Message { return &TransactionResult{} },
	MsgStateResyncRequest:     func() Message { return &StateResyncRequest{} },
	MsgRegionResyncRequest:    func() Message { return &RegionResyncRequest{} },
	MsgError:                  func() Message { return &ErrorMessage{} },
}
