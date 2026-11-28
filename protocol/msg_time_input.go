package protocol

import "fmt"

// TimeSyncRequest starts a clock synchronisation exchange.
//
// Payload: RequestID u64, ClientSendTimeNs i64.
type TimeSyncRequest struct {
	// RequestID identifies the exchange.
	RequestID uint64
	// ClientSendTimeNs is the client's local send time in nanoseconds.
	ClientSendTimeNs int64
}

// Type returns MsgTimeSyncRequest.
func (*TimeSyncRequest) Type() MessageType { return MsgTimeSyncRequest }

// AppendPayload appends the TIME_SYNC_REQUEST payload to b.
func (m *TimeSyncRequest) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U64(m.RequestID)
	e.I64(m.ClientSendTimeNs)
	return e.Finish()
}

// DecodePayload reads the TIME_SYNC_REQUEST payload from d.
func (m *TimeSyncRequest) DecodePayload(d *Decoder) error {
	m.RequestID = d.U64()
	m.ClientSendTimeNs = d.I64()
	return d.Err()
}

// TimeSyncResponse answers a time sync request.
//
// Payload: RequestID u64, ClientSendTimeNs i64, ServerReceiveTimeNs i64,
// ServerSendTimeNs i64, ServerTick u64, TickFraction u16.
type TimeSyncResponse struct {
	// RequestID echoes the request.
	RequestID uint64
	// ClientSendTimeNs echoes the request send time.
	ClientSendTimeNs int64
	// ServerReceiveTimeNs is the server time at which the request arrived.
	ServerReceiveTimeNs int64
	// ServerSendTimeNs is the server time at which this response was sent.
	ServerSendTimeNs int64
	// ServerTick is the current server tick at ServerSendTimeNs.
	ServerTick uint64
	// TickFraction is the elapsed fraction of ServerTick in units of 1/65536.
	TickFraction uint16
}

// Type returns MsgTimeSyncResponse.
func (*TimeSyncResponse) Type() MessageType { return MsgTimeSyncResponse }

// AppendPayload appends the TIME_SYNC_RESPONSE payload to b.
func (m *TimeSyncResponse) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U64(m.RequestID)
	e.I64(m.ClientSendTimeNs)
	e.I64(m.ServerReceiveTimeNs)
	e.I64(m.ServerSendTimeNs)
	e.U64(m.ServerTick)
	e.U16(m.TickFraction)
	return e.Finish()
}

// DecodePayload reads the TIME_SYNC_RESPONSE payload from d.
func (m *TimeSyncResponse) DecodePayload(d *Decoder) error {
	m.RequestID = d.U64()
	m.ClientSendTimeNs = d.I64()
	m.ServerReceiveTimeNs = d.I64()
	m.ServerSendTimeNs = d.I64()
	m.ServerTick = d.U64()
	m.TickFraction = d.U16()
	return d.Err()
}

// TickConfiguration announces simulation and network rates and anchors the
// server tick timeline.
//
// Payload: SimulationRateHz u16, SnapshotRateHz u16, InputRateHz u16,
// ReferenceTick u64, ReferenceTimeNs i64.
type TickConfiguration struct {
	// SimulationRateHz is the fixed simulation rate.
	SimulationRateHz uint16
	// SnapshotRateHz is the server snapshot send rate.
	SnapshotRateHz uint16
	// InputRateHz is the expected client input send rate.
	InputRateHz uint16
	// ReferenceTick is a server tick.
	ReferenceTick uint64
	// ReferenceTimeNs is the server time at which ReferenceTick started.
	ReferenceTimeNs int64
}

// Type returns MsgTickConfiguration.
func (*TickConfiguration) Type() MessageType { return MsgTickConfiguration }

// AppendPayload appends the TICK_CONFIGURATION payload to b.
func (m *TickConfiguration) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	if m.SimulationRateHz == 0 {
		e.Fail(fmt.Errorf("%w: zero simulation rate", ErrInvalidField))
	}
	e.U16(m.SimulationRateHz)
	e.U16(m.SnapshotRateHz)
	e.U16(m.InputRateHz)
	e.U64(m.ReferenceTick)
	e.I64(m.ReferenceTimeNs)
	return e.Finish()
}

// DecodePayload reads the TICK_CONFIGURATION payload from d.
func (m *TickConfiguration) DecodePayload(d *Decoder) error {
	m.SimulationRateHz = d.U16()
	m.SnapshotRateHz = d.U16()
	m.InputRateHz = d.U16()
	m.ReferenceTick = d.U64()
	m.ReferenceTimeNs = d.I64()
	if d.Err() == nil && m.SimulationRateHz == 0 {
		d.Fail(fmt.Errorf("%w: zero simulation rate", ErrMalformed))
	}
	return d.Err()
}

// InputCommand is the continuous input of one tick.
type InputCommand struct {
	// Tick is the simulation tick the input applies to.
	Tick uint64
	// Data is the game-encoded input.
	Data []byte
}

// InputCommands carries continuous input for one or more ticks. Senders
// normally include the newest tick plus redundant historical ticks; ticks
// need not be contiguous or ordered.
//
// Payload: LastSnapshotTick u64, Count u16, then Count x (Tick u64, Data blob).
type InputCommands struct {
	// LastSnapshotTick is the newest world snapshot tick the client received.
	LastSnapshotTick uint64
	// Commands holds the per-tick inputs.
	Commands []InputCommand
}

// Type returns MsgInputCommands.
func (*InputCommands) Type() MessageType { return MsgInputCommands }

// AppendPayload appends the INPUT_COMMANDS payload to b.
func (m *InputCommands) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U64(m.LastSnapshotTick)
	e.Count(len(m.Commands))
	for i := range m.Commands {
		e.U64(m.Commands[i].Tick)
		e.Blob(m.Commands[i].Data)
	}
	return e.Finish()
}

// DecodePayload reads the INPUT_COMMANDS payload from d.
func (m *InputCommands) DecodePayload(d *Decoder) error {
	m.LastSnapshotTick = d.U64()
	n := d.Count(12)
	m.Commands = nil
	if n > 0 {
		m.Commands = make([]InputCommand, n)
		for i := range m.Commands {
			m.Commands[i].Tick = d.U64()
			m.Commands[i].Data = d.Blob()
		}
	}
	return d.Err()
}

// InputEvent is a discrete input event.
type InputEvent struct {
	// EventID uniquely identifies the event within the session.
	EventID uint64
	// Kind is the application event kind.
	Kind uint16
	// TargetTick is the tick the event should execute at.
	TargetTick uint64
	// ExpireTick is the last tick at which the event may still execute.
	ExpireTick uint64
	// Data is the game-encoded event.
	Data []byte
}

// InputEvents carries discrete input events.
//
// Payload: Count u16, then Count x (EventID u64, Kind u16, TargetTick u64,
// ExpireTick u64, Data blob).
type InputEvents struct {
	// Events holds the events.
	Events []InputEvent
}

// Type returns MsgInputEvents.
func (*InputEvents) Type() MessageType { return MsgInputEvents }

// AppendPayload appends the INPUT_EVENTS payload to b.
func (m *InputEvents) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.Count(len(m.Events))
	for i := range m.Events {
		ev := &m.Events[i]
		e.U64(ev.EventID)
		e.U16(ev.Kind)
		e.U64(ev.TargetTick)
		e.U64(ev.ExpireTick)
		e.Blob(ev.Data)
	}
	return e.Finish()
}

// DecodePayload reads the INPUT_EVENTS payload from d.
func (m *InputEvents) DecodePayload(d *Decoder) error {
	n := d.Count(30)
	m.Events = nil
	if n > 0 {
		m.Events = make([]InputEvent, n)
		for i := range m.Events {
			ev := &m.Events[i]
			ev.EventID = d.U64()
			ev.Kind = d.U16()
			ev.TargetTick = d.U64()
			ev.ExpireTick = d.U64()
			ev.Data = d.Blob()
		}
	}
	return d.Err()
}

// EventStatus is the processing state of an input event on the server.
type EventStatus uint8

// Input event statuses. Receipt, acceptance and execution are distinct
// rungs of the acknowledgment ladder.
const (
	// EventReceived means the event was decoded but not yet validated.
	EventReceived EventStatus = 1
	// EventAccepted means the event was validated and buffered for execution.
	EventAccepted EventStatus = 2
	// EventExecuted means the event executed at the reported tick.
	EventExecuted EventStatus = 3
	// EventRejected means the event was refused.
	EventRejected EventStatus = 4
	// EventExpired means the event's expire tick passed before execution.
	EventExpired EventStatus = 5
	// EventDuplicate means the event id was already seen.
	EventDuplicate EventStatus = 6
)

// Valid reports whether s is a defined status.
func (s EventStatus) Valid() bool { return s >= EventReceived && s <= EventDuplicate }

// EventAck is the status of one input event.
type EventAck struct {
	// EventID identifies the event.
	EventID uint64
	// Status is the processing state.
	Status EventStatus
	// Tick is the execution tick for EventExecuted, otherwise the relevant server tick.
	Tick uint64
	// Reason is an application reason code for EventRejected.
	Reason uint16
}

// InputAcknowledgment reports input receipt, acceptance and execution.
//
// Payload: ServerTick u64, HighestContiguousTick u64, HighestReceivedTick u64,
// BufferAhead i16, Count u16, then Count x (EventID u64, Status u8,
// Tick u64, Reason u16).
type InputAcknowledgment struct {
	// ServerTick is the server tick when the acknowledgment was generated.
	ServerTick uint64
	// HighestContiguousTick is the highest tick T such that continuous input for every tick up to T was received.
	HighestContiguousTick uint64
	// HighestReceivedTick is the highest continuous-input tick received.
	HighestReceivedTick uint64
	// BufferAhead is HighestReceivedTick minus ServerTick, saturated to int16.
	BufferAhead int16
	// Events holds per-event statuses.
	Events []EventAck
}

// Type returns MsgInputAcknowledgment.
func (*InputAcknowledgment) Type() MessageType { return MsgInputAcknowledgment }

// AppendPayload appends the INPUT_ACKNOWLEDGMENT payload to b.
func (m *InputAcknowledgment) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U64(m.ServerTick)
	e.U64(m.HighestContiguousTick)
	e.U64(m.HighestReceivedTick)
	e.I16(m.BufferAhead)
	e.Count(len(m.Events))
	for i := range m.Events {
		a := &m.Events[i]
		if !a.Status.Valid() {
			e.Fail(fmt.Errorf("%w: event status %d", ErrInvalidField, a.Status))
		}
		e.U64(a.EventID)
		e.U8(uint8(a.Status))
		e.U64(a.Tick)
		e.U16(a.Reason)
	}
	return e.Finish()
}

// DecodePayload reads the INPUT_ACKNOWLEDGMENT payload from d.
func (m *InputAcknowledgment) DecodePayload(d *Decoder) error {
	m.ServerTick = d.U64()
	m.HighestContiguousTick = d.U64()
	m.HighestReceivedTick = d.U64()
	m.BufferAhead = d.I16()
	n := d.Count(19)
	m.Events = nil
	if n > 0 {
		m.Events = make([]EventAck, n)
		for i := range m.Events {
			a := &m.Events[i]
			a.EventID = d.U64()
			a.Status = EventStatus(d.U8())
			a.Tick = d.U64()
			a.Reason = d.U16()
			if d.Err() == nil && !a.Status.Valid() {
				d.Fail(fmt.Errorf("%w: event status %d", ErrMalformed, a.Status))
			}
		}
	}
	return d.Err()
}
