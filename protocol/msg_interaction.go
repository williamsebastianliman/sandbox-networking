package protocol

import "fmt"

// ResultStatus is the outcome of an interaction or transaction.
type ResultStatus uint8

// Interaction and transaction outcomes.
const (
	// ResultCommitted means the request was applied at CommittedTick.
	ResultCommitted ResultStatus = 1
	// ResultRejected means the request was refused without effect.
	ResultRejected ResultStatus = 2
	// ResultDuplicate means the request id was already processed; the original outcome stands.
	ResultDuplicate ResultStatus = 3
	// ResultError means processing failed without effect.
	ResultError ResultStatus = 4
)

// Valid reports whether s is a defined status.
func (s ResultStatus) Valid() bool { return s >= ResultCommitted && s <= ResultError }

// requestBody is the shared layout of INTERACTION_REQUEST and TRANSACTION_REQUEST.
type requestBody struct {
	id    uint64
	world uint32
	tick  uint64
	kind  string
	data  []byte
}

// appendRequest appends the shared request layout.
func appendRequest(b []byte, r requestBody) ([]byte, error) {
	e := NewEncoder(b)
	e.U64(r.id)
	e.U32(r.world)
	e.U64(r.tick)
	e.String(r.kind)
	e.Blob(r.data)
	return e.Finish()
}

// decodeRequest reads the shared request layout.
func decodeRequest(d *Decoder) requestBody {
	var r requestBody
	r.id = d.U64()
	r.world = d.U32()
	r.tick = d.U64()
	r.kind = d.String()
	r.data = d.Blob()
	return r
}

// resultBody is the shared layout of INTERACTION_RESULT and TRANSACTION_RESULT.
type resultBody struct {
	id         uint64
	status     ResultStatus
	tick       uint64
	reasonCode uint16
	reason     string
	data       []byte
}

// appendResult appends the shared result layout.
func appendResult(b []byte, r resultBody) ([]byte, error) {
	e := NewEncoder(b)
	if !r.status.Valid() {
		e.Fail(fmt.Errorf("%w: result status %d", ErrInvalidField, r.status))
	}
	e.U64(r.id)
	e.U8(uint8(r.status))
	e.U64(r.tick)
	e.U16(r.reasonCode)
	e.String(r.reason)
	e.Blob(r.data)
	return e.Finish()
}

// decodeResult reads the shared result layout.
func decodeResult(d *Decoder) resultBody {
	var r resultBody
	r.id = d.U64()
	r.status = ResultStatus(d.U8())
	r.tick = d.U64()
	r.reasonCode = d.U16()
	r.reason = d.String()
	r.data = d.Blob()
	if d.Err() == nil && !r.status.Valid() {
		d.Fail(fmt.Errorf("%w: result status %d", ErrMalformed, r.status))
	}
	return r
}

// InteractionRequest requests an authoritative interaction.
//
// Payload: RequestID u64, WorldID u32, Tick u64, Kind string, Data blob.
type InteractionRequest struct {
	// RequestID identifies the request for idempotency.
	RequestID uint64
	// WorldID is the world.
	WorldID uint32
	// Tick is the client tick at which the interaction was issued.
	Tick uint64
	// Kind names the interaction.
	Kind string
	// Data is game-encoded interaction data.
	Data []byte
}

// Type returns MsgInteractionRequest.
func (*InteractionRequest) Type() MessageType { return MsgInteractionRequest }

// AppendPayload appends the INTERACTION_REQUEST payload to b.
func (m *InteractionRequest) AppendPayload(b []byte) ([]byte, error) {
	return appendRequest(b, requestBody{m.RequestID, m.WorldID, m.Tick, m.Kind, m.Data})
}

// DecodePayload reads the INTERACTION_REQUEST payload from d.
func (m *InteractionRequest) DecodePayload(d *Decoder) error {
	r := decodeRequest(d)
	m.RequestID, m.WorldID, m.Tick, m.Kind, m.Data = r.id, r.world, r.tick, r.kind, r.data
	return d.Err()
}

// InteractionResult reports the outcome of an interaction.
//
// Payload: RequestID u64, Status u8, CommittedTick u64, ReasonCode u16,
// Reason string, Data blob.
type InteractionResult struct {
	// RequestID echoes the request.
	RequestID uint64
	// Status is the outcome.
	Status ResultStatus
	// CommittedTick is the tick the interaction took effect at when committed.
	CommittedTick uint64
	// ReasonCode is an application reason code.
	ReasonCode uint16
	// Reason is a human-readable explanation.
	Reason string
	// Data is game-encoded result data.
	Data []byte
}

// Type returns MsgInteractionResult.
func (*InteractionResult) Type() MessageType { return MsgInteractionResult }

// AppendPayload appends the INTERACTION_RESULT payload to b.
func (m *InteractionResult) AppendPayload(b []byte) ([]byte, error) {
	return appendResult(b, resultBody{m.RequestID, m.Status, m.CommittedTick, m.ReasonCode, m.Reason, m.Data})
}

// DecodePayload reads the INTERACTION_RESULT payload from d.
func (m *InteractionResult) DecodePayload(d *Decoder) error {
	r := decodeResult(d)
	m.RequestID, m.Status, m.CommittedTick, m.ReasonCode, m.Reason, m.Data = r.id, r.status, r.tick, r.reasonCode, r.reason, r.data
	return d.Err()
}

// TransactionRequest requests an atomic transaction.
//
// Payload: TransactionID u64, WorldID u32, Tick u64, Kind string, Data blob.
type TransactionRequest struct {
	// TransactionID identifies the transaction for idempotency.
	TransactionID uint64
	// WorldID is the world.
	WorldID uint32
	// Tick is the client tick at which the transaction was issued.
	Tick uint64
	// Kind names the transaction.
	Kind string
	// Data is game-encoded transaction data.
	Data []byte
}

// Type returns MsgTransactionRequest.
func (*TransactionRequest) Type() MessageType { return MsgTransactionRequest }

// AppendPayload appends the TRANSACTION_REQUEST payload to b.
func (m *TransactionRequest) AppendPayload(b []byte) ([]byte, error) {
	return appendRequest(b, requestBody{m.TransactionID, m.WorldID, m.Tick, m.Kind, m.Data})
}

// DecodePayload reads the TRANSACTION_REQUEST payload from d.
func (m *TransactionRequest) DecodePayload(d *Decoder) error {
	r := decodeRequest(d)
	m.TransactionID, m.WorldID, m.Tick, m.Kind, m.Data = r.id, r.world, r.tick, r.kind, r.data
	return d.Err()
}

// TransactionResult reports the outcome of a transaction.
//
// Payload: TransactionID u64, Status u8, CommittedTick u64, ReasonCode u16,
// Reason string, Data blob.
type TransactionResult struct {
	// TransactionID echoes the transaction.
	TransactionID uint64
	// Status is the outcome.
	Status ResultStatus
	// CommittedTick is the tick the transaction took effect at when committed.
	CommittedTick uint64
	// ReasonCode is an application reason code.
	ReasonCode uint16
	// Reason is a human-readable explanation.
	Reason string
	// Data is game-encoded result data.
	Data []byte
}

// Type returns MsgTransactionResult.
func (*TransactionResult) Type() MessageType { return MsgTransactionResult }

// AppendPayload appends the TRANSACTION_RESULT payload to b.
func (m *TransactionResult) AppendPayload(b []byte) ([]byte, error) {
	return appendResult(b, resultBody{m.TransactionID, m.Status, m.CommittedTick, m.ReasonCode, m.Reason, m.Data})
}

// DecodePayload reads the TRANSACTION_RESULT payload from d.
func (m *TransactionResult) DecodePayload(d *Decoder) error {
	r := decodeResult(d)
	m.TransactionID, m.Status, m.CommittedTick, m.ReasonCode, m.Reason, m.Data = r.id, r.status, r.tick, r.reasonCode, r.reason, r.data
	return d.Err()
}

// StateResyncRequest asks the server for a full world state.
//
// Payload: WorldID u32, Reason u16, LastKnownTick u64.
type StateResyncRequest struct {
	// WorldID is the world.
	WorldID uint32
	// Reason is an application reason code.
	Reason uint16
	// LastKnownTick is the newest tick the requester holds consistent state for.
	LastKnownTick uint64
}

// Type returns MsgStateResyncRequest.
func (*StateResyncRequest) Type() MessageType { return MsgStateResyncRequest }

// AppendPayload appends the STATE_RESYNC_REQUEST payload to b.
func (m *StateResyncRequest) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U32(m.WorldID)
	e.U16(m.Reason)
	e.U64(m.LastKnownTick)
	return e.Finish()
}

// DecodePayload reads the STATE_RESYNC_REQUEST payload from d.
func (m *StateResyncRequest) DecodePayload(d *Decoder) error {
	m.WorldID = d.U32()
	m.Reason = d.U16()
	m.LastKnownTick = d.U64()
	return d.Err()
}

// RegionResyncRequest asks the server for a full region snapshot.
//
// Payload: WorldID u32, RegionID u64, HaveRevision u64.
type RegionResyncRequest struct {
	// WorldID is the world.
	WorldID uint32
	// RegionID is the region.
	RegionID uint64
	// HaveRevision is the revision the requester holds, 0 for none.
	HaveRevision uint64
}

// Type returns MsgRegionResyncRequest.
func (*RegionResyncRequest) Type() MessageType { return MsgRegionResyncRequest }

// AppendPayload appends the REGION_RESYNC_REQUEST payload to b.
func (m *RegionResyncRequest) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U32(m.WorldID)
	e.U64(m.RegionID)
	e.U64(m.HaveRevision)
	return e.Finish()
}

// DecodePayload reads the REGION_RESYNC_REQUEST payload from d.
func (m *RegionResyncRequest) DecodePayload(d *Decoder) error {
	m.WorldID = d.U32()
	m.RegionID = d.U64()
	m.HaveRevision = d.U64()
	return d.Err()
}

// ErrorCode classifies an ERROR message.
type ErrorCode uint16

// Error codes.
const (
	// ErrorUnspecified is an unspecified error.
	ErrorUnspecified ErrorCode = 0
	// ErrorMalformed means a received message could not be decoded.
	ErrorMalformed ErrorCode = 1
	// ErrorUnsupportedType means a received message type is not supported.
	ErrorUnsupportedType ErrorCode = 2
	// ErrorTooLarge means a received message exceeded a size limit.
	ErrorTooLarge ErrorCode = 3
	// ErrorUnauthorized means the sender lacks permission.
	ErrorUnauthorized ErrorCode = 4
	// ErrorRateLimited means the sender exceeded a rate limit.
	ErrorRateLimited ErrorCode = 5
	// ErrorInvalidState means the message is not valid in the current session state.
	ErrorInvalidState ErrorCode = 6
	// ErrorInternal means the receiver failed internally.
	ErrorInternal ErrorCode = 7
	// ErrorUnsupportedVersion means the protocol version is not supported.
	ErrorUnsupportedVersion ErrorCode = 8
	// ErrorApplicationBase is the first application-defined error code.
	ErrorApplicationBase ErrorCode = 0x8000
)

// ErrorMessage reports a protocol or application error.
//
// Payload: Code u16, RelatedType u16, RelatedSequence u32, Message string.
type ErrorMessage struct {
	// Code classifies the error.
	Code ErrorCode
	// RelatedType is the type of the offending message, 0 if none.
	RelatedType MessageType
	// RelatedSequence is the header sequence of the offending message.
	RelatedSequence uint32
	// Message is a human-readable explanation.
	Message string
}

// Type returns MsgError.
func (*ErrorMessage) Type() MessageType { return MsgError }

// AppendPayload appends the ERROR payload to b.
func (m *ErrorMessage) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U16(uint16(m.Code))
	e.U16(uint16(m.RelatedType))
	e.U32(m.RelatedSequence)
	e.String(m.Message)
	return e.Finish()
}

// DecodePayload reads the ERROR payload from d.
func (m *ErrorMessage) DecodePayload(d *Decoder) error {
	m.Code = ErrorCode(d.U16())
	m.RelatedType = MessageType(d.U16())
	m.RelatedSequence = d.U32()
	m.Message = d.String()
	return d.Err()
}
