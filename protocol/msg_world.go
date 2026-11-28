package protocol

import "fmt"

// WorldJoin requests entry into a world.
//
// Payload: RequestID u64, WorldID u32, Name string (empty when unused).
type WorldJoin struct {
	// RequestID identifies the request.
	RequestID uint64
	// WorldID is the requested world; 0 lets the server choose.
	WorldID uint32
	// Name is an optional world name.
	Name string
}

// Type returns MsgWorldJoin.
func (*WorldJoin) Type() MessageType { return MsgWorldJoin }

// AppendPayload appends the WORLD_JOIN payload to b.
func (m *WorldJoin) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U64(m.RequestID)
	e.U32(m.WorldID)
	e.String(m.Name)
	return e.Finish()
}

// DecodePayload reads the WORLD_JOIN payload from d.
func (m *WorldJoin) DecodePayload(d *Decoder) error {
	m.RequestID = d.U64()
	m.WorldID = d.U32()
	m.Name = d.String()
	return d.Err()
}

// WorldJoinAccept grants entry into a world.
//
// Payload: RequestID u64, WorldID u32, PlayerEntityID u64, ServerTick u64,
// Metadata blob.
type WorldJoinAccept struct {
	// RequestID echoes the request.
	RequestID uint64
	// WorldID is the joined world.
	WorldID uint32
	// PlayerEntityID is the entity controlled by the player.
	PlayerEntityID uint64
	// ServerTick is the server tick at acceptance.
	ServerTick uint64
	// Metadata is game-encoded world metadata.
	Metadata []byte
}

// Type returns MsgWorldJoinAccept.
func (*WorldJoinAccept) Type() MessageType { return MsgWorldJoinAccept }

// AppendPayload appends the WORLD_JOIN_ACCEPT payload to b.
func (m *WorldJoinAccept) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U64(m.RequestID)
	e.U32(m.WorldID)
	e.U64(m.PlayerEntityID)
	e.U64(m.ServerTick)
	e.Blob(m.Metadata)
	return e.Finish()
}

// DecodePayload reads the WORLD_JOIN_ACCEPT payload from d.
func (m *WorldJoinAccept) DecodePayload(d *Decoder) error {
	m.RequestID = d.U64()
	m.WorldID = d.U32()
	m.PlayerEntityID = d.U64()
	m.ServerTick = d.U64()
	m.Metadata = d.Blob()
	return d.Err()
}

// WorldJoinReject refuses entry into a world.
//
// Payload: RequestID u64, WorldID u32, Reason u16, Message string.
type WorldJoinReject struct {
	// RequestID echoes the request.
	RequestID uint64
	// WorldID is the requested world.
	WorldID uint32
	// Reason is an application reason code.
	Reason uint16
	// Message is a human-readable explanation.
	Message string
}

// Type returns MsgWorldJoinReject.
func (*WorldJoinReject) Type() MessageType { return MsgWorldJoinReject }

// AppendPayload appends the WORLD_JOIN_REJECT payload to b.
func (m *WorldJoinReject) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U64(m.RequestID)
	e.U32(m.WorldID)
	e.U16(m.Reason)
	e.String(m.Message)
	return e.Finish()
}

// DecodePayload reads the WORLD_JOIN_REJECT payload from d.
func (m *WorldJoinReject) DecodePayload(d *Decoder) error {
	m.RequestID = d.U64()
	m.WorldID = d.U32()
	m.Reason = d.U16()
	m.Message = d.String()
	return d.Err()
}

// WorldLeave leaves a world (client) or announces removal from it (server).
//
// Payload: WorldID u32, Reason u16.
type WorldLeave struct {
	// WorldID is the world.
	WorldID uint32
	// Reason is an application reason code.
	Reason uint16
}

// Type returns MsgWorldLeave.
func (*WorldLeave) Type() MessageType { return MsgWorldLeave }

// AppendPayload appends the WORLD_LEAVE payload to b.
func (m *WorldLeave) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U32(m.WorldID)
	e.U16(m.Reason)
	return e.Finish()
}

// DecodePayload reads the WORLD_LEAVE payload from d.
func (m *WorldLeave) DecodePayload(d *Decoder) error {
	m.WorldID = d.U32()
	m.Reason = d.U16()
	return d.Err()
}

// WorldMetadata carries versioned world metadata.
//
// Payload: WorldID u32, Revision u64, Data blob.
type WorldMetadata struct {
	// WorldID is the world.
	WorldID uint32
	// Revision is the metadata revision.
	Revision uint64
	// Data is game-encoded metadata.
	Data []byte
}

// Type returns MsgWorldMetadata.
func (*WorldMetadata) Type() MessageType { return MsgWorldMetadata }

// AppendPayload appends the WORLD_METADATA payload to b.
func (m *WorldMetadata) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U32(m.WorldID)
	e.U64(m.Revision)
	e.Blob(m.Data)
	return e.Finish()
}

// DecodePayload reads the WORLD_METADATA payload from d.
func (m *WorldMetadata) DecodePayload(d *Decoder) error {
	m.WorldID = d.U32()
	m.Revision = d.U64()
	m.Data = d.Blob()
	return d.Err()
}

// RegionSubscribe subscribes to regions, reporting the revision already held
// for each so the server can answer with patches instead of snapshots.
//
// Payload: WorldID u32, Count u16, then Count x (RegionID u64,
// KnownRevision u64 where 0 means none).
type RegionSubscribe struct {
	// WorldID is the world.
	WorldID uint32
	// Regions lists the regions with the revision already known.
	Regions []RegionRevision
}

// Type returns MsgRegionSubscribe.
func (*RegionSubscribe) Type() MessageType { return MsgRegionSubscribe }

// AppendPayload appends the REGION_SUBSCRIBE payload to b.
func (m *RegionSubscribe) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U32(m.WorldID)
	e.Count(len(m.Regions))
	for _, r := range m.Regions {
		e.U64(r.Region)
		e.U64(r.Revision)
	}
	return e.Finish()
}

// DecodePayload reads the REGION_SUBSCRIBE payload from d.
func (m *RegionSubscribe) DecodePayload(d *Decoder) error {
	m.WorldID = d.U32()
	n := d.Count(16)
	m.Regions = nil
	if n > 0 {
		m.Regions = make([]RegionRevision, n)
		for i := range m.Regions {
			m.Regions[i].Region = d.U64()
			m.Regions[i].Revision = d.U64()
		}
	}
	return d.Err()
}

// RegionUnsubscribe unsubscribes from regions.
//
// Payload: WorldID u32, Count u16, then Count x RegionID u64.
type RegionUnsubscribe struct {
	// WorldID is the world.
	WorldID uint32
	// Regions lists the region ids.
	Regions []uint64
}

// Type returns MsgRegionUnsubscribe.
func (*RegionUnsubscribe) Type() MessageType { return MsgRegionUnsubscribe }

// AppendPayload appends the REGION_UNSUBSCRIBE payload to b.
func (m *RegionUnsubscribe) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U32(m.WorldID)
	e.Count(len(m.Regions))
	for _, r := range m.Regions {
		e.U64(r)
	}
	return e.Finish()
}

// DecodePayload reads the REGION_UNSUBSCRIBE payload from d.
func (m *RegionUnsubscribe) DecodePayload(d *Decoder) error {
	m.WorldID = d.U32()
	n := d.Count(8)
	m.Regions = nil
	if n > 0 {
		m.Regions = make([]uint64, n)
		for i := range m.Regions {
			m.Regions[i] = d.U64()
		}
	}
	return d.Err()
}

// RegionSnapshot carries a complete region at a revision.
//
// Payload: WorldID u32, RegionID u64, Revision u64, Tick u64, Data blob.
type RegionSnapshot struct {
	// WorldID is the world.
	WorldID uint32
	// RegionID is the region.
	RegionID uint64
	// Revision is the region revision the data represents.
	Revision uint64
	// Tick is the authoritative tick at which Revision became current.
	Tick uint64
	// Data is game-encoded region content.
	Data []byte
}

// Type returns MsgRegionSnapshot.
func (*RegionSnapshot) Type() MessageType { return MsgRegionSnapshot }

// AppendPayload appends the REGION_SNAPSHOT payload to b.
func (m *RegionSnapshot) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U32(m.WorldID)
	e.U64(m.RegionID)
	e.U64(m.Revision)
	e.U64(m.Tick)
	e.Blob(m.Data)
	return e.Finish()
}

// DecodePayload reads the REGION_SNAPSHOT payload from d.
func (m *RegionSnapshot) DecodePayload(d *Decoder) error {
	m.WorldID = d.U32()
	m.RegionID = d.U64()
	m.Revision = d.U64()
	m.Tick = d.U64()
	m.Data = d.Blob()
	return d.Err()
}

// PatchStatus classifies a region patch against the receiver's revision.
type PatchStatus uint8

// Region patch classifications.
const (
	// PatchApplicable means BaseRevision equals the known revision.
	PatchApplicable PatchStatus = iota
	// PatchGap means BaseRevision is ahead of the known revision; intermediate patches are missing.
	PatchGap
	// PatchStale means NewRevision is not ahead of the known revision; the patch is already applied.
	PatchStale
	// PatchConflict means the patch straddles the known revision and cannot be applied.
	PatchConflict
)

// RegionPatch carries an incremental region change from BaseRevision to
// NewRevision. Tick is the authoritative tick whose simulation first observes
// the change: the patch is applied before stepping Tick.
//
// Payload: WorldID u32, RegionID u64, BaseRevision u64, NewRevision u64,
// Tick u64, Data blob. NewRevision must be greater than BaseRevision.
type RegionPatch struct {
	// WorldID is the world.
	WorldID uint32
	// RegionID is the region.
	RegionID uint64
	// BaseRevision is the revision the patch applies to.
	BaseRevision uint64
	// NewRevision is the revision after applying the patch.
	NewRevision uint64
	// Tick is the first tick whose simulation observes the change.
	Tick uint64
	// Data is the game-encoded patch.
	Data []byte
}

// Type returns MsgRegionPatch.
func (*RegionPatch) Type() MessageType { return MsgRegionPatch }

// Classify reports how the patch relates to the receiver's known revision.
func (m *RegionPatch) Classify(known uint64) PatchStatus {
	switch {
	case m.BaseRevision == known:
		return PatchApplicable
	case m.NewRevision <= known:
		return PatchStale
	case m.BaseRevision > known:
		return PatchGap
	default:
		return PatchConflict
	}
}

// AppendPayload appends the REGION_PATCH payload to b.
func (m *RegionPatch) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	if m.NewRevision <= m.BaseRevision {
		e.Fail(fmt.Errorf("%w: new revision %d not after base %d", ErrInvalidField, m.NewRevision, m.BaseRevision))
	}
	e.U32(m.WorldID)
	e.U64(m.RegionID)
	e.U64(m.BaseRevision)
	e.U64(m.NewRevision)
	e.U64(m.Tick)
	e.Blob(m.Data)
	return e.Finish()
}

// DecodePayload reads the REGION_PATCH payload from d.
func (m *RegionPatch) DecodePayload(d *Decoder) error {
	m.WorldID = d.U32()
	m.RegionID = d.U64()
	m.BaseRevision = d.U64()
	m.NewRevision = d.U64()
	m.Tick = d.U64()
	m.Data = d.Blob()
	if d.Err() == nil && m.NewRevision <= m.BaseRevision {
		d.Fail(fmt.Errorf("%w: new revision %d not after base %d", ErrMalformed, m.NewRevision, m.BaseRevision))
	}
	return d.Err()
}
