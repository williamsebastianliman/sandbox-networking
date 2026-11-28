package protocol

import "fmt"

// SyncMode is the replication mode of an entity.
type SyncMode uint8

// Entity synchronisation modes. Zero is reserved and, like values above
// SyncOwnerOnly, is rejected as malformed.
const (
	// SyncPredictedOwner entities are predicted by their owner and interpolated by everyone else.
	SyncPredictedOwner SyncMode = 1
	// SyncInterpolated entities are rendered by interpolating snapshots.
	SyncInterpolated SyncMode = 2
	// SyncReliable entities send state changes over the reliable channel.
	SyncReliable SyncMode = 3
	// SyncLatestOnly entities are sent unreliably; the newest state wins and is not interpolated.
	SyncLatestOnly SyncMode = 4
	// SyncOnChange entities are sent only when they differ from the acknowledged baseline.
	SyncOnChange SyncMode = 5
	// SyncOwnerOnly entities are sent only to their owner.
	SyncOwnerOnly SyncMode = 6
)

// Valid reports whether m is a defined synchronisation mode.
func (m SyncMode) Valid() bool { return m >= SyncPredictedOwner && m <= SyncOwnerOnly }

// EntryFlags qualifies an entity state entry.
type EntryFlags uint8

// Entity state entry flags.
const (
	// EntryFull marks a complete state that needs no baseline.
	EntryFull EntryFlags = 1 << 0
	// EntryDelta marks a state encoded against the snapshot baseline.
	EntryDelta EntryFlags = 1 << 1
	// EntryTeleport marks a discontinuity; receivers must not interpolate across it.
	EntryTeleport EntryFlags = 1 << 2
	// EntryRemoved marks an entity leaving the receiver's interest set.
	EntryRemoved EntryFlags = 1 << 3
	// EntryReservedMask covers the bits that must be zero.
	EntryReservedMask EntryFlags = 0xF0
)

// validate reports an error for reserved bits or for both full and delta set.
func (f EntryFlags) validate(base error) error {
	if f&EntryReservedMask != 0 {
		return fmt.Errorf("%w: reserved entry flag bits 0x%02x", base, uint8(f))
	}
	if f.Has(EntryFull | EntryDelta) {
		return fmt.Errorf("%w: entry flagged both full and delta", base)
	}
	return nil
}

// Has reports whether all bits of g are set in f.
func (f EntryFlags) Has(g EntryFlags) bool { return f&g == g }

// EntitySpawn creates an entity on the receiver.
//
// Payload: EntityID u64, TypeID u16, WorldID u32, OwnerID u64, SyncMode u8,
// Tick u64, State blob.
type EntitySpawn struct {
	// EntityID identifies the entity.
	EntityID uint64
	// TypeID is the application entity type.
	TypeID uint16
	// WorldID is the world containing the entity.
	WorldID uint32
	// OwnerID is the owning player id, 0 for server-owned entities.
	OwnerID uint64
	// SyncMode is the replication mode.
	SyncMode SyncMode
	// Tick is the tick at which the entity exists with State.
	Tick uint64
	// State is the game-encoded full initial state.
	State []byte
}

// Type returns MsgEntitySpawn.
func (*EntitySpawn) Type() MessageType { return MsgEntitySpawn }

// AppendPayload appends the ENTITY_SPAWN payload to b.
func (m *EntitySpawn) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	if !m.SyncMode.Valid() {
		e.Fail(fmt.Errorf("%w: sync mode %d", ErrInvalidField, m.SyncMode))
	}
	e.U64(m.EntityID)
	e.U16(m.TypeID)
	e.U32(m.WorldID)
	e.U64(m.OwnerID)
	e.U8(uint8(m.SyncMode))
	e.U64(m.Tick)
	e.Blob(m.State)
	return e.Finish()
}

// DecodePayload reads the ENTITY_SPAWN payload from d.
func (m *EntitySpawn) DecodePayload(d *Decoder) error {
	m.EntityID = d.U64()
	m.TypeID = d.U16()
	m.WorldID = d.U32()
	m.OwnerID = d.U64()
	m.SyncMode = SyncMode(d.U8())
	m.Tick = d.U64()
	m.State = d.Blob()
	if d.Err() == nil && !m.SyncMode.Valid() {
		d.Fail(fmt.Errorf("%w: sync mode %d", ErrMalformed, m.SyncMode))
	}
	return d.Err()
}

// EntityDespawn removes an entity on the receiver.
//
// Payload: EntityID u64, Tick u64, Reason u16.
type EntityDespawn struct {
	// EntityID identifies the entity.
	EntityID uint64
	// Tick is the first tick at which the entity no longer exists.
	Tick uint64
	// Reason is an application reason code.
	Reason uint16
}

// Type returns MsgEntityDespawn.
func (*EntityDespawn) Type() MessageType { return MsgEntityDespawn }

// AppendPayload appends the ENTITY_DESPAWN payload to b.
func (m *EntityDespawn) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U64(m.EntityID)
	e.U64(m.Tick)
	e.U16(m.Reason)
	return e.Finish()
}

// DecodePayload reads the ENTITY_DESPAWN payload from d.
func (m *EntityDespawn) DecodePayload(d *Decoder) error {
	m.EntityID = d.U64()
	m.Tick = d.U64()
	m.Reason = d.U16()
	return d.Err()
}

// EntitySnapshot carries the state of a single entity.
//
// Payload: WorldID u32, EntityID u64, TypeID u16, Tick u64, BaselineTick u64,
// Flags u8, State blob.
type EntitySnapshot struct {
	// WorldID is the world containing the entity.
	WorldID uint32
	// EntityID identifies the entity.
	EntityID uint64
	// TypeID is the application entity type.
	TypeID uint16
	// Tick is the tick the state belongs to.
	Tick uint64
	// BaselineTick is the delta baseline tick; 0 means a full state.
	BaselineTick uint64
	// Flags qualifies the state.
	Flags EntryFlags
	// State is the game-encoded state.
	State []byte
}

// Type returns MsgEntitySnapshot.
func (*EntitySnapshot) Type() MessageType { return MsgEntitySnapshot }

// AppendPayload appends the ENTITY_SNAPSHOT payload to b.
func (m *EntitySnapshot) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	if err := m.Flags.validate(ErrInvalidField); err != nil {
		e.Fail(err)
	}
	e.U32(m.WorldID)
	e.U64(m.EntityID)
	e.U16(m.TypeID)
	e.U64(m.Tick)
	e.U64(m.BaselineTick)
	e.U8(uint8(m.Flags))
	e.Blob(m.State)
	return e.Finish()
}

// DecodePayload reads the ENTITY_SNAPSHOT payload from d.
func (m *EntitySnapshot) DecodePayload(d *Decoder) error {
	m.WorldID = d.U32()
	m.EntityID = d.U64()
	m.TypeID = d.U16()
	m.Tick = d.U64()
	m.BaselineTick = d.U64()
	m.Flags = EntryFlags(d.U8())
	m.State = d.Blob()
	if d.Err() == nil {
		if err := m.Flags.validate(ErrMalformed); err != nil {
			d.Fail(err)
		}
	}
	return d.Err()
}

// RegionRevision names a region at a revision.
type RegionRevision struct {
	// Region is the region id.
	Region uint64
	// Revision is the region revision.
	Revision uint64
}

// EntityEntry is one entity state inside a WORLD_SNAPSHOT.
type EntityEntry struct {
	// EntityID identifies the entity.
	EntityID uint64
	// TypeID is the application entity type.
	TypeID uint16
	// Flags qualifies the state.
	Flags EntryFlags
	// State is the game-encoded state, full or delta against the baseline.
	State []byte
}

// WorldSnapshot carries the state of many entities of one world at one
// tick. A tick whose entries do not fit one datagram is split into PartCount
// parts sharing World, Tick and BaselineTick.
//
// Payload: WorldID u32, Tick u64, BaselineTick u64, PartIndex u16,
// PartCount u16, LastProcessedInputTick u64, RegionDepCount u16, then
// RegionDepCount x (RegionID u64, Revision u64), EntryCount u16, then
// EntryCount x (EntityID u64, TypeID u16, Flags u8, State blob).
type WorldSnapshot struct {
	// WorldID is the world.
	WorldID uint32
	// Tick is the tick the snapshot belongs to.
	Tick uint64
	// BaselineTick is the acknowledged baseline the deltas refer to; 0 means full.
	BaselineTick uint64
	// PartIndex is the zero-based index of this part.
	PartIndex uint16
	// PartCount is the number of parts for this tick; at least 1.
	PartCount uint16
	// LastProcessedInputTick is the newest input tick of the receiving owner the server has executed.
	LastProcessedInputTick uint64
	// RegionDeps lists the authoritative region revisions the receiving owner's
	// simulation could depend on at Tick. Receivers must not reconcile against
	// the snapshot until they hold at least these revisions.
	RegionDeps []RegionRevision
	// Entries holds the entity states.
	Entries []EntityEntry
}

// Type returns MsgWorldSnapshot.
func (*WorldSnapshot) Type() MessageType { return MsgWorldSnapshot }

// AppendPayload appends the WORLD_SNAPSHOT payload to b.
func (m *WorldSnapshot) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	if m.PartCount == 0 || m.PartIndex >= m.PartCount {
		e.Fail(fmt.Errorf("%w: part %d of %d", ErrInvalidField, m.PartIndex, m.PartCount))
	}
	e.U32(m.WorldID)
	e.U64(m.Tick)
	e.U64(m.BaselineTick)
	e.U16(m.PartIndex)
	e.U16(m.PartCount)
	e.U64(m.LastProcessedInputTick)
	e.Count(len(m.RegionDeps))
	for _, r := range m.RegionDeps {
		e.U64(r.Region)
		e.U64(r.Revision)
	}
	e.Count(len(m.Entries))
	for i := range m.Entries {
		en := &m.Entries[i]
		if err := en.Flags.validate(ErrInvalidField); err != nil {
			e.Fail(err)
		}
		e.U64(en.EntityID)
		e.U16(en.TypeID)
		e.U8(uint8(en.Flags))
		e.Blob(en.State)
	}
	return e.Finish()
}

// DecodePayload reads the WORLD_SNAPSHOT payload from d.
func (m *WorldSnapshot) DecodePayload(d *Decoder) error {
	m.WorldID = d.U32()
	m.Tick = d.U64()
	m.BaselineTick = d.U64()
	m.PartIndex = d.U16()
	m.PartCount = d.U16()
	m.LastProcessedInputTick = d.U64()
	if d.Err() == nil && (m.PartCount == 0 || m.PartIndex >= m.PartCount) {
		d.Fail(fmt.Errorf("%w: part %d of %d", ErrMalformed, m.PartIndex, m.PartCount))
	}
	n := d.Count(16)
	m.RegionDeps = nil
	if n > 0 {
		m.RegionDeps = make([]RegionRevision, n)
		for i := range m.RegionDeps {
			m.RegionDeps[i].Region = d.U64()
			m.RegionDeps[i].Revision = d.U64()
		}
	}
	n = d.Count(15)
	m.Entries = nil
	if n > 0 {
		m.Entries = make([]EntityEntry, n)
		for i := range m.Entries {
			en := &m.Entries[i]
			en.EntityID = d.U64()
			en.TypeID = d.U16()
			en.Flags = EntryFlags(d.U8())
			en.State = d.Blob()
			if d.Err() == nil {
				if err := en.Flags.validate(ErrMalformed); err != nil {
					d.Fail(err)
				}
			}
		}
	}
	return d.Err()
}

// SnapshotAcknowledgment acknowledges a world snapshot tick so it can serve
// as a delta baseline.
//
// Payload: WorldID u32, Tick u64.
type SnapshotAcknowledgment struct {
	// WorldID is the world.
	WorldID uint32
	// Tick is the fully received snapshot tick.
	Tick uint64
}

// Type returns MsgSnapshotAcknowledgment.
func (*SnapshotAcknowledgment) Type() MessageType { return MsgSnapshotAcknowledgment }

// AppendPayload appends the SNAPSHOT_ACKNOWLEDGMENT payload to b.
func (m *SnapshotAcknowledgment) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U32(m.WorldID)
	e.U64(m.Tick)
	return e.Finish()
}

// DecodePayload reads the SNAPSHOT_ACKNOWLEDGMENT payload from d.
func (m *SnapshotAcknowledgment) DecodePayload(d *Decoder) error {
	m.WorldID = d.U32()
	m.Tick = d.U64()
	return d.Err()
}
