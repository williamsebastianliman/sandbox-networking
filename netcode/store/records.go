package store

import (
	"context"
	"encoding/binary"
	"fmt"
	"sort"
	"unicode/utf8"
)

// Inventory maps item identifiers to non-negative quantities.
type Inventory struct {
	// Items holds the quantity of each item.
	Items map[string]int64
}

// NewInventory returns an empty inventory.
func NewInventory() Inventory { return Inventory{Items: make(map[string]int64)} }

// Clone returns an independent copy of the inventory.
func (inv Inventory) Clone() Inventory {
	out := NewInventory()
	for k, v := range inv.Items {
		out.Items[k] = v
	}
	return out
}

// Count returns the quantity of item.
func (inv Inventory) Count(item string) int64 { return inv.Items[item] }

// Add changes the quantity of item by delta and returns an error if the
// result would be negative.
func (inv *Inventory) Add(item string, delta int64) error {
	if inv.Items == nil {
		inv.Items = make(map[string]int64)
	}
	n := inv.Items[item] + delta
	if n < 0 {
		return fmt.Errorf("store: insufficient %q: have %d, need %d", item, inv.Items[item], -delta)
	}
	if n == 0 {
		delete(inv.Items, item)
	} else {
		inv.Items[item] = n
	}
	return nil
}

// MarshalBinary encodes the inventory deterministically.
func (inv Inventory) MarshalBinary() ([]byte, error) {
	keys := make([]string, 0, len(inv.Items))
	for k := range inv.Items {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	b := binary.BigEndian.AppendUint32(nil, uint32(len(keys)))
	for _, k := range keys {
		if len(k) > 0xFFFF {
			return nil, fmt.Errorf("store: item id too long")
		}
		b = binary.BigEndian.AppendUint16(b, uint16(len(k)))
		b = append(b, k...)
		b = binary.BigEndian.AppendUint64(b, uint64(inv.Items[k]))
	}
	return b, nil
}

// UnmarshalBinary decodes an inventory produced by MarshalBinary.
func (inv *Inventory) UnmarshalBinary(b []byte) error {
	if len(b) < 4 {
		return ErrCorrupt
	}
	n := binary.BigEndian.Uint32(b)
	b = b[4:]
	if uint64(n) > uint64(len(b))/10 {
		return ErrCorrupt
	}
	items := make(map[string]int64, n)
	for i := uint32(0); i < n; i++ {
		if len(b) < 2 {
			return ErrCorrupt
		}
		kl := int(binary.BigEndian.Uint16(b))
		b = b[2:]
		if len(b) < kl+8 {
			return ErrCorrupt
		}
		k := string(b[:kl])
		v := int64(binary.BigEndian.Uint64(b[kl:]))
		b = b[kl+8:]
		if v < 0 || !utf8.ValidString(k) {
			return ErrCorrupt
		}
		items[k] = v
	}
	if len(b) != 0 {
		return ErrCorrupt
	}
	inv.Items = items
	return nil
}

// TransactionStatus is the final outcome of a recorded transaction.
type TransactionStatus uint8

// Transaction statuses.
const (
	// TransactionCommitted means the transaction's effects were applied.
	TransactionCommitted TransactionStatus = iota + 1
	// TransactionRejected means the transaction was refused without effects.
	TransactionRejected
)

// TransactionRecord is the idempotency record of a processed request.
type TransactionRecord struct {
	// ID is the idempotency key.
	ID string
	// Kind is the handler name.
	Kind string
	// Status is the final outcome.
	Status TransactionStatus
	// Tick is the authoritative tick at which the outcome was decided.
	Tick uint64
	// Reason explains a rejection.
	Reason string
	// Result is the handler's response payload.
	Result []byte
}

// MarshalBinary encodes the record.
func (r TransactionRecord) MarshalBinary() ([]byte, error) {
	if len(r.ID) > 0xFFFF || len(r.Kind) > 0xFFFF || len(r.Reason) > 0xFFFF {
		return nil, fmt.Errorf("store: transaction record field too long")
	}
	b := make([]byte, 0, 32+len(r.ID)+len(r.Kind)+len(r.Reason)+len(r.Result))
	b = appendStr(b, r.ID)
	b = appendStr(b, r.Kind)
	b = append(b, byte(r.Status))
	b = binary.BigEndian.AppendUint64(b, r.Tick)
	b = appendStr(b, r.Reason)
	b = binary.BigEndian.AppendUint32(b, uint32(len(r.Result)))
	b = append(b, r.Result...)
	return b, nil
}

// UnmarshalBinary decodes a record produced by MarshalBinary.
func (r *TransactionRecord) UnmarshalBinary(b []byte) error {
	var ok bool
	var out TransactionRecord
	if out.ID, b, ok = readStr(b); !ok {
		return ErrCorrupt
	}
	if out.Kind, b, ok = readStr(b); !ok {
		return ErrCorrupt
	}
	if len(b) < 9 {
		return ErrCorrupt
	}
	out.Status = TransactionStatus(b[0])
	out.Tick = binary.BigEndian.Uint64(b[1:])
	b = b[9:]
	if out.Status != TransactionCommitted && out.Status != TransactionRejected {
		return ErrCorrupt
	}
	if out.Reason, b, ok = readStr(b); !ok {
		return ErrCorrupt
	}
	if len(b) < 4 {
		return ErrCorrupt
	}
	n := binary.BigEndian.Uint32(b)
	b = b[4:]
	if uint64(n) != uint64(len(b)) {
		return ErrCorrupt
	}
	out.Result = clone(b)
	*r = out
	return nil
}

// appendStr appends a u16-length-prefixed string.
func appendStr(b []byte, s string) []byte {
	b = binary.BigEndian.AppendUint16(b, uint16(len(s)))
	return append(b, s...)
}

// readStr reads a u16-length-prefixed UTF-8 string and returns it, the
// remaining bytes and whether decoding succeeded.
func readStr(b []byte) (string, []byte, bool) {
	if len(b) < 2 {
		return "", b, false
	}
	n := int(binary.BigEndian.Uint16(b))
	if len(b) < 2+n {
		return "", b, false
	}
	s := string(b[2 : 2+n])
	if !utf8.ValidString(s) {
		return "", b, false
	}
	return s, b[2+n:], true
}

// LoadInventory returns the inventory of owner, or an empty one if absent.
func LoadInventory(tx Tx, owner string) (Inventory, error) {
	b, ok, err := tx.Get(InventoryKey(owner))
	if err != nil || !ok {
		return NewInventory(), err
	}
	var inv Inventory
	if err := inv.UnmarshalBinary(b); err != nil {
		return NewInventory(), err
	}
	return inv, nil
}

// SaveInventory stores the inventory of owner.
func SaveInventory(tx Tx, owner string, inv Inventory) error {
	b, err := inv.MarshalBinary()
	if err != nil {
		return err
	}
	return tx.Put(InventoryKey(owner), b)
}

// LoadTransaction returns the transaction record id and whether it exists.
func LoadTransaction(tx Tx, id string) (TransactionRecord, bool, error) {
	b, ok, err := tx.Get(TransactionKey(id))
	if err != nil || !ok {
		return TransactionRecord{}, false, err
	}
	var r TransactionRecord
	if err := r.UnmarshalBinary(b); err != nil {
		return TransactionRecord{}, false, err
	}
	return r, true, nil
}

// SaveTransaction stores a transaction record under its ID.
func SaveTransaction(tx Tx, r TransactionRecord) error {
	b, err := r.MarshalBinary()
	if err != nil {
		return err
	}
	return tx.Put(TransactionKey(r.ID), b)
}

// PlayerStore persists opaque player state.
type PlayerStore interface {
	// LoadPlayer returns the state of player id and whether it exists.
	LoadPlayer(ctx context.Context, id string) ([]byte, bool, error)
	// SavePlayer stores the state of player id.
	SavePlayer(ctx context.Context, id string, data []byte) error
}

// WorldStore persists opaque world state.
type WorldStore interface {
	// LoadWorld returns the state of world and whether it exists.
	LoadWorld(ctx context.Context, world uint32) ([]byte, bool, error)
	// SaveWorld stores the state of world.
	SaveWorld(ctx context.Context, world uint32, data []byte) error
}

// RegionStore persists opaque region state.
type RegionStore interface {
	// LoadRegion returns the state of a region and whether it exists.
	LoadRegion(ctx context.Context, world uint32, region uint64) ([]byte, bool, error)
	// SaveRegion stores the state of a region.
	SaveRegion(ctx context.Context, world uint32, region uint64, data []byte) error
}

// InventoryStore persists inventories.
type InventoryStore interface {
	// LoadInventory returns the inventory of owner.
	LoadInventory(ctx context.Context, owner string) (Inventory, error)
	// SaveInventory stores the inventory of owner.
	SaveInventory(ctx context.Context, owner string, inv Inventory) error
}

// TransactionStore persists transaction records.
type TransactionStore interface {
	// LoadTransaction returns the record id and whether it exists.
	LoadTransaction(ctx context.Context, id string) (TransactionRecord, bool, error)
	// SaveTransaction stores a record.
	SaveTransaction(ctx context.Context, r TransactionRecord) error
}

// Repository implements every typed store interface on top of a Store, one
// transaction per call.
type Repository struct {
	// Store is the underlying transactional store.
	Store Store
}

// LoadPlayer returns the state of player id and whether it exists.
func (r Repository) LoadPlayer(ctx context.Context, id string) (data []byte, ok bool, err error) {
	err = r.Store.View(ctx, func(tx Tx) error { data, ok, err = tx.Get(PlayerKey(id)); return err })
	return
}

// SavePlayer stores the state of player id.
func (r Repository) SavePlayer(ctx context.Context, id string, data []byte) error {
	return r.Store.Update(ctx, func(tx Tx) error { return tx.Put(PlayerKey(id), data) })
}

// LoadWorld returns the state of world and whether it exists.
func (r Repository) LoadWorld(ctx context.Context, world uint32) (data []byte, ok bool, err error) {
	err = r.Store.View(ctx, func(tx Tx) error { data, ok, err = tx.Get(WorldKey(world)); return err })
	return
}

// SaveWorld stores the state of world.
func (r Repository) SaveWorld(ctx context.Context, world uint32, data []byte) error {
	return r.Store.Update(ctx, func(tx Tx) error { return tx.Put(WorldKey(world), data) })
}

// LoadRegion returns the state of a region and whether it exists.
func (r Repository) LoadRegion(ctx context.Context, world uint32, region uint64) (data []byte, ok bool, err error) {
	err = r.Store.View(ctx, func(tx Tx) error { data, ok, err = tx.Get(RegionKey(world, region)); return err })
	return
}

// SaveRegion stores the state of a region.
func (r Repository) SaveRegion(ctx context.Context, world uint32, region uint64, data []byte) error {
	return r.Store.Update(ctx, func(tx Tx) error { return tx.Put(RegionKey(world, region), data) })
}

// LoadInventory returns the inventory of owner.
func (r Repository) LoadInventory(ctx context.Context, owner string) (inv Inventory, err error) {
	err = r.Store.View(ctx, func(tx Tx) error { inv, err = LoadInventory(tx, owner); return err })
	return
}

// SaveInventory stores the inventory of owner.
func (r Repository) SaveInventory(ctx context.Context, owner string, inv Inventory) error {
	return r.Store.Update(ctx, func(tx Tx) error { return SaveInventory(tx, owner, inv) })
}

// LoadTransaction returns the record id and whether it exists.
func (r Repository) LoadTransaction(ctx context.Context, id string) (rec TransactionRecord, ok bool, err error) {
	err = r.Store.View(ctx, func(tx Tx) error { rec, ok, err = LoadTransaction(tx, id); return err })
	return
}

// SaveTransaction stores a record.
func (r Repository) SaveTransaction(ctx context.Context, rec TransactionRecord) error {
	return r.Store.Update(ctx, func(tx Tx) error { return SaveTransaction(tx, rec) })
}
