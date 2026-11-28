// Package store defines persistence interfaces for player, world, region,
// inventory and transaction state, with an in-memory implementation and a
// durable write-ahead-log file implementation.
//
// A Store exposes atomic read-write transactions over a namespaced key-value
// space. Typed helpers encode the well-known record kinds.
package store

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// Key is a namespaced storage key.
type Key string

// Durability describes the commit guarantees of a Store.
type Durability uint8

// Durability levels.
const (
	// DurabilityNone means committed data is lost when the process exits.
	DurabilityNone Durability = iota
	// DurabilityAtomicFsync means each committed transaction is written as a
	// single checksummed record and fsynced before Update returns; after a
	// crash either all or none of a transaction's writes are recovered.
	DurabilityAtomicFsync
)

// Errors returned by stores.
var (
	// ErrClosed is returned by operations on a closed store.
	ErrClosed = errors.New("store: closed")
	// ErrReadOnly is returned when writing inside a View transaction.
	ErrReadOnly = errors.New("store: read-only transaction")
	// ErrCorrupt is returned when persisted data cannot be decoded.
	ErrCorrupt = errors.New("store: corrupt data")
)

// Tx is a transaction over the key-value space.
type Tx interface {
	// Get returns a copy of the value stored at key and whether it exists.
	Get(key Key) ([]byte, bool, error)
	// Put stores a copy of value at key.
	Put(key Key, value []byte) error
	// Delete removes key.
	Delete(key Key) error
}

// Store is a transactional key-value store.
type Store interface {
	// View runs fn in a read-only transaction and returns its error.
	View(ctx context.Context, fn func(Tx) error) error
	// Update runs fn in a read-write transaction. All writes commit
	// atomically if fn returns nil; none are applied otherwise.
	Update(ctx context.Context, fn func(Tx) error) error
	// Durability reports the commit guarantees of the store.
	Durability() Durability
	// Close releases the store's resources.
	Close() error
}

// PlayerKey returns the key of a player's persistent state.
func PlayerKey(id string) Key { return Key("player/" + id) }

// WorldKey returns the key of a world's persistent state.
func WorldKey(world uint32) Key { return Key(fmt.Sprintf("world/%d", world)) }

// RegionKey returns the key of a region's persistent state.
func RegionKey(world uint32, region uint64) Key {
	return Key(fmt.Sprintf("region/%d/%d", world, region))
}

// InventoryKey returns the key of an owner's inventory.
func InventoryKey(owner string) Key { return Key("inventory/" + owner) }

// TransactionKey returns the key of a transaction record.
func TransactionKey(id string) Key { return Key("txn/" + id) }

type entry struct {
	value   []byte
	deleted bool
}

type overlay struct {
	parent  Tx
	writes  map[Key]entry
	order   []Key
	ro      bool
	invalid bool
}

// newOverlay returns a staging transaction reading through to parent.
func newOverlay(parent Tx, readOnly bool) *overlay {
	return &overlay{parent: parent, writes: make(map[Key]entry), ro: readOnly}
}

// Get returns the staged value for key, falling back to the parent.
func (o *overlay) Get(key Key) ([]byte, bool, error) {
	if o.invalid {
		return nil, false, ErrClosed
	}
	if e, ok := o.writes[key]; ok {
		if e.deleted {
			return nil, false, nil
		}
		return clone(e.value), true, nil
	}
	return o.parent.Get(key)
}

// Put stages a copy of value at key.
func (o *overlay) Put(key Key, value []byte) error {
	if o.invalid {
		return ErrClosed
	}
	if o.ro {
		return ErrReadOnly
	}
	o.stage(key, entry{value: clone(value)})
	return nil
}

// Delete stages the removal of key.
func (o *overlay) Delete(key Key) error {
	if o.invalid {
		return ErrClosed
	}
	if o.ro {
		return ErrReadOnly
	}
	o.stage(key, entry{deleted: true})
	return nil
}

// stage records write e for key preserving first-write order.
func (o *overlay) stage(key Key, e entry) {
	if _, ok := o.writes[key]; !ok {
		o.order = append(o.order, key)
	}
	o.writes[key] = e
}

// mergeInto applies the staged writes to dst in order.
func (o *overlay) mergeInto(dst Tx) error {
	for _, k := range o.order {
		e := o.writes[k]
		var err error
		if e.deleted {
			err = dst.Delete(k)
		} else {
			err = dst.Put(k, e.value)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Nested is a child transaction whose writes reach its parent only on Commit.
type Nested struct{ o *overlay }

// Begin returns a nested transaction staged on top of parent.
func Begin(parent Tx) *Nested { return &Nested{o: newOverlay(parent, false)} }

// Tx returns the nested transaction handle.
func (n *Nested) Tx() Tx { return n.o }

// Commit merges the staged writes into the parent and invalidates the
// nested transaction. It returns the first write error.
func (n *Nested) Commit() error {
	if n.o.invalid {
		return ErrClosed
	}
	err := n.o.mergeInto(n.o.parent)
	n.o.invalid = true
	return err
}

// Discard drops the staged writes and invalidates the nested transaction.
func (n *Nested) Discard() { n.o.invalid = true }

// clone returns an independent copy of b, preserving nil.
func clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

type baseTx struct{ m map[Key][]byte }

// Get returns a copy of the committed value for key.
func (b baseTx) Get(key Key) ([]byte, bool, error) {
	v, ok := b.m[key]
	if !ok {
		return nil, false, nil
	}
	return clone(v), true, nil
}

// Put is not supported on the committed view.
func (b baseTx) Put(Key, []byte) error { return ErrReadOnly }

// Delete is not supported on the committed view.
func (b baseTx) Delete(Key) error { return ErrReadOnly }

// Memory is an in-memory Store with atomic transactions and no durability.
type Memory struct {
	writeMu sync.Mutex
	mu      sync.RWMutex
	data    map[Key][]byte
	closed  bool
	commit  func(writes []walEntry) error
}

// NewMemory returns an empty in-memory store.
func NewMemory() *Memory { return &Memory{data: make(map[Key][]byte)} }

// View runs fn in a read-only transaction over the committed state.
func (m *Memory) View(ctx context.Context, fn func(Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return ErrClosed
	}
	o := newOverlay(baseTx{m.data}, true)
	err := fn(o)
	o.invalid = true
	return err
}

// Update runs fn in a read-write transaction and commits its writes
// atomically when fn returns nil.
func (m *Memory) Update(ctx context.Context, fn func(Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	m.mu.RLock()
	closed := m.closed
	m.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	o := newOverlay(baseTx{m.data}, false)
	err := fn(o)
	o.invalid = true
	if err != nil {
		return err
	}
	if len(o.order) == 0 {
		return nil
	}
	writes := make([]walEntry, 0, len(o.order))
	for _, k := range o.order {
		e := o.writes[k]
		writes = append(writes, walEntry{key: k, value: e.value, deleted: e.deleted})
	}
	if m.commit != nil {
		if err := m.commit(writes); err != nil {
			return err
		}
	}
	m.mu.Lock()
	m.apply(writes)
	m.mu.Unlock()
	return nil
}

// apply writes entries into the committed map; the caller holds m.mu.
func (m *Memory) apply(writes []walEntry) {
	for _, w := range writes {
		if w.deleted {
			delete(m.data, w.key)
		} else {
			m.data[w.key] = w.value
		}
	}
}

// Keys returns the committed keys with the given prefix in sorted order.
func (m *Memory) Keys(prefix string) []Key {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []Key
	for k := range m.data {
		if len(k) >= len(prefix) && string(k[:len(prefix)]) == prefix {
			out = append(out, k)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// Durability reports DurabilityNone.
func (m *Memory) Durability() Durability { return DurabilityNone }

// Close marks the store closed.
func (m *Memory) Close() error {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	return nil
}
