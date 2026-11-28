// Package interaction implements authoritative, idempotent processing of
// player interactions and transactions such as breaking a block or using an
// item.
//
// Each request is identified by (player, request id). A handler runs inside a
// store transaction; its store writes, staged world region patches and the
// idempotency record commit together or not at all. Re-sent copies of a
// request return the original result without re-executing the handler.
//
// Crash-safe atomicity holds only when the configured store reports
// store.DurabilityAtomicFsync and region persistence is enabled; with the
// in-memory store, atomicity holds within the running process only.
package interaction

import (
	"context"
	"errors"
	"fmt"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/store"
	"github.com/williamsebastianliman/sandbox-networking/netcode/world"
)

// Status is the outcome of an interaction.
type Status uint8

// Interaction statuses.
const (
	// StatusCommitted means the interaction's effects were committed.
	StatusCommitted Status = iota + 1
	// StatusRejected means the interaction was refused without effects.
	StatusRejected
	// StatusError means processing failed before an outcome was recorded; the
	// request may be retried.
	StatusError
)

// String returns the status name.
func (s Status) String() string {
	switch s {
	case StatusCommitted:
		return "committed"
	case StatusRejected:
		return "rejected"
	case StatusError:
		return "error"
	}
	return fmt.Sprintf("Status(%d)", uint8(s))
}

// Request is an interaction request from a player.
type Request struct {
	// ID is the client-allocated request id, unique per player.
	ID uint64
	// Player is the requesting player.
	Player sim.PlayerID
	// World is the world in which the interaction occurs.
	World sim.WorldID
	// Tick is the client's tick when the request was issued.
	Tick sim.Tick
	// Kind is the registered handler name.
	Kind string
	// Data is the game-defined request payload.
	Data []byte
}

// Result is the outcome of a request.
type Result struct {
	// RequestID echoes Request.ID.
	RequestID uint64
	// Status is the outcome.
	Status Status
	// Duplicate reports that this is the stored outcome of an earlier copy.
	Duplicate bool
	// Tick is the authoritative tick at which the outcome was decided.
	Tick sim.Tick
	// Reason explains a rejection or error.
	Reason string
	// Data is the handler's response payload.
	Data []byte
}

// RejectError is returned by handlers to reject a request without effects.
type RejectError struct {
	// Reason is the rejection reason sent to the client.
	Reason string
}

// Error returns the rejection reason.
func (e *RejectError) Error() string { return "interaction rejected: " + e.Reason }

// Reject returns a RejectError with a formatted reason.
func Reject(format string, args ...any) error {
	return &RejectError{Reason: fmt.Sprintf(format, args...)}
}

// ErrPermission is wrapped by permission callbacks to deny a request.
var ErrPermission = errors.New("interaction: permission denied")

// Handler executes one kind of interaction.
type Handler interface {
	// Handle validates and executes the interaction described by c and
	// returns the response payload, a RejectError, or an internal error.
	Handle(c *Context) ([]byte, error)
}

// HandlerFunc adapts a function to the Handler interface.
type HandlerFunc func(c *Context) ([]byte, error)

// Handle calls f(c).
func (f HandlerFunc) Handle(c *Context) ([]byte, error) { return f(c) }

// Permission decides whether a request may run; a non-nil error rejects it.
type Permission func(req Request) error

type stagedRegion struct {
	id      sim.RegionID
	region  world.Region
	patches [][]byte
}

// Context gives a handler access to the transaction and staged world changes.
type Context struct {
	// Request is the request being processed.
	Request Request
	// Tick is the authoritative tick of processing.
	Tick sim.Tick
	// Tx is the handler's store transaction; writes commit only on success.
	Tx store.Tx
	// World is the authoritative world of the request, or nil.
	World *world.World

	staged   []*stagedRegion
	onCommit []func()
}

// Region returns region id as seen by this interaction, including patches
// staged earlier in the same interaction, or nil if unknown. The returned
// region must be treated as read-only.
func (c *Context) Region(id sim.RegionID) world.Region {
	for _, s := range c.staged {
		if s.id == id {
			return s.region
		}
	}
	if c.World == nil {
		return nil
	}
	r, _, _ := c.World.Region(id)
	return r
}

// PatchRegion stages a patch to region id. The patch is validated against a
// copy of the region immediately and applied to the live world only if the
// interaction commits. It returns an error if the region is unknown or the
// patch is invalid.
func (c *Context) PatchRegion(id sim.RegionID, patch []byte) error {
	if c.World == nil {
		return world.ErrUnknownRegion
	}
	var s *stagedRegion
	for _, x := range c.staged {
		if x.id == id {
			s = x
		}
	}
	if s == nil {
		live, _, ok := c.World.Region(id)
		if !ok {
			return world.ErrUnknownRegion
		}
		s = &stagedRegion{id: id, region: live.Clone()}
		c.staged = append(c.staged, s)
	}
	if err := s.region.ApplyPatch(patch); err != nil {
		return err
	}
	s.patches = append(s.patches, append([]byte(nil), patch...))
	return nil
}

// OnCommit registers fn to run after the interaction commits. Callbacks must
// not fail; they are intended for in-memory bookkeeping.
func (c *Context) OnCommit(fn func()) { c.onCommit = append(c.onCommit, fn) }

// Inventory loads the inventory of owner inside the transaction.
func (c *Context) Inventory(owner string) (store.Inventory, error) {
	return store.LoadInventory(c.Tx, owner)
}

// SaveInventory stores the inventory of owner inside the transaction.
func (c *Context) SaveInventory(owner string, inv store.Inventory) error {
	return store.SaveInventory(c.Tx, owner, inv)
}

// Config configures a Processor.
type Config struct {
	// Store holds idempotency records and handler state; required.
	Store store.Store
	// Worlds resolves a world id to its authoritative world; optional.
	Worlds func(sim.WorldID) *world.World
	// Permission is an optional global permission callback.
	Permission Permission
	// PersistRegions writes patched region content to the store in the same
	// transaction as the idempotency record.
	PersistRegions bool
	// RecordsPerPlayer bounds retained idempotency records per player
	// (default 1024); older request ids are rejected as stale.
	RecordsPerPlayer int
	// RecordPrefix namespaces idempotency record keys so several processors
	// can share one store.
	RecordPrefix string
}

// Stats are cumulative processor counters.
type Stats struct {
	// Committed counts committed requests.
	Committed uint64
	// Rejected counts rejected requests.
	Rejected uint64
	// Duplicates counts duplicate requests answered from records.
	Duplicates uint64
	// Errors counts requests that failed without a recorded outcome.
	Errors uint64
	// Stale counts requests rejected because their id was below the retention window.
	Stale uint64
}

type playerWindow struct {
	ids   []uint64
	floor uint64
}

// Processor executes interaction requests idempotently. It is owned by the
// server simulation goroutine and is not safe for concurrent use.
type Processor struct {
	cfg      Config
	handlers map[string]Handler
	perms    map[string]Permission
	windows  map[sim.PlayerID]*playerWindow
	stats    Stats
}

// New returns a Processor configured by cfg.
func New(cfg Config) (*Processor, error) {
	if cfg.Store == nil {
		return nil, fmt.Errorf("interaction: store is required")
	}
	if cfg.RecordsPerPlayer <= 0 {
		cfg.RecordsPerPlayer = 1024
	}
	return &Processor{cfg: cfg, handlers: map[string]Handler{}, perms: map[string]Permission{}, windows: map[sim.PlayerID]*playerWindow{}}, nil
}

// Register installs handler h for kind with an optional per-kind permission
// callback. It returns an error if kind is empty or already registered.
func (p *Processor) Register(kind string, h Handler, perm Permission) error {
	if kind == "" || h == nil {
		return fmt.Errorf("interaction: invalid registration")
	}
	if _, ok := p.handlers[kind]; ok {
		return fmt.Errorf("interaction: kind %q already registered", kind)
	}
	p.handlers[kind] = h
	if perm != nil {
		p.perms[kind] = perm
	}
	return nil
}

// Stats returns the cumulative counters.
func (p *Processor) Stats() Stats { return p.stats }

// recordID returns the idempotency key of request id from player.
func (p *Processor) recordID(player sim.PlayerID, id uint64) string {
	return fmt.Sprintf("%s%d/%d", p.cfg.RecordPrefix, player, id)
}

// Process executes req at authoritative tick and returns its result and the
// world patches applied by a committed interaction, in application order.
func (p *Processor) Process(ctx context.Context, tick sim.Tick, req Request) (Result, []world.Patch) {
	win := p.windows[req.Player]
	if win == nil {
		win = &playerWindow{}
		p.windows[req.Player] = win
	}
	if req.ID == 0 || req.ID < win.floor {
		p.stats.Stale++
		return Result{RequestID: req.ID, Status: StatusRejected, Tick: tick, Reason: "stale request id"}, nil
	}
	var (
		res      Result
		c        *Context
		evict    []uint64
		newEntry bool
	)
	key := p.recordID(req.Player, req.ID)
	err := p.cfg.Store.Update(ctx, func(tx store.Tx) error {
		res, c, evict, newEntry = Result{}, nil, nil, false
		rec, ok, err := store.LoadTransaction(tx, key)
		if err != nil {
			return err
		}
		if ok {
			res = fromRecord(req.ID, rec)
			res.Duplicate = true
			return nil
		}
		var persist bool
		res, c, persist, err = p.execute(tx, tick, req)
		if err != nil {
			return err
		}
		if !persist {
			return nil
		}
		recStatus := store.TransactionCommitted
		if res.Status == StatusRejected {
			recStatus = store.TransactionRejected
		}
		if err := store.SaveTransaction(tx, store.TransactionRecord{ID: key, Kind: req.Kind, Status: recStatus, Tick: uint64(tick), Reason: res.Reason, Result: res.Data}); err != nil {
			return err
		}
		newEntry = true
		if over := len(win.ids) + 1 - p.cfg.RecordsPerPlayer; over > 0 {
			evict = append(evict, win.ids[:over]...)
			for _, id := range evict {
				if err := tx.Delete(store.TransactionKey(p.recordID(req.Player, id))); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		p.stats.Errors++
		return Result{RequestID: req.ID, Status: StatusError, Tick: tick, Reason: err.Error()}, nil
	}
	if newEntry {
		kept := append(make([]uint64, 0, len(win.ids)-len(evict)+1), win.ids[len(evict):]...)
		win.ids = append(kept, req.ID)
		for _, id := range evict {
			if id+1 > win.floor {
				win.floor = id + 1
			}
		}
	}
	switch {
	case res.Duplicate:
		p.stats.Duplicates++
		return res, nil
	case res.Status == StatusRejected:
		p.stats.Rejected++
		return res, nil
	}
	p.stats.Committed++
	var patches []world.Patch
	if c != nil && c.World != nil {
		for _, s := range c.staged {
			for _, data := range s.patches {
				pt, err := c.World.ApplyPatch(s.id, tick, data)
				if err != nil {
					continue
				}
				patches = append(patches, pt)
			}
		}
	}
	if c != nil {
		for _, fn := range c.onCommit {
			fn()
		}
	}
	return res, patches
}

// execute runs the handler for req inside tx and returns the outcome, the
// handler context and whether the outcome must be recorded for idempotency.
// Unknown kinds and permission denials are rejected without a record. Store
// writes of a rejected handler are discarded. An internal error aborts the
// whole transaction.
func (p *Processor) execute(tx store.Tx, tick sim.Tick, req Request) (Result, *Context, bool, error) {
	res := Result{RequestID: req.ID, Tick: tick}
	h, ok := p.handlers[req.Kind]
	if !ok {
		res.Status, res.Reason = StatusRejected, "unknown interaction kind"
		return res, nil, false, nil
	}
	for _, perm := range []Permission{p.cfg.Permission, p.perms[req.Kind]} {
		if perm == nil {
			continue
		}
		if err := perm(req); err != nil {
			res.Status, res.Reason = StatusRejected, err.Error()
			return res, nil, false, nil
		}
	}
	nested := store.Begin(tx)
	c := &Context{Request: req, Tick: tick, Tx: nested.Tx()}
	if p.cfg.Worlds != nil {
		c.World = p.cfg.Worlds(req.World)
	}
	data, err := h.Handle(c)
	var rej *RejectError
	switch {
	case errors.As(err, &rej):
		nested.Discard()
		res.Status, res.Reason = StatusRejected, rej.Reason
		return res, nil, true, nil
	case err != nil:
		nested.Discard()
		return res, nil, false, err
	}
	if p.cfg.PersistRegions && c.World != nil {
		for _, s := range c.staged {
			b, err := s.region.MarshalBinary()
			if err != nil {
				nested.Discard()
				return res, nil, false, err
			}
			if err := c.Tx.Put(store.RegionKey(uint32(c.World.ID()), uint64(s.id)), b); err != nil {
				nested.Discard()
				return res, nil, false, err
			}
		}
	}
	if err := nested.Commit(); err != nil {
		return res, nil, false, err
	}
	res.Status, res.Data = StatusCommitted, data
	return res, c, true, nil
}

// ForgetPlayer deletes the retained idempotency records and in-memory
// window of player, typically after the player's session expired for good.
// It returns the store error, if any.
func (p *Processor) ForgetPlayer(ctx context.Context, player sim.PlayerID) error {
	win := p.windows[player]
	delete(p.windows, player)
	if win == nil || len(win.ids) == 0 {
		return nil
	}
	return p.cfg.Store.Update(ctx, func(tx store.Tx) error {
		for _, id := range win.ids {
			if err := tx.Delete(store.TransactionKey(p.recordID(player, id))); err != nil {
				return err
			}
		}
		return nil
	})
}

// fromRecord rebuilds a Result from a stored record.
func fromRecord(id uint64, rec store.TransactionRecord) Result {
	st := StatusCommitted
	if rec.Status == store.TransactionRejected {
		st = StatusRejected
	}
	return Result{RequestID: id, Status: st, Tick: sim.Tick(rec.Tick), Reason: rec.Reason, Data: rec.Result}
}
