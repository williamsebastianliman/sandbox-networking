package interaction

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/store"
	"github.com/williamsebastianliman/sandbox-networking/netcode/world"
)

type blocks struct{ cells map[byte]byte }

// ApplyPatch sets cell p[0] to p[1]; setting an empty cell to empty fails.
func (b *blocks) ApplyPatch(p []byte) error {
	if len(p) != 2 {
		return fmt.Errorf("bad patch")
	}
	if p[1] == 0 {
		if _, ok := b.cells[p[0]]; !ok {
			return fmt.Errorf("cell %d already empty", p[0])
		}
		delete(b.cells, p[0])
		return nil
	}
	b.cells[p[0]] = p[1]
	return nil
}

// Clone returns a deep copy.
func (b *blocks) Clone() world.Region {
	n := &blocks{cells: map[byte]byte{}}
	for k, v := range b.cells {
		n.cells[k] = v
	}
	return n
}

// MarshalBinary encodes the cells.
func (b *blocks) MarshalBinary() ([]byte, error) {
	var out []byte
	for i := 0; i < 256; i++ {
		if v, ok := b.cells[byte(i)]; ok {
			out = append(out, byte(i), v)
		}
	}
	return out, nil
}

// breakBlock removes the block at cell Data[0] and grants one item of it.
func breakBlock(c *Context) ([]byte, error) {
	if len(c.Request.Data) != 1 {
		return nil, Reject("malformed")
	}
	cell := c.Request.Data[0]
	r, _ := c.Region(1).(*blocks)
	kind, ok := r.cells[cell]
	if !ok {
		return nil, Reject("no block at %d", cell)
	}
	owner := fmt.Sprint(c.Request.Player)
	inv, err := c.Inventory(owner)
	if err != nil {
		return nil, err
	}
	if err := inv.Add(fmt.Sprintf("block-%d", kind), 1); err != nil {
		return nil, err
	}
	if err := c.SaveInventory(owner, inv); err != nil {
		return nil, err
	}
	if err := c.PatchRegion(1, []byte{cell, 0}); err != nil {
		return nil, err
	}
	return []byte{kind}, nil
}

// setup returns a processor over st with one world containing cells 1..3.
func setup(t *testing.T, st store.Store) (*Processor, *world.World) {
	t.Helper()
	w, _ := world.New(world.Config{ID: 1})
	_ = w.AddRegion(1, &blocks{cells: map[byte]byte{1: 7, 2: 7, 3: 9}})
	p, err := New(Config{Store: st, Worlds: func(id sim.WorldID) *world.World {
		if id == 1 {
			return w
		}
		return nil
	}, PersistRegions: true, RecordsPerPlayer: 4})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Register("break_object", HandlerFunc(breakBlock), nil); err != nil {
		t.Fatal(err)
	}
	return p, w
}

// inventoryCount returns the quantity of item owned by player 5.
func inventoryCount(t *testing.T, st store.Store, item string) int64 {
	inv, err := store.Repository{Store: st}.LoadInventory(context.Background(), "5")
	if err != nil {
		t.Fatal(err)
	}
	return inv.Count(item)
}

func TestBreakBlockGrantsItemAtomicallyAndOnce(t *testing.T) {
	for _, name := range []string{"memory", "file"} {
		t.Run(name, func(t *testing.T) {
			var st store.Store = store.NewMemory()
			if name == "file" {
				f, err := store.OpenFile(filepath.Join(t.TempDir(), "wal"))
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				st = f
			}
			p, w := setup(t, st)
			ctx := context.Background()
			req := Request{ID: 1, Player: 5, World: 1, Kind: "break_object", Data: []byte{1}}
			res, patches := p.Process(ctx, 100, req)
			if res.Status != StatusCommitted || res.Duplicate || len(res.Data) != 1 || res.Data[0] != 7 {
				t.Fatalf("first result = %+v", res)
			}
			if len(patches) != 1 || patches[0].Tick != 100 || patches[0].Base != 1 || patches[0].Revision != 2 {
				t.Fatalf("patches = %+v", patches)
			}
			for i := 0; i < 5; i++ {
				dup, ps := p.Process(ctx, sim.Tick(101+i), req)
				if !dup.Duplicate || dup.Status != StatusCommitted || dup.Tick != 100 || len(ps) != 0 {
					t.Fatalf("duplicate %d = %+v patches %d", i, dup, len(ps))
				}
			}
			if got := inventoryCount(t, st, "block-7"); got != 1 {
				t.Fatalf("block-7 = %d, want 1", got)
			}
			if w.Revision(1) != 2 {
				t.Fatalf("region revision = %d, want 2", w.Revision(1))
			}
			stored, ok, _ := store.Repository{Store: st}.LoadRegion(ctx, 1, 1)
			live, _ := w.LiveRegion(1).MarshalBinary()
			if !ok || string(stored) != string(live) {
				t.Fatalf("persisted region %v != live %v", stored, live)
			}
			if s := p.Stats(); s.Committed != 1 || s.Duplicates != 5 {
				t.Fatalf("stats = %+v", s)
			}
		})
	}
}

func TestRejectedInteractionHasNoEffectsAndIsIdempotent(t *testing.T) {
	st := store.NewMemory()
	p, w := setup(t, st)
	ctx := context.Background()
	res, _ := p.Process(ctx, 10, Request{ID: 1, Player: 5, World: 1, Kind: "break_object", Data: []byte{42}})
	if res.Status != StatusRejected || res.Reason == "" {
		t.Fatalf("result = %+v", res)
	}
	again, _ := p.Process(ctx, 11, Request{ID: 1, Player: 5, World: 1, Kind: "break_object", Data: []byte{1}})
	if !again.Duplicate || again.Status != StatusRejected {
		t.Fatalf("retry with same id must return stored rejection: %+v", again)
	}
	if w.Revision(1) != 1 || inventoryCount(t, st, "block-7") != 0 {
		t.Fatal("rejected interaction produced effects")
	}
	unknown, _ := p.Process(ctx, 12, Request{ID: 2, Player: 5, World: 1, Kind: "nope"})
	if unknown.Status != StatusRejected {
		t.Fatalf("unknown kind = %+v", unknown)
	}
}

func TestHandlerFailureAfterWritesRollsBack(t *testing.T) {
	st := store.NewMemory()
	p, w := setup(t, st)
	boom := errors.New("boom")
	_ = p.Register("grant_then_fail", HandlerFunc(func(c *Context) ([]byte, error) {
		inv, _ := c.Inventory("5")
		_ = inv.Add("gold", 100)
		_ = c.SaveInventory("5", inv)
		_ = c.PatchRegion(1, []byte{3, 0})
		return nil, boom
	}), nil)
	_ = p.Register("grant_then_reject", HandlerFunc(func(c *Context) ([]byte, error) {
		inv, _ := c.Inventory("5")
		_ = inv.Add("gold", 100)
		_ = c.SaveInventory("5", inv)
		_ = c.PatchRegion(1, []byte{3, 0})
		return nil, Reject("changed my mind")
	}), nil)
	ctx := context.Background()
	res, _ := p.Process(ctx, 1, Request{ID: 1, Player: 5, World: 1, Kind: "grant_then_fail"})
	if res.Status != StatusError {
		t.Fatalf("result = %+v", res)
	}
	res, _ = p.Process(ctx, 2, Request{ID: 2, Player: 5, World: 1, Kind: "grant_then_reject"})
	if res.Status != StatusRejected {
		t.Fatalf("result = %+v", res)
	}
	if inventoryCount(t, st, "gold") != 0 || w.Revision(1) != 1 {
		t.Fatal("failed or rejected handler leaked effects")
	}
	if _, ok, _ := (store.Repository{Store: st}).LoadTransaction(ctx, "5/1"); ok {
		t.Fatal("internal error must not record an outcome")
	}
}

func TestPermissionCallback(t *testing.T) {
	st := store.NewMemory()
	p, w := setup(t, st)
	p.cfg.Permission = func(req Request) error {
		if req.Player == 5 {
			return fmt.Errorf("%w: banned", ErrPermission)
		}
		return nil
	}
	res, _ := p.Process(context.Background(), 1, Request{ID: 1, Player: 5, World: 1, Kind: "break_object", Data: []byte{1}})
	if res.Status != StatusRejected || w.Revision(1) != 1 {
		t.Fatalf("permission not enforced: %+v", res)
	}
}

func TestRecordRetentionIsBounded(t *testing.T) {
	st := store.NewMemory()
	p, _ := setup(t, st)
	ctx := context.Background()
	for id := uint64(1); id <= 10; id++ {
		_, _ = p.Process(ctx, sim.Tick(id), Request{ID: id, Player: 5, World: 1, Kind: "break_object", Data: []byte{42}})
	}
	if n := len(st.Keys("txn/5/")); n != 4 {
		t.Fatalf("retained records = %d, want 4", n)
	}
	res, _ := p.Process(ctx, 50, Request{ID: 3, Player: 5, World: 1, Kind: "break_object", Data: []byte{1}})
	if res.Status != StatusRejected || res.Reason != "stale request id" {
		t.Fatalf("evicted id must be rejected as stale, got %+v", res)
	}
	if p.Stats().Stale != 1 {
		t.Fatalf("stats = %+v", p.Stats())
	}
	if err := p.ForgetPlayer(ctx, 5); err != nil {
		t.Fatal(err)
	}
	if n := len(st.Keys("txn/5/")); n != 0 {
		t.Fatalf("records after ForgetPlayer = %d", n)
	}
}

func TestUnknownKindAndPermissionDenialsAreNotRecorded(t *testing.T) {
	st := store.NewMemory()
	p, _ := setup(t, st)
	p.cfg.Permission = func(req Request) error {
		if req.ID%2 == 0 {
			return fmt.Errorf("%w: even ids denied", ErrPermission)
		}
		return nil
	}
	ctx := context.Background()
	for id := uint64(1); id <= 20; id++ {
		kind := "unknown-kind"
		if id%2 == 0 {
			kind = "break_object"
		}
		res, _ := p.Process(ctx, sim.Tick(id), Request{ID: id, Player: 9, World: 1, Kind: kind, Data: []byte{1}})
		if res.Status != StatusRejected {
			t.Fatalf("request %d = %+v", id, res)
		}
	}
	if n := len(st.Keys("txn/")); n != 0 {
		t.Fatalf("%d records persisted for unknown kinds and permission denials", n)
	}
}
