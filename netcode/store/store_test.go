package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

var errAbort = errors.New("abort")

// testAtomicity verifies that a failed Update applies no writes and a
// successful one applies all of them.
func testAtomicity(t *testing.T, s Store) {
	ctx := context.Background()
	if err := s.Update(ctx, func(tx Tx) error {
		inv := NewInventory()
		if err := inv.Add("dirt", 3); err != nil {
			return err
		}
		if err := SaveInventory(tx, "alice", inv); err != nil {
			return err
		}
		return tx.Put(RegionKey(1, 7), []byte{1, 2, 3})
	}); err != nil {
		t.Fatal(err)
	}
	err := s.Update(ctx, func(tx Tx) error {
		inv, err := LoadInventory(tx, "alice")
		if err != nil {
			return err
		}
		if err := inv.Add("dirt", 10); err != nil {
			return err
		}
		if err := SaveInventory(tx, "alice", inv); err != nil {
			return err
		}
		if err := tx.Delete(RegionKey(1, 7)); err != nil {
			return err
		}
		got, _ := LoadInventory(tx, "alice")
		if got.Count("dirt") != 13 {
			t.Errorf("read-your-writes: got %d", got.Count("dirt"))
		}
		return errAbort
	})
	if !errors.Is(err, errAbort) {
		t.Fatalf("Update error = %v", err)
	}
	if err := s.View(ctx, func(tx Tx) error {
		inv, err := LoadInventory(tx, "alice")
		if err != nil {
			return err
		}
		if inv.Count("dirt") != 3 {
			t.Errorf("aborted update leaked: dirt=%d", inv.Count("dirt"))
		}
		v, ok, err := tx.Get(RegionKey(1, 7))
		if err != nil || !ok || len(v) != 3 {
			t.Errorf("aborted delete leaked: %v %v %v", v, ok, err)
		}
		if err := tx.Put("x", nil); !errors.Is(err, ErrReadOnly) {
			t.Errorf("View Put error = %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestMemoryAtomicity(t *testing.T) { testAtomicity(t, NewMemory()) }

func TestFileAtomicity(t *testing.T) {
	s, err := OpenFile(filepath.Join(t.TempDir(), "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	testAtomicity(t, s)
}

func TestNestedCommitAndDiscard(t *testing.T) {
	s := NewMemory()
	ctx := context.Background()
	err := s.Update(ctx, func(tx Tx) error {
		a := Begin(tx)
		if err := a.Tx().Put("k/a", []byte("a")); err != nil {
			return err
		}
		a.Discard()
		if err := a.Tx().Put("k/z", nil); !errors.Is(err, ErrClosed) {
			t.Errorf("discarded nested tx accepted write: %v", err)
		}
		b := Begin(tx)
		if err := b.Tx().Put("k/b", []byte("b")); err != nil {
			return err
		}
		if _, ok, _ := tx.Get("k/b"); ok {
			t.Error("nested write visible before commit")
		}
		return b.Commit()
	})
	if err != nil {
		t.Fatal(err)
	}
	keys := s.Keys("k/")
	if len(keys) != 1 || keys[0] != "k/b" {
		t.Fatalf("keys = %v", keys)
	}
}

func TestFileRecoveryAndTornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	ctx := context.Background()
	s, err := OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := s.Update(ctx, func(tx Tx) error {
			inv, _ := LoadInventory(tx, "bob")
			_ = inv.Add("gem", 1)
			if err := SaveInventory(tx, "bob", inv); err != nil {
				return err
			}
			return SaveTransaction(tx, TransactionRecord{ID: string(rune('a' + i)), Kind: "mine", Status: TransactionCommitted, Tick: uint64(i)})
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	fi, _ := os.Stat(path)
	good := fi.Size()
	f, _ := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	_, _ = f.Write([]byte{0, 0, 0, 50, 1, 2, 3, 4, 9, 9})
	f.Close()

	s, err = OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	inv, err := Repository{Store: s}.LoadInventory(ctx, "bob")
	if err != nil || inv.Count("gem") != 3 {
		t.Fatalf("recovered gem=%d err=%v", inv.Count("gem"), err)
	}
	rec, ok, err := Repository{Store: s}.LoadTransaction(ctx, "c")
	if err != nil || !ok || rec.Tick != 2 || rec.Kind != "mine" {
		t.Fatalf("transaction record = %+v %v %v", rec, ok, err)
	}
	if fi, _ := os.Stat(path); fi.Size() != good {
		t.Fatalf("torn tail not truncated: %d != %d", fi.Size(), good)
	}
	if err := s.Update(ctx, func(tx Tx) error { return tx.Put("after", []byte("x")) }); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.View(ctx, func(tx Tx) error {
		if _, ok, _ := tx.Get("after"); !ok {
			t.Error("write after recovery lost")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestFileCompact(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	ctx := context.Background()
	s, err := OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		v := []byte{byte(i)}
		if err := s.Update(ctx, func(tx Tx) error { return tx.Put("counter", v) }); err != nil {
			t.Fatal(err)
		}
	}
	before, _ := os.Stat(path)
	if err := s.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	after, _ := os.Stat(path)
	if after.Size() >= before.Size() {
		t.Fatalf("compaction did not shrink log: %d >= %d", after.Size(), before.Size())
	}
	if err := s.Update(ctx, func(tx Tx) error { return tx.Put("post", []byte("p")) }); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_ = s.View(ctx, func(tx Tx) error {
		v, ok, _ := tx.Get("counter")
		if !ok || v[0] != 49 {
			t.Errorf("counter = %v", v)
		}
		if _, ok, _ := tx.Get("post"); !ok {
			t.Error("post-compaction write lost")
		}
		return nil
	})
}

func TestConcurrentUpdatesSerialize(t *testing.T) {
	s := NewMemory()
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				_ = s.Update(ctx, func(tx Tx) error {
					inv, err := LoadInventory(tx, "p")
					if err != nil {
						return err
					}
					_ = inv.Add("coin", 1)
					return SaveInventory(tx, "p", inv)
				})
				_ = s.View(ctx, func(tx Tx) error { _, err := LoadInventory(tx, "p"); return err })
			}
		}()
	}
	wg.Wait()
	inv, _ := Repository{Store: s}.LoadInventory(ctx, "p")
	if inv.Count("coin") != 500 {
		t.Fatalf("coin = %d, want 500", inv.Count("coin"))
	}
}

func TestCodecsRejectCorruption(t *testing.T) {
	inv := NewInventory()
	_ = inv.Add("a", 5)
	_ = inv.Add("b", 7)
	b, _ := inv.MarshalBinary()
	var got Inventory
	if err := got.UnmarshalBinary(b); err != nil || got.Count("a") != 5 || got.Count("b") != 7 {
		t.Fatalf("round trip: %+v %v", got, err)
	}
	for i := 0; i < len(b); i++ {
		if err := got.UnmarshalBinary(b[:i]); err == nil {
			t.Fatalf("truncated inventory at %d accepted", i)
		}
	}
	if err := got.UnmarshalBinary([]byte{0xFF, 0xFF, 0xFF, 0xFF}); err == nil {
		t.Fatal("count bomb accepted")
	}
	if err := inv.Add("a", -6); err == nil {
		t.Fatal("negative quantity accepted")
	}
	rec := TransactionRecord{ID: "1/2", Kind: "k", Status: TransactionRejected, Tick: 9, Reason: "no", Result: []byte{1}}
	rb, _ := rec.MarshalBinary()
	var r2 TransactionRecord
	if err := r2.UnmarshalBinary(rb); err != nil || r2.Reason != "no" || r2.Tick != 9 || r2.Result[0] != 1 {
		t.Fatalf("record round trip %+v %v", r2, err)
	}
	for i := 0; i < len(rb); i++ {
		if err := r2.UnmarshalBinary(rb[:i]); err == nil {
			t.Fatalf("truncated record at %d accepted", i)
		}
	}
}
