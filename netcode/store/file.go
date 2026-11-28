package store

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

const (
	walMagic        uint32 = 0x53425741
	walMaxRecord           = 64 << 20
	walRecordHeader        = 8
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type walEntry struct {
	key     Key
	value   []byte
	deleted bool
}

// File is a durable Store backed by an append-only write-ahead log. Each
// committed transaction is one length-prefixed, CRC32C-checksummed record
// that is fsynced before Update returns. On open, records are replayed and a
// torn or corrupt tail is truncated, so recovery restores exactly the set of
// fully committed transactions.
type File struct {
	*Memory
	path   string
	fileMu sync.Mutex
	f      *os.File
	size   int64
}

// OpenFile opens or creates the log at path and replays committed records.
// It returns the opened store or an error if the file cannot be read.
func OpenFile(path string) (*File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	s := &File{Memory: NewMemory(), path: path, f: f}
	good, err := s.replay()
	if err != nil {
		f.Close()
		return nil, err
	}
	if err := f.Truncate(good); err != nil {
		f.Close()
		return nil, err
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	s.size = good
	s.Memory.commit = s.appendRecord
	return s, nil
}

// replay applies every intact record and returns the offset after the last one.
func (s *File) replay() (int64, error) {
	if _, err := s.f.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	r := bufio.NewReader(s.f)
	var off int64
	hdr := make([]byte, walRecordHeader)
	for {
		if _, err := io.ReadFull(r, hdr); err != nil {
			return off, nil
		}
		n := binary.BigEndian.Uint32(hdr[0:4])
		sum := binary.BigEndian.Uint32(hdr[4:8])
		if n == 0 || n > walMaxRecord {
			return off, nil
		}
		body := make([]byte, n)
		if _, err := io.ReadFull(r, body); err != nil {
			return off, nil
		}
		if crc32.Checksum(body, crcTable) != sum {
			return off, nil
		}
		writes, err := decodeWAL(body)
		if err != nil {
			return off, nil
		}
		s.Memory.apply(writes)
		off += int64(walRecordHeader) + int64(n)
	}
}

// appendRecord durably appends one transaction's writes.
func (s *File) appendRecord(writes []walEntry) error {
	body := encodeWAL(writes)
	if len(body) > walMaxRecord {
		return fmt.Errorf("store: transaction of %d bytes exceeds %d byte limit", len(body), walMaxRecord)
	}
	rec := make([]byte, walRecordHeader, walRecordHeader+len(body))
	binary.BigEndian.PutUint32(rec[0:4], uint32(len(body)))
	binary.BigEndian.PutUint32(rec[4:8], crc32.Checksum(body, crcTable))
	rec = append(rec, body...)
	s.fileMu.Lock()
	defer s.fileMu.Unlock()
	if s.f == nil {
		return ErrClosed
	}
	if _, err := s.f.Write(rec); err != nil {
		_ = s.f.Truncate(s.size)
		_, _ = s.f.Seek(s.size, io.SeekStart)
		return err
	}
	if err := s.f.Sync(); err != nil {
		return err
	}
	s.size += int64(len(rec))
	return nil
}

// Compact rewrites the log as a single snapshot record via a temporary file
// and an atomic rename. It returns an error if the rewrite fails, leaving the
// original log intact.
func (s *File) Compact(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.Memory.writeMu.Lock()
	defer s.Memory.writeMu.Unlock()
	s.Memory.mu.RLock()
	writes := make([]walEntry, 0, len(s.Memory.data))
	for k, v := range s.Memory.data {
		writes = append(writes, walEntry{key: k, value: v})
	}
	s.Memory.mu.RUnlock()
	sort.Slice(writes, func(i, j int) bool { return writes[i].key < writes[j].key })

	s.fileMu.Lock()
	defer s.fileMu.Unlock()
	if s.f == nil {
		return ErrClosed
	}
	tmpPath := s.path + ".compact"
	tmp, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	var size int64
	if len(writes) > 0 {
		body := encodeWAL(writes)
		if len(body) > walMaxRecord {
			tmp.Close()
			os.Remove(tmpPath)
			return fmt.Errorf("store: snapshot of %d bytes exceeds record limit", len(body))
		}
		hdr := make([]byte, walRecordHeader)
		binary.BigEndian.PutUint32(hdr[0:4], uint32(len(body)))
		binary.BigEndian.PutUint32(hdr[4:8], crc32.Checksum(body, crcTable))
		if _, err := tmp.Write(append(hdr, body...)); err != nil {
			tmp.Close()
			os.Remove(tmpPath)
			return err
		}
		size = int64(walRecordHeader + len(body))
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpPath)
		return err
	}
	if err := s.f.Close(); err != nil {
		return err
	}
	s.f = nil
	if err := os.Rename(tmpPath, s.path); err != nil {
		f, oerr := os.OpenFile(s.path, os.O_RDWR, 0o644)
		if oerr == nil {
			_, _ = f.Seek(s.size, io.SeekStart)
			s.f = f
		}
		return err
	}
	syncDir(filepath.Dir(s.path))
	f, err := os.OpenFile(s.path, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Seek(size, io.SeekStart); err != nil {
		f.Close()
		return err
	}
	s.f = f
	s.size = size
	return nil
}

// syncDir fsyncs a directory where the platform supports it.
func syncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}

// Durability reports DurabilityAtomicFsync.
func (s *File) Durability() Durability { return DurabilityAtomicFsync }

// Close closes the log file and the store.
func (s *File) Close() error {
	_ = s.Memory.Close()
	s.fileMu.Lock()
	defer s.fileMu.Unlock()
	if s.f == nil {
		return nil
	}
	err := s.f.Close()
	s.f = nil
	return err
}

// encodeWAL serialises a transaction's writes.
func encodeWAL(writes []walEntry) []byte {
	n := 8
	for _, w := range writes {
		n += 1 + 2 + len(w.key) + 4 + len(w.value)
	}
	b := make([]byte, 0, n)
	b = binary.BigEndian.AppendUint32(b, walMagic)
	b = binary.BigEndian.AppendUint32(b, uint32(len(writes)))
	for _, w := range writes {
		var op byte
		if w.deleted {
			op = 1
		}
		b = append(b, op)
		b = binary.BigEndian.AppendUint16(b, uint16(len(w.key)))
		b = append(b, w.key...)
		b = binary.BigEndian.AppendUint32(b, uint32(len(w.value)))
		b = append(b, w.value...)
	}
	return b
}

// decodeWAL parses a transaction record body.
func decodeWAL(b []byte) ([]walEntry, error) {
	if len(b) < 8 || binary.BigEndian.Uint32(b) != walMagic {
		return nil, ErrCorrupt
	}
	count := binary.BigEndian.Uint32(b[4:])
	b = b[8:]
	if uint64(count) > uint64(len(b))/7 {
		return nil, ErrCorrupt
	}
	out := make([]walEntry, 0, count)
	for i := uint32(0); i < count; i++ {
		if len(b) < 3 {
			return nil, ErrCorrupt
		}
		op := b[0]
		kl := int(binary.BigEndian.Uint16(b[1:]))
		b = b[3:]
		if op > 1 || len(b) < kl+4 {
			return nil, ErrCorrupt
		}
		key := Key(b[:kl])
		vl := binary.BigEndian.Uint32(b[kl:])
		b = b[kl+4:]
		if uint64(vl) > uint64(len(b)) {
			return nil, ErrCorrupt
		}
		val := clone(b[:vl])
		b = b[vl:]
		out = append(out, walEntry{key: key, value: val, deleted: op == 1})
	}
	if len(b) != 0 {
		return nil, ErrCorrupt
	}
	return out, nil
}
