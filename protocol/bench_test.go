package protocol

import "testing"

// benchSnapshot returns a world snapshot of n entities with 24-byte states.
func benchSnapshot(n int) *WorldSnapshot {
	s := &WorldSnapshot{WorldID: 1, Tick: 1000, BaselineTick: 990, PartCount: 1, LastProcessedInputTick: 998, RegionDeps: []RegionRevision{{Region: 1, Revision: 3}}}
	for i := 0; i < n; i++ {
		s.Entries = append(s.Entries, EntityEntry{EntityID: uint64(i + 1), TypeID: 1, Flags: EntryDelta, State: make([]byte, 24)})
	}
	return s
}

func BenchmarkHeaderEncode(b *testing.B) {
	h := Header{Version: 1, Flags: FlagAckValid, Type: MsgWorldSnapshot, SessionID: 1, Sequence: 2, Ack: 3, AckBits: 4, PayloadLength: 5}
	buf := make([]byte, HeaderSize)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		PutHeader(buf, h)
	}
}

func BenchmarkHeaderDecode(b *testing.B) {
	buf := AppendHeader(nil, Header{Version: 1, Type: MsgWorldSnapshot, PayloadLength: 5})
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := DecodeHeader(buf); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWorldSnapshotEncode(b *testing.B) {
	c := NewCodec(nil, Limits{})
	s := benchSnapshot(25)
	buf := make([]byte, 0, 2048)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		out, err := c.Append(buf[:0], Header{SessionID: 1}, s, ChannelUnreliable, nil)
		if err != nil {
			b.Fatal(err)
		}
		b.SetBytes(int64(len(out)))
	}
}

func BenchmarkWorldSnapshotDecode(b *testing.B) {
	c := NewCodec(nil, Limits{})
	frame, err := c.Encode(Header{SessionID: 1}, benchSnapshot(25), ChannelUnreliable, nil)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(frame)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := c.Decode(frame, ChannelUnreliable, nil); err != nil {
			b.Fatal(err)
		}
	}
}
