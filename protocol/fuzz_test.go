package protocol

import (
	"testing"
)

func FuzzDecodeHeader(f *testing.F) {
	for _, v := range goldenVectors() {
		f.Add(mustHex(v.hex)[:HeaderSize])
	}
	f.Add([]byte{})
	f.Add(make([]byte, HeaderSize))
	f.Fuzz(func(t *testing.T, b []byte) {
		h, err := DecodeHeader(b)
		if err != nil {
			return
		}
		re := AppendHeader(nil, h)
		if string(re) != string(b[:HeaderSize]) {
			t.Fatalf("re-encoded header differs: %x vs %x", re, b[:HeaderSize])
		}
		_ = DefaultLimits().CheckHeader(h, ChannelUnreliable)
	})
}

func FuzzDecodeMessage(f *testing.F) {
	for _, v := range goldenVectors() {
		f.Add(mustHex(v.hex))
	}
	for _, m := range sampleMessages() {
		b, err := EncodeMessage(Header{SessionID: 1}, m)
		if err == nil {
			f.Add(b)
		}
	}
	reg := NewRegistry()
	reg.SetUnknownPolicy(UnknownDeliverRaw)
	c := NewCodec(reg, Limits{MaxListCount: 256, MaxBlobSize: 4096})
	f.Fuzz(func(t *testing.T, b []byte) {
		p, err := c.Decode(b, ChannelReliable, nil)
		if err != nil {
			return
		}
		if p.Message == nil {
			t.Fatal("nil message without error")
		}
		re, err := c.Encode(p.Header, p.Message, ChannelReliable, nil)
		if err != nil {
			t.Fatalf("re-encode of decoded %s failed: %v", p.Header.Type, err)
		}
		if !p.Header.Flags.Has(FlagAuthTag) && string(re) != string(b) {
			t.Fatalf("re-encoded %s differs\n got %x\nwant %x", p.Header.Type, re, b)
		}
	})
}
