package protocol

import (
	"bytes"
	"encoding/hex"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
)

// goldenVector is a message with its exact expected wire encoding.
type goldenVector struct {
	name   string
	header Header
	msg    Message
	hex    string
}

// mustHex decodes a hexadecimal string with optional spaces or panics.
func mustHex(s string) []byte {
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		panic(err)
	}
	return b
}

// goldenVectors returns the golden vectors reproduced in SPEC.md.
func goldenVectors() []goldenVector {
	return []goldenVector{
		{
			name:   "CONNECT",
			header: Header{},
			msg: &Connect{
				MinVersion:   1,
				MaxVersion:   1,
				Capabilities: CapUDP | CapResume,
				ClientName:   "demo",
				AuthData:     []byte{0xAA, 0xBB},
			},
			hex: "5342 01 00 0001 0000 0000000000000000 00000000 00000000 00000000 00000013" +
				" 01 01 00000005 0004 64656d6f 00000002 aabb 00",
		},
		{
			name:   "INPUT_COMMANDS",
			header: Header{Flags: FlagAckValid, SessionID: 0x1122334455667788, Sequence: 7, Ack: 3, AckBits: 5},
			msg: &InputCommands{
				LastSnapshotTick: 100,
				Commands: []InputCommand{
					{Tick: 120, Data: []byte{1, 2}},
					{Tick: 119, Data: []byte{3}},
					{Tick: 117},
				},
			},
			hex: "5342 01 01 0020 0000 1122334455667788 00000007 00000003 00000005 00000031" +
				" 0000000000000064 0003" +
				" 0000000000000078 00000002 0102" +
				" 0000000000000077 00000001 03" +
				" 0000000000000075 00000000",
		},
		{
			name:   "WORLD_SNAPSHOT",
			header: Header{Flags: FlagAckValid, SessionID: 0x1122334455667788, Sequence: 0x100, Ack: 0x50, AckBits: 0xFFFFFFFF},
			msg: &WorldSnapshot{
				WorldID:                1,
				Tick:                   600,
				BaselineTick:           580,
				PartIndex:              0,
				PartCount:              1,
				LastProcessedInputTick: 598,
				RegionDeps:             []RegionRevision{{Region: 9, Revision: 4}},
				Entries: []EntityEntry{
					{EntityID: 42, TypeID: 3, Flags: EntryDelta, State: []byte{0x10, 0x20}},
					{EntityID: 43, TypeID: 3, Flags: EntryFull | EntryTeleport, State: []byte{0xFF}},
				},
			},
			hex: "5342 01 01 0033 0000 1122334455667788 00000100 00000050 ffffffff 00000055" +
				" 00000001 0000000000000258 0000000000000244 0000 0001 0000000000000256" +
				" 0001 0000000000000009 0000000000000004" +
				" 0002" +
				" 000000000000002a 0003 02 00000002 1020" +
				" 000000000000002b 0003 05 00000001 ff",
		},
		{
			name:   "REGION_PATCH",
			header: Header{SessionID: 0x1122334455667788, Sequence: 12},
			msg: &RegionPatch{
				WorldID:      1,
				RegionID:     0x0000000100000002,
				BaseRevision: 7,
				NewRevision:  8,
				Tick:         640,
				Data:         []byte("set"),
			},
			hex: "5342 01 00 0047 0000 1122334455667788 0000000c 00000000 00000000 0000002b" +
				" 00000001 0000000100000002 0000000000000007 0000000000000008 0000000000000280 00000003 736574",
		},
	}
}

func TestGoldenHeader(t *testing.T) {
	h := Header{Version: 1, Flags: FlagAckValid, Type: MsgInputCommands, SessionID: 0x0102030405060708, Sequence: 0x0A0B0C0D, Ack: 0x11121314, AckBits: 0x80000001, PayloadLength: 0x10}
	want := mustHex("5342 01 01 0020 0000 0102030405060708 0a0b0c0d 11121314 80000001 00000010")
	got := AppendHeader(nil, h)
	if !bytes.Equal(got, want) {
		t.Fatalf("header encoding\n got %x\nwant %x", got, want)
	}
	back, err := DecodeHeader(want)
	if err != nil {
		t.Fatal(err)
	}
	if back != h {
		t.Fatalf("decoded %+v, want %+v", back, h)
	}
}

func TestGoldenMessages(t *testing.T) {
	for _, v := range goldenVectors() {
		t.Run(v.name, func(t *testing.T) {
			want := mustHex(v.hex)
			got, err := EncodeMessage(v.header, v.msg)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("encoding mismatch\n got %x\nwant %x", got, want)
			}
			p, err := DecodeMessage(want)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(p.Message, v.msg) {
				t.Fatalf("decoded %+v, want %+v", p.Message, v.msg)
			}
			if p.Header.Type != v.msg.Type() || p.Header.SessionID != v.header.SessionID || p.Header.Sequence != v.header.Sequence {
				t.Fatalf("decoded header %+v", p.Header)
			}
		})
	}
}

func TestGoldenSecurity(t *testing.T) {
	var token Token
	for i := range token {
		token[i] = byte(i)
	}
	key := DeriveUDPKey(token)
	if got, want := hex.EncodeToString(key[:]), "3e0b8534fe72994613d69e096b34c39f3bcc3605253bbea905a864546de64bd7"; got != want {
		t.Fatalf("udp key %s, want %s", got, want)
	}
	var nonce Nonce
	for i := range nonce {
		nonce[i] = byte(0xA0 + i)
	}
	proof := BindProof(key, 0x1122334455667788, nonce)
	if got, want := hex.EncodeToString(proof[:]), "c95db2ed969d3a997c88c20aefd7e8c5e863e6a503d29c84029f9f2386b66413"; got != want {
		t.Fatalf("bind proof %s, want %s", got, want)
	}
	c := NewCodec(nil, Limits{})
	frame, err := c.Encode(Header{SessionID: 0x1122334455667788, Sequence: 1}, &Heartbeat{ID: 5, SendTimeNs: 1000000}, ChannelUnreliable, key[:])
	if err != nil {
		t.Fatal(err)
	}
	want := mustHex("5342 01 02 0007 0000 1122334455667788 00000001 00000000 00000000 00000010" +
		" 0000000000000005 00000000000f4240" +
		" d4795722f8238d02fb6d9cae52666175")
	if !bytes.Equal(frame, want) {
		t.Fatalf("auth frame\n got %x\nwant %x", frame, want)
	}
	if _, err := c.Decode(frame, ChannelUnreliable, key[:]); err != nil {
		t.Fatal(err)
	}
	tampered := append([]byte(nil), frame...)
	tampered[40] ^= 1
	if _, err := c.Decode(tampered, ChannelUnreliable, key[:]); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("tampered frame: %v", err)
	}
	plain, _ := c.Encode(Header{SessionID: 1}, &Heartbeat{ID: 5}, ChannelUnreliable, nil)
	if _, err := c.Decode(plain, ChannelUnreliable, key[:]); !errors.Is(err, ErrAuthRequired) {
		t.Fatalf("untagged frame: %v", err)
	}
	if _, err := c.Decode(frame, ChannelUnreliable, nil); err != nil {
		t.Fatalf("tag must be ignored without key: %v", err)
	}
}

func TestSpecContainsGoldenVectors(t *testing.T) {
	raw, err := os.ReadFile("SPEC.md")
	if err != nil {
		t.Fatal(err)
	}
	var blocks strings.Builder
	inBlock := false
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimRight(line, "\r")
		if strings.HasPrefix(line, "```") {
			inBlock = !inBlock
			continue
		}
		if !inBlock {
			continue
		}
		if i := strings.Index(line, ":"); i >= 0 {
			line = line[i+1:]
		}
		for _, r := range line {
			if (r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') {
				blocks.WriteRune(r)
			}
		}
	}
	spec := blocks.String()
	want := []string{"5342 01 01 0020 0000 0102030405060708 0a0b0c0d 11121314 80000001 00000010"}
	for _, v := range goldenVectors() {
		want = append(want, v.hex)
	}
	want = append(want,
		"3e0b8534fe72994613d69e096b34c39f3bcc3605253bbea905a864546de64bd7",
		"c95db2ed969d3a997c88c20aefd7e8c5e863e6a503d29c84029f9f2386b66413",
		"5342 01 02 0007 0000 1122334455667788 00000001 00000000 00000000 00000010 0000000000000005 00000000000f4240 d4795722f8238d02fb6d9cae52666175",
	)
	for _, w := range want {
		w = strings.ReplaceAll(w, " ", "")
		if !strings.Contains(spec, w) {
			t.Errorf("SPEC.md does not contain golden vector %s", w)
		}
	}
}
