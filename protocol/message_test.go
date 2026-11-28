package protocol

import (
	"encoding/binary"
	"errors"
	"reflect"
	"testing"
)

// sampleMessages returns one populated instance of every built-in message type.
func sampleMessages() []Message {
	var tok Token
	var nonce Nonce
	var proof Proof
	for i := range tok {
		tok[i] = byte(i + 1)
		proof[i] = byte(0xF0 - i)
	}
	for i := range nonce {
		nonce[i] = byte(0x80 + i)
	}
	return []Message{
		&Connect{MinVersion: 1, MaxVersion: 1, Capabilities: CapUDP | CapAuthTag | CapResume, ClientName: "client", AuthData: []byte("secret"), Resume: true, PreviousSessionID: 99, ResumeToken: tok},
		&ConnectAccept{Version: 1, Capabilities: CapUDP, SessionID: 77, SessionToken: tok, BindNonce: nonce, UDPPort: 7001, HeartbeatIntervalMs: 1000, InactivityTimeoutMs: 10000, ResumeGraceMs: 30000, MaxMessageSize: 1 << 20, MaxDatagramSize: 1200, Resumed: true},
		&ConnectReject{Code: RejectServerFull, MinVersion: 1, MaxVersion: 1, Message: "full"},
		&UDPBind{SessionID: 77, Nonce: nonce, Proof: proof},
		&UDPBindAck{SessionID: 77, Nonce: nonce},
		&Disconnect{Reason: DisconnectKicked, Message: "bye"},
		&Heartbeat{ID: 3, SendTimeNs: -5},
		&HeartbeatAck{ID: 3, EchoSendTimeNs: 123456789},
		&UDPBindChallenge{Nonce: nonce},
		&TimeSyncRequest{RequestID: 1, ClientSendTimeNs: 1000},
		&TimeSyncResponse{RequestID: 1, ClientSendTimeNs: 1000, ServerReceiveTimeNs: 2000, ServerSendTimeNs: 2100, ServerTick: 600, TickFraction: 32768},
		&TickConfiguration{SimulationRateHz: 60, SnapshotRateHz: 20, InputRateHz: 30, ReferenceTick: 600, ReferenceTimeNs: 10_000_000_000},
		&InputCommands{LastSnapshotTick: 590, Commands: []InputCommand{{Tick: 601, Data: []byte{1}}, {Tick: 599, Data: []byte{2, 3}}}},
		&InputEvents{Events: []InputEvent{{EventID: 5, Kind: 2, TargetTick: 610, ExpireTick: 640, Data: []byte("jump")}}},
		&InputAcknowledgment{ServerTick: 600, HighestContiguousTick: 598, HighestReceivedTick: 603, BufferAhead: 3, Events: []EventAck{{EventID: 5, Status: EventExecuted, Tick: 610}, {EventID: 6, Status: EventRejected, Reason: 4}, {EventID: 7, Status: EventAccepted}}},
		&EntitySpawn{EntityID: 10, TypeID: 2, WorldID: 1, OwnerID: 4, SyncMode: SyncPredictedOwner, Tick: 600, State: []byte{9, 9}},
		&EntityDespawn{EntityID: 10, Tick: 700, Reason: 1},
		&EntitySnapshot{WorldID: 1, EntityID: 10, TypeID: 2, Tick: 650, BaselineTick: 640, Flags: EntryDelta, State: []byte{1}},
		&WorldSnapshot{WorldID: 1, Tick: 650, BaselineTick: 0, PartIndex: 1, PartCount: 3, LastProcessedInputTick: 648, RegionDeps: []RegionRevision{{Region: 1, Revision: 2}, {Region: 3, Revision: 4}}, Entries: []EntityEntry{{EntityID: 10, TypeID: 2, Flags: EntryFull, State: []byte{1, 2, 3}}, {EntityID: 11, TypeID: 2, Flags: EntryRemoved}}},
		&SnapshotAcknowledgment{WorldID: 1, Tick: 650},
		&WorldJoin{RequestID: 1, WorldID: 2, Name: "lobby"},
		&WorldJoinAccept{RequestID: 1, WorldID: 2, PlayerEntityID: 10, ServerTick: 600, Metadata: []byte("meta")},
		&WorldLeave{WorldID: 2, Reason: 3},
		&WorldMetadata{WorldID: 2, Revision: 5, Data: []byte("m")},
		&RegionSubscribe{WorldID: 2, Regions: []RegionRevision{{Region: 1, Revision: 0}, {Region: 2, Revision: 7}}},
		&RegionUnsubscribe{WorldID: 2, Regions: []uint64{1, 2, 3}},
		&RegionSnapshot{WorldID: 2, RegionID: 1, Revision: 7, Tick: 600, Data: []byte("region")},
		&RegionPatch{WorldID: 2, RegionID: 1, BaseRevision: 7, NewRevision: 9, Tick: 610, Data: []byte("p")},
		&WorldJoinReject{RequestID: 1, WorldID: 2, Reason: 9, Message: "no"},
		&InteractionRequest{RequestID: 8, WorldID: 2, Tick: 605, Kind: "open-door", Data: []byte{1}},
		&InteractionResult{RequestID: 8, Status: ResultCommitted, CommittedTick: 606, Data: []byte{2}},
		&TransactionRequest{TransactionID: 9, WorldID: 2, Tick: 605, Kind: "buy", Data: []byte{3}},
		&TransactionResult{TransactionID: 9, Status: ResultRejected, ReasonCode: 12, Reason: "insufficient funds"},
		&StateResyncRequest{WorldID: 2, Reason: 1, LastKnownTick: 500},
		&RegionResyncRequest{WorldID: 2, RegionID: 1, HaveRevision: 6},
		&ErrorMessage{Code: ErrorMalformed, RelatedType: MsgInputCommands, RelatedSequence: 17, Message: "bad input"},
	}
}

func TestSamplesCoverAllBuiltins(t *testing.T) {
	seen := map[MessageType]bool{}
	for _, m := range sampleMessages() {
		seen[m.Type()] = true
	}
	for _, typ := range BuiltinTypes() {
		if !seen[typ] {
			t.Errorf("no sample for %s", typ)
		}
	}
	if len(BuiltinTypes()) != 36 {
		t.Fatalf("expected 36 built-in types, got %d", len(BuiltinTypes()))
	}
}

func TestMessageRoundTrip(t *testing.T) {
	for _, m := range sampleMessages() {
		t.Run(m.Type().String(), func(t *testing.T) {
			b, err := EncodeMessage(Header{SessionID: 42, Sequence: 9}, m)
			if err != nil {
				t.Fatal(err)
			}
			p, err := DecodeMessage(b)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(p.Message, m) {
				t.Fatalf("round trip mismatch\n got %#v\nwant %#v", p.Message, m)
			}
			if int(p.Header.PayloadLength) != len(b)-HeaderSize {
				t.Fatalf("payload length %d for frame %d", p.Header.PayloadLength, len(b))
			}
		})
	}
}

func TestTruncatedPayloadsRejected(t *testing.T) {
	for _, m := range sampleMessages() {
		b, err := EncodeMessage(Header{}, m)
		if err != nil {
			t.Fatal(err)
		}
		for n := HeaderSize; n < len(b); n++ {
			if _, err := DecodeMessage(b[:n]); !errors.Is(err, ErrTruncated) {
				t.Fatalf("%s frame cut at %d: %v", m.Type(), n, err)
			}
			short := append([]byte(nil), b[:n]...)
			binary.BigEndian.PutUint32(short[28:], uint32(n-HeaderSize))
			if _, err := DecodeMessage(short); err == nil {
				t.Fatalf("%s payload cut to %d decoded without error", m.Type(), n-HeaderSize)
			}
		}
		for n := 0; n < HeaderSize; n++ {
			if _, err := DecodeMessage(b[:n]); !errors.Is(err, ErrTruncated) {
				t.Fatalf("%s header cut at %d: %v", m.Type(), n, err)
			}
		}
	}
}

func TestTrailingBytesRejected(t *testing.T) {
	b, _ := EncodeMessage(Header{}, &Heartbeat{ID: 1})
	if _, err := DecodeMessage(append(b, 0)); !errors.Is(err, ErrMalformed) {
		t.Fatalf("trailing frame byte: %v", err)
	}
	padded := append(append([]byte(nil), b...), 0)
	binary.BigEndian.PutUint32(padded[28:], uint32(len(padded)-HeaderSize))
	if _, err := DecodeMessage(padded); !errors.Is(err, ErrMalformed) {
		t.Fatalf("trailing payload byte: %v", err)
	}
}

func TestHeaderValidation(t *testing.T) {
	good, _ := EncodeMessage(Header{}, &Heartbeat{ID: 1})
	mutate := func(f func(b []byte)) []byte {
		b := append([]byte(nil), good...)
		f(b)
		return b
	}
	cases := []struct {
		name string
		b    []byte
		want error
	}{
		{"bad magic", mutate(func(b []byte) { b[0] = 'X' }), ErrBadMagic},
		{"version 0", mutate(func(b []byte) { b[2] = 0 }), ErrUnsupportedVersion},
		{"version 2", mutate(func(b []byte) { b[2] = 2 }), ErrUnsupportedVersion},
		{"reserved flag", mutate(func(b []byte) { b[3] = 0x04 }), ErrReservedFlags},
		{"reserved high flag", mutate(func(b []byte) { b[3] = 0x80 }), ErrReservedFlags},
		{"reserved field", mutate(func(b []byte) { b[7] = 1 }), ErrReservedField},
		{"huge payload length", mutate(func(b []byte) { binary.BigEndian.PutUint32(b[28:], 0xFFFFFFFF) }), ErrMessageTooLarge},
	}
	for _, c := range cases {
		if _, err := DecodeMessage(c.b); !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
	}
	if _, err := NewCodec(nil, Limits{}).Encode(Header{Flags: 0x10}, &Heartbeat{}, ChannelReliable, nil); !errors.Is(err, ErrReservedFlags) {
		t.Fatalf("encode with reserved flag: %v", err)
	}
}

func TestOversizedMessages(t *testing.T) {
	c := NewCodec(nil, Limits{})
	big := &RegionSnapshot{Data: make([]byte, 2000)}
	if _, err := c.Encode(Header{}, big, ChannelUnreliable, nil); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("datagram over budget: %v", err)
	}
	b, err := c.Encode(Header{}, big, ChannelReliable, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Decode(b, ChannelUnreliable, nil); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("decode datagram over budget: %v", err)
	}
	small := NewCodec(nil, Limits{MaxMessageSize: 1000})
	if _, err := small.Decode(b, ChannelReliable, nil); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("decode reliable over limit: %v", err)
	}
	exact := HeaderSize + 4 + 8 + 8 + 8 + 4
	fit := &RegionSnapshot{Data: make([]byte, DefaultMaxDatagramSize-exact)}
	if _, err := c.Encode(Header{}, fit, ChannelUnreliable, nil); err != nil {
		t.Fatalf("datagram exactly at budget: %v", err)
	}
	fit.Data = append(fit.Data, 0)
	if _, err := c.Encode(Header{}, fit, ChannelUnreliable, nil); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("datagram one byte over budget: %v", err)
	}
}

// frameWithPayload builds a frame of type t around a raw payload.
func frameWithPayload(t MessageType, payload []byte) []byte {
	b := AppendHeader(nil, Header{Version: 1, Type: t, PayloadLength: uint32(len(payload))})
	return append(b, payload...)
}

func TestCountAndLengthBombs(t *testing.T) {
	countBomb := frameWithPayload(MsgInputCommands, []byte{0, 0, 0, 0, 0, 0, 0, 1, 0xFF, 0xFF})
	if _, err := DecodeMessage(countBomb); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("count above MaxListCount: %v", err)
	}
	c := NewCodec(nil, Limits{MaxListCount: 0xFFFF})
	if _, err := c.Decode(countBomb, ChannelReliable, nil); !errors.Is(err, ErrTruncated) {
		t.Fatalf("count above remaining input: %v", err)
	}
	limited := NewCodec(nil, Limits{MaxListCount: 1})
	b, _ := EncodeMessage(Header{}, &RegionUnsubscribe{Regions: []uint64{1, 2}})
	if _, err := limited.Decode(b, ChannelReliable, nil); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("list over configured limit: %v", err)
	}
	blobBomb := frameWithPayload(MsgWorldMetadata, []byte{0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0xFF, 0xFF, 0xFF, 0xFF})
	if _, err := DecodeMessage(blobBomb); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("blob length bomb: %v", err)
	}
	blobShort := frameWithPayload(MsgWorldMetadata, []byte{0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0x10, 0, 1})
	if _, err := DecodeMessage(blobShort); !errors.Is(err, ErrTruncated) {
		t.Fatalf("blob longer than input: %v", err)
	}
	strBomb := frameWithPayload(MsgDisconnect, []byte{0, 1, 0xFF, 0xFF, 'a'})
	if _, err := DecodeMessage(strBomb); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("string length bomb: %v", err)
	}
	badUTF8 := frameWithPayload(MsgDisconnect, []byte{0, 1, 0, 2, 0xC3, 0x28})
	if _, err := DecodeMessage(badUTF8); !errors.Is(err, ErrMalformed) {
		t.Fatalf("invalid UTF-8: %v", err)
	}
}

func TestSemanticValidation(t *testing.T) {
	cases := []struct {
		name string
		m    Message
	}{
		{"snapshot part index", &WorldSnapshot{PartIndex: 2, PartCount: 2}},
		{"snapshot zero parts", &WorldSnapshot{PartCount: 0}},
		{"patch revisions", &RegionPatch{BaseRevision: 5, NewRevision: 5}},
		{"ack status", &InputAcknowledgment{Events: []EventAck{{Status: 0}}}},
		{"result status", &InteractionResult{Status: 9}},
		{"entry flags", &WorldSnapshot{PartCount: 1, Entries: []EntityEntry{{Flags: EntryFull | EntryDelta}}}},
		{"entry reserved flags", &EntitySnapshot{Flags: 0x80}},
		{"zero sim rate", &TickConfiguration{}},
		{"connect versions", &Connect{MinVersion: 2, MaxVersion: 1}},
		{"sync mode zero", &EntitySpawn{SyncMode: 0}},
		{"sync mode high", &EntitySpawn{SyncMode: 7}},
	}
	for _, c := range cases {
		if _, err := EncodeMessage(Header{}, c.m); !errors.Is(err, ErrInvalidField) {
			t.Errorf("encode %s: %v", c.name, err)
		}
	}
	good, _ := EncodeMessage(Header{}, &WorldSnapshot{PartCount: 1})
	bad := append([]byte(nil), good...)
	binary.BigEndian.PutUint16(bad[HeaderSize+20:], 5)
	if _, err := DecodeMessage(bad); !errors.Is(err, ErrMalformed) {
		t.Fatalf("decode part index: %v", err)
	}
	patch, _ := EncodeMessage(Header{}, &RegionPatch{BaseRevision: 1, NewRevision: 2})
	binary.BigEndian.PutUint64(patch[HeaderSize+20:], 1)
	if _, err := DecodeMessage(patch); !errors.Is(err, ErrMalformed) {
		t.Fatalf("decode patch revisions: %v", err)
	}
	spawn, _ := EncodeMessage(Header{}, &EntitySpawn{SyncMode: SyncOwnerOnly})
	for _, mode := range []byte{0, 7, 0xFF} {
		bad := append([]byte(nil), spawn...)
		bad[HeaderSize+22] = mode
		if _, err := DecodeMessage(bad); !errors.Is(err, ErrMalformed) {
			t.Fatalf("decode sync mode %d: %v", mode, err)
		}
	}
	for mode := SyncPredictedOwner; mode <= SyncOwnerOnly; mode++ {
		ok, _ := EncodeMessage(Header{}, &EntitySpawn{SyncMode: mode})
		if _, err := DecodeMessage(ok); err != nil {
			t.Fatalf("sync mode %d: %v", mode, err)
		}
	}
	acc, _ := EncodeMessage(Header{}, &ConnectAccept{})
	acc[len(acc)-1] = 2
	if _, err := DecodeMessage(acc); !errors.Is(err, ErrMalformed) {
		t.Fatalf("decode boolean 2: %v", err)
	}
}

func TestRegionPatchClassify(t *testing.T) {
	p := &RegionPatch{BaseRevision: 5, NewRevision: 6}
	cases := map[uint64]PatchStatus{5: PatchApplicable, 3: PatchGap, 6: PatchStale, 9: PatchStale}
	for known, want := range cases {
		if got := p.Classify(known); got != want {
			t.Errorf("known %d: got %d want %d", known, got, want)
		}
	}
	wide := &RegionPatch{BaseRevision: 5, NewRevision: 9}
	if got := wide.Classify(7); got != PatchConflict {
		t.Fatalf("straddling patch: %d", got)
	}
}

// chatMessage is an application message used to test registration.
type chatMessage struct {
	From string
	Text string
}

// Type returns the application type 0x8001.
func (*chatMessage) Type() MessageType { return 0x8001 }

// AppendPayload appends From and Text.
func (m *chatMessage) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.String(m.From)
	e.String(m.Text)
	return e.Finish()
}

// DecodePayload reads From and Text.
func (m *chatMessage) DecodePayload(d *Decoder) error {
	m.From = d.String()
	m.Text = d.String()
	return d.Err()
}

func TestRegistryCustomAndUnknown(t *testing.T) {
	reg := NewRegistry()
	if err := reg.Register(0x8001, func() Message { return &chatMessage{} }); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register(0x8001, func() Message { return &chatMessage{} }); !errors.Is(err, ErrTypeRegistered) {
		t.Fatalf("duplicate: %v", err)
	}
	if err := reg.Register(MsgError, func() Message { return &ErrorMessage{} }); !errors.Is(err, ErrTypeReserved) {
		t.Fatalf("reserved: %v", err)
	}
	if err := reg.Register(0x8002, func() Message { return &chatMessage{} }); !errors.Is(err, ErrInvalidField) {
		t.Fatalf("mismatched constructor: %v", err)
	}
	if err := reg.RegisterRaw(0x9000); err != nil {
		t.Fatal(err)
	}
	c := NewCodec(reg, Limits{})
	b, err := c.Encode(Header{}, &chatMessage{From: "a", Text: "hello"}, ChannelReliable, nil)
	if err != nil {
		t.Fatal(err)
	}
	p, err := c.Decode(b, ChannelReliable, nil)
	if err != nil {
		t.Fatal(err)
	}
	if m := p.Message.(*chatMessage); m.Text != "hello" {
		t.Fatalf("custom message %+v", m)
	}
	raw, _ := c.Encode(Header{}, &RawMessage{MsgType: 0x9000, Payload: []byte{1, 2, 3}}, ChannelReliable, nil)
	p, err = c.Decode(raw, ChannelReliable, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rm := p.Message.(*RawMessage); rm.MsgType != 0x9000 || len(rm.Payload) != 3 {
		t.Fatalf("raw message %+v", rm)
	}
	unknown := frameWithPayload(0x0077, []byte{9, 9})
	if _, err := c.Decode(unknown, ChannelReliable, nil); !errors.Is(err, ErrUnknownMessageType) {
		t.Fatalf("reject policy: %v", err)
	}
	reg.SetUnknownPolicy(UnknownSkip)
	p, err = c.Decode(unknown, ChannelReliable, nil)
	if err != nil || p.Message != nil || p.Header.Type != 0x0077 {
		t.Fatalf("skip policy: %+v %v", p, err)
	}
	reg.SetUnknownPolicy(UnknownDeliverRaw)
	p, err = c.Decode(unknown, ChannelReliable, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rm := p.Message.(*RawMessage); rm.MsgType != 0x0077 || len(rm.Payload) != 2 {
		t.Fatalf("raw policy %+v", rm)
	}
	if NewRegistry().Registered(0x8001) {
		t.Fatal("registries must be independent")
	}
	if !reg.Clone().Registered(0x8001) {
		t.Fatal("clone lost registration")
	}
}

func TestNegotiateVersion(t *testing.T) {
	if v, ok := NegotiateVersion(1, 3, 1, 1); !ok || v != 1 {
		t.Fatalf("got %d %v", v, ok)
	}
	if _, ok := NegotiateVersion(2, 3, 1, 1); ok {
		t.Fatal("disjoint ranges negotiated")
	}
}
