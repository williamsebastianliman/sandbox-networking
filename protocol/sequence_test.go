package protocol

import (
	"testing"
	"time"
)

func TestSerialArithmetic(t *testing.T) {
	cases := []struct {
		a, b uint32
		less bool
	}{
		{1, 2, true},
		{2, 1, false},
		{5, 5, false},
		{0xFFFFFFFF, 0, true},
		{0xFFFFFFF0, 0x10, true},
		{0x10, 0xFFFFFFF0, false},
		{0, 0x7FFFFFFF, true},
		{0, 0x80000000, false},
		{0x80000000, 0, false},
	}
	for _, c := range cases {
		if got := SeqLess(c.a, c.b); got != c.less {
			t.Errorf("SeqLess(%#x, %#x) = %v, want %v", c.a, c.b, got, c.less)
		}
	}
	if SeqDiff(2, 0xFFFFFFFE) != 4 || SeqDiff(0xFFFFFFFE, 2) != -4 {
		t.Fatal("SeqDiff across wrap")
	}
	if !SeqGreater(0, 0xFFFFFFFF) {
		t.Fatal("SeqGreater across wrap")
	}
}

func TestReceiveWindowClassification(t *testing.T) {
	w := NewReceiveWindow(64)
	steps := []struct {
		seq  uint32
		want SeqClass
	}{
		{10, SeqNew},
		{11, SeqNew},
		{11, SeqDuplicate},
		{14, SeqNew},
		{12, SeqOutOfOrder},
		{12, SeqDuplicate},
		{13, SeqOutOfOrder},
		{10, SeqDuplicate},
		{100, SeqNew},
		{40, SeqOutOfOrder},
		{36, SeqStale},
		{50, SeqOutOfOrder},
		{99, SeqOutOfOrder},
		{14, SeqStale},
		{40, SeqDuplicate},
		{37, SeqOutOfOrder},
	}
	for i, s := range steps {
		if got := w.Observe(s.seq); got != s.want {
			t.Fatalf("step %d seq %d: got %s want %s", i, s.seq, got, s.want)
		}
	}
	st := w.Stats()
	if st.New != 4 || st.Duplicate != 4 || st.OutOfOrder != 6 || st.Stale != 2 {
		t.Fatalf("stats %+v", st)
	}
}

func TestReceiveWindowAckBitsAndWrap(t *testing.T) {
	w := NewReceiveWindow(0)
	if _, _, ok := w.Ack(); ok {
		t.Fatal("ack before any receipt")
	}
	start := uint32(0xFFFFFFFC)
	for _, d := range []uint32{0, 1, 3, 5, 6} {
		if c := w.Observe(start + d); c != SeqNew {
			t.Fatalf("seq %#x class %s", start+d, c)
		}
	}
	ack, bits, ok := w.Ack()
	if !ok || ack != 2 {
		t.Fatalf("ack %#x", ack)
	}
	want := uint32(1<<0 | 1<<2 | 1<<4 | 1<<5)
	if bits != want {
		t.Fatalf("ack bits %032b want %032b", bits, want)
	}
	if c := w.Observe(start + 2); c != SeqOutOfOrder {
		t.Fatalf("late packet across wrap: %s", c)
	}
	_, bits, _ = w.Ack()
	if bits&(1<<3) == 0 {
		t.Fatal("late packet missing from ack bits")
	}
	if c := w.Observe(start + 4); c != SeqOutOfOrder {
		t.Fatalf("seq 0 across wrap: %s", c)
	}
	if c := w.Observe(start + 4 + 5000); c != SeqNew {
		t.Fatal("large jump")
	}
	if _, bits, _ := w.Ack(); bits != 0 {
		t.Fatalf("bits after large jump %b", bits)
	}
}

func TestSendTrackerAcksAndRTT(t *testing.T) {
	tr := NewSendTracker(64, 16)
	t0 := time.Unix(0, 0)
	for i := 0; i < 10; i++ {
		if seq := tr.OnSent(t0.Add(time.Duration(i)*time.Millisecond), 100); seq != uint32(i) {
			t.Fatalf("seq %d", seq)
		}
	}
	acked := tr.OnAck(9, 1<<0|1<<1|1<<3, t0.Add(50*time.Millisecond), nil)
	got := map[uint32]time.Duration{}
	for _, a := range acked {
		got[a.Seq] = a.RTT
	}
	if len(got) != 4 || got[9] != 41*time.Millisecond || got[8] != 42*time.Millisecond || got[7] != 43*time.Millisecond || got[5] != 45*time.Millisecond {
		t.Fatalf("acked %+v", acked)
	}
	if again := tr.OnAck(9, 0xFFFFFFFF, t0.Add(60*time.Millisecond), nil); len(again) != 6 {
		t.Fatalf("second ack should only add the 6 remaining packets, got %d", len(again))
	}
	if tr.Pending() != 0 {
		t.Fatalf("pending %d", tr.Pending())
	}
	if r := tr.RTT(); r.Samples() != 10 || r.Min() != 41*time.Millisecond {
		t.Fatalf("rtt %+v", r)
	}
	if tr.OnAck(200, 0, t0, nil) != nil {
		t.Fatal("ack for unsent sequence accepted")
	}
}

func TestSendTrackerLoss(t *testing.T) {
	tr := NewSendTracker(1024, 100)
	t0 := time.Unix(0, 0)
	for i := 0; i < 100; i++ {
		tr.OnSent(t0, 10)
	}
	var bits uint32
	for i := 0; i < 32; i += 2 {
		bits |= 1 << i
	}
	tr.OnAck(99, bits, t0.Add(time.Millisecond), nil)
	st := tr.Stats()
	if st.Acked != 17 {
		t.Fatalf("acked %d", st.Acked)
	}
	if st.Lost != 67 {
		t.Fatalf("lost %d", st.Lost)
	}
	if tr.Pending() != 16 {
		t.Fatalf("pending %d", tr.Pending())
	}
	if n := tr.Expire(t0.Add(time.Second), 500*time.Millisecond); n != 16 {
		t.Fatalf("expired %d", n)
	}
	if lr := tr.LossRate(); lr != 0.83 {
		t.Fatalf("loss rate %v", lr)
	}
}

func TestSendTrackerWrapAndCapacity(t *testing.T) {
	tr := NewSendTracker(64, 0)
	tr.next, tr.base = 0xFFFFFFF0, 0xFFFFFFF0
	t0 := time.Unix(0, 0)
	for i := 0; i < 32; i++ {
		tr.OnSent(t0, 1)
	}
	acked := tr.OnAck(0x0000000F, 0xFFFFFFFF, t0, nil)
	if len(acked) != 32 {
		t.Fatalf("acked %d across wrap", len(acked))
	}
	for i := 0; i < 200; i++ {
		tr.OnSent(t0, 1)
	}
	if tr.Pending() != 64 || tr.Stats().Lost != 136 {
		t.Fatalf("capacity eviction pending=%d lost=%d", tr.Pending(), tr.Stats().Lost)
	}
}

func TestRTTEstimator(t *testing.T) {
	var e RTTEstimator
	e.Update(100 * time.Millisecond)
	if e.Smoothed() != 100*time.Millisecond || e.Variation() != 50*time.Millisecond {
		t.Fatalf("first sample %v %v", e.Smoothed(), e.Variation())
	}
	e.Update(200 * time.Millisecond)
	if e.Smoothed() != 112500*time.Microsecond {
		t.Fatalf("smoothed %v", e.Smoothed())
	}
	e.Update(-time.Second)
	if e.Samples() != 2 {
		t.Fatal("negative sample counted")
	}
}

func TestStateMachine(t *testing.T) {
	m := NewStateMachine()
	path := []SessionState{StateConnecting, StateHandshaking, StateConnected, StateBindingUDP, StateActive, StateResuming, StateConnected, StateActive, StateClosing, StateClosed}
	for _, s := range path {
		if err := m.Transition(s); err != nil {
			t.Fatalf("transition to %s: %v", s, err)
		}
	}
	if err := m.Transition(StateActive); err == nil {
		t.Fatal("transition out of closed")
	}
	m2 := NewStateMachine()
	if err := m2.Transition(StateActive); err == nil {
		t.Fatal("idle to active accepted")
	}
	if m2.State() != StateIdle {
		t.Fatal("state changed on invalid transition")
	}
	m2.Transition(StateConnecting)
	if _, err := m2.TransitionFrom(StateHandshaking, StateConnected); err == nil {
		t.Fatal("TransitionFrom ignored source set")
	}
	if prev, err := m2.TransitionFrom(StateHandshaking, StateConnecting); err != nil || prev != StateConnecting {
		t.Fatalf("TransitionFrom: %v %v", prev, err)
	}
	if !m2.Close() || m2.Close() {
		t.Fatal("Close reports change once")
	}
	if StateActive.String() != "active" || !StateBindingUDP.Usable() || StateResuming.Usable() {
		t.Fatal("state helpers")
	}
}

func TestSecurityHelpers(t *testing.T) {
	a, err := NewToken()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := NewToken()
	if a == b || a == (Token{}) {
		t.Fatal("tokens not random")
	}
	if !EqualTokens(a, a) || EqualTokens(a, b) {
		t.Fatal("EqualTokens")
	}
	n, _ := NewNonce()
	if n.IsZero() {
		t.Fatal("zero nonce")
	}
	id, _ := NewSessionID()
	if id == 0 {
		t.Fatal("zero session id")
	}
	key := DeriveUDPKey(a)
	proof := BindProof(key, id, n)
	if !VerifyBindProof(key, id, n, proof) {
		t.Fatal("valid proof rejected")
	}
	if VerifyBindProof(key, id+1, n, proof) {
		t.Fatal("proof accepted for other session")
	}
	n2, _ := NewNonce()
	if VerifyBindProof(key, id, n2, proof) {
		t.Fatal("proof accepted for other nonce")
	}
	if VerifyBindProof(DeriveUDPKey(b), id, n, proof) {
		t.Fatal("proof accepted for other key")
	}
	tag := ComputeAuthTag(key[:], []byte("data"))
	if !VerifyAuthTag(key[:], []byte("data"), tag[:]) || VerifyAuthTag(key[:], []byte("datb"), tag[:]) || VerifyAuthTag(key[:], []byte("data"), tag[:8]) {
		t.Fatal("auth tag verification")
	}
}
