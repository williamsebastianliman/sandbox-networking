package input

import (
	"testing"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// move is a test continuous input.
type move struct {
	X, Y int8
}

// ticksOf returns the ticks of a batch.
func ticksOf(b []Command[move]) []sim.Tick {
	out := make([]sim.Tick, len(b))
	for i, c := range b {
		out[i] = c.Tick
	}
	return out
}

// equalTicks reports whether a and b are equal.
func equalTicks(a, b []sim.Tick) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestRedundantBatches verifies the exact packet contents: packet1 {101,102},
// packet2 {101..104}, packet3 {103..106} after 101 and 102 are acknowledged.
func TestRedundantBatches(t *testing.T) {
	s := NewSender[move](SenderConfig{})
	rec := func(tk sim.Tick) {
		if err := s.Record(tk, move{X: int8(tk - 100)}); err != nil {
			t.Fatal(err)
		}
	}
	rec(101)
	rec(102)
	p1 := s.Batch(nil)
	rec(103)
	rec(104)
	p2 := s.Batch(nil)
	s.Ack(102)
	rec(105)
	rec(106)
	p3 := s.Batch(nil)
	if !equalTicks(ticksOf(p1), []sim.Tick{101, 102}) {
		t.Fatalf("packet1 = %v", ticksOf(p1))
	}
	if !equalTicks(ticksOf(p2), []sim.Tick{101, 102, 103, 104}) {
		t.Fatalf("packet2 = %v", ticksOf(p2))
	}
	if !equalTicks(ticksOf(p3), []sim.Tick{103, 104, 105, 106}) {
		t.Fatalf("packet3 = %v", ticksOf(p3))
	}
	if p3[2].Input.X != 5 {
		t.Fatalf("input payload not preserved: %+v", p3[2])
	}
	st := s.Stats()
	if st.Resent != 4 || st.CommandsSent != 10 || st.Unacked != 4 {
		t.Fatalf("stats %+v", st)
	}
	if err := s.Record(106, move{}); err != ErrTickOrder {
		t.Fatalf("duplicate tick err = %v", err)
	}
	if in, ok := s.Lookup(105); !ok || in.X != 5 {
		t.Fatalf("lookup 105 = %v %v", in, ok)
	}
	if _, ok := s.Lookup(101); ok {
		t.Fatal("acked command still retained")
	}
}

// TestBatchWindowLimits verifies MaxCommands and MaxAge bound the batch.
func TestBatchWindowLimits(t *testing.T) {
	s := NewSender[move](SenderConfig{MaxCommands: 3, MaxAge: 100})
	for tk := sim.Tick(1); tk <= 10; tk++ {
		_ = s.Record(tk, move{})
	}
	if got := ticksOf(s.Batch(nil)); !equalTicks(got, []sim.Tick{8, 9, 10}) {
		t.Fatalf("max commands batch = %v", got)
	}
	a := NewSender[move](SenderConfig{MaxCommands: 16, MaxAge: 2})
	for tk := sim.Tick(1); tk <= 10; tk++ {
		_ = a.Record(tk, move{})
	}
	if got := ticksOf(a.Batch(nil)); !equalTicks(got, []sim.Tick{8, 9, 10}) {
		t.Fatalf("max age batch = %v", got)
	}
}

// TestAdaptiveRedundancy verifies the adaptive window grows with loss.
func TestAdaptiveRedundancy(t *testing.T) {
	s := NewSender[move](SenderConfig{Adaptive: true, MaxCommands: 16})
	if w := s.Window(); w != 2 {
		t.Fatalf("lossless window = %d, want 2", w)
	}
	s.SetLoss(0.1)
	if w := s.Window(); w != 6 {
		t.Fatalf("10%% loss window = %d, want 6", w)
	}
	s.SetLoss(0.5)
	if w := s.Window(); w != 16 {
		t.Fatalf("50%% loss window = %d, want 16", w)
	}
}

// TestLostPacketRecovery verifies that commands of a lost packet reach the
// server through the next redundant packet and duplicates are ignored.
func TestLostPacketRecovery(t *testing.T) {
	cli := NewSender[move](SenderConfig{})
	srv := NewBuffer[move](BufferConfig[move]{}, 100)
	_ = cli.Record(101, move{X: 1})
	_ = cli.Record(102, move{X: 2})
	_ = cli.Batch(nil)
	_ = cli.Record(103, move{X: 3})
	_ = cli.Record(104, move{X: 4})
	p2 := cli.Batch(nil)
	for _, c := range p2 {
		if r := srv.Add(c.Tick, c.Input); r != Accepted {
			t.Fatalf("tick %d: %v", c.Tick, r)
		}
	}
	for _, c := range p2 {
		if r := srv.Add(c.Tick, move{X: 99}); r != Duplicate {
			t.Fatalf("redelivery tick %d: %v", c.Tick, r)
		}
	}
	if srv.Ack() != 104 {
		t.Fatalf("ack = %d, want 104", srv.Ack())
	}
	cli.Ack(srv.Ack())
	for tk := sim.Tick(101); tk <= 104; tk++ {
		in, missing := srv.Consume(tk)
		if missing || in.X != int8(tk-100) {
			t.Fatalf("tick %d: %v missing=%v", tk, in, missing)
		}
	}
	if len(cli.Batch(nil)) != 0 {
		t.Fatal("acked commands resent")
	}
	if st := srv.Stats(); st.Duplicates != 4 || st.Missing != 0 {
		t.Fatalf("stats %+v", st)
	}
}

// TestLateAndFutureRejection verifies late and too-far-future rejection and
// that buffer memory stays bounded under a flood.
func TestLateAndFutureRejection(t *testing.T) {
	b := NewBuffer[move](BufferConfig[move]{MaxFutureTicks: 8}, 50)
	b.Consume(51)
	b.Consume(52)
	if r := b.Add(52, move{}); r != Late {
		t.Fatalf("tick 52 = %v, want late", r)
	}
	if r := b.Add(10, move{}); r != Late {
		t.Fatalf("tick 10 = %v, want late", r)
	}
	if r := b.Add(60, move{}); r != Accepted {
		t.Fatalf("tick 60 = %v, want accepted", r)
	}
	if r := b.Add(61, move{}); r != TooFarFuture {
		t.Fatalf("tick 61 = %v, want too far", r)
	}
	for tk := sim.Tick(53); tk < 100000; tk++ {
		b.Add(tk, move{X: 1})
	}
	if b.Len() > 8 || len(b.slots) != 8 {
		t.Fatalf("buffer grew: len=%d slots=%d", b.Len(), len(b.slots))
	}
	st := b.Stats()
	if st.Late != 2 || st.TooFarFuture == 0 || st.MaxBuffered > 8 {
		t.Fatalf("stats %+v", st)
	}
}

// TestMissingInputRepeatLast verifies repeat-last until the timeout, then neutral.
func TestMissingInputRepeatLast(t *testing.T) {
	neutral := move{}
	b := NewBuffer[move](BufferConfig[move]{Policy: sim.MissingRepeatLast, MissingTimeout: 3, Neutral: neutral}, 0)
	b.Add(1, move{X: 5, Y: -1})
	if in, missing := b.Consume(1); missing || in.X != 5 {
		t.Fatalf("tick 1 = %v %v", in, missing)
	}
	for tk := sim.Tick(2); tk <= 4; tk++ {
		in, missing := b.Consume(tk)
		if !missing || in != (move{X: 5, Y: -1}) {
			t.Fatalf("tick %d = %v %v, want repeated", tk, in, missing)
		}
	}
	for tk := sim.Tick(5); tk <= 7; tk++ {
		if in, missing := b.Consume(tk); !missing || in != neutral {
			t.Fatalf("tick %d = %v, want neutral after timeout", tk, in)
		}
	}
	b.Add(8, move{X: 2})
	if in, missing := b.Consume(8); missing || in.X != 2 {
		t.Fatalf("tick 8 = %v %v", in, missing)
	}
	if in, _ := b.Consume(9); in.X != 2 {
		t.Fatalf("streak not reset: %v", in)
	}
	st := b.Stats()
	if st.Repeated != 4 || st.Neutral != 3 || st.Missing != 7 {
		t.Fatalf("stats %+v", st)
	}
}

// TestMissingInputNeutralAndCustom verifies the neutral and custom policies.
func TestMissingInputNeutralAndCustom(t *testing.T) {
	n := NewBuffer[move](BufferConfig[move]{Policy: sim.MissingNeutral, Neutral: move{Y: 7}}, 0)
	n.Add(1, move{X: 3})
	n.Consume(1)
	if in, missing := n.Consume(2); !missing || in != (move{Y: 7}) {
		t.Fatalf("neutral policy = %v", in)
	}
	var calls []int
	c := NewBuffer[move](BufferConfig[move]{
		Policy:            sim.MissingCustom,
		DisconnectTimeout: 4,
		Predict: func(last move, missed int) move {
			calls = append(calls, missed)
			return move{X: last.X / int8(missed+1)}
		},
	}, 0)
	c.Add(1, move{X: 12})
	c.Consume(1)
	if in, _ := c.Consume(2); in.X != 6 {
		t.Fatalf("custom missed 1 = %v", in)
	}
	if in, _ := c.Consume(3); in.X != 4 {
		t.Fatalf("custom missed 2 = %v", in)
	}
	c.Consume(4)
	c.Consume(5)
	if in, _ := c.Consume(6); in != (move{}) {
		t.Fatalf("custom beyond disconnect timeout = %v", in)
	}
	if len(calls) != 4 || calls[3] != 4 {
		t.Fatalf("predict calls %v", calls)
	}
}

// TestMovementTimeoutAndDisconnect verifies a player holding "forward"
// stops after the timeout and disconnected players get neutral input.
func TestMovementTimeoutAndDisconnect(t *testing.T) {
	b := NewBuffer[move](BufferConfig[move]{MissingTimeout: 10}, 0)
	b.Add(1, move{X: 1})
	b.Consume(1)
	moving := 0
	for tk := sim.Tick(2); tk <= 200; tk++ {
		if in, _ := b.Consume(tk); in.X != 0 {
			moving++
		}
	}
	if moving != 10 {
		t.Fatalf("moved for %d ticks after input stopped, want 10", moving)
	}
	d := NewBuffer[move](BufferConfig[move]{MissingTimeout: 100}, 0)
	d.Add(1, move{X: 1})
	d.Add(2, move{X: 1})
	d.Consume(1)
	d.SetConnected(false)
	if in, missing := d.Consume(2); in.X != 0 || !missing {
		t.Fatalf("disconnected player got %v", in)
	}
	if in, _ := d.Consume(3); in.X != 0 {
		t.Fatalf("disconnected player repeated %v", in)
	}
}

// TestCommandSlack verifies slack measurement for early and late commands
// and the contiguous acknowledgment across consumed gaps.
func TestCommandSlack(t *testing.T) {
	b := NewBuffer[move](BufferConfig[move]{}, 100)
	b.Add(104, move{})
	if s := b.Slack(); s.Last != 3 {
		t.Fatalf("slack = %+v, want 3", s)
	}
	b.Add(103, move{})
	if s := b.Slack(); s.Samples != 1 {
		t.Fatalf("older command recorded slack: %+v", s)
	}
	for tk := sim.Tick(101); tk <= 106; tk++ {
		b.Consume(tk)
	}
	b.Add(106, move{})
	if s := b.Slack(); s.Last != -1 || s.Min != -1 {
		t.Fatalf("late slack = %+v, want -1", s)
	}
	if b.Ack() != 106 {
		t.Fatalf("ack = %d, want 106", b.Ack())
	}
	b.Add(108, move{})
	if b.Ack() != 106 {
		t.Fatalf("ack with gap = %d, want 106", b.Ack())
	}
	b.Add(107, move{})
	if b.Ack() != 108 {
		t.Fatalf("ack after fill = %d, want 108", b.Ack())
	}
}

// TestEventResendUntilAck verifies events are resent in every batch until
// acknowledged, recovered after packet loss, and resolved with callbacks.
func TestEventResendUntilAck(t *testing.T) {
	var log []EventResult
	cli := NewEventSender(EventSenderConfig{OnStatus: func(r EventResult) { log = append(log, r) }})
	srv := NewEventBuffer(EventBufferConfig{}, 100)
	id, err := cli.Submit(1, 103, 0, []byte("jump"))
	if err != nil || id != 1 {
		t.Fatalf("submit = %d %v", id, err)
	}
	id2, _ := cli.Submit(2, 104, 0, nil)
	if id2 != 2 {
		t.Fatalf("second id = %d", id2)
	}
	for i := 0; i < 3; i++ {
		if b := cli.Batch(nil); len(b) != 2 {
			t.Fatalf("batch %d has %d events", i, len(b))
		}
	}
	for _, ev := range cli.Batch(nil) {
		srv.Add(ev)
	}
	for _, a := range srv.DrainAcks(nil) {
		cli.Ack(a)
	}
	if st, _ := cli.Status(id); st != EventReceived {
		t.Fatalf("status = %v", st)
	}
	if len(cli.Batch(nil)) != 0 {
		t.Fatal("received events still resent")
	}
	var executed []sim.Event
	for tk := sim.Tick(101); tk <= 105; tk++ {
		got := srv.Take(tk, nil)
		for _, ev := range got {
			if ev.Tick != tk {
				t.Fatalf("event %d executed at %d, want %d", ev.ID, tk, ev.Tick)
			}
		}
		executed = append(executed, got...)
	}
	if len(executed) != 2 || string(executed[0].Data) != "jump" {
		t.Fatalf("executed %+v", executed)
	}
	for _, a := range srv.DrainAcks(nil) {
		cli.Ack(a)
	}
	if st, ok := cli.Status(id); !ok || st != EventExecuted || cli.Pending() != 0 {
		t.Fatalf("final status %v pending %d", st, cli.Pending())
	}
	want := []EventStatus{EventPending, EventPending, EventReceived, EventReceived, EventExecuted, EventExecuted}
	if len(log) != len(want) {
		t.Fatalf("callbacks %+v", log)
	}
	for i, w := range want {
		if log[i].Status != w {
			t.Fatalf("callback %d = %v, want %v", i, log[i].Status, w)
		}
	}
	if log[4].Tick != 103 {
		t.Fatalf("executed tick = %d", log[4].Tick)
	}
}

// TestDuplicateJumpExecutesOnce verifies that the same jump event received
// five times executes exactly once.
func TestDuplicateJumpExecutesOnce(t *testing.T) {
	srv := NewEventBuffer(EventBufferConfig{}, 10)
	jump := sim.Event{ID: 7, Kind: 1, Tick: 12}
	dups := 0
	for i := 0; i < 5; i++ {
		if _, dup := srv.Add(jump); dup {
			dups++
		}
	}
	executions := 0
	for tk := sim.Tick(11); tk <= 20; tk++ {
		executions += len(srv.Take(tk, nil))
		if tk == 12 {
			srv.Add(jump)
			srv.Add(jump)
		}
	}
	if executions != 1 || dups != 4 {
		t.Fatalf("executions=%d dups=%d", executions, dups)
	}
	acks := srv.DrainAcks(nil)
	last := acks[len(acks)-1]
	if last.ID != 7 || last.Status != EventExecuted {
		t.Fatalf("re-ack after execution = %+v", last)
	}
}

// TestEventLateAndExpired verifies late execution, the reject-late policy,
// expiry and too-far-future rejection.
func TestEventLateAndExpired(t *testing.T) {
	srv := NewEventBuffer(EventBufferConfig{MaxFutureTicks: 10}, 50)
	if st, _ := srv.Add(sim.Event{ID: 1, Tick: 45, Expire: 55}); st != EventReceived {
		t.Fatalf("late event = %v", st)
	}
	if st, _ := srv.Add(sim.Event{ID: 2, Tick: 40, Expire: 50}); st != EventExpired {
		t.Fatalf("expired event = %v", st)
	}
	if st, _ := srv.Add(sim.Event{ID: 3, Tick: 70}); st != EventRejected {
		t.Fatalf("far event = %v", st)
	}
	got := srv.Take(51, nil)
	if len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("late event not executed at next tick: %+v", got)
	}
	rj := NewEventBuffer(EventBufferConfig{LatePolicy: LateReject}, 50)
	if st, _ := rj.Add(sim.Event{ID: 1, Tick: 45, Expire: 55}); st != EventRejected {
		t.Fatalf("reject-late policy = %v", st)
	}
	sk := NewEventBuffer(EventBufferConfig{}, 0)
	sk.Add(sim.Event{ID: 1, Tick: 2, Expire: 3})
	if got := sk.Take(5, nil); len(got) != 0 || sk.Stats().Expired != 1 {
		t.Fatalf("expired at take: %+v %+v", got, sk.Stats())
	}
	cli := NewEventSender(EventSenderConfig{})
	id, _ := cli.Submit(1, 10, 12, nil)
	cli.Expire(12)
	if st, _ := cli.Status(id); st != EventPending {
		t.Fatalf("expired too early: %v", st)
	}
	cli.Expire(13)
	if st, _ := cli.Status(id); st != EventExpired || cli.Pending() != 0 {
		t.Fatalf("local expiry status %v", st)
	}
}

// TestEventMemoryBounded verifies the remembered-id set stays bounded and
// old redundant copies never execute again.
func TestEventMemoryBounded(t *testing.T) {
	srv := NewEventBuffer(EventBufferConfig{Remember: 64, MaxPending: 64}, 0)
	executed := map[sim.EventID]int{}
	id := sim.EventID(1)
	for tk := sim.Tick(1); tk <= 2000; tk++ {
		ev := sim.Event{ID: id, Tick: tk + 1}
		id++
		srv.Add(ev)
		if tk > 3 {
			srv.Add(sim.Event{ID: ev.ID - 2, Tick: tk - 1})
		}
		if tk > 200 {
			srv.Add(sim.Event{ID: 5, Tick: tk + 1})
		}
		for _, e := range srv.Take(tk, nil) {
			executed[e.ID]++
		}
		srv.DrainAcks(nil)
	}
	for eid, n := range executed {
		if n != 1 {
			t.Fatalf("event %d executed %d times", eid, n)
		}
	}
	if len(srv.seen) > 64 || len(srv.order) > 64 {
		t.Fatalf("remembered set grew to %d", len(srv.seen))
	}
	if len(executed) != 1999 {
		t.Fatalf("executed %d distinct events, want 1999", len(executed))
	}
	if srv.Stats().Watermark == 0 {
		t.Fatal("watermark not advanced")
	}
}

// TestEventSenderLimits verifies the pending limit and batch bound.
func TestEventSenderLimits(t *testing.T) {
	s := NewEventSender(EventSenderConfig{MaxPending: 3, MaxBatch: 2})
	for i := 0; i < 3; i++ {
		if _, err := s.Submit(1, 10, 0, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Submit(1, 10, 0, nil); err != ErrTooManyPending {
		t.Fatalf("err = %v", err)
	}
	if b := s.Batch(nil); len(b) != 2 || b[0].ID != 1 || b[1].ID != 2 {
		t.Fatalf("batch %+v", b)
	}
	s.Ack(EventResult{ID: 99, Status: EventExecuted})
	if s.Pending() != 3 {
		t.Fatal("unknown ack changed state")
	}
}
