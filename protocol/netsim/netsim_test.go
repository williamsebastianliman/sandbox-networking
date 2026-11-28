package netsim

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
	"github.com/williamsebastianliman/sandbox-networking/protocol/transport"
)

// pkt returns an 8-byte packet carrying i.
func pkt(i int) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(i))
	return b
}

// id extracts the counter of a packet built by pkt.
func id(b []byte) int { return int(binary.BigEndian.Uint64(b)) }

type delivery struct {
	id int
	at time.Duration
}

// run sends n packets one millisecond apart over a fresh link and returns
// every delivery with its time offset.
func run(seed uint64, c Conditions, n int) ([]delivery, LinkStats) {
	clk := clock.NewManual(time.Time{})
	start := clk.Now()
	l := NewLink(clk, seed, c)
	var out []delivery
	collect := func() {
		for _, p := range l.Poll() {
			out = append(out, delivery{id(p), clk.Now().Sub(start)})
		}
	}
	for i := 0; i < n; i++ {
		l.Send(pkt(i))
		clk.Advance(time.Millisecond)
		collect()
	}
	for l.Pending() > 0 {
		next, _ := l.NextDelivery()
		clk.Set(next)
		collect()
	}
	return out, l.Stats()
}

func TestLinkDeterminism(t *testing.T) {
	c := Conditions{Latency: 30 * time.Millisecond, Jitter: 10 * time.Millisecond, Loss: 0.1, Duplicate: 0.05, Reorder: 0.1, Burst: GilbertElliott{PGoodToBad: 0.02, PBadToGood: 0.3, BadLoss: 0.8}}
	a, sa := run(42, c, 2000)
	b, sb := run(42, c, 2000)
	if !reflect.DeepEqual(a, b) || sa != sb {
		t.Fatal("same seed produced different delivery patterns")
	}
	d, _ := run(43, c, 2000)
	if reflect.DeepEqual(a, d) {
		t.Fatal("different seeds produced identical patterns")
	}
	if sa.Sent != 2000 || sa.Delivered != sa.Sent-sa.Dropped+sa.Duplicated {
		t.Fatalf("inconsistent stats %+v", sa)
	}
}

func TestLinkLatencyAndJitterPreserveOrder(t *testing.T) {
	clk := clock.NewManual(time.Time{})
	l := NewLink(clk, 1, Conditions{Latency: 50 * time.Millisecond})
	l.Send([]byte("a"))
	if got := l.Poll(); len(got) != 0 {
		t.Fatal("delivered before latency")
	}
	clk.Advance(49 * time.Millisecond)
	if _, ok := l.TryRecv(); ok {
		t.Fatal("delivered 1ms early")
	}
	clk.Advance(time.Millisecond)
	if p, ok := l.TryRecv(); !ok || string(p) != "a" {
		t.Fatal("not delivered at latency")
	}
	out, _ := run(7, Conditions{Latency: 20 * time.Millisecond, Jitter: 15 * time.Millisecond}, 500)
	if len(out) != 500 {
		t.Fatalf("lost packets without loss: %d", len(out))
	}
	for i, d := range out {
		if d.id != i {
			t.Fatalf("jitter reordered packet %d at %d", d.id, i)
		}
		sent := time.Duration(i) * time.Millisecond
		if lat := d.at - sent; lat < 20*time.Millisecond {
			t.Fatalf("packet %d latency %v below base", i, lat)
		}
	}
}

func TestLinkRandomLoss(t *testing.T) {
	_, st := run(3, Conditions{Loss: 0.2}, 10000)
	rate := float64(st.Dropped) / float64(st.Sent)
	if rate < 0.18 || rate > 0.22 || st.DroppedLoss != st.Dropped {
		t.Fatalf("loss rate %.3f stats %+v", rate, st)
	}
}

func TestLinkBurstLoss(t *testing.T) {
	ge := GilbertElliott{PGoodToBad: 0.05, PBadToGood: 0.3, BadLoss: 1}
	out, st := run(5, Conditions{Burst: ge}, 20000)
	if st.DroppedBurst == 0 || st.DroppedLoss != 0 {
		t.Fatalf("stats %+v", st)
	}
	expected := ge.PGoodToBad / (ge.PGoodToBad + ge.PBadToGood)
	rate := float64(st.Dropped) / float64(st.Sent)
	if math.Abs(rate-expected) > 0.03 {
		t.Fatalf("burst loss rate %.3f, stationary %.3f", rate, expected)
	}
	got := map[int]bool{}
	for _, d := range out {
		got[d.id] = true
	}
	runs, lost := 0, 0
	for i := 0; i < 20000; i++ {
		if !got[i] {
			lost++
			if i == 0 || got[i-1] {
				runs++
			}
		}
	}
	if mean := float64(lost) / float64(runs); mean < 2 {
		t.Fatalf("mean loss run %.2f; burst loss should cluster", mean)
	}
}

func TestLinkDuplicationAndReordering(t *testing.T) {
	out, st := run(9, Conditions{Latency: 10 * time.Millisecond, Duplicate: 0.5}, 4000)
	if st.Duplicated < 1800 || st.Duplicated > 2200 || uint64(len(out)) != st.Sent+st.Duplicated {
		t.Fatalf("duplication stats %+v delivered %d", st, len(out))
	}
	out, st = run(11, Conditions{Latency: 10 * time.Millisecond, Reorder: 0.2, ReorderDelay: 5 * time.Millisecond}, 4000)
	inversions := 0
	for i := 1; i < len(out); i++ {
		if out[i].id < out[i-1].id {
			inversions++
		}
	}
	if st.Reordered < 700 || inversions == 0 || len(out) != 4000 {
		t.Fatalf("reorder stats %+v inversions %d", st, inversions)
	}
}

func TestLinkDownAndWindows(t *testing.T) {
	_, st := run(1, Conditions{Down: true}, 100)
	if st.DroppedDown != 100 {
		t.Fatalf("down link delivered: %+v", st)
	}
	clk := clock.NewManual(time.Time{})
	start := clk.Now()
	l := NewLink(clk, 1, Conditions{DownWindows: []Window{{Start: start.Add(10 * time.Millisecond), End: start.Add(20 * time.Millisecond)}}})
	for i := 0; i < 30; i++ {
		l.Send(pkt(i))
		clk.Advance(time.Millisecond)
	}
	got := l.Poll()
	if len(got) != 20 || l.Stats().DroppedDown != 10 {
		t.Fatalf("down window delivered %d stats %+v", len(got), l.Stats())
	}
	for _, p := range got {
		if i := id(p); i >= 10 && i < 20 {
			t.Fatalf("packet %d sent inside window delivered", i)
		}
	}
	l.SetConditions(Conditions{Down: true})
	if l.Send(pkt(1)) {
		t.Fatal("send accepted after SetConditions down")
	}
	if !l.Conditions().Down {
		t.Fatal("conditions not updated")
	}
}

func TestLinkBandwidth(t *testing.T) {
	clk := clock.NewManual(time.Time{})
	start := clk.Now()
	l := NewLink(clk, 1, Conditions{Bandwidth: 1000, QueueBytes: 250})
	for i := 0; i < 5; i++ {
		l.Send(make([]byte, 100))
	}
	if st := l.Stats(); st.DroppedQueue != 3 {
		t.Fatalf("queue drops %+v", st)
	}
	var times []time.Duration
	for l.Pending() > 0 {
		next, _ := l.NextDelivery()
		clk.Set(next)
		for range l.Poll() {
			times = append(times, clk.Now().Sub(start))
		}
	}
	if !reflect.DeepEqual(times, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}) {
		t.Fatalf("serialisation times %v", times)
	}
}

func TestReliableLink(t *testing.T) {
	clk := clock.NewManual(time.Time{})
	start := clk.Now()
	l := NewReliableLink(clk, 1, Conditions{Latency: 5 * time.Millisecond, Jitter: 5 * time.Millisecond, Loss: 0.9, Duplicate: 1, Reorder: 1, DownWindows: []Window{{Start: start, End: start.Add(100 * time.Millisecond)}}})
	for i := 0; i < 50; i++ {
		l.Send(pkt(i))
	}
	clk.Advance(99 * time.Millisecond)
	if len(l.Poll()) != 0 {
		t.Fatal("delivered during down window")
	}
	clk.Advance(20 * time.Millisecond)
	got := l.Poll()
	if len(got) != 50 {
		t.Fatalf("reliable link delivered %d", len(got))
	}
	for i, p := range got {
		if id(p) != i {
			t.Fatal("reliable link reordered")
		}
	}
}

func TestLinkBlockingRecvManualClock(t *testing.T) {
	clk := clock.NewManual(time.Time{})
	l := NewLink(clk, 1, Conditions{Latency: 40 * time.Millisecond})
	got := make(chan []byte, 1)
	errc := make(chan error, 1)
	go func() {
		p, err := l.Recv(context.Background())
		if err != nil {
			errc <- err
			return
		}
		got <- p
	}()
	l.Send([]byte("x"))
	for clk.PendingTimers() == 0 {
		time.Sleep(time.Millisecond)
	}
	select {
	case <-got:
		t.Fatal("received before clock advanced")
	case <-time.After(20 * time.Millisecond):
	}
	clk.Advance(40 * time.Millisecond)
	select {
	case p := <-got:
		if string(p) != "x" {
			t.Fatal("wrong packet")
		}
	case err := <-errc:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatal("blocked receive not woken by clock")
	}
	go func() {
		_, err := l.Recv(context.Background())
		errc <- err
	}()
	time.Sleep(10 * time.Millisecond)
	l.Close()
	if err := <-errc; !errors.Is(err, transport.ErrClosed) {
		t.Fatalf("recv after close: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	l2 := NewLink(clock.Real(), 1, Conditions{})
	if _, err := l2.Recv(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ctx cancel: %v", err)
	}
}

func TestNetworkStreamsAndPackets(t *testing.T) {
	clk := clock.NewManual(time.Time{})
	n := NewNetwork(clk, 1, Config{})
	n.SetStreamConditions(Conditions{Latency: 10 * time.Millisecond})
	n.SetPacketConditions(Conditions{Latency: 20 * time.Millisecond})
	server, client := n.Host("server"), n.Host("client")
	ctx := context.Background()
	l, err := server.Listen(ctx, ":7000")
	if err != nil {
		t.Fatal(err)
	}
	if l.Addr().String() != "server:7000" {
		t.Fatalf("listen addr %s", l.Addr())
	}
	if _, err := server.Listen(ctx, "server:7000"); !errors.Is(err, ErrAddrInUse) {
		t.Fatalf("double listen: %v", err)
	}
	if _, err := client.Dial(ctx, "server:7999"); !errors.Is(err, ErrConnRefused) {
		t.Fatalf("dial refused: %v", err)
	}
	cc, err := client.Dial(ctx, "server:7000")
	if err != nil {
		t.Fatal(err)
	}
	sc, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sc.RemoteAddr().String() != cc.LocalAddr().String() {
		t.Fatalf("addresses %s vs %s", sc.RemoteAddr(), cc.LocalAddr())
	}
	for i := 0; i < 3; i++ {
		if err := cc.Send(ctx, pkt(i)); err != nil {
			t.Fatal(err)
		}
	}
	if m, ok := sc.(*streamConn).in.tryPop(); ok {
		t.Fatalf("stream delivered early: %v", m)
	}
	clk.Advance(10 * time.Millisecond)
	for i := 0; i < 3; i++ {
		m, err := sc.Recv(ctx)
		if err != nil || id(m) != i {
			t.Fatalf("stream recv %d: %v %v", i, m, err)
		}
	}
	cc.Close()
	clk.Advance(10 * time.Millisecond)
	if _, err := sc.Recv(ctx); err != io.EOF {
		t.Fatalf("expected EOF, got %v", err)
	}
	if err := sc.Send(ctx, pkt(1)); !errors.Is(err, ErrConnReset) {
		t.Fatalf("send to closed peer: %v", err)
	}
	sp, err := server.ListenPacket(ctx, ":7001")
	if err != nil {
		t.Fatal(err)
	}
	cp, err := client.ListenPacket(ctx, ":0")
	if err != nil {
		t.Fatal(err)
	}
	dst, _ := client.ResolvePacketAddr("server:7001")
	if err := cp.SendTo(ctx, make([]byte, 1201), dst); !errors.Is(err, transport.ErrDatagramTooLarge) {
		t.Fatalf("oversize datagram: %v", err)
	}
	if err := cp.SendTo(ctx, []byte("ping"), dst); err != nil {
		t.Fatal(err)
	}
	clk.Advance(20 * time.Millisecond)
	b, from, err := sp.RecvFrom(ctx)
	if err != nil || string(b) != "ping" || from.String() != cp.LocalAddr().String() {
		t.Fatalf("packet %q from %v: %v", b, from, err)
	}
	if st := n.FlowStats("client", "server"); st.Delivered != 1 || st.Sent != 1 {
		t.Fatalf("flow stats %+v", st)
	}
	n.SetLinkConditions("client", "server", Conditions{Down: true})
	cp.SendTo(ctx, []byte("lost"), dst)
	if st := n.FlowStats("client", "server"); st.DroppedDown != 1 {
		t.Fatalf("host-pair rule not applied: %+v", st)
	}
	unknown, _ := client.ResolvePacketAddr("nowhere:1")
	cp.SendTo(ctx, []byte("x"), unknown)
	if n.Unroutable() != 1 {
		t.Fatal("unroutable datagram not counted")
	}
	sp.Close()
	cp.Close()
	l.Close()
}

func TestNetworkSeverStreams(t *testing.T) {
	n := NewNetwork(nil, 1, Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	l, _ := n.Host("s").Listen(ctx, ":1")
	cc, _ := n.Host("c").Dial(ctx, "s:1")
	sc, _ := l.Accept(ctx)
	if got := n.SeverStreams("c"); got != 2 {
		t.Fatalf("severed %d", got)
	}
	if _, err := sc.Recv(ctx); !errors.Is(err, ErrConnReset) {
		t.Fatalf("server side: %v", err)
	}
	if _, err := cc.Recv(ctx); !errors.Is(err, ErrConnReset) {
		t.Fatalf("client side: %v", err)
	}
	if err := cc.Send(ctx, []byte("x")); !errors.Is(err, ErrConnReset) {
		t.Fatalf("send after sever: %v", err)
	}
	cc.Close()
	sc.Close()
	l.Close()
}

func TestNetworkStreamBackpressure(t *testing.T) {
	n := NewNetwork(nil, 1, Config{StreamQueue: 4})
	ctx := context.Background()
	l, _ := n.Host("s").Listen(ctx, ":1")
	cc, _ := n.Host("c").Dial(ctx, "s:1")
	sc, _ := l.Accept(ctx)
	for i := 0; i < 4; i++ {
		if err := cc.Send(ctx, pkt(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := transport.TrySend(cc, pkt(9)); !errors.Is(err, transport.ErrQueueFull) {
		t.Fatalf("full stream: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- cc.Send(ctx, pkt(4)) }()
	select {
	case <-done:
		t.Fatal("send did not block on full stream")
	case <-time.After(20 * time.Millisecond):
	}
	if _, err := sc.Recv(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	cc.Close()
	sc.Close()
}
