package transport

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"testing"
	"testing/iotest"
	"time"

	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
)

// frame encodes a heartbeat with id as a reliable frame.
func frame(t testing.TB, id uint64) []byte {
	b, err := protocol.EncodeMessage(protocol.Header{Sequence: uint32(id)}, &protocol.Heartbeat{ID: id})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// blobFrame encodes a region snapshot carrying n data bytes.
func blobFrame(t testing.TB, n int) []byte {
	b, err := protocol.EncodeMessage(protocol.Header{}, &protocol.RegionSnapshot{Data: bytes.Repeat([]byte{7}, n)})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// checkGoroutines fails when the goroutine count does not return to base.
func checkGoroutines(t *testing.T, base int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		n := runtime.NumGoroutine()
		if n <= base {
			return
		}
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<16)
			t.Fatalf("goroutine leak: %d > %d\n%s", n, base, buf[:runtime.Stack(buf, true)])
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestFrameReaderPartialAndBatchedReads(t *testing.T) {
	var stream []byte
	var want [][]byte
	for i := 0; i < 20; i++ {
		f := frame(t, uint64(i))
		if i%3 == 0 {
			f = blobFrame(t, 300+i)
		}
		want = append(want, f)
		stream = append(stream, f...)
	}
	readers := map[string]io.Reader{
		"one byte":   iotest.OneByteReader(bytes.NewReader(stream)),
		"half":       iotest.HalfReader(bytes.NewReader(stream)),
		"whole":      bytes.NewReader(stream),
		"data + eof": iotest.DataErrReader(bytes.NewReader(stream)),
	}
	for name, r := range readers {
		fr := NewFrameReader(r, protocol.Limits{}, 16)
		for i, w := range want {
			got, err := fr.ReadFrame()
			if err != nil {
				t.Fatalf("%s: frame %d: %v", name, i, err)
			}
			if !bytes.Equal(got, w) {
				t.Fatalf("%s: frame %d differs", name, i)
			}
		}
		if _, err := fr.ReadFrame(); err != io.EOF {
			t.Fatalf("%s: expected io.EOF, got %v", name, err)
		}
	}
}

func TestFrameReaderErrors(t *testing.T) {
	f := blobFrame(t, 100)
	fr := NewFrameReader(bytes.NewReader(f[:len(f)-1]), protocol.Limits{}, 0)
	if _, err := fr.ReadFrame(); !errors.Is(err, protocol.ErrTruncated) {
		t.Fatalf("truncated payload: %v", err)
	}
	fr = NewFrameReader(bytes.NewReader(f[:10]), protocol.Limits{}, 0)
	if _, err := fr.ReadFrame(); !errors.Is(err, protocol.ErrTruncated) {
		t.Fatalf("truncated header: %v", err)
	}
	bad := append([]byte(nil), f...)
	bad[0] = 0
	fr = NewFrameReader(bytes.NewReader(bad), protocol.Limits{}, 0)
	if _, err := fr.ReadFrame(); !errors.Is(err, protocol.ErrBadMagic) {
		t.Fatalf("bad magic: %v", err)
	}
	fr = NewFrameReader(bytes.NewReader(f), protocol.Limits{MaxMessageSize: 64}, 0)
	if _, err := fr.ReadFrame(); !errors.Is(err, protocol.ErrMessageTooLarge) {
		t.Fatalf("oversize: %v", err)
	}
}

// tcpPair returns two connected TCPConns over loopback.
func tcpPair(t *testing.T, cfg TCPConfig) (*TCPConn, *TCPConn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ch := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			close(ch)
			return
		}
		ch <- c
	}()
	c1, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	c2, ok := <-ch
	if !ok {
		t.Fatal("accept failed")
	}
	return NewTCPConn(c1, cfg), NewTCPConn(c2, cfg)
}

func TestTCPOrderedDeliveryBothDirections(t *testing.T) {
	base := runtime.NumGoroutine()
	a, b := tcpPair(t, TCPConfig{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const n = 500
	errc := make(chan error, 2)
	go func() {
		for i := 0; i < n; i++ {
			if err := a.Send(ctx, frame(t, uint64(i))); err != nil {
				errc <- err
				return
			}
		}
		errc <- nil
	}()
	go func() {
		for i := 0; i < n; i++ {
			if err := b.Send(ctx, blobFrame(t, i)); err != nil {
				errc <- err
				return
			}
		}
		errc <- nil
	}()
	for i := 0; i < n; i++ {
		m, err := b.Recv(ctx)
		if err != nil {
			t.Fatal(err)
		}
		p, err := protocol.DecodeMessage(m)
		if err != nil {
			t.Fatal(err)
		}
		if p.Message.(*protocol.Heartbeat).ID != uint64(i) {
			t.Fatalf("out of order at %d", i)
		}
		m, err = a.Recv(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(m, blobFrame(t, i)) {
			t.Fatalf("blob %d differs", i)
		}
	}
	for i := 0; i < 2; i++ {
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
	}
	a.Close()
	if _, err := b.Recv(ctx); err != io.EOF {
		t.Fatalf("expected EOF after remote close, got %v", err)
	}
	b.Close()
	if _, err := a.Recv(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed after local close, got %v", err)
	}
	if err := a.Send(ctx, frame(t, 1)); !errors.Is(err, ErrClosed) {
		t.Fatalf("send after close: %v", err)
	}
	checkGoroutines(t, base)
}

func TestTCPCloseDrainsQueue(t *testing.T) {
	a, b := tcpPair(t, TCPConfig{SendQueue: 1024})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const n = 300
	for i := 0; i < n; i++ {
		if err := a.Send(ctx, blobFrame(t, 1000)); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan struct{})
	go func() {
		a.Close()
		close(done)
	}()
	for i := 0; i < n; i++ {
		if _, err := b.Recv(ctx); err != nil {
			t.Fatalf("message %d lost on graceful close: %v", i, err)
		}
	}
	if _, err := b.Recv(ctx); err != io.EOF {
		t.Fatalf("expected EOF, got %v", err)
	}
	b.Close()
	<-done
}

func TestTCPBackpressureAndCancellation(t *testing.T) {
	base := runtime.NumGoroutine()
	c1, c2 := net.Pipe()
	a := NewTCPConn(c1, TCPConfig{SendQueue: 2, CloseTimeout: 100 * time.Millisecond, WriteTimeout: time.Minute})
	f := frame(t, 1)
	ctx := context.Background()
	fill := func() int {
		n := 0
		for ; n < 100; n++ {
			if err := a.TrySend(f); err != nil {
				if !errors.Is(err, ErrQueueFull) {
					t.Fatal(err)
				}
				return n
			}
		}
		t.Fatal("queue never filled")
		return n
	}
	fill()
	time.Sleep(50 * time.Millisecond)
	fill()
	time.Sleep(50 * time.Millisecond)
	if n := fill(); n != 0 {
		t.Fatalf("writer still draining: %d more accepted", n)
	}
	tctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if err := a.Send(tctx, f); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked send: %v", err)
	}
	if err := TrySend(a, f); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("helper TrySend: %v", err)
	}
	rctx, rcancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer rcancel()
	if _, err := a.Recv(rctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("recv cancellation: %v", err)
	}
	if err := a.Send(ctx, []byte("garbage")); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("invalid frame: %v", err)
	}
	if err := a.Send(ctx, append(frame(t, 1), 0)); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("frame with trailing byte: %v", err)
	}
	a.Close()
	c2.Close()
	checkGoroutines(t, base)
}

func TestTCPPeerResetPropagates(t *testing.T) {
	a, b := tcpPair(t, TCPConfig{})
	b.c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := a.Recv(ctx); err == nil {
		t.Fatal("expected error after peer close")
	}
	a.Close()
	b.Close()
}

func TestTCPListenerAccept(t *testing.T) {
	base := runtime.NumGoroutine()
	n := NewSocketNetwork(TCPConfig{}, UDPConfig{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	l, err := n.Listen(ctx, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c, err := n.Dial(ctx, l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Send(ctx, frame(t, 9)); err != nil {
		t.Fatal(err)
	}
	if m, err := s.Recv(ctx); err != nil || !bytes.Equal(m, frame(t, 9)) {
		t.Fatalf("recv %x %v", m, err)
	}
	actx, acancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer acancel()
	if _, err := l.Accept(actx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("accept cancellation: %v", err)
	}
	l.Close()
	if _, err := l.Accept(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("accept after close: %v", err)
	}
	c.Close()
	s.Close()
	checkGoroutines(t, base)
}

func TestUDPBudgetAndDelivery(t *testing.T) {
	base := runtime.NumGoroutine()
	n := NewSocketNetwork(TCPConfig{}, UDPConfig{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pa, err := n.ListenPacket(ctx, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	pb, err := n.ListenPacket(ctx, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr, err := n.ResolvePacketAddr(pb.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	if err := pa.SendTo(ctx, make([]byte, 1201), addr); !errors.Is(err, ErrDatagramTooLarge) || !errors.Is(err, protocol.ErrMessageTooLarge) {
		t.Fatalf("oversize send: %v", err)
	}
	raw, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.WriteTo(make([]byte, 1500), addr); err != nil {
		t.Fatal(err)
	}
	raw.Close()
	if err := pa.SendTo(ctx, []byte("hello"), addr); err != nil {
		t.Fatal(err)
	}
	b, from, err := pb.RecvFrom(ctx)
	if err != nil || string(b) != "hello" || from.String() != pa.LocalAddr().String() {
		t.Fatalf("recv %q from %v: %v", b, from, err)
	}
	if st := pb.(*UDPConn).Stats(); st.Oversize != 1 {
		t.Fatalf("oversize datagram not dropped: %+v", st)
	}
	rctx, rcancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer rcancel()
	if _, _, err := pb.RecvFrom(rctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("recv cancellation: %v", err)
	}
	pa.Close()
	pb.Close()
	if _, _, err := pb.RecvFrom(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("recv after close: %v", err)
	}
	if err := pb.SendTo(ctx, []byte("x"), addr); !errors.Is(err, ErrClosed) {
		t.Fatalf("send after close: %v", err)
	}
	checkGoroutines(t, base)
}

func FuzzFrameStream(f *testing.F) {
	var stream []byte
	for i := 0; i < 3; i++ {
		stream = append(stream, frame(f, uint64(i))...)
	}
	f.Add(stream, uint8(1))
	f.Add(blobFrame(f, 50), uint8(7))
	f.Add([]byte("SB\x01\x00\x00\x07\x00\x00"), uint8(3))
	lim := protocol.Limits{MaxMessageSize: 4096}
	f.Fuzz(func(t *testing.T, data []byte, chunk uint8) {
		var r io.Reader = bytes.NewReader(data)
		if chunk%2 == 1 {
			r = iotest.OneByteReader(r)
		}
		fr := NewFrameReader(r, lim, 16)
		total := 0
		for {
			m, err := fr.ReadFrame()
			if err != nil {
				break
			}
			total += len(m)
			if total > len(data) {
				t.Fatalf("returned more bytes than input")
			}
			h, err := protocol.DecodeHeader(m)
			if err != nil || h.FrameSize() != len(m) {
				t.Fatalf("returned invalid frame %x: %v", m, err)
			}
		}
	})
}
