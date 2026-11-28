package netcode_test

import (
	"testing"
	"time"

	netcode "github.com/williamsebastianliman/sandbox-networking/netcode"
	"github.com/williamsebastianliman/sandbox-networking/netcode/examples/platformer"
	"github.com/williamsebastianliman/sandbox-networking/netcode/interest"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
	"github.com/williamsebastianliman/sandbox-networking/protocol/clock"
)

type encodingLink struct{ wire *netcode.Wire }

// Send encodes m and discards the frame.
func (l encodingLink) Send(m protocol.Message, ch protocol.Channel) error {
	_, err := l.wire.Encode(m, ch, time.Time{})
	return err
}

// BenchmarkServerStep100Players measures one authoritative tick with 100
// joined players, including simulation, interest management, delta
// snapshots and frame encoding at the 20 Hz snapshot rate.
func BenchmarkServerStep100Players(b *testing.B) {
	clk := clock.NewManual(time.Time{})
	w, err := platformer.NewWorld(1, 8, 2, nil)
	if err != nil {
		b.Fatal(err)
	}
	srv, err := netcode.NewServer(netcode.ServerConfig[state, inp]{
		Simulation: platformer.Sim{},
		StateCodec: platformer.StateCodec{},
		InputCodec: platformer.InputCodec{},
		NewPlayer:  func(p sim.PlayerID, _ sim.WorldID) state { return state{X: float64(p)} },
		Position:   platformer.Point,
		Interest:   interest.Config{Mode: interest.ModeRadius, Radius: 30, RegionRadius: 16},
		Clock:      clk,
		Logger:     quiet,
	})
	if err != nil {
		b.Fatal(err)
	}
	if err := srv.RegisterWorld(w); err != nil {
		b.Fatal(err)
	}
	for id := sim.PlayerID(1); id <= 100; id++ {
		if err := srv.Attach(id, encodingLink{wire: netcode.NewWire(nil, uint64(id), nil)}); err != nil {
			b.Fatal(err)
		}
		if err := srv.Deliver(id, &protocol.WorldJoin{RequestID: 1, WorldID: 1}, protocol.ChannelReliable); err != nil {
			b.Fatal(err)
		}
	}
	for i := 0; i < 10; i++ {
		srv.Step()
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		clk.Advance(time.Second / 60)
		srv.Step()
	}
}
