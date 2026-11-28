package netcode_test

import (
	"context"
	"sync"
	"testing"
	"time"

	netcode "github.com/williamsebastianliman/sandbox-networking/netcode"
	"github.com/williamsebastianliman/sandbox-networking/netcode/examples/platformer"
	"github.com/williamsebastianliman/sandbox-networking/netcode/interest"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/protocol/session"
)

func TestRealSocketsEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("real-time socket test")
	}
	w, err := platformer.NewWorld(1, 4, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := netcode.NewServer(netcode.ServerConfig[state, inp]{
		Simulation: platformer.Sim{},
		StateCodec: platformer.StateCodec{},
		InputCodec: platformer.InputCodec{},
		NewPlayer:  func(p sim.PlayerID, _ sim.WorldID) state { return state{X: 5} },
		Position:   platformer.Point,
		Interest:   interest.Config{Mode: interest.ModeRadius, Radius: 50, RegionRadius: 20},
		Logger:     quiet,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.RegisterWorld(w); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ln, err := srv.Listen(ctx, session.ServerConfig{ListenAddr: "127.0.0.1:0", PacketAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close(context.Background())

	newClient := func() (*netcode.Client[state, inp], *netcode.Connection) {
		c, err := netcode.NewClient(netcode.ClientConfig[state, inp]{
			Simulation:    platformer.Sim{},
			StateCodec:    platformer.StateCodec{},
			InputCodec:    platformer.InputCodec{},
			StateOps:      sim.StateOps[state]{Error: platformer.Error},
			Position:      platformer.Position,
			Interpolate:   platformer.Interpolate,
			RegionFactory: platformer.DecodeTiles,
			Partition:     platformer.Grid,
			Logger:        quiet,
		})
		if err != nil {
			t.Fatal(err)
		}
		conn, err := c.Dial(ctx, session.ClientConfig{ServerAddr: ln.Addr().String(), ClientName: "test"})
		if err != nil {
			t.Fatal(err)
		}
		if err := c.JoinWorld(1); err != nil {
			t.Fatal(err)
		}
		return c, conn
	}
	a, connA := newClient()
	b, connB := newClient()
	defer connA.Close()
	defer connB.Close()

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for _, c := range []*netcode.Client[state, inp]{a, b} {
		wg.Add(1)
		go func(c *netcode.Client[state, inp]) {
			defer wg.Done()
			tk := time.NewTicker(8 * time.Millisecond)
			defer tk.Stop()
			for {
				select {
				case <-stop:
					return
				case <-tk.C:
					c.Update()
					c.Presentation()
				}
			}
		}(c)
	}
	defer func() { close(stop); wg.Wait() }()

	waitFor := func(what string, cond func() bool) {
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			if cond() {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %s: a=%+v", what, a.Stats())
	}
	waitFor("prediction", func() bool { return a.Stats().PredictedTick > 0 && b.Stats().PredictedTick > 0 })
	a.SubmitInput(inp{Move: 1})
	time.Sleep(500 * time.Millisecond)
	a.SubmitInput(inp{})
	waitFor("remote presentation of a on b", func() bool {
		local := a.Presentation().Local
		if local == nil || local.State.X < 6 {
			return false
		}
		for _, r := range b.Presentation().Remote {
			if st, ok := netcode.RemoteState[state](r); ok && st.X > 6 && abs(st.X-local.State.X) < 1e-6 {
				return true
			}
		}
		return false
	})
	st := a.Stats()
	if st.Link.PacketsReceived == 0 || st.Link.PacketsSent == 0 || !st.Synced {
		t.Fatalf("transport statistics missing: %+v", st)
	}
	if ss := srv.Stats(); ss.Connected != 2 || ss.SnapshotsSent == 0 {
		t.Fatalf("server stats: %+v", ss)
	}
}

// abs returns the absolute value of v.
func abs(v float64) float64 {
	if v < 0 {
		return -v
	}
	return v
}
