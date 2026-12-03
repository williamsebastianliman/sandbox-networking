package netcode_test

import (
	"testing"
	"time"

	netcode "github.com/williamsebastianliman/sandbox-networking/netcode"
	"github.com/williamsebastianliman/sandbox-networking/netcode/interaction"
	"github.com/williamsebastianliman/sandbox-networking/netcode/nettest"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/protocol/netsim"
)

type probe struct {
	issued, ran sim.Tick
	name        string
}

// runProbes walks a client right over a 60 ms path, sends two interactions
// back to back and returns the order and ticks at which the server ran them.
func runProbes(t *testing.T, delay int) []probe {
	t.Helper()
	f := newFixture(t, 11, nil, func(cfg *netcode.ServerConfig[state, inp]) { cfg.MaxRequestDelay = delay })
	var got []probe
	handler := func(c *interaction.Context) ([]byte, error) {
		got = append(got, probe{issued: c.Request.Tick, ran: c.Tick, name: c.Request.Kind})
		return nil, nil
	}
	for _, kind := range []string{"first", "second"} {
		if err := f.srv.RegisterInteraction(kind, interaction.HandlerFunc(handler), nil); err != nil {
			t.Fatal(err)
		}
	}
	lag := netsim.Conditions{Latency: 60 * time.Millisecond}
	c := f.addClient(1, nettest.Path{Up: lag, Down: lag})
	f.waitReady()
	walk := func(d time.Duration) {
		for end := f.h.Elapsed() + d; f.h.Elapsed() < end; {
			c.SubmitInput(inp{Move: 1})
			f.h.Run(5 * time.Millisecond)
		}
	}
	walk(time.Second)
	for _, kind := range []string{"first", "second"} {
		if _, err := c.Interact(kind, nil); err != nil {
			t.Fatal(err)
		}
	}
	walk(time.Second)
	if len(got) != 2 || got[0].name != "first" || got[1].name != "second" {
		t.Fatalf("requests ran as %+v, want first then second", got)
	}
	return got
}

func TestInteractionWaitsForClientTick(t *testing.T) {
	for _, p := range runProbes(t, 0) {
		if p.ran != p.issued+1 {
			t.Fatalf("%s issued at %d ran at %d, want the tick after it was issued", p.name, p.issued, p.ran)
		}
	}
}

func TestInteractionDelayIsBounded(t *testing.T) {
	for _, p := range runProbes(t, 1) {
		if p.ran > p.issued {
			t.Fatalf("%s issued at %d ran at %d despite a one tick bound", p.name, p.issued, p.ran)
		}
	}
}

func TestInteractionDelayCanBeDisabled(t *testing.T) {
	for _, p := range runProbes(t, -1) {
		if p.ran > p.issued {
			t.Fatalf("%s issued at %d ran at %d, want immediate processing", p.name, p.issued, p.ran)
		}
	}
}
