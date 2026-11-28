package input

import (
	"sort"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// LatePolicy selects how the server treats an event whose target tick has
// already been simulated but which has not expired.
type LatePolicy uint8

// Late event policies.
const (
	// LateExecute runs the event at the next simulated tick.
	LateExecute LatePolicy = iota
	// LateReject rejects the event.
	LateReject
)

// EventBufferConfig configures an EventBuffer. Zero fields select defaults.
type EventBufferConfig struct {
	// MaxPending bounds the number of scheduled, not yet executed events; default 64.
	MaxPending int
	// DefaultExpire is the expire window in ticks applied to events with
	// Expire 0; default 30.
	DefaultExpire sim.Tick
	// MaxFutureTicks rejects events targeting a tick further ahead of the
	// last simulated tick; default 64.
	MaxFutureTicks sim.Tick
	// LatePolicy selects the handling of late, unexpired events.
	LatePolicy LatePolicy
	// Remember is the number of event ids remembered for duplicate
	// detection; older ids are covered by a watermark. Default 1024.
	Remember int
	// MaxAcks bounds the undrained acknowledgment records; the oldest are
	// dropped beyond it. Default 256.
	MaxAcks int
}

// withDefaults returns c with zero fields replaced by defaults.
func (c EventBufferConfig) withDefaults() EventBufferConfig {
	if c.MaxPending <= 0 {
		c.MaxPending = 64
	}
	if c.DefaultExpire == 0 {
		c.DefaultExpire = 30
	}
	if c.MaxFutureTicks == 0 {
		c.MaxFutureTicks = 64
	}
	if c.Remember <= 0 {
		c.Remember = 1024
	}
	if c.Remember < c.MaxPending {
		c.Remember = c.MaxPending
	}
	if c.MaxAcks <= 0 {
		c.MaxAcks = 256
	}
	return c
}

// EventBufferStats reports server event counters.
type EventBufferStats struct {
	// Received is the number of Add calls.
	Received uint64
	// Accepted is the number of scheduled events.
	Accepted uint64
	// Duplicates is the number of redundant copies ignored.
	Duplicates uint64
	// Late is the number of accepted events rescheduled to the next tick.
	Late uint64
	// Executed is the number of executed events.
	Executed uint64
	// Rejected is the number of rejected events.
	Rejected uint64
	// Expired is the number of expired events.
	Expired uint64
	// AcksDropped is the number of acknowledgment records dropped by MaxAcks.
	AcksDropped uint64
	// Pending is the number of scheduled, not yet executed events.
	Pending int
	// Watermark is the id at or below which every id counts as seen.
	Watermark sim.EventID
}

// scheduled is a pending server event with its execution tick.
type scheduled struct {
	ev   sim.Event
	exec sim.Tick
}

// EventBuffer is the server-side one-shot event scheduler for one player.
// Every event id executes at most once: redundant copies are detected by a
// bounded remembered-id set plus a watermark, and events are never repeated
// by missing-input fallback.
type EventBuffer struct {
	cfg       EventBufferConfig
	last      sim.Tick
	pending   []scheduled
	seen      map[sim.EventID]EventStatus
	order     []sim.EventID
	orderHead int
	watermark sim.EventID
	acks      []EventResult
	stats     EventBufferStats
}

// NewEventBuffer returns an EventBuffer whose last simulated tick is start.
func NewEventBuffer(cfg EventBufferConfig, start sim.Tick) *EventBuffer {
	cfg = cfg.withDefaults()
	return &EventBuffer{cfg: cfg, last: start, seen: make(map[sim.EventID]EventStatus, cfg.Remember)}
}

// Add offers a received event copy and returns its resulting status and
// whether it was a duplicate. New events are scheduled (EventReceived),
// rejected or expired, and an acknowledgment record is queued. Duplicates of
// a remembered event re-queue its current status; duplicates below the
// watermark are ignored.
func (b *EventBuffer) Add(ev sim.Event) (EventStatus, bool) {
	b.stats.Received++
	if ev.ID == 0 {
		b.stats.Rejected++
		return EventRejected, false
	}
	if st, ok := b.seen[ev.ID]; ok {
		b.stats.Duplicates++
		b.ack(EventResult{ID: ev.ID, Status: st, Tick: b.last})
		return st, true
	}
	if ev.ID <= b.watermark {
		b.stats.Duplicates++
		return EventRejected, true
	}
	if ev.Expire == 0 {
		ev.Expire = ev.Tick + b.cfg.DefaultExpire
	}
	if ev.Expire < ev.Tick {
		ev.Expire = ev.Tick
	}
	next := b.last + 1
	exec := ev.Tick
	switch {
	case ev.Expire < next:
		return b.finish(ev.ID, EventExpired), false
	case ev.Tick > b.last+b.cfg.MaxFutureTicks:
		return b.finish(ev.ID, EventRejected), false
	case ev.Tick < next && b.cfg.LatePolicy == LateReject:
		return b.finish(ev.ID, EventRejected), false
	case len(b.pending) >= b.cfg.MaxPending:
		return b.finish(ev.ID, EventRejected), false
	}
	if exec < next {
		exec = next
		b.stats.Late++
	}
	i := sort.Search(len(b.pending), func(i int) bool {
		p := b.pending[i]
		return p.exec > exec || (p.exec == exec && p.ev.ID > ev.ID)
	})
	b.pending = append(b.pending, scheduled{})
	copy(b.pending[i+1:], b.pending[i:])
	b.pending[i] = scheduled{ev: ev, exec: exec}
	b.stats.Accepted++
	b.remember(ev.ID, EventReceived)
	b.ack(EventResult{ID: ev.ID, Status: EventReceived, Tick: b.last})
	return EventReceived, false
}

// finish records a final status decided at Add time and returns it.
func (b *EventBuffer) finish(id sim.EventID, st EventStatus) EventStatus {
	if st == EventExpired {
		b.stats.Expired++
	} else {
		b.stats.Rejected++
	}
	b.remember(id, st)
	b.ack(EventResult{ID: id, Status: st, Tick: b.last})
	return st
}

// remember stores the status of id, evicting the oldest remembered id into
// the watermark when the set is full.
func (b *EventBuffer) remember(id sim.EventID, st EventStatus) {
	if _, ok := b.seen[id]; ok {
		b.seen[id] = st
		return
	}
	if len(b.order) < b.cfg.Remember {
		b.order = append(b.order, id)
	} else {
		old := b.order[b.orderHead]
		delete(b.seen, old)
		if old > b.watermark {
			b.watermark = old
		}
		b.order[b.orderHead] = id
		b.orderHead = (b.orderHead + 1) % len(b.order)
	}
	b.seen[id] = st
}

// ack queues an acknowledgment record, dropping the oldest beyond MaxAcks.
func (b *EventBuffer) ack(r EventResult) {
	if len(b.acks) >= b.cfg.MaxAcks {
		copy(b.acks, b.acks[1:])
		b.acks = b.acks[:len(b.acks)-1]
		b.stats.AcksDropped++
	}
	b.acks = append(b.acks, r)
}

// Take advances the buffer to simulated tick, which must be after the last
// one, appends to dst the events to execute at tick in (tick, id) order and
// returns the extended slice. Events whose expire tick has passed are
// expired instead. Taken events are marked executed and never returned again.
func (b *EventBuffer) Take(tick sim.Tick, dst []sim.Event) []sim.Event {
	if tick <= b.last {
		return dst
	}
	b.last = tick
	n := 0
	for n < len(b.pending) && b.pending[n].exec <= tick {
		p := b.pending[n]
		if p.ev.Expire < tick {
			b.stats.Expired++
			b.remember(p.ev.ID, EventExpired)
			b.ack(EventResult{ID: p.ev.ID, Status: EventExpired, Tick: tick})
		} else {
			b.stats.Executed++
			b.remember(p.ev.ID, EventExecuted)
			b.ack(EventResult{ID: p.ev.ID, Status: EventExecuted, Tick: tick})
			dst = append(dst, p.ev)
		}
		n++
	}
	if n > 0 {
		copy(b.pending, b.pending[n:])
		for i := len(b.pending) - n; i < len(b.pending); i++ {
			b.pending[i] = scheduled{}
		}
		b.pending = b.pending[:len(b.pending)-n]
	}
	return dst
}

// DrainAcks appends the queued acknowledgment records to dst, clears the
// queue and returns the extended slice.
func (b *EventBuffer) DrainAcks(dst []EventResult) []EventResult {
	dst = append(dst, b.acks...)
	b.acks = b.acks[:0]
	return dst
}

// LastTick returns the last simulated tick.
func (b *EventBuffer) LastTick() sim.Tick { return b.last }

// Stats returns the event buffer counters.
func (b *EventBuffer) Stats() EventBufferStats {
	s := b.stats
	s.Pending = len(b.pending)
	s.Watermark = b.watermark
	return s
}
