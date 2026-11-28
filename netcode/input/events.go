package input

import (
	"errors"
	"fmt"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// EventStatus is the lifecycle state of a one-shot event.
type EventStatus uint8

// Event statuses.
const (
	// EventPending means the event has not been acknowledged by the server.
	EventPending EventStatus = iota
	// EventReceived means the server accepted and scheduled the event.
	EventReceived
	// EventExecuted means the event ran in an authoritative step.
	EventExecuted
	// EventRejected means the server refused the event.
	EventRejected
	// EventExpired means the event could not run before its expire tick.
	EventExpired
)

// String returns the status name.
func (s EventStatus) String() string {
	switch s {
	case EventPending:
		return "pending"
	case EventReceived:
		return "received"
	case EventExecuted:
		return "executed"
	case EventRejected:
		return "rejected"
	case EventExpired:
		return "expired"
	}
	return fmt.Sprintf("EventStatus(%d)", uint8(s))
}

// Final reports whether s is a terminal status.
func (s EventStatus) Final() bool {
	return s == EventExecuted || s == EventRejected || s == EventExpired
}

// EventResult is an event acknowledgment record.
type EventResult struct {
	// ID is the event identity.
	ID sim.EventID
	// Status is the event status.
	Status EventStatus
	// Tick is the execution tick for EventExecuted, otherwise the server
	// tick at which the status was decided.
	Tick sim.Tick
}

// ErrTooManyPending reports that the pending event limit is reached.
var ErrTooManyPending = errors.New("input: too many pending events")

// EventSenderConfig configures an EventSender. Zero fields select defaults.
type EventSenderConfig struct {
	// MaxPending bounds the number of unresolved events; default 64.
	MaxPending int
	// DefaultExpire is the expire window in ticks applied when Submit gets
	// expire 0; default 30.
	DefaultExpire sim.Tick
	// MaxBatch bounds the events placed in one batch; default 16.
	MaxBatch int
	// ResultHistory is the number of resolved results kept for Status; default 128.
	ResultHistory int
	// OnStatus, when set, is called on every status change.
	OnStatus func(EventResult)
}

// withDefaults returns c with zero fields replaced by defaults.
func (c EventSenderConfig) withDefaults() EventSenderConfig {
	if c.MaxPending <= 0 {
		c.MaxPending = 64
	}
	if c.DefaultExpire == 0 {
		c.DefaultExpire = 30
	}
	if c.MaxBatch <= 0 {
		c.MaxBatch = 16
	}
	if c.ResultHistory <= 0 {
		c.ResultHistory = 128
	}
	return c
}

// EventSenderStats reports client event counters.
type EventSenderStats struct {
	// Submitted is the number of submitted events.
	Submitted uint64
	// Sent is the total number of event copies placed in batches.
	Sent uint64
	// Received is the number of events acknowledged as received.
	Received uint64
	// Executed is the number of events acknowledged as executed.
	Executed uint64
	// Rejected is the number of events acknowledged as rejected.
	Rejected uint64
	// Expired is the number of events expired by the server or locally.
	Expired uint64
	// Pending is the number of unresolved events.
	Pending int
}

// pendingEvent is an unresolved client event.
type pendingEvent struct {
	ev     sim.Event
	status EventStatus
	sends  uint32
}

// EventSender tracks client one-shot events: it assigns unique increasing
// ids, resends every event not yet acknowledged in each batch, and reports
// status changes until a final status or expiry.
type EventSender struct {
	cfg     EventSenderConfig
	nextID  sim.EventID
	pending []*pendingEvent
	results []EventResult
	resHead int
	stats   EventSenderStats
}

// NewEventSender returns an EventSender configured by cfg with defaults applied.
func NewEventSender(cfg EventSenderConfig) *EventSender {
	return &EventSender{cfg: cfg.withDefaults(), nextID: 1}
}

// Submit schedules a one-shot event of kind with payload data for target
// tick, valid until expire (0 selects tick + DefaultExpire). It returns the
// new event id, or ErrTooManyPending.
func (s *EventSender) Submit(kind uint16, tick, expire sim.Tick, data []byte) (sim.EventID, error) {
	if len(s.pending) >= s.cfg.MaxPending {
		return 0, ErrTooManyPending
	}
	if expire == 0 {
		expire = tick + s.cfg.DefaultExpire
	}
	if expire < tick {
		expire = tick
	}
	id := s.nextID
	s.nextID++
	s.pending = append(s.pending, &pendingEvent{ev: sim.Event{ID: id, Kind: kind, Tick: tick, Expire: expire, Data: data}})
	s.stats.Submitted++
	s.notify(EventResult{ID: id, Status: EventPending, Tick: tick})
	return id, nil
}

// Batch appends to dst every event not yet acknowledged, oldest first, at
// most MaxBatch, and returns the extended slice.
func (s *EventSender) Batch(dst []sim.Event) []sim.Event {
	n := 0
	for _, p := range s.pending {
		if p.status != EventPending || n >= s.cfg.MaxBatch {
			continue
		}
		p.sends++
		dst = append(dst, p.ev)
		s.stats.Sent++
		n++
	}
	return dst
}

// Ack applies a server acknowledgment. Received stops resending; final
// statuses resolve the event. Acknowledgments for unknown ids or that would
// move the status backward are ignored.
func (s *EventSender) Ack(r EventResult) {
	i := s.find(r.ID)
	if i < 0 {
		return
	}
	p := s.pending[i]
	switch {
	case r.Status == EventReceived && p.status == EventPending:
		p.status = EventReceived
		s.stats.Received++
		s.notify(r)
	case r.Status.Final():
		s.resolve(i, r)
	}
}

// Expire resolves as expired every event whose expire tick is before
// serverTick and that never received a final acknowledgment.
func (s *EventSender) Expire(serverTick sim.Tick) {
	for i := 0; i < len(s.pending); {
		p := s.pending[i]
		if p.ev.Expire < serverTick {
			s.resolve(i, EventResult{ID: p.ev.ID, Status: EventExpired, Tick: serverTick})
			continue
		}
		i++
	}
}

// resolve removes pending event i with final result r.
func (s *EventSender) resolve(i int, r EventResult) {
	copy(s.pending[i:], s.pending[i+1:])
	s.pending[len(s.pending)-1] = nil
	s.pending = s.pending[:len(s.pending)-1]
	switch r.Status {
	case EventExecuted:
		s.stats.Executed++
	case EventRejected:
		s.stats.Rejected++
	case EventExpired:
		s.stats.Expired++
	}
	if len(s.results) < s.cfg.ResultHistory {
		s.results = append(s.results, r)
	} else {
		s.results[s.resHead] = r
		s.resHead = (s.resHead + 1) % len(s.results)
	}
	s.notify(r)
}

// find returns the index of pending event id, or -1.
func (s *EventSender) find(id sim.EventID) int {
	for i, p := range s.pending {
		if p.ev.ID == id {
			return i
		}
	}
	return -1
}

// notify calls OnStatus when configured.
func (s *EventSender) notify(r EventResult) {
	if s.cfg.OnStatus != nil {
		s.cfg.OnStatus(r)
	}
}

// Status returns the status of event id and whether it is known (pending
// or among the retained resolved results).
func (s *EventSender) Status(id sim.EventID) (EventStatus, bool) {
	if i := s.find(id); i >= 0 {
		return s.pending[i].status, true
	}
	for _, r := range s.results {
		if r.ID == id {
			return r.Status, true
		}
	}
	return EventPending, false
}

// Pending returns the number of unresolved events.
func (s *EventSender) Pending() int { return len(s.pending) }

// Stats returns the event sender counters.
func (s *EventSender) Stats() EventSenderStats {
	st := s.stats
	st.Pending = len(s.pending)
	return st
}
