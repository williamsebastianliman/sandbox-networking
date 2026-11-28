package interp

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
)

// Flags mark discontinuities carried by a snapshot.
type Flags uint8

// Snapshot flags.
const (
	// FlagTeleport means the entity jumped at this tick; no interpolation
	// is performed across it.
	FlagTeleport Flags = 1 << iota
	// FlagSpawn means the entity came into existence at this tick; there is
	// no data before it.
	FlagSpawn
	// FlagDespawn means the entity ceased to exist at this tick.
	FlagDespawn
)

// Snapshot is a value of an entity at a server tick.
type Snapshot[T any] struct {
	// Tick is the server tick of the value.
	Tick sim.Tick
	// Value is the replicated value.
	Value T
	// Flags marks discontinuities.
	Flags Flags
}

// UnderrunPolicy selects the behaviour when the render tick passes the
// newest snapshot.
type UnderrunPolicy uint8

// Underrun policies.
const (
	// Freeze holds the newest value.
	Freeze UnderrunPolicy = iota
	// Extrapolate predicts with Config.Extrapolate (for example a velocity
	// extrapolator) up to MaxExtrapolation, then freezes.
	Extrapolate
	// CustomUnderrun calls Config.Extrapolate like Extrapolate; the callback
	// fully defines the behaviour, still capped by MaxExtrapolation.
	CustomUnderrun
)

// AddResult is the outcome of Buffer.Add.
type AddResult uint8

// Add results.
const (
	// Added means the snapshot was stored.
	Added AddResult = iota
	// DuplicateTick means a snapshot for the tick was already stored.
	DuplicateTick
	// LateSnapshot means the snapshot is older than the one in use for rendering.
	LateSnapshot
	// Dropped means the buffer was full and the snapshot was the oldest.
	Dropped
)

// String returns the result name.
func (r AddResult) String() string {
	switch r {
	case Added:
		return "added"
	case DuplicateTick:
		return "duplicate"
	case LateSnapshot:
		return "late"
	case Dropped:
		return "dropped"
	}
	return fmt.Sprintf("AddResult(%d)", uint8(r))
}

// Config configures a Buffer. Zero fields select defaults.
type Config[T any] struct {
	// Capacity bounds the number of buffered snapshots; default 32.
	Capacity int
	// TickRate is the server tick rate in hertz; default 60.
	TickRate float64
	// Interpolate blends adjacent snapshots; nil selects Step, which never
	// produces intermediate values.
	Interpolate Interpolator[T]
	// Span, when set, is used instead of Interpolate and receives the time
	// span between snapshots (Hermite curves).
	Span SpanInterpolator[T]
	// Underrun selects the underrun policy.
	Underrun UnderrunPolicy
	// Extrapolate predicts values for the Extrapolate and CustomUnderrun
	// policies; nil behaves like Freeze.
	Extrapolate Extrapolator[T]
	// MaxExtrapolation caps how far past the newest snapshot values are
	// extrapolated before freezing; default 250 ms.
	MaxExtrapolation time.Duration
	// RecoveryBlend is the duration over which presentation blends from the
	// last extrapolated value back to interpolation after an underrun;
	// default 100 ms, negative disables.
	RecoveryBlend time.Duration
	// Blend is the interpolator used by the recovery blend; nil selects
	// Interpolate.
	Blend Interpolator[T]
}

// withDefaults returns c with zero fields replaced by defaults.
func (c Config[T]) withDefaults() Config[T] {
	if c.Capacity <= 0 {
		c.Capacity = 32
	}
	if c.Capacity < 2 {
		c.Capacity = 2
	}
	if !(c.TickRate > 0) {
		c.TickRate = 60
	}
	if c.Interpolate == nil {
		c.Interpolate = Step[T]
	}
	if c.MaxExtrapolation <= 0 {
		c.MaxExtrapolation = 250 * time.Millisecond
	}
	if c.RecoveryBlend == 0 {
		c.RecoveryBlend = 100 * time.Millisecond
	}
	if c.Blend == nil {
		c.Blend = c.Interpolate
	}
	return c
}

// SampleInfo describes how a sampled value was produced.
type SampleInfo struct {
	// Valid reports that a value was produced; false when the buffer is empty.
	Valid bool
	// Visible reports that the entity exists at the render tick.
	Visible bool
	// Interpolated reports that two snapshots were blended.
	Interpolated bool
	// Alpha is the blend fraction between From and To.
	Alpha float64
	// From is the tick of the snapshot at or before the render tick.
	From sim.Tick
	// To is the tick of the following snapshot, or 0 when there is none.
	To sim.Tick
	// Held reports that a teleport, spawn or despawn boundary prevented blending.
	Held bool
	// Underrun reports that the render tick is past the newest snapshot.
	Underrun bool
	// Extrapolated reports that the value was extrapolated.
	Extrapolated bool
	// Ahead is the extrapolation distance in ticks actually applied.
	Ahead float64
	// Frozen reports that the value was frozen by the policy or the cap.
	Frozen bool
	// Recovering reports that the recovery blend was applied.
	Recovering bool
	// Despawned reports that the entity despawned at or before the render tick.
	Despawned bool
}

// Stats reports buffer counters.
type Stats struct {
	// Added is the number of stored snapshots.
	Added uint64
	// Duplicates is the number of snapshots rejected as duplicates.
	Duplicates uint64
	// Late is the number of snapshots rejected as late.
	Late uint64
	// Overflow is the number of snapshots discarded by the capacity limit.
	Overflow uint64
	// Samples is the number of Sample calls.
	Samples uint64
	// Underruns is the number of transitions into underrun.
	Underruns uint64
	// Recoveries is the number of recovery blends started.
	Recoveries uint64
	// ExtrapolationTime is the total render time spent extrapolating.
	ExtrapolationTime time.Duration
	// FrozenTime is the total render time spent frozen during underruns.
	FrozenTime time.Duration
	// MaxExtrapolation is the largest extrapolation distance applied.
	MaxExtrapolation time.Duration
	// Buffered is the number of stored snapshots.
	Buffered int
}

// Buffer is a bounded, tick-ordered snapshot buffer for one entity.
type Buffer[T any] struct {
	cfg          Config[T]
	dt           float64
	snaps        []Snapshot[T]
	prev         Snapshot[T]
	hasPrev      bool
	hist         []Snapshot[T]
	lastRender   float64
	hasRender    bool
	underrun     bool
	extrapolated bool
	presented    T
	recovering   bool
	recoverFrom  T
	recoverStart float64
	extrapTicks  float64
	frozenTicks  float64
	maxAhead     float64
	stats        Stats
}

// NewBuffer returns a Buffer configured by cfg with defaults applied.
func NewBuffer[T any](cfg Config[T]) *Buffer[T] {
	cfg = cfg.withDefaults()
	return &Buffer[T]{cfg: cfg, dt: 1 / cfg.TickRate, snaps: make([]Snapshot[T], 0, cfg.Capacity)}
}

// Len returns the number of buffered snapshots.
func (b *Buffer[T]) Len() int { return len(b.snaps) }

// Snapshots returns the buffered snapshots in ascending tick order; the
// slice is owned by the buffer and valid until the next mutation.
func (b *Buffer[T]) Snapshots() []Snapshot[T] { return b.snaps }

// Newest returns the newest snapshot and whether the buffer is non-empty.
func (b *Buffer[T]) Newest() (Snapshot[T], bool) {
	if len(b.snaps) == 0 {
		return Snapshot[T]{}, false
	}
	return b.snaps[len(b.snaps)-1], true
}

// Add inserts s in tick order and returns the outcome. Duplicates are
// rejected (first wins); snapshots older than the one in use at the last
// render tick are late; a spawn snapshot discards older data; when full the
// oldest snapshot is evicted.
func (b *Buffer[T]) Add(s Snapshot[T]) AddResult {
	i := sort.Search(len(b.snaps), func(i int) bool { return b.snaps[i].Tick >= s.Tick })
	if i < len(b.snaps) && b.snaps[i].Tick == s.Tick {
		b.stats.Duplicates++
		return DuplicateTick
	}
	if b.hasRender && i == 0 && len(b.snaps) > 0 && float64(b.snaps[0].Tick) <= b.lastRender {
		b.stats.Late++
		return LateSnapshot
	}
	for j := i; j < len(b.snaps); j++ {
		if b.snaps[j].Flags&FlagSpawn != 0 {
			b.stats.Late++
			return LateSnapshot
		}
	}
	if s.Flags&FlagSpawn != 0 {
		b.snaps = append(b.snaps[:0], b.snaps[i:]...)
		b.hasPrev = false
		i = 0
	}
	if len(b.snaps) == b.cfg.Capacity {
		if i == 0 {
			b.stats.Overflow++
			return Dropped
		}
		copy(b.snaps, b.snaps[1:])
		b.snaps = b.snaps[:len(b.snaps)-1]
		i--
		b.stats.Overflow++
	}
	b.snaps = append(b.snaps, Snapshot[T]{})
	copy(b.snaps[i+1:], b.snaps[i:])
	b.snaps[i] = s
	b.stats.Added++
	return Added
}

// Prune removes snapshots no longer needed for render tick render, keeping
// the newest snapshot at or before it; the last removed snapshot is retained
// separately as extrapolation history.
func (b *Buffer[T]) Prune(render float64) {
	n := 0
	for n+1 < len(b.snaps) && float64(b.snaps[n+1].Tick) <= render {
		n++
	}
	if n > 0 {
		b.prev = b.snaps[n-1]
		b.hasPrev = true
		copy(b.snaps, b.snaps[n:])
		b.snaps = b.snaps[:len(b.snaps)-n]
	}
}

// Sample returns the value at fractional render tick render and how it was
// produced. It prunes snapshots older than the one in use, so render ticks
// should be non-decreasing.
func (b *Buffer[T]) Sample(render float64) (T, SampleInfo) {
	b.stats.Samples++
	b.Prune(render)
	var zero T
	if len(b.snaps) == 0 {
		return zero, SampleInfo{}
	}
	elapsed := 0.0
	if b.hasRender && render > b.lastRender {
		elapsed = render - b.lastRender
	}
	b.lastRender = render
	b.hasRender = true
	a := b.snaps[0]
	if render < float64(a.Tick) {
		info := SampleInfo{Valid: true, Visible: a.Flags&FlagSpawn == 0, To: a.Tick, Held: true}
		b.endUnderrun(render)
		return b.present(a.Value, &info, render), info
	}
	info := SampleInfo{Valid: true, Visible: true, From: a.Tick}
	if a.Flags&FlagDespawn != 0 {
		info.Visible = false
		info.Despawned = true
		info.Held = true
		b.endUnderrun(render)
		b.presented = a.Value
		return a.Value, info
	}
	if len(b.snaps) > 1 {
		nb := b.snaps[1]
		info.To = nb.Tick
		b.endUnderrun(render)
		if nb.Flags&(FlagTeleport|FlagSpawn|FlagDespawn) != 0 {
			info.Held = true
			return b.present(a.Value, &info, render), info
		}
		alpha := (render - float64(a.Tick)) / float64(nb.Tick-a.Tick)
		info.Alpha = alpha
		info.Interpolated = true
		var v T
		if b.cfg.Span != nil {
			v = b.cfg.Span(a.Value, nb.Value, alpha, float64(nb.Tick-a.Tick)*b.dt)
		} else {
			v = b.cfg.Interpolate(a.Value, nb.Value, alpha)
		}
		return b.present(v, &info, render), info
	}
	if render == float64(a.Tick) {
		b.endUnderrun(render)
		return b.present(a.Value, &info, render), info
	}
	return b.sampleUnderrun(a, render, elapsed, &info), info
}

// sampleUnderrun produces the value for a render tick past the newest
// snapshot a according to the underrun policy.
func (b *Buffer[T]) sampleUnderrun(a Snapshot[T], render, elapsed float64, info *SampleInfo) T {
	info.Underrun = true
	if !b.underrun {
		b.underrun = true
		b.stats.Underruns++
	}
	ahead := render - float64(a.Tick)
	from := math.Max(0, ahead-elapsed)
	if b.cfg.Underrun == Freeze || b.cfg.Extrapolate == nil {
		info.Frozen = true
		b.frozenTicks += ahead - from
		b.recovering = false
		b.presented = a.Value
		return a.Value
	}
	maxAhead := b.cfg.MaxExtrapolation.Seconds() * b.cfg.TickRate
	b.extrapTicks += math.Max(0, math.Min(ahead, maxAhead)-from)
	b.frozenTicks += math.Max(0, ahead-math.Max(from, maxAhead))
	if ahead > maxAhead {
		ahead = maxAhead
		info.Frozen = true
	}
	b.maxAhead = math.Max(b.maxAhead, ahead)
	info.Extrapolated = true
	info.Ahead = ahead
	b.hist = b.hist[:0]
	if b.hasPrev {
		b.hist = append(b.hist, b.prev)
	}
	b.hist = append(b.hist, b.snaps...)
	v := b.cfg.Extrapolate(b.hist, ahead, b.dt)
	b.extrapolated = true
	b.recovering = false
	b.presented = v
	return v
}

// endUnderrun leaves underrun state and starts the recovery blend from the
// last extrapolated presentation when configured.
func (b *Buffer[T]) endUnderrun(render float64) {
	if !b.underrun {
		return
	}
	b.underrun = false
	if b.extrapolated && b.cfg.RecoveryBlend > 0 {
		b.recovering = true
		b.recoverFrom = b.presented
		b.recoverStart = render
		b.stats.Recoveries++
	}
	b.extrapolated = false
}

// present applies the recovery blend to v at render tick render, records it
// as the presented value and returns it.
func (b *Buffer[T]) present(v T, info *SampleInfo, render float64) T {
	if b.recovering {
		span := b.cfg.RecoveryBlend.Seconds() * b.cfg.TickRate
		p := (render - b.recoverStart) / span
		if p >= 1 || p < 0 {
			b.recovering = false
		} else {
			v = b.cfg.Blend(b.recoverFrom, v, p)
			info.Recovering = true
		}
	}
	b.presented = v
	return v
}

// Reset discards all snapshots and presentation state; counters are kept.
func (b *Buffer[T]) Reset() {
	b.snaps = b.snaps[:0]
	b.hasPrev = false
	b.hasRender = false
	b.underrun = false
	b.extrapolated = false
	b.recovering = false
}

// ticksToDuration converts ticks at rate hz into a Duration.
func ticksToDuration(ticks, hz float64) time.Duration {
	return time.Duration(ticks / hz * float64(time.Second))
}

// Stats returns the buffer counters.
func (b *Buffer[T]) Stats() Stats {
	s := b.stats
	s.ExtrapolationTime = ticksToDuration(b.extrapTicks, b.cfg.TickRate)
	s.FrozenTime = ticksToDuration(b.frozenTicks, b.cfg.TickRate)
	s.MaxExtrapolation = ticksToDuration(b.maxAhead, b.cfg.TickRate)
	s.Buffered = len(b.snaps)
	return s
}
