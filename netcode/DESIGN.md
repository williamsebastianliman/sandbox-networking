# sandbox-netcode design

This document explains how `sandbox-netcode` is built and why. It states the
guarantees the code provides and, in the last section, the ones it does not.
For usage, see the [README](README.md). For the wire format, see
[sandbox-protocol SPEC.md](../protocol/SPEC.md).

Contents

1. [Goals and non-goals](#1-goals-and-non-goals)
2. [Layering](#2-layering)
3. [Sans-IO cores and ownership](#3-sans-io-cores-and-ownership)
4. [Tick semantics](#4-tick-semantics)
5. [Timelines](#5-timelines)
6. [Input pipeline](#6-input-pipeline)
7. [Acknowledgment ladder](#7-acknowledgment-ladder)
8. [Reconciliation](#8-reconciliation)
9. [World-aware reconciliation](#9-world-aware-reconciliation)
10. [Remote presentation and smoothing](#10-remote-presentation-and-smoothing)
11. [Replication](#11-replication)
12. [Interest management](#12-interest-management)
13. [Interactions, idempotency, atomicity, and durability](#13-interactions-idempotency-atomicity-and-durability)
14. [Bounded memory and overload](#14-bounded-memory-and-overload)
15. [Connection lifecycle and recovery](#15-connection-lifecycle-and-recovery)
16. [Testing strategy](#16-testing-strategy)
17. [Known limitations](#17-known-limitations)

## 1. Goals and non-goals

Goals:

* The game author writes the rules once, as a deterministic function, and gets
  an authoritative server with a responsive predicting client.
* Everything that depends on the network (timing, loss, ordering, bandwidth) is
  handled by the framework and is configurable, but has working defaults.
* The algorithms are testable without sockets or sleeping: every core is sans-IO,
  and a seeded network simulator runs the full stack on a virtual clock.
* Memory is bounded per player and per queue. Overload drops data and counts it;
  it does not grow without limit.
* Standard library only.

Non-goals (not provided, see [section 17](#17-known-limitations)): encryption,
lag compensation for hit detection, multi-process servers or sharding, a
physics engine, accounts and authentication, and persistence of the whole game
state (only interaction state goes through the store).

## 2. Layering

```
  your game      Simulation, codecs, regions, interaction handlers, rendering
  ------------------------------------------------------------------------------
  netcode        Server[S,I]  Client[S,I]  Listen  Dial  Link  Wire  TickContext
  (root)         glue: owns goroutine rules, message handling, channel choice
  ------------------------------------------------------------------------------
  cores          tick        timesync     input       prediction   interp
  (sans-IO)      smoothing   replication  world       interest     interaction
                 store
  ------------------------------------------------------------------------------
  contracts      sim (ticks, ids, Simulation, Codec, StateOps)    mathx   stats
  ==============================================================================
  sandbox-protocol   protocol (messages, codec)  session  transport  netsim  clock
```

The dependency rules are enforced by the import graph:

* `sim`, `store`, `mathx` and `stats` import no other netcode package.
* A core imports only `sim`, `mathx`, `stats`, and a few siblings: `interest`
  imports `world`; `interaction` imports `world` and `store`.
* Only the root package, `nettest`, and `tick.Runner` (for `clock.Clock`) import
  `sandbox-protocol`. A core never sees a socket, a goroutine, or a wire frame.
* `sandbox-protocol` does not import `sandbox-netcode`.

The reason is testability and reuse: the prediction algorithm is a plain
struct that takes `(tick, state, input)` and returns an outcome, so it can be
tested exhaustively and reused with another transport.

## 3. Sans-IO cores and ownership

Both `Server` and `Client` consume decoded messages from a bounded inbox and
emit messages through a `Link`. Network goroutines never touch simulation
state.

```
  session reader goroutine                    simulation goroutine
  ------------------------                    --------------------
  decode frame
  Server.Deliver(player, msg, ch) --> inbox --> Server.Step: drain, then simulate
                                      (8192)
  TIME_SYNC_REQUEST answered right here,
  from the atomic tick stamp
```

Rules and the reasons for them:

* **One owner.** The server's entity set, worlds, input buffers, interest
  manager and interaction processor are not locked. They belong to the goroutine
  that calls `Step` or `Run`. This removes data races by construction, makes
  game callbacks single-threaded, and makes runs reproducible.
* **Bounded, non-blocking handoff.** `Deliver` never blocks the network
  goroutine. A full inbox drops the message and counts it (`InboxDropped`).
  Control events (`Attach`, `Detach`) block for space, but give up when the
  server is stopped or their context ends.
* **One narrow exception.** Time-sync requests are answered in `Deliver`, not at
  the next tick, so queuing delay in the inbox does not inflate the measured
  RTT. The answer uses an atomically published stamp (last completed tick and
  the time it completed), so it needs no lock on simulation state.
* **The client is mutex-serialised** instead of single-goroutine, because game
  engines call it from a frame loop while a network goroutine calls `Deliver`.
  Its work still happens in `Update`: `Deliver` only enqueues.
* **Time is injected.** Both sides take a `clock.Clock`. With `clock.Manual`, a
  test advances time explicitly.

`Server.Step` runs these phases in order:

```
  1 drain inbox        attach, detach, Do callbacks, then client messages:
                       inputs, events, snapshot acks, join/leave, resyncs, requests
  2 processRequests    interactions and transactions queued for this tick
                       (players in ascending id order); patches broadcast
  3 OnTick             game hook: spawn NPCs, set entity state, apply patches
  4 simulatePlayers    per player: consume input, take events, Simulation.Step,
                       encode the state into the entity
  5 publish stamp      tick = t
  6 replicate          only on snapshot ticks (every third tick at 60/20 Hz)
  7 expire players     disconnected longer than ReconnectGrace
```

`Server.Run` wraps `Step` in a `tick.Scheduler`: a drift-free accumulator with
an exact rational rate, bounded catch-up (`MaxCatchUpSteps`, default 5), and
dropped-time accounting when the loop cannot keep up. Snapshot cadence is
derived from tick numbers (`tick.Divider`), not from a second timer, so a 20 Hz
snapshot rate is exactly every third tick and a 25 Hz rate stays exact.

## 4. Tick semantics

```
  State[N] = Step(State[N-1], Input[N], Events[N])
```

* Ticks are `uint64`, never wrap, and the first simulated tick is 1.
* `State[N]` is the state after the step that consumed the input for tick `N`.
  A snapshot for tick `N` describes `State[N]`.
* A region patch with `Tick = N` is observed by the step that computes `State[N]`
  (and by no earlier step). Server code applies it before simulating `N`.
* An input for tick `N` must arrive at the server before it simulates `N`. A late
  input is rejected, and the missing-input policy supplies a replacement.

Comparing the client's `State[N]` with the server's `State[N]` needs no input
acknowledgment: the snapshot tick is the join key. The server also sends
`LastProcessedInputTick`, but the client does not rely on it.

The simulation is a pure function of `(ctx.Tick, ctx.DT, state, input, events,
world view)`. `ctx.Phase` is `PhaseAuthoritative` on the server, `PhasePredict`
for the first client execution of a tick, and `PhaseReplay` while reconciling.
`ctx.Emit` side effects are dropped in replay (section 8).

## 5. Timelines

The client works with four positions on the server's tick axis.

```
   interpolation tick      latest snapshot       estimated server tick     prediction tick
   = est - delay           (newest arrived)      est                       = est + lead
         |                       |                      |                        |
  -------+-----------------------+----------------------+------------------------+------> server ticks
         remote entities         authoritative          "now" on the             local player
         are drawn here          state arrives here     server (estimated)       is predicted here
         <------ delay ------>                          <-------- lead -------->
```

| Timeline | Defined as | Drives |
|---|---|---|
| Estimated server tick | Linear model of the server tick against the local monotonic clock | Everything below |
| Prediction tick | `est + lead` | Which tick the local player is simulated to |
| Interpolation tick | `est - delay` | Which instant remote entities are drawn at |
| Latest snapshot | Newest snapshot tick received | Arrival age, jitter and loss measurement |

### Estimated server tick

The client sends `TIME_SYNC_REQUEST` five times 100 ms apart, then every second.
The server answers immediately with its fractional tick. The estimator
(`timesync.Estimator`):

* computes RTT with RFC 6298 smoothing (smoothed RTT and mean deviation);
* models `serverTick = a + b * t` over a 32-sample window and fits `a` from the
  samples inside the minimum-RTT band (`minRTT + max(2 ms, deviation)`), because
  the least-delayed samples have the most symmetric path;
* fits the slope `b` only when at least three good samples span 10 s, and bounds
  it to the nominal rate +-1%, to follow clock drift;
* rejects samples above 3 s of RTT, and resets the model when three consecutive
  samples disagree with it by more than 500 ms.

### Prediction tick and lead

The client predicts ahead of the server so that its input for tick `N` reaches
the server before the server simulates `N`.

```
  target lead (ticks) = ceil( one-way latency
                              + 2 x RTT deviation
                              + input send interval
                              + 1 tick of command slack ) + slack adjustment
  clamped to [1, 60]
```

The four terms are the transit time, a jitter margin, the wait until the next
input packet (input is batched at 30 Hz), and a safety tick.

The lead approaches its target at most 4 ticks per second, so a latency spike
does not make the client jump. The prediction position then advances by
`elapsed x estimated tick rate x scale`. The scale follows the position error
(`est + lead - position`): within +-5% of normal speed for small errors, 2x when
more than 12 ticks behind, and 0 (hold) when more than 12 ahead. Every tick is
predicted exactly once, in order; the timeline speeds up or slows down, and it
does not skip or repeat ticks. At most 8 ticks are predicted per frame.

**Server feedback.** The server measures command slack for each player: how many
ticks before its execution the newest input arrived (`tick - (last simulated +
1)`; negative means late). It sends the minimum of the last 32 samples as
`BufferAhead` in every `INPUT_ACKNOWLEDGMENT`. The client keeps the minimum of
its last 8 reports and compares it with a target of 2 ticks, with a dead band of
1.5. If the minimum is below the band the lead is increased (twice as fast when
the newest input was late); above the band it is decreased.

The adjustment is clamped to `[0, 8]` ticks and is added on top of the
latency-based target. Feedback therefore only adds lead above the target the
client computes from its own RTT measurements; it can never push the lead below
the measured network delay. This matters because the feedback is itself
delayed by a round trip: a controller that could reduce the lead below the
latency estimate would oscillate.

### Interpolation tick and delay

Remote entities are drawn in the past, between two real snapshots, so that
rendering has data on both sides.

```
  target delay = ( 1 snapshot interval           buffer
                 + loss cover x interval          consecutive losses tolerated (<= 3)
                 + underrun boost x interval )    temporary, decays
                 + mean snapshot age              arrival age = est(arrival) - snapshot tick
                 + 2 x jitter                     max(snapshot age deviation, RTT deviation)
                 + 20 ms safety
  clamped to [50 ms, 1 s]
```

Loss cover is the smallest `N` such that `loss^(N+1)` is below 1%, measured from
gaps in snapshot ticks. Each underrun (rendering ran past the newest snapshot)
adds half an interval, up to three, and decays. The delay rises immediately and
falls at most 2 ticks per second, because shrinking it makes the picture jump
forward. The interpolation timeline is monotonic: its playback rate stays within
+-10% of real time, it snaps forward once when more than 500 ms behind, and it
holds instead of moving backwards.

## 6. Input pipeline

```
 client                                                            server
 ------                                                            ------
 predict tick t with current input
 Sender.Record(t, input)                  (history, 256 ticks)
 every 1/30 s:
   batch = newest 8 unacked commands,
           none older than 60 ticks,
           oldest first;
           trimmed until it fits 1200 B  --- INPUT_COMMANDS (UDP) -->  Buffer.Add per command
   events not yet acknowledged           --- INPUT_EVENTS   (UDP) -->  EventBuffer.Add
   latest complete snapshot tick         --- SNAPSHOT_ACK   (UDP) -->  Baselines.Ack
                                                                       Buffer.Consume(t) each tick
 Sender.Ack(HighestContiguousTick)  <--- INPUT_ACKNOWLEDGMENT (UDP) --- contiguous tick, slack, event acks
```

### Redundancy

Each input packet carries every unacknowledged command in a window of up to 8
ticks (default). At 30 Hz and 60 Hz simulation, each tick therefore travels in
about four packets. A single lost datagram loses nothing, and bursts shorter
than the window are survived. Redundancy costs bandwidth, not latency, and it
is cheaper than retransmission on timers because the commands are tiny.
Acknowledgments prune the window, so a quiet network sends only the unacked
tail.

### Server input buffer

`input.Buffer` is a ring of `MaxFutureTicks` (32) slots per player.

| Offered tick `T` (last simulated tick `L`) | Result |
|---|---|
| `T > L + MaxFutureTicks` | rejected as too far in the future (does not touch slack) |
| `T <= L`, already seen | duplicate, ignored |
| `T <= L`, never seen | late, rejected |
| `L < T <= L + MaxFutureTicks`, slot taken | duplicate; the first copy wins |
| otherwise | accepted and stored |

The first-copy-wins rule keeps the server deterministic: a re-sent command can
never replace the one already used. `Ack()` is the highest tick `K` such that
every tick up to `K` was received or already consumed; the client prunes with it.

### Missing input

When tick `t` has no stored command, `Consume` synthesises one and sets
`ctx.Missing`:

| Policy | Behaviour |
|---|---|
| `MissingRepeatLast` (default) | Repeat the last real input for `MissingTimeout` (15) consecutive ticks, then neutral |
| `MissingNeutral` | Neutral input |
| `MissingCustom` | `InputPolicy.Predict(last, missed)`; neutral if nil |

Beyond `DisconnectTimeout` (120) consecutive missing ticks, or when the player
is marked disconnected, input is always neutral. Repeating the last input is
the default because a held key stays held, and a short gap should not stop a
walking player; the timeout stops a stalled client from running into a wall
forever. When a real command later arrives for an already simulated tick, it is
late and counted; the client's reconciliation corrects the difference.

### Disconnect behaviour

A detached player stays in the world and keeps being simulated with neutral
input until `ReconnectGrace` (30 s) elapses; then its entity is despawned for
everyone, its idempotency records are purged, and the player is forgotten. A
transport loss that the session layer can resume is the same event
(`EventSuspended`) as a final disconnect for this purpose: both detach the
player.

### One-shot events

Events (jump, attack, interact) are discrete and must not repeat.

* The client assigns ids from 1, targets the next predicted tick, and sets the
  expiry to 30 ticks later. The predicted step at that tick receives the event.
* The client sends every event not yet acknowledged in each packet (up to 16),
  so they survive loss like inputs do.
* The server `EventBuffer` remembers the last 1024 ids and a watermark: ids at or
  below the watermark are treated as seen. A duplicate re-queues the event's
  current status and does not schedule it again. Events execute in `(tick, id)`
  order, once.
* An event whose tick has passed but which has not expired runs at the next
  tick (`LateExecute`, default) or is rejected (`LateReject`). Past its expiry
  it is expired. Events are never repeated by missing-input fallback.
* If the server executes an event at a different tick than the client predicted,
  the states differ and reconciliation corrects the client (section 8). The event
  is not executed twice: the server's snapshot already contains it, and replay
  starts after that tick.

The exactly-once guarantee holds for one player's membership in a world. Leaving
or rejoining a world, and resuming a session, reset the server's event memory and
the client's event sender together; an event still in flight is discarded and gets
no final status.

## 7. Acknowledgment ladder

The five rungs are distinct and are reported separately. This is the same ladder
as [SPEC.md section 12](../protocol/SPEC.md#12-acknowledgment-ladder).

| # | Rung | Mechanism in netcode | Where to observe it |
|---|---|---|---|
| 1 | Packet receipt | Header `Ack`/`AckBits` on datagrams, tracked by the session (or `Wire`) | `LinkStats.Loss`, `RTT`, `Duplicates` |
| 2 | Message decoded and validated | Protocol codec, then the game's `Codec.Decode` | `MalformedPayloads`, `LinkStats.Malformed` |
| 3 | Input accepted into the buffer | `HighestContiguousTick`; event status `Received` (scheduled) | `ClientStats.InputBuffer`, `OnEventStatus` |
| 4 | Input executed | Event status `Executed` (with the tick), `Rejected` or `Expired` | `OnEventStatus` |
| 5 | Transaction committed | `INTERACTION_RESULT` or `TRANSACTION_RESULT`: committed, duplicate, rejected or error | `OnResult`, `Results()` |

Rung 1 does not imply rung 3, and rung 3 does not imply rung 4: a packet can
arrive and carry an input that is then late, and an accepted event can still
expire. Games should key UI feedback on rung 4 or 5, not on delivery.

The server reports rung 3 for events with protocol status `EventAccepted`; the
client also treats `EventReceived` and `EventDuplicate` as acceptance.

## 8. Reconciliation

The client keeps, per predicted tick since the last reconciled snapshot, the
state after the step, the input used and the events used. Reconciliation runs
when a snapshot carries the local player's state.

Example. The client has predicted up to tick 114. A snapshot for tick 105
arrives: the authoritative `State[105]`.

```
  tick:        ... 104 | 105 | 106 107 108 109 110 111 112 113 114
  history:               P105 P106 ...                         P114   (predicted states)
  input used:            i105 i106 ...                         i114
  auth snapshot:         A105
```

1. **Compare at the same tick.** `StateOps.Diff(P105, A105)` is the error (`Error`
   if set, else 0 or 1 from `Equal`). If it is at most `Tolerance`: `Match`.
   Prune history up to 105; the prediction is untouched.
2. **Otherwise roll back.** The state becomes `A105`.
3. **Replay.** For `t = 106..114`, run `Step` with the stored `i_t` and stored
   events, `Phase = PhaseReplay`, and the world view for tick `t` (section 9).
   Each result overwrites `P_t`. Nine ticks were replayed; the new `P114` is the
   current state.
4. **Smooth.** The visible position change is hidden by a decaying offset
   (section 10); the simulation state itself is exactly the corrected state.

Outcomes:

| Outcome | When | Effect |
|---|---|---|
| `Match` | Error within `Tolerance` | History pruned; no visible change |
| `Corrected` | Error above `Tolerance` | Rollback and replay as above |
| `FastForward` | Snapshot tick is ahead of the prediction | The authoritative state becomes the state at that tick; history reset |
| `Stale` | Snapshot is not newer than the last reconciled one (reordered datagram) | Ignored |
| `Deferred` | Replay needs world history the replica does not have yet | Snapshot kept and retried (section 9) |
| `HardResync` | History is missing for that tick, replay would exceed `MaxRollbackTicks`, or deferral limits were exceeded | Authoritative state adopted without replay |

The client does not use the server's input acknowledgment to decide anything
about state: only the snapshot tick matters. If the server used a different
input for some tick (late or missing), the states differ at the next snapshot,
and reconciliation repairs it.

### Replay phase and side-effect suppression

A replayed step must not duplicate effects. `Context.Emit` records an effect
only in `PhaseAuthoritative` and `PhasePredict`; in `PhaseReplay` it is a
no-op. `ClientConfig.OnEffect` therefore receives the effects of first-time
predictions, once. Consequences:

* A predicted effect that the server later contradicts is not retracted.
* The server's own effects (`ServerConfig.OnEffect`) stay on the server; they are
  not replicated. Games replicate outcomes through entities, region patches, or
  interaction results.
* Other side effects a game triggers from `Step` (sound, particles, logging)
  must check `ctx.IsReplay()`.

### Hard resync

On `HardResync` the predictor keeps its tick numbering and adopts the authoritative
state, which describes tick 105 in the example, as the state at the current
predicted tick (114). Its history is cleared and snapshots at or before the
current tick are ignored as stale until one newer arrives. The local player
therefore appears to lose the movement of the ticks in between, then the next
reconciliation after that snapshot replays the stored inputs and corrects it.
Smoothing hides the correction unless it exceeds `SnapThreshold`. The trade-off:
a time-consistent resync would have to rewind the client's tick counter and
clocks, whereas this behaviour leaves the timelines undisturbed at the price of
a visible, bounded glitch.

## 9. World-aware reconciliation

In a mutable world the simulation reads world state, such as solid tiles.
Reconciliation must replay with the world as it was at each replayed tick, not
as it is now; otherwise a block placed at tick 213 would wrongly affect the
replay of ticks 206..212.

### Server side

* A region is game-defined content with a revision (starts at 1). Each patch
  increments it by one, carries `Base` and `Revision`, and a `Tick`: the first
  tick whose simulation observes it. The world keeps the last 256 patches per
  region.
* Committed interaction patches are stamped with the tick that processed them
  and broadcast reliably to every player whose copy is exactly at `Base`.
* Every snapshot carries `RegionDeps`: the current revision of each region
  within `DependencyRadius` of the player that the player has loaded. It says
  which world state this tick's state was computed from.

### Client side

`world.Replica` keeps, per loaded region: the live content, its revision, a
base copy, and the applied patches since the base (at most 512). From these it
can reconstruct the content at any tick after the base. Out-of-order patches (a
revision gap) are held (at most 64) and flag the region for resync.

```
  snapshot(tick T, deps={R: rev 7})
        |
        v
  SetReplayScope(deps)
        |
  mismatch? --no--> Match
        | yes
        v
  BeginReplay(T): for each region in scope
        |  loaded? no gap? revision >= dep? loaded at or before T? history reaches T?
        | yes to all                          | no to any
        v                                     v
  scratch copy = base + patches(Tick <= T)    ErrWorldHistoryUnavailable
  replay t = T+1..now: ViewAt(t) applies      => Deferred
  patches with Tick <= t
  EndReplay: live view restored
```

Why dependencies: snapshots travel on UDP and patches on the reliable channel,
so a snapshot can overtake the patch it depends on. The dependency revision
proves which patches must be present before the replay is trustworthy.

### Deferral and escalation

1. `Deferred`: the snapshot is kept. Each `Update`, if the replica now satisfies
   the dependencies, the reconciliation is retried.
2. A newer snapshot supersedes a deferred one.
3. After `DependencyTimeout` (500 ms) unsatisfied, the client marks the missing
   regions as gapped and sends `REGION_RESYNC_REQUEST` with its revision. The
   server answers with the missing patches if its history still covers that
   revision, or with a full region snapshot, at most once per quarter second per
   region.
4. After `MaxDeferrals` (12) retries or `MaxDeferTicks` (60) predicted ticks the
   predictor escalates to `HardResync` with reason `deferral-limit`.

Only the regions in the replay scope are reconstructed historically; any other
region is read live during replay. `DependencyRadius` therefore must cover the
area the simulation can read within the rollback window.

As the reconciled tick advances, `Replica.Prune` folds older patches into the
base, which keeps replica memory proportional to the rollback window.

## 10. Remote presentation and smoothing

Three mechanisms are separate on purpose.

**Interpolation** (`interp`). Each interpolated remote entity (`ModePredictedOwner`
for other players, `ModeInterpolated`) has a bounded snapshot buffer (32). The
render tick `r = est - delay` selects the two snapshots around it and blends
them with `alpha`. Spawns, despawns and teleports are flagged in the buffer, and
blending never crosses them. Duplicate ticks are ignored; snapshots older than
the one in use are rejected as late.

**Extrapolation** is used only when `r` passes the newest snapshot (an underrun).
The policy is `Freeze` (default) or `Extrapolate`/custom, which calls the game's
function with the snapshot history and the distance ahead, capped by
`MaxExtrapolation` (250 ms), after which the value freezes. When fresh data
returns, the presentation blends from the last extrapolated value back to the
interpolated one over 100 ms, so there is no pop. Each underrun also feeds the
interpolation delay controller (section 5).

**Smoothing** (`smoothing`) applies to the local player only. When reconciliation
changes the simulated position, the presented position keeps its old value and
the difference becomes an offset that decays to zero (linearly over a duration,
or by half-life). Present position is `Position(State) + offset`, so new input
acts on the real simulated state immediately; only the drawing is eased. Small
differences (`Tolerance`) are applied at once, and large ones (`SnapThreshold`)
snap, since smoothing a 20-unit teleport would look like a slide. The simulation
is never modified by smoothing, so the next reconciliation compares the true
prediction with the true authority.

`LocalPresentation` exposes `State`, `Previous` and `Alpha` (the fraction of the
next predicted tick elapsed) for games that interpolate between predicted ticks
at a render rate above the tick rate, plus the smoothed `Position`.

## 11. Replication

### Entity types and sync modes

Each entity has a registered `replication.Type` with a `SyncMode` (README lists
all six). The player type defaults to `ModePredictedOwner` with `ByteDelta`.
Spawn and despawn are reliable messages. State updates are carried by
unreliable world snapshots, except `ModeReliable`, which uses a reliable
`ENTITY_SNAPSHOT` whenever the entity version changes.

Spawn and despawn bookkeeping is committed only when the reliable send
succeeds; a failed send is retried at the next replication. Clients keep
despawn tombstones, so a snapshot sent before a despawn but received after it
cannot resurrect the entity, and they ignore spawns and snapshots older than
their join tick.

### Snapshots and acked-baseline deltas

Every snapshot tick, for each connected player, the server builds a
`WORLD_SNAPSHOT` of the visible entities. For delta-capable types the entry is
a delta against the newest snapshot the client has acknowledged, if that is
smaller than the full state.

```
  server (per player)                              client
  -------------------                              ------
  Build(t): entries vs acked baseline B   ----->   Receiver.Decode(t, B, entries)
  remember sent snapshot t (32 retained)           all parts decoded, none missing a baseline
                                                   -> keep full states for t (64 retained)
  Baselines.Ack(t): B = t                <-----    SNAPSHOT_ACK(t)  (on completion, and repeated
  older sent snapshots dropped                     with every input packet)
```

Rules that keep this safe:

* **Never delta against an unacknowledged snapshot.** A baseline becomes
  usable only after the client confirmed it has it. A lost or reordered snapshot
  cannot make a later delta undecodable on the normal path, and until the first
  acknowledgment every entry is sent in full.
* **The ack covers a whole tick.** The client acknowledges a tick only when all
  of its parts arrived and none lacked a baseline.
* **Missing baseline.** If an entry is a delta against a tick the client does not
  hold (for example the baseline was evicted after a long ack loss), the client
  does not acknowledge and sends `STATE_RESYNC_REQUEST` (at most every 250 ms).
  The server resets the player's baselines, so the next snapshot is full, and
  resends reliable spawns with the current state of every visible entity. The
  local player's own entity is not reset by this; remote entities restart their
  interpolation at the spawn.
* **`ModeOnChange`** entries are omitted while equal to the acknowledged baseline;
  the receiver carries the baseline state forward.
* **Teleport flag.** `SetEntityState(..., teleport=true)` marks one snapshot so
  clients do not interpolate across the jump (section 17 notes the limits).

The default `ByteDelta` encodes runs of changed bytes against the baseline and
is effective for fixed-layout encodings; types may supply their own
`DeltaCodec`, which must be configured identically on both sides.

### Multi-part snapshots and the datagram budget

A snapshot must fit in one datagram (default 1200 bytes, including the header
and a reserved authentication tag). The server splits the entries recursively in
half until each part fits, and sends parts with `PartIndex` and `PartCount`; the
client reassembles per tick (at most 16 ticks in flight) and acknowledges only
complete ticks. Every part repeats the header fields (`BaselineTick`,
`RegionDeps`).

An entity whose state alone exceeds the budget cannot be delivered in a
datagram. It is sent as a reliable `ENTITY_SNAPSHOT` instead, only when its
version changes (or it teleports), and it is excluded from delta baselines so
the client never needs a baseline for it. This keeps one large entity from
disabling the unreliable path for everything else, at the price of reliable
channel semantics (ordered, possibly delayed) for that entity.

## 12. Interest management

At every snapshot tick, for every connected player, `interest.Manager.Compute`
decides the visible entities and subscribed regions and reports the changes.

| Mode | Entity relevant when |
|---|---|
| `ModeDisabled` (default) | Always (everything in the player's world) |
| `ModeRadius` | Within `Radius` of the player; already-visible entities keep visibility up to `Radius + Hysteresis` |
| `ModeRegion` | Inside the regions subscribed for the player |

Overrides: the player's own entities are always visible; the `Relevancy`
callback can force `RelevanceAlways` or `RelevanceNever` per entity. If more than
`MaxEntities` qualify, forced entities come first, then nearest, then lowest id.

Regions come from the world's `Partitioner`: the regions intersecting a sphere of
`RegionRadius` around the player, plus, with `Hysteresis`, regions already
subscribed within `RegionRadius + Hysteresis`, capped by `MaxRegions`. A world
with `ReplicateWhole` sends all regions to everyone. Region subscription then
follows from visibility changes:

* newly subscribed region: `REGION_SNAPSHOT` (reliable), then patches;
* unsubscribed region: `REGION_UNSUBSCRIBE`, and the client drops it;
* entity enters interest: reliable `ENTITY_SPAWN`; leaves: `ENTITY_DESPAWN` and the
  delta baseline for it is forgotten.

Interest-driven streaming is the normal way regions arrive. A client may also
request regions explicitly with `REGION_SUBSCRIBE`; the server denies these
unless `ServerConfig.AllowRegionSubscribe` approves each one, and caps them per
player (`MaxExplicitRegions`, default 16), because an unrestricted subscription
lets one client pull the whole world.

Cost: a candidate list is built once per world per snapshot tick (entities are
sorted by id), and `Compute` visits every candidate for every connected player.
That is O(players x entities) per snapshot tick, with no spatial index for
entities; the partitioner is used for regions only. See the benchmark note in
[section 17](#17-known-limitations).

## 13. Interactions, idempotency, atomicity, and durability

An interaction is a request such as "break the block at (10, 0)". Networks
duplicate and retry, so a request must be safe to send twice.

```
 client                        server tick t
 ------                        ---------------------------------------------
 Interact(kind, data) -> id
   INTERACTION_REQUEST --->    queue (per player, <= 64)
   (reliable)                  processRequests(t):
                                 (on receipt: must be the player's current world, kind <= 64 bytes)
                                 Store.Update (one transaction):
                                   record for (player, id)? -> return it as Duplicate
                                   unknown kind / permission denied -> Rejected, no record
                                   nested tx: handler runs (inventory, staged region patches)
                                     RejectError -> discard writes, record the rejection
                                     other error -> abort everything, StatusError, no record
                                   [PersistRegions] write patched regions into the same tx
                                   commit nested tx, write idempotency record, evict old ones
                                 after commit: apply patches to the live world (Tick = t),
                                   broadcast RegionPatch, run OnCommit callbacks
 INTERACTION_RESULT <---       committed | duplicate | rejected | error (+ data)
```

### Idempotency

* The key is `(player, request id)`; ids come from the client, which allocates
  them from one counter shared by interactions and transactions. The server keeps
  two processors (interactions, and transactions with a separate key prefix).
* A re-sent request returns the stored result (`Duplicate = true`, same data and
  commit tick) without running the handler. Committed and handler-rejected
  outcomes are recorded. Errors are not recorded, so a request that failed with
  `StatusError` can be retried and will run again.
* Each player has a window of the last 1024 request ids. An id older than the
  window is rejected as stale; id 0 is invalid. This bounds the records.
* A player's records and window are deleted when the player expires after
  `ReconnectGrace` (`Processor.ForgetPlayer`).

### Atomicity

Within one request, the handler's inventory changes, the idempotency record
and, if `PersistRegions` is set, the new region content commit in one store
transaction: all or none. `PatchRegion` validates each patch against a clone of
the region at once, and the live world is modified only after the transaction
committed. If the commit fails, neither the store nor the world has changed and
the client receives `StatusError`. A rejected handler leaves no writes.

### What durability each store guarantees

| Store | Reports | Guarantee |
|---|---|---|
| `store.Memory` (default) | `DurabilityNone` | Transactions are atomic and serialised inside the process. All data is lost when the process exits. |
| `store.File` | `DurabilityAtomicFsync` | Each committed transaction is one length-prefixed record with a CRC32C, appended and fsynced before `Update` returns. On open, records are replayed and the log is truncated at the first torn, corrupt or oversized record. After a crash, each transaction is recovered entirely or not at all, and every transaction acknowledged to the caller is recovered, assuming the operating system and disk honour fsync. |

Crash-consistency of combined state (inventory and world) therefore requires both
the file store and `PersistRegions`: with the memory store, nothing survives; with
the file store but without `PersistRegions`, inventories survive and region
content does not, and they can disagree after a restart. The framework does not
load regions from the store at startup; the game restores them (key
`store.RegionKey(world, region)`) before registering worlds.

Properties and limits of the file store:

* Every committed transaction costs one fsync on the simulation goroutine, so
  disk latency adds to the tick (`ServerStats.MaxStepDuration` shows it).
  Duplicates write nothing; requests rejected by a handler write a record,
  while unknown kinds and permission denials write nothing.
* The entire data set is held in memory, and the log grows until `Compact` is
  called (rewrite to a temporary file, fsync, atomic rename, fsync of the
  directory).
* A record is limited to 64 MiB. Keys are encoded with a 16-bit length, so keys
  longer than 65,535 bytes are not supported.
* There is no inter-process lock: one process must own a log file. Creating a
  new log file does not fsync its directory entry; `Compact` does.
* Idempotency across a server restart is only meaningful if a client keeps its
  `PlayerID`. Because `PlayerID` is the session id, a client that reconnects to a
  restarted server is a new player, and old records are never matched again.
  Persistent accounts must be keyed by the game, not by `PlayerID`.

## 14. Bounded memory and overload

| Structure | Bound | On overflow |
|---|---|---|
| Server inbox | `InboxSize` (8192) | Drop, count `InboxDropped`, `ErrDropped` |
| Client inbox | `InboxSize` (4096) | Drop, count `InboxDropped` |
| Player input buffer | `MaxFutureTicks` (32) slots | Reject too-far-future and late inputs |
| Server event buffer | 64 scheduled, 1024 remembered ids plus watermark, 256 queued acks | Reject new events; drop oldest acks |
| Pending event acks per player | 192, sent 48 per datagram | Drop oldest |
| Pending interactions | `MaxPendingRequests` (64) per player | Error result |
| Players | `MaxPlayers` (1024) | `ERROR` message to the new attachment |
| Sent-snapshot baselines | `BaselineHistory` (32) per player | Oldest dropped; its ack is ignored |
| Explicit region subscriptions | `MaxExplicitRegions` (16) per player | Ignored |
| Visible entities, regions | `MaxEntities`, `MaxRegions` (0 = unlimited) | Nearest kept |
| Region patch history | 256 per region | Older patches fall back to a full region snapshot |
| Interaction records | 1024 per player | Oldest evicted; older ids stale |
| Client input history | 256 ticks; batch window 8 | Oldest evicted |
| Client pending events | 64 | `SubmitEvent` returns an error |
| Client predicted history | `HistoryCapacity` (256) | Hard resync if a replay would exceed it |
| Replica history and pending patches | 512 and 64 per region | Resync request |
| Interpolation | 32 snapshots per entity, 4096 entities | Oldest evicted, new entities refused |
| In-flight multi-part snapshots | 16 ticks | Oldest dropped |
| Client despawn tombstones | 4096 | Oldest evicted |
| Client result queue (`Results()`) | 1024 | New results are not queued (`OnResult` still fires) |
| Time-sync requests in flight | 64 | New requests wait |
| Scheduler catch-up | 5 ticks (server), 8 ticks per frame (client) | Excess time dropped, counted |

Unbounded by design: the number of entities in the server's set, the number of
regions in a world, and the number of distinct players an interaction store has
seen across restarts (records of expired players are purged while the process
runs).

## 15. Connection lifecycle and recovery

```
  join       WorldJoin --> AllowJoin; leave old world; NewPlayer; spawn entity; reset input
             and event buffers --> WorldJoinAccept + reliable spawn of the player entity
             client: reset world state, create replica, ignore data older than the join tick;
             the predictor is created from the reliable spawn of the player entity and
             starts predicting once the clock is synchronised
  steady     input 30 Hz --> snapshots 20 Hz --> reconcile; patches and results on TCP
  loss       datagrams dropped: redundancy covers input; interpolation delay grows with
             loss; missing baseline --> STATE_RESYNC_REQUEST; patch gap --> region resync
  transport  session suspended: server Detach (neutral input, entity stays, no replication
  loss       to this player); client sends fail while the session is not usable and are
             not retried (later input packets carry the earlier commands)
  resume     session resumed: server Attach: new TickConfiguration, reset input and event
             buffers, WorldJoinAccept + spawn of the own entity, then regions and visible
             entities stream again at the next snapshot tick; client resets world state,
             input sender and event sender, and restarts prediction
  leave      WorldLeave or ReconnectGrace expiry: despawn for everyone, regions and entities
             unsubscribed, interaction records purged on expiry
  shutdown   Listener.Close stops the loop and closes sessions; Server.Stop makes blocked
             Attach/Detach return ErrStopped; a server can be listened on once
```

`Listen` pumps session events and inbound messages from one goroutine. A message
from a session that has not been attached yet attaches it first, so a message
is never handled before its attach. An unreliable message sent before the UDP endpoint is bound
uses the reliable queue (`UnreliableFallback`), and the sends never block the
simulation: a full queue returns an error that is counted (`SendErrors`).

## 16. Testing strategy

* **Unit tests per core**, deterministic, with manual clocks: scheduler drift,
  estimator convergence under asymmetric delay, input buffer edge cases, predictor
  outcomes, interpolation underrun, delta round trips (including fuzzing),
  interest hysteresis, store crash recovery with torn tails.
* **Integration tests** (`integration_test.go`) run the real `Server` and
  `Client` through `nettest` over `netsim` with loss, jitter, duplication and
  reordering, and assert end states: prediction converges, redundancy recovers
  loss, events execute once, missing-input policies and timeouts, world-aware
  reconciliation, atomic and idempotent interactions.
* **Real sockets**: one end-to-end test over loopback in real time
  (skipped with `-short`).
* **Race detector** on everything, because the concurrency boundaries (inbox,
  stamp, stats) are the only places where goroutines meet.
* **Examples as tests**: the movement and sandbox programs verify their own
  final state and exit non-zero on divergence.
* Protocol-level fuzzing of the decoder lives in `sandbox-protocol`.

The harness is the main design tool: because the network and the clock are
simulated and seeded, every failure reproduces and every algorithm change can
be compared on the same impaired network.

## 17. Known limitations

These are properties of the current code, not planned features.

**Gameplay model**

* **No lag compensation or rewind.** Interactions and hit decisions are evaluated
  against the world at the processing tick, not at the tick the shooter saw. The
  request's `Tick` is passed to handlers but nothing is rewound.
* **The simulation is per player.** `Step` receives one player's state, input,
  events and a read-only world view. Player-versus-player collision, pushing, and
  other entities are not part of the predicted step. Remote players are shown in
  the past (the interpolation delay) while the local player is shown in the
  future (the lead), so the two never coincide exactly.
* **No server-originated change of player state.** A player's state is only
  changed by `Simulation.Step`. There is no `TickContext` call to set or teleport
  a player. Damage, respawn and teleports must be expressed through world state
  or events that the simulation reads. Because the framework never marks a player
  entity as a teleport, remote clients interpolate across such a jump.
* **Effects are local.** Predicted effects are not retracted when the server
  disagrees; server effects are not sent to clients.

**Reconciliation and timing**

* **Hard resync keeps tick numbering and adopts the authoritative state at the
  current tick.** The player visibly loses the movement of the intervening ticks,
  and the client ignores snapshots at or before that tick until a newer one
  arrives, then corrects (section 8).
* **Replay scope is limited.** Only the regions in a snapshot's dependency set
  (within `DependencyRadius`) are reconstructed historically; other regions are
  read live during replay.
* **The client must use the server's tick rate.** A mismatch is logged as a
  warning and is not corrected; prediction, time sync and interpolation all
  assume the configured rate. `TickConfiguration.InputRateHz` is advisory and is
  not used by the client.
* **Time sync uses the wall time at which `Step` returned** as the server's
  reference. Step-duration jitter appears as measurement noise, which the minimum
  RTT filter reduces but does not remove.
* **Adaptive input redundancy uses the packet-level loss estimate.** With
  `Redundancy.Adaptive`, the client feeds the link's ack-based loss rate to the
  sender before every input packet; links that do not report statistics leave
  the window at its minimum, so keep it off for such custom links.
* **Teleport flags can be lost.** The flag rides in one unreliable snapshot and is
  cleared after that snapshot tick, whether or not the client received it; a
  client that missed it interpolates across the jump.

**Replication and scale**

* **Interest is O(players x entities) per snapshot tick**, plus sorting the entity
  list, with no spatial index for entities. The repository benchmark
  `BenchmarkServerStep100Players` (100 players, 20 Hz snapshots, one machine)
  measured about 1 ms and 2 MB of allocation per tick at the time of writing;
  treat it as an order of magnitude, not a capacity claim.
* **Single process, single simulation goroutine.** No sharding, no cross-server
  handoff, no worker pool. Worlds live in one process.
* **No bandwidth budget per player.** All visible entities are sent every
  snapshot tick, split into as many parts as needed. Bandwidth is controlled only
  through interest and `MaxEntities`.
* **Reliable traffic can head-of-line block.** Spawns, patches and results share a
  TCP stream.
* **Inbox overflow drops reliable messages too.** `Deliver` does not distinguish
  channels; the networked runtime disconnects a session whose reliable message
  was dropped, and custom transports must do the same. Interaction and
  transaction requests can be re-sent safely with `Resend` / `ResendTransaction`.
* **A graceful disconnect does not despawn immediately.** The entity remains,
  with neutral input, for `ReconnectGrace`, unless the client leaves the world
  first.
* **A client resync discards in-flight events.** Rejoin and resume reset the
  event senders without a final status for events not yet acknowledged.

**Persistence and identity**

* **`PlayerID` is the session id**: stable across a resume, new for every new
  connection. There is no hook to bind an authenticated account to a player, so
  persistent per-account data must be keyed by the game itself.
* The file store keeps everything in memory, fsyncs once per committed
  interaction on the simulation goroutine, has no inter-process lock, and does not
  restore regions at startup (section 13).
* Handler errors that are not `RejectError` are logged on the server and
  reported to the client only as `StatusError` with the reason "internal error".

**Security**

* **No encryption.** The plain TCP and UDP transport is unsuitable for public
  production use without TLS and DTLS or an equivalent secure channel. `AUTH_TAG`
  gives integrity and origin authentication of datagrams only, and the session
  token is readable on plain TCP.
* No per-address rate limiting; no protection beyond bounded queues and caps.
* Game payload decoders are the game's responsibility; they receive untrusted
  bytes.
