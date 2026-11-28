# Sandbox Protocol — Wire Specification, Version 1

This document specifies the sandbox protocol independently of any
implementation. The key words MUST, MUST NOT, SHOULD, SHOULD NOT and MAY are
to be interpreted as in RFC 2119. The Go module
`github.com/williamsebastianliman/sandbox-networking/protocol` is the reference
implementation; every binary example in section 20 is checked byte for byte
by its test suite.

## 1. Overview

The protocol connects game clients to an authoritative server over two
channels:

* the **reliable channel**: one TCP connection carrying a stream of
  self-delimiting frames in order and without loss;
* the **unreliable channel**: UDP datagrams, exactly one frame per datagram,
  which may be lost, duplicated or reordered.

A session is established over the reliable channel. The unreliable channel
is optional (capability `UDP`) and is associated with the session through a
challenge-response exchange (section 9).

The protocol carries game data as opaque byte strings ("blobs"). Games
supply their own codecs for input, entity state, region data and metadata.

## 2. Conventions and primitive encodings

All multi-byte integers are **big-endian** (network byte order). There is no
padding or alignment anywhere.

| Name | Size | Encoding |
|---|---|---|
| `u8` | 1 | unsigned integer |
| `u16` | 2 | unsigned integer, big-endian |
| `u32` | 4 | unsigned integer, big-endian |
| `u64` | 8 | unsigned integer, big-endian |
| `i16` | 2 | two's-complement signed integer, big-endian |
| `i64` | 8 | two's-complement signed integer, big-endian |
| `bool` | 1 | `0x00` false, `0x01` true; any other value is malformed |
| `[N]` | N | N raw bytes, no length prefix |
| `blob` | 4 + n | `u32` length n, then n bytes |
| `string` | 2 + n | `u16` length n, then n bytes of valid UTF-8 |
| `list<T>` | 2 + Σ | `u16` element count, then the elements back to back |

Decoders MUST validate every length and count against both the bytes
remaining in the payload and the configured limits (section 17) **before**
allocating memory. A payload MUST be consumed exactly: unread trailing bytes
make the message malformed. Times carried as `i64` nanoseconds are local
clock readings of the sender; only differences of values from the same
clock are meaningful.

Identifier widths: ticks `u64`, entity ids `u64`, entity type ids `u16`,
world ids `u32`, region ids `u64`, revisions `u64`, event ids `u64`,
request and transaction ids `u64`, session ids `u64`.

## 3. Frame and header

Every frame is a 32-byte header, then `PayloadLength` payload bytes, then,
when flag `AUTH_TAG` is set, a 16-byte authentication tag.

```
+----------------------+---------------------------+-----------------+
| header (32 bytes)    | payload (PayloadLength)   | tag (16, opt.)  |
+----------------------+---------------------------+-----------------+
```

| Offset | Size | Field | Purpose |
|---:|---:|---|---|
| 0 | 2 | Magic | `0x53 0x42` ("SB"); any other value MUST be rejected |
| 2 | 1 | Version | protocol version, `1` |
| 3 | 1 | Flags | see section 4 |
| 4 | 2 | MessageType | message type code (section 6) |
| 6 | 2 | Reserved | MUST be zero; receivers MUST reject non-zero values |
| 8 | 8 | SessionID | session identifier; zero before CONNECT_ACCEPT |
| 16 | 4 | Sequence | per-direction, per-channel serial number (section 11) |
| 20 | 4 | Ack | newest remote Sequence received on this channel; valid iff `ACK_VALID` |
| 24 | 4 | AckBits | bit i set means sequence `Ack-1-i` was also received |
| 28 | 4 | PayloadLength | payload size in bytes, excluding header and tag |

Header validation order: length ≥ 32, magic, version within the supported
range, reserved flag bits zero, reserved field zero, then total frame size
(`32 + PayloadLength [+ 16]`) against the channel limit. A receiver MUST
complete header validation before reading or allocating the payload.

## 4. Flags

| Bit | Mask | Name | Meaning |
|---:|---:|---|---|
| 0 | `0x01` | `ACK_VALID` | Ack and AckBits carry acknowledgment state |
| 1 | `0x02` | `AUTH_TAG` | a 16-byte tag follows the payload |
| 2–7 | `0xFC` | reserved | MUST be zero; frames with any set MUST be rejected |

## 5. Channels

### 5.1 Reliable channel (TCP) framing

Frames are written back to back on the stream. A receiver reads exactly 32
header bytes, validates the header, then reads exactly
`PayloadLength [+ 16]` further bytes. Receivers MUST handle arbitrary
segmentation: a read may return part of a frame or several frames. End of
stream at a frame boundary is an orderly close; end of stream inside a frame
is a truncation error. A frame larger than the reliable limit (default
1 MiB) MUST be rejected and the connection closed.

Senders SHOULD half-close the connection after their final frame
(typically DISCONNECT) and wait briefly for the peer to close, so that
unread inbound data does not cause a reset that discards the final frame.

### 5.2 Unreliable channel (UDP) datagrams and MTU budget

Each datagram carries exactly one complete frame; the datagram length MUST
equal the frame size. The total datagram size, header and tag included, MUST
NOT exceed the datagram budget, by default **1200 bytes**, so that delivery
never relies on IP fragmentation (1200 bytes fits the IPv6 minimum MTU of
1280 with IPv6 and UDP headers). Senders MUST refuse to send larger
datagrams; receivers MUST drop them. With the default budget the largest
payload is 1168 bytes without a tag and 1152 bytes with one. Content that
does not fit MUST be split by the application (for example WORLD_SNAPSHOT
parts) or sent on the reliable channel.

## 6. Message types

| Code | Name | Direction | Channel |
|---|---|---|---|
| `0x0001` | CONNECT | C→S | reliable |
| `0x0002` | CONNECT_ACCEPT | S→C | reliable |
| `0x0003` | CONNECT_REJECT | S→C | reliable |
| `0x0004` | UDP_BIND | C→S | unreliable |
| `0x0005` | UDP_BIND_ACK | S→C | unreliable |
| `0x0006` | DISCONNECT | both | reliable |
| `0x0007` | HEARTBEAT | both | both |
| `0x0008` | HEARTBEAT_ACK | both | same channel as the heartbeat |
| `0x0009` | UDP_BIND_CHALLENGE | both | reliable |
| `0x0010` | TIME_SYNC_REQUEST | C→S | unreliable (reliable allowed) |
| `0x0011` | TIME_SYNC_RESPONSE | S→C | same channel as the request |
| `0x0012` | TICK_CONFIGURATION | S→C | reliable |
| `0x0020` | INPUT_COMMANDS | C→S | unreliable |
| `0x0021` | INPUT_EVENTS | C→S | unreliable with resend, or reliable |
| `0x0022` | INPUT_ACKNOWLEDGMENT | S→C | unreliable |
| `0x0030` | ENTITY_SPAWN | S→C | reliable |
| `0x0031` | ENTITY_DESPAWN | S→C | reliable |
| `0x0032` | ENTITY_SNAPSHOT | S→C | unreliable |
| `0x0033` | WORLD_SNAPSHOT | S→C | unreliable |
| `0x0034` | SNAPSHOT_ACKNOWLEDGMENT | C→S | unreliable |
| `0x0040` | WORLD_JOIN | C→S | reliable |
| `0x0041` | WORLD_JOIN_ACCEPT | S→C | reliable |
| `0x0042` | WORLD_LEAVE | both | reliable |
| `0x0043` | WORLD_METADATA | S→C | reliable |
| `0x0044` | REGION_SUBSCRIBE | C→S | reliable |
| `0x0045` | REGION_UNSUBSCRIBE | C→S | reliable |
| `0x0046` | REGION_SNAPSHOT | S→C | reliable |
| `0x0047` | REGION_PATCH | S→C | reliable |
| `0x0048` | WORLD_JOIN_REJECT | S→C | reliable |
| `0x0050` | INTERACTION_REQUEST | C→S | reliable |
| `0x0051` | INTERACTION_RESULT | S→C | reliable |
| `0x0052` | TRANSACTION_REQUEST | C→S | reliable |
| `0x0053` | TRANSACTION_RESULT | S→C | reliable |
| `0x0060` | STATE_RESYNC_REQUEST | C→S | reliable |
| `0x0061` | REGION_RESYNC_REQUEST | C→S | reliable |
| `0x006F` | ERROR | both | reliable |
| `0x0070`–`0x7FFF` | reserved | — | future protocol use |
| `0x8000`–`0xFFFF` | application | — | application defined |

Codes not listed in a range block (for example `0x000A`–`0x000F`) are
reserved for that block.

## 7. Payload layouts

Fields appear in the listed order. "Bytes" gives the size of fixed fields.

### 7.1 Session messages

**CONNECT (0x0001)** opens a session or requests resumption.

| Field | Type | Meaning |
|---|---|---|
| MinVersion | u8 | lowest version the client supports |
| MaxVersion | u8 | highest version the client supports; MUST be ≥ MinVersion |
| Capabilities | u32 | requested capability bits (section 15) |
| ClientName | string | client software identification |
| AuthData | blob | opaque application credentials |
| Resume | bool | resumption request |
| PreviousSessionID | u64 | present only when Resume is true |
| ResumeToken | [32] | present only when Resume is true |

**CONNECT_ACCEPT (0x0002)** accepts a session. The header SessionID MUST
equal the payload SessionID.

| Field | Type | Meaning |
|---|---|---|
| Version | u8 | negotiated version |
| Capabilities | u32 | negotiated capabilities (intersection) |
| SessionID | u64 | public session id, non-zero |
| SessionToken | [32] | secret token from a CSPRNG |
| BindNonce | [16] | one-time nonce for the first UDP_BIND |
| UDPPort | u16 | server UDP port on the same host as the TCP endpoint; 0 = no UDP |
| HeartbeatIntervalMs | u32 | heartbeat period, authoritative for both sides |
| InactivityTimeoutMs | u32 | inactivity timeout |
| ResumeGraceMs | u32 | how long a lost session stays resumable |
| MaxMessageSize | u32 | largest reliable frame the server accepts |
| MaxDatagramSize | u32 | largest datagram the server accepts |
| Resumed | bool | true when an existing session was resumed |

**CONNECT_REJECT (0x0003)**: Code `u16` (table 14.2), MinVersion `u8`,
MaxVersion `u8` (server supported range), Message `string`.

**UDP_BIND (0x0004)**: SessionID `u64`, Nonce `[16]`, Proof `[32]` (section 9).

**UDP_BIND_ACK (0x0005)**: SessionID `u64`, Nonce `[16]` (echo of the accepted nonce).

**UDP_BIND_CHALLENGE (0x0009)**: Nonce `[16]`. Sent by the client with an
all-zero nonce to request a fresh challenge; sent by the server with the
fresh nonce.

**DISCONNECT (0x0006)**: Reason `u16` (table 14.3), Message `string`.

**HEARTBEAT (0x0007)**: ID `u64`, SendTimeNs `i64` (sender clock).

**HEARTBEAT_ACK (0x0008)**: ID `u64`, EchoSendTimeNs `i64` (copied from the
heartbeat). Round-trip time = receive time − EchoSendTimeNs on the
original sender's clock.

### 7.2 Time messages

**TIME_SYNC_REQUEST (0x0010)**: RequestID `u64`, ClientSendTimeNs `i64`.

**TIME_SYNC_RESPONSE (0x0011)**

| Field | Type | Meaning |
|---|---|---|
| RequestID | u64 | echo |
| ClientSendTimeNs | i64 | echo of the request time |
| ServerReceiveTimeNs | i64 | server clock when the request arrived |
| ServerSendTimeNs | i64 | server clock when this response was sent |
| ServerTick | u64 | current server tick at ServerSendTimeNs |
| TickFraction | u16 | elapsed fraction of ServerTick in units of 1/65536 |

The client estimates RTT = (t_recv − ClientSendTimeNs) − (ServerSendTimeNs −
ServerReceiveTimeNs) and the server tick at receipt as ServerTick +
TickFraction/65536 + (RTT/2)·rate.

**TICK_CONFIGURATION (0x0012)**: SimulationRateHz `u16` (MUST be non-zero),
SnapshotRateHz `u16`, InputRateHz `u16`, ReferenceTick `u64`,
ReferenceTimeNs `i64` (server clock time at which ReferenceTick began).

### 7.3 Input messages

**INPUT_COMMANDS (0x0020)** carries continuous per-tick input with
redundancy: the newest tick plus selected historical ticks, which need not
be contiguous or ordered.

| Field | Type | Meaning |
|---|---|---|
| LastSnapshotTick | u64 | newest WORLD_SNAPSHOT tick the client has received |
| Commands | list<Command> | min element size 12 bytes |
| Command.Tick | u64 | tick the input applies to |
| Command.Data | blob | game-encoded input |

**INPUT_EVENTS (0x0021)**: Events `list<Event>` with Event = EventID `u64`,
Kind `u16`, TargetTick `u64`, ExpireTick `u64`, Data `blob` (min 30 bytes).
Event ids are unique per session; receivers deduplicate by id.

**INPUT_ACKNOWLEDGMENT (0x0022)**

| Field | Type | Meaning |
|---|---|---|
| ServerTick | u64 | server tick when generated |
| HighestContiguousTick | u64 | highest T such that input for every tick ≤ T was received |
| HighestReceivedTick | u64 | highest continuous-input tick received |
| BufferAhead | i16 | HighestReceivedTick − ServerTick, saturated |
| Events | list<EventAck> | min element size 19 bytes |
| EventAck.EventID | u64 | event |
| EventAck.Status | u8 | table 7.3a; other values are malformed |
| EventAck.Tick | u64 | execution tick for `executed`, otherwise the relevant server tick |
| EventAck.Reason | u16 | application reason for `rejected` |

Table 7.3a — event status: 1 `received` (decoded, not validated), 2
`accepted` (validated and buffered), 3 `executed` (ran at Tick), 4
`rejected`, 5 `expired` (ExpireTick passed), 6 `duplicate`.

### 7.4 Entity messages

**ENTITY_SPAWN (0x0030)**: EntityID `u64`, TypeID `u16`, WorldID `u32`,
OwnerID `u64` (0 = server owned), SyncMode `u8`, Tick `u64`, State `blob`
(full initial state).

SyncMode values: 0 reserved, 1 `PredictedOwner` (owner predicts, others
interpolate), 2 `Interpolated`, 3 `Reliable` (state changes sent over the
reliable channel), 4 `LatestOnly` (unreliable, newest wins, no
interpolation), 5 `OnChange` (sent only when it differs from the
acknowledged baseline), 6 `OwnerOnly` (sent only to the owner). Decoders
MUST reject 0 and values above 6 as malformed.

**ENTITY_DESPAWN (0x0031)**: EntityID `u64`, Tick `u64` (first tick at which
the entity no longer exists), Reason `u16`.

**ENTITY_SNAPSHOT (0x0032)**: WorldID `u32`, EntityID `u64`, TypeID `u16`,
Tick `u64`, BaselineTick `u64` (0 = full state), Flags `u8` (entry flags),
State `blob`.

Entry flags: bit0 `FULL` (complete state), bit1 `DELTA` (relative to the
baseline), bit2 `TELEPORT` (discontinuity, do not interpolate across), bit3
`REMOVED` (left the receiver's interest set), bits 4–7 reserved and MUST be
zero. `FULL` and `DELTA` MUST NOT both be set.

**WORLD_SNAPSHOT (0x0033)**

| Field | Type | Meaning |
|---|---|---|
| WorldID | u32 | world |
| Tick | u64 | tick of the snapshot |
| BaselineTick | u64 | acknowledged baseline for deltas; 0 = full |
| PartIndex | u16 | zero-based part index |
| PartCount | u16 | parts for this tick, ≥ 1; PartIndex MUST be < PartCount |
| LastProcessedInputTick | u64 | newest input tick of the receiving owner that the server executed |
| RegionDeps | list<RegionRevision> | region revisions the receiving owner's simulation could depend on at Tick |
| RegionRevision.Region | u64 | region id |
| RegionRevision.Revision | u64 | revision |
| Entries | list<Entry> | min element size 15 bytes |
| Entry.EntityID | u64 | entity |
| Entry.TypeID | u16 | entity type |
| Entry.Flags | u8 | entry flags |
| Entry.State | blob | full or delta state |

A tick whose entries do not fit one datagram is sent as PartCount parts with
identical WorldID, Tick and BaselineTick. Receivers MUST NOT reconcile
predicted state against a snapshot until they hold at least the revisions
listed in RegionDeps for those regions.

**SNAPSHOT_ACKNOWLEDGMENT (0x0034)**: WorldID `u32`, Tick `u64` — the
newest tick of which every part was received; the sender MAY use it as a
delta baseline.

### 7.5 World messages

**WORLD_JOIN (0x0040)**: RequestID `u64`, WorldID `u32` (0 lets the server
choose), Name `string` (empty when unused).

**WORLD_JOIN_ACCEPT (0x0041)**: RequestID `u64`, WorldID `u32`,
PlayerEntityID `u64`, ServerTick `u64`, Metadata `blob`.

**WORLD_JOIN_REJECT (0x0048)**: RequestID `u64`, WorldID `u32`, Reason
`u16`, Message `string`.

**WORLD_LEAVE (0x0042)**: WorldID `u32`, Reason `u16`.

**WORLD_METADATA (0x0043)**: WorldID `u32`, Revision `u64`, Data `blob`.

**REGION_SUBSCRIBE (0x0044)**: WorldID `u32`, Regions
`list<RegionRevision>` where Revision is the revision already held (0 =
none), so the server can answer with patches instead of a snapshot.

**REGION_UNSUBSCRIBE (0x0045)**: WorldID `u32`, Regions `list<u64>`.

**REGION_SNAPSHOT (0x0046)**: WorldID `u32`, RegionID `u64`, Revision
`u64`, Tick `u64`, Data `blob`.

**REGION_PATCH (0x0047)**

| Field | Type | Meaning |
|---|---|---|
| WorldID | u32 | world |
| RegionID | u64 | region |
| BaseRevision | u64 | revision the patch applies to |
| NewRevision | u64 | revision after the patch; MUST be > BaseRevision |
| Tick | u64 | authoritative tick whose simulation first observes the change |
| Data | blob | game-encoded patch |

The patch is applied before stepping Tick. A receiver holding revision K
classifies a patch as: applicable when BaseRevision = K; **gap** when
BaseRevision > K (intermediate patches are missing; the receiver MUST NOT
apply it and SHOULD send REGION_RESYNC_REQUEST); stale when NewRevision ≤ K
(already applied, ignore); conflict otherwise (BaseRevision < K <
NewRevision; resynchronise).

### 7.6 Interaction and transaction messages

**INTERACTION_REQUEST (0x0050)** and **TRANSACTION_REQUEST (0x0052)** share
one layout: RequestID / TransactionID `u64`, WorldID `u32`, Tick `u64`
(client tick of issue), Kind `string`, Data `blob`.

**INTERACTION_RESULT (0x0051)** and **TRANSACTION_RESULT (0x0053)** share
one layout: RequestID / TransactionID `u64`, Status `u8`, CommittedTick
`u64`, ReasonCode `u16`, Reason `string`, Data `blob`.

Status: 1 `committed` (took effect at CommittedTick), 2 `rejected` (no
effect), 3 `duplicate` (id already processed; the original outcome stands),
4 `error` (failed without effect). Other values are malformed. Request ids
make requests idempotent: a server MUST NOT apply the same id twice.

### 7.7 Recovery messages

**STATE_RESYNC_REQUEST (0x0060)**: WorldID `u32`, Reason `u16`,
LastKnownTick `u64`.

**REGION_RESYNC_REQUEST (0x0061)**: WorldID `u32`, RegionID `u64`,
HaveRevision `u64` (0 = none).

**ERROR (0x006F)**: Code `u16` (table 14.1), RelatedType `u16`,
RelatedSequence `u32` (header Sequence of the offending frame), Message
`string`.

## 8. Session lifecycle

### 8.1 Handshake

1. The client opens TCP and sends CONNECT with SessionID 0.
2. The server MUST receive CONNECT within the handshake timeout (default
   5 s) or close the connection. Any other first message is answered with
   CONNECT_REJECT(`bad request`).
3. Version negotiation (section 16); failure is answered with
   CONNECT_REJECT(`unsupported version`) carrying the server range.
4. For a new session the application MAY validate AuthData. The server
   generates a non-zero random 64-bit SessionID, a 32-byte SessionToken and
   a 16-byte BindNonce from a CSPRNG, and replies CONNECT_ACCEPT.
5. Both sides are now *connected*. When UDP was negotiated the client
   performs the UDP association (section 9).

### 8.2 States

```
          +------+  dial   +------------+  CONNECT  +-------------+
          | Idle |-------->| Connecting |---------->| Handshaking |
          +------+         +------------+           +-------------+
                                                        | ACCEPT
                                                        v
                 +------------+  bind  +-------------+  ack  +--------+
                 | BindingUDP |<-------|  Connected  |------>| Active |
                 +------------+        +-------------+       +--------+
                   |    ^  ack ---------------------------------^  |
                   |    +------------- rebind challenge -----------+
                   | attempts exhausted -> Connected
     transport lost from Connected / BindingUDP / Active
                                   v
                             +----------+  resume accepted  -> Connected
                             | Resuming |------------------------------
                             +----------+  grace elapsed / rejected -> Closed
   any state --(DISCONNECT, timeout, error)--> Closing --> Closed
```

Valid transitions: Idle→{Connecting, Closed}; Connecting→{Handshaking,
Closing, Closed}; Handshaking→{Connected, Closing, Closed};
Connected→{BindingUDP, Active, Resuming, Closing, Closed};
BindingUDP→{Active, Connected, Resuming, Closing, Closed};
Active→{BindingUDP, Resuming, Closing, Closed};
Resuming→{Connecting, Handshaking, Connected, Closing, Closed};
Closing→{Closed}. Closed is terminal. Application messages MAY be sent in
Connected, BindingUDP and Active.

### 8.3 Heartbeats and inactivity

Each side sends HEARTBEAT every HeartbeatInterval (default 1 s) on the
reliable channel and, when bound, on the unreliable channel; the peer answers
with HEARTBEAT_ACK on the same channel. Unreliable heartbeats keep NAT
mappings alive and carry acknowledgment state. A side that receives nothing
on either channel for InactivityTimeout (default 10 s) MUST send DISCONNECT
(`timeout`) and close.

### 8.4 Termination

A side terminates by sending DISCONNECT and closing TCP. A received
DISCONNECT ends the session immediately; it is not resumable. A receiver
that cannot decode a reliable frame SHOULD send ERROR(`malformed`) followed
by DISCONNECT(`protocol error`) and close. An unknown message type under the
reject policy is answered with ERROR(`unsupported type`) without closing.

### 8.5 Resumption

When CapResume was negotiated and TCP fails without DISCONNECT, both sides
enter Resuming and keep the session for ResumeGrace (default 30 s). The
client reconnects with CONNECT{Resume=true, PreviousSessionID,
ResumeToken}. The server verifies the token in constant time and answers
CONNECT_ACCEPT{Resumed=true} with the same SessionID, a **new token** and a
new BindNonce, or CONNECT_REJECT(`invalid resume`). On resume both sides
reset reliable and unreliable sequence state, the UDP association is
cleared and repeated with the new nonce, and the application is notified so
that it resynchronises game state (full snapshot or STATE_RESYNC_REQUEST).
When the grace period elapses the session closes with reason
`resume expired`.

## 9. UDP association (challenge-response)

```
client                                             server
  | <---- CONNECT_ACCEPT{SessionToken, BindNonce} ---- |  (TCP)
  | udpKey = HMAC-SHA256(SessionToken, "sandbox-udp-v1")
  | proof  = HMAC-SHA256(udpKey, SessionID || BindNonce || "bind")
  | ---- UDP_BIND{SessionID, BindNonce, proof} ------> |  (UDP, retried)
  |      verify proof in constant time, nonce unused,  |
  |      bind source address, consume nonce            |
  | <------------- UDP_BIND_ACK{SessionID, nonce} ---- |  (UDP)
```

SessionID in the proof is the 8-byte big-endian value. Rules:

* The client retransmits UDP_BIND (default every 250 ms, 10 attempts) until
  UDP_BIND_ACK arrives; then the session is Active. When attempts are
  exhausted it continues reliable-only.
* The server MUST verify the proof in constant time and MUST accept each
  nonce once. A retransmitted UDP_BIND with the already consumed nonce from
  the **same** address is answered with UDP_BIND_ACK again; from any other
  address it is dropped.
* After binding, the server MUST drop every datagram whose source address
  is not bound, or whose header SessionID differs from the session bound to
  that address. The client MUST drop datagrams not coming from the server
  UDP address.
* Rebinding (for example after a NAT rebinding) requires a fresh
  challenge: the client sends UDP_BIND_CHALLENGE{0…0} over TCP, the server
  answers UDP_BIND_CHALLENGE{fresh nonce} over TCP, and the client binds
  again.
* With CapAuthTag every UDP datagram in both directions, UDP_BIND included,
  carries an AUTH_TAG computed with udpKey (section 19).

## 10. Tick semantics

The simulation advances in fixed steps. Tick N denotes the state after
applying the inputs of tick N:

    State[N] = Step(State[N-1], Input[N])

Ticks are `u64` and never wrap. Input for tick N SHOULD arrive before the
server steps tick N; late input is rejected or replaced by the server's
missing-input policy. A snapshot for tick N describes State[N]. A region
patch with Tick = N is applied before computing State[N].

## 11. Sequence numbers

Each direction of each channel has an independent `u32` Sequence counter,
starting at 0 and incremented per frame sent, wrapping from 2^32−1 to 0.
Comparison uses RFC 1982 serial arithmetic: `a` precedes `b` iff `a ≠ b`
and `(b − a) mod 2^32 < 2^31`; values exactly 2^31 apart are incomparable.

On the unreliable channel the receiver keeps a window of the most recently
received sequences (default 1024) and classifies each datagram as:

| Class | Condition | Recommended handling |
|---|---|---|
| new | newer than every sequence received | process |
| out-of-order | older than the newest, inside the window, not seen | process; latest-only consumers compare ticks |
| duplicate | already received | discard |
| stale | older than the window | application decides; duplicate status unknown |

Out-of-order datagrams MUST NOT be discarded merely for being out of order.
Each datagram's header carries `Ack` = newest sequence received from the
peer and `AckBits` bit i = receipt of `Ack−1−i`, with `ACK_VALID` set once
anything was received. A sender matches acknowledgments to its in-flight
datagrams to obtain RTT samples; a datagram is considered lost once it is
more than 32 sequences older than an acknowledged sequence, or older than a
timeout. Acknowledgments only flow when the peer sends datagrams; heartbeat
datagrams guarantee a minimum rate.

On the reliable channel Sequence numbers frames for diagnostics (ERROR
RelatedSequence); ACK_VALID is not used.

## 12. Acknowledgment ladder

Each rung is distinct and MUST NOT be conflated:

1. **Packet receipt** — header Ack/AckBits: the datagram arrived.
2. **Message decoded** — the payload passed validation.
3. **Input accepted** — INPUT_ACKNOWLEDGMENT status `accepted` (and
   HighestContiguousTick for continuous input): validated and buffered.
4. **Input executed** — status `executed` at tick T, or `rejected` /
   `expired`.
5. **Transaction committed** — INTERACTION_RESULT / TRANSACTION_RESULT
   `committed` at CommittedTick.

## 13. Delivery guarantees

| Messages | Channel | Guarantee | Semantics |
|---|---|---|---|
| CONNECT*, DISCONNECT, UDP_BIND_CHALLENGE, TICK_CONFIGURATION | reliable | ordered, exactly once | control |
| UDP_BIND, UDP_BIND_ACK | unreliable | retried until acknowledged | idempotent |
| HEARTBEAT, HEARTBEAT_ACK | both | best effort | periodic |
| TIME_SYNC_* | unreliable | best effort | each sample independent |
| INPUT_COMMANDS | unreliable | redundancy covers loss | per tick, first copy wins |
| INPUT_EVENTS | unreliable + resend until acked, or reliable | at least once delivery, exactly once execution by event id | |
| INPUT_ACKNOWLEDGMENT, SNAPSHOT_ACKNOWLEDGMENT | unreliable | latest only | cumulative |
| ENTITY_SNAPSHOT, WORLD_SNAPSHOT | unreliable | latest only | newer tick supersedes |
| ENTITY_SPAWN, ENTITY_DESPAWN | reliable | ordered | lifecycle |
| WORLD_*, REGION_* | reliable | ordered | revisions detect gaps |
| INTERACTION_*, TRANSACTION_* | reliable | ordered, idempotent by id | |
| *_RESYNC_REQUEST, ERROR | reliable | ordered | |

Implementations MAY carry unreliable-class messages on the reliable channel
when UDP is unavailable.

## 14. Error handling and codes

Malformed, truncated or oversized input MUST be rejected without partial
effects. On the reliable channel a malformed frame terminates the session
(section 8.4); on the unreliable channel it is dropped and counted.

**14.1 ERROR codes**: 0 unspecified, 1 malformed, 2 unsupported type, 3 too
large, 4 unauthorized, 5 rate limited, 6 invalid state, 7 internal, 8
unsupported version, `0x8000`+ application defined.

**14.2 CONNECT_REJECT codes**: 0 unspecified, 1 unsupported version, 2
server full, 3 authentication failed, 4 invalid resume, 5 bad request, 6
shutting down, 7 application.

**14.3 DISCONNECT reasons**: 0 unspecified, 1 normal, 2 timeout, 3 server
shutdown, 4 kicked, 5 protocol error, 6 replaced, 7 transport error (local
only, never sent), 8 resume expired.

## 15. Capabilities

| Bit | Name | Meaning |
|---:|---|---|
| 0 | `UDP` | unreliable channel |
| 1 | `AUTH_TAG` | AUTH_TAG on every datagram |
| 2 | `RESUME` | session resumption |
| 3–31 | reserved | MUST be ignored by receivers |

The negotiated set is the intersection of the client request and the server
support. The server omits `UDP` when it has no UDP endpoint.

## 16. Versioning and negotiation

The header Version is the framing version; version 1 receivers reject any
other value. CONNECT carries the client range [MinVersion, MaxVersion]; the
server selects the highest version in both ranges, or rejects with its own
range. Within a version, payload layouts are fixed; changing a layout
requires a new version.

## 17. Limits

| Limit | Default | Notes |
|---|---:|---|
| reliable frame size | 1 048 576 bytes | header and tag included |
| datagram size | 1200 bytes | header and tag included; minimum 256 |
| list element count | 4096 | at most 65535 by encoding |
| blob size | 1 048 576 bytes | additionally bounded by the frame |
| string length | 1024 bytes | at most 65535 by encoding |

Limits are local policy; CONNECT_ACCEPT announces the server's frame and
datagram limits. Exceeding any limit makes a message invalid.

## 18. Extension mechanism

* **Application messages**: types `0x8000`–`0xFFFF` are application
  defined; both peers must register them. Their payloads SHOULD use the
  primitive encodings of section 2.
* **Unknown types**: a receiver applies a local policy: reject (ERROR
  `unsupported type`), skip, or deliver raw bytes.
* **Capabilities**: optional behaviour is negotiated with capability bits.
* **Reserved fields**: the header Reserved field, flag bits 2–7, entry flag
  bits 4–7 and type range `0x0070`–`0x7FFF` are reserved for future
  versions and MUST be zero or unused in version 1.

## 19. Security considerations

* **No confidentiality.** Neither channel is encrypted. The plain TCP/UDP
  transport is a development transport and is **unsuitable for public
  production deployment without TLS for the reliable channel and DTLS (or
  an equivalent secure channel) for datagrams**. Without them the session
  token travels in clear text and an on-path attacker can read it, hijack
  the session and forge traffic.
* **Session token.** 32 bytes from a CSPRNG, secret, rotated on every
  resumption. It is compared in constant time.
* **UDP association.** The bind proof shows knowledge of the token without
  sending it over UDP. Nonces are single-use, which defeats replay from
  other addresses. An off-path attacker cannot bind; an on-path attacker
  that can read the TCP channel can.
* **AUTH_TAG.** The first 16 bytes of HMAC-SHA256(udpKey, header ||
  payload). It provides integrity and origin authentication of datagrams
  against attackers without the token. It provides **no confidentiality**
  and no replay protection beyond the sequence window: a captured datagram
  replayed within the window is detected as a duplicate, older ones are
  classified stale and left to the application.
* **Spoofing.** Datagrams from unbound addresses are dropped before
  decoding the payload.
* **Denial of service.** Validate headers before allocating; bound every
  list, blob and string; cap the session count; bound all queues and drop
  datagrams when they are full; time out handshakes and idle sessions. UDP
  responses to an unbound address are never sent, so the server cannot be
  used as a reflector; UDP_BIND_ACK goes only to an address that has just
  proven knowledge of the token. Applications SHOULD add rate limiting per
  address and per session.

## 20. Binary examples and golden vectors

All values are hexadecimal; spaces separate fields for readability. These
vectors are verified by the reference implementation's tests.

### 20.1 Header

Version 1, Flags ACK_VALID, Type INPUT_COMMANDS, SessionID
`0x0102030405060708`, Sequence `0x0A0B0C0D`, Ack `0x11121314`, AckBits
`0x80000001`, PayloadLength 16:

```
5342 01 01 0020 0000 0102030405060708 0a0b0c0d 11121314 80000001 00000010
```

### 20.2 CONNECT

MinVersion 1, MaxVersion 1, Capabilities UDP|RESUME (5), ClientName
"demo", AuthData `aa bb`, Resume false; header SessionID 0, Sequence 0.

```
header : 5342 01 00 0001 0000 0000000000000000 00000000 00000000 00000000 00000013
payload: 01 01 00000005 0004 64656d6f 00000002 aabb 00
```

### 20.3 INPUT_COMMANDS

Header Flags ACK_VALID, SessionID `0x1122334455667788`, Sequence 7, Ack 3,
AckBits 5 (sequences 2 and 0 also received). Payload LastSnapshotTick 100,
commands (120, `01 02`), (119, `03`), (117, empty) — newest plus two
redundant, non-contiguous ticks.

```
header : 5342 01 01 0020 0000 1122334455667788 00000007 00000003 00000005 00000031
payload: 0000000000000064 0003
         0000000000000078 00000002 0102
         0000000000000077 00000001 03
         0000000000000075 00000000
```

### 20.4 WORLD_SNAPSHOT

Header Flags ACK_VALID, SessionID `0x1122334455667788`, Sequence `0x100`,
Ack `0x50`, AckBits `0xFFFFFFFF`. Payload: world 1, tick 600, baseline 580,
part 0 of 1, last processed input tick 598, region dependency (region 9,
revision 4), entries (entity 42, type 3, DELTA, `10 20`) and (entity 43,
type 3, FULL|TELEPORT, `ff`).

```
header : 5342 01 01 0033 0000 1122334455667788 00000100 00000050 ffffffff 00000055
payload: 00000001 0000000000000258 0000000000000244 0000 0001 0000000000000256
         0001 0000000000000009 0000000000000004
         0002
         000000000000002a 0003 02 00000002 1020
         000000000000002b 0003 05 00000001 ff
```

### 20.5 REGION_PATCH

Header SessionID `0x1122334455667788`, Sequence 12. Payload: world 1,
region `0x0000000100000002`, base revision 7, new revision 8, tick 640,
data "set".

```
header : 5342 01 00 0047 0000 1122334455667788 0000000c 00000000 00000000 0000002b
payload: 00000001 0000000100000002 0000000000000007 0000000000000008 0000000000000280 00000003 736574
```

### 20.6 Key derivation, bind proof and AUTH_TAG

SessionToken = bytes `00 01 02 … 1f`.

```
udpKey = HMAC-SHA256(token, "sandbox-udp-v1")
       = 3e0b8534fe72994613d69e096b34c39f3bcc3605253bbea905a864546de64bd7
```

SessionID `0x1122334455667788`, nonce = bytes `a0 a1 … af`:

```
proof  = HMAC-SHA256(udpKey, 1122334455667788 || a0a1…af || "bind")
       = c95db2ed969d3a997c88c20aefd7e8c5e863e6a503d29c84029f9f2386b66413
```

HEARTBEAT{ID 5, SendTimeNs 1 000 000} with SessionID `0x1122334455667788`,
Sequence 1 and an AUTH_TAG under udpKey:

```
header : 5342 01 02 0007 0000 1122334455667788 00000001 00000000 00000000 00000010
payload: 0000000000000005 00000000000f4240
tag    : d4795722f8238d02fb6d9cae52666175
```
