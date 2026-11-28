# sandbox-protocol

`sandbox-protocol` is a binary network protocol for authoritative
multiplayer games, together with a Go implementation that uses only the
standard library. It provides:

* a fixed 32-byte big-endian header with sequence and acknowledgment
  fields, and payload codecs for every built-in message (session, time,
  input, entity, world, interaction and recovery messages);
* strict, bounds-checked decoding with configurable limits and typed
  errors;
* a reliable channel over TCP and an unreliable channel over UDP. The UDP
  channel is bound to the session by an HMAC challenge-response, and each
  datagram can optionally carry an authentication tag;
* a session runtime with handshake, version and capability negotiation,
  heartbeats, inactivity timeouts, resume after transport loss, and
  per-session statistics;
* a deterministic network simulator for tests. It models latency, jitter,
  loss, burst loss, duplication, reordering, outages and bandwidth limits.

The wire format is specified in [SPEC.md](SPEC.md), including golden test
vectors.

> **Security note:** the plain TCP/UDP transport offers no confidentiality.
> It is intended for development. Do not expose it publicly in production
> without TLS for the reliable channel and DTLS (or an equivalent secure
> channel) for datagrams. See SPEC.md section 19.

## Install

```
go get github.com/williamsebastianliman/sandbox-networking/protocol@latest
```

Requires Go 1.23 or later. The module has no third-party dependencies.

## Packages

| Import path | Contents |
|---|---|
| `github.com/williamsebastianliman/sandbox-networking/protocol` | Header, message types and structs, `Registry`, `Codec`, `Encoder`/`Decoder`, `Limits`, errors, sequence tracking (`ReceiveWindow`, `SendTracker`, `RTTEstimator`), `StateMachine`, and token, nonce and HMAC helpers |
| `.../clock` | Injectable clock: `Real()` and the manually advanced `NewManual()` |
| `.../transport` | `Conn`, `Listener`, `PacketConn` and `Network` interfaces, framed TCP (`TCPConn`, `FrameReader`), UDP (`UDPConn`), and `SocketNetwork` |
| `.../session` | `Server` (`Listen`) and `Client` (`Dial`): handshake, UDP binding, heartbeats, resume, events, inbound delivery, `Stats` |
| `.../netsim` | `Link`, a deterministic lossy or reliable pipe, and `Network`, which implements the transport interfaces in memory |

## Quick usage

Encode and decode a message:

```go
frame, err := protocol.EncodeMessage(protocol.Header{SessionID: id, Sequence: seq},
	&protocol.InputCommands{LastSnapshotTick: 100, Commands: []protocol.InputCommand{{Tick: 120, Data: input}}})
pkt, err := protocol.DecodeMessage(frame)
cmds := pkt.Message.(*protocol.InputCommands)
```

Use a codec for custom limits, application messages, the UDP budget and
authentication tags:

```go
reg := protocol.NewRegistry()
reg.Register(0x8001, func() protocol.Message { return &ChatMessage{} })
codec := protocol.NewCodec(reg, protocol.Limits{MaxDatagramSize: 1200})
b, err := codec.Encode(hdr, msg, protocol.ChannelUnreliable, udpKey[:])
p, err := codec.Decode(b, protocol.ChannelUnreliable, udpKey[:])
```

Run a server and a client:

```go
net := transport.NewSocketNetwork(transport.TCPConfig{}, transport.UDPConfig{})
srv, err := session.Listen(ctx, session.ServerConfig{
	Config:     session.Config{Network: net},
	ListenAddr: "127.0.0.1:7000",
	PacketAddr: "127.0.0.1:7001",
})
cl, err := session.Dial(ctx, session.ClientConfig{
	Config:     session.Config{Network: net},
	ServerAddr: "127.0.0.1:7000",
})
cl.WaitUDPBound(ctx)
cl.Send(ctx, &protocol.WorldJoin{RequestID: 1})              // reliable
cl.SendUnreliable(ctx, &protocol.InputCommands{ /* ... */ }) // datagram
in := <-srv.Inbox()                                          // session.Inbound
in.Session.SendUnreliable(ctx, &protocol.WorldSnapshot{ /* ... */ })
ev := <-srv.Events()                                         // connected, udp-bound, suspended, resumed, disconnected
```

The application must drain `Events()` (or set `Config.EventHandler`) and
`Inbox()` (or set `Config.Handler`). Reliable delivery blocks when the inbox
is full, which applies backpressure to the peer. Unreliable messages are
dropped when it is full.

To test the same code under simulated network conditions, swap the network:

```go
sim := netsim.NewNetwork(clock.NewManual(time.Time{}), 42, netsim.Config{})
sim.SetPacketConditions(netsim.Conditions{Latency: 50 * time.Millisecond, Loss: 0.05})
serverNet, clientNet := sim.Host("server"), sim.Host("client")
```

For sans-IO tests, `netsim.NewLink(clk, seed, conditions)` gives a
one-direction pipe. Packets are fed in with `Send` and collected with
`Poll` once the manual clock reaches their delivery time.

## Example

```
go run ./examples/protocol-basic
```

The example runs a server and a client in one process over loopback. It
registers a custom message, establishes the session and UDP binding,
exchanges reliable and unreliable messages, and disconnects gracefully.

## Testing

```
go test ./...
go test -race ./...
go test -run '^$' -fuzz FuzzDecodeMessage -fuzztime 30s .
go test -run '^$' -fuzz FuzzFrameStream -fuzztime 30s ./transport
go test -run '^$' -bench . .
```
