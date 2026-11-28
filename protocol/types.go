package protocol

import "fmt"

// MessageType is the 16-bit message type code carried in the header.
type MessageType uint16

// Session message types (0x0001-0x000F).
const (
	// MsgConnect opens a session (client to server, reliable).
	MsgConnect MessageType = 0x0001
	// MsgConnectAccept accepts a session (server to client, reliable).
	MsgConnectAccept MessageType = 0x0002
	// MsgConnectReject refuses a session (server to client, reliable).
	MsgConnectReject MessageType = 0x0003
	// MsgUDPBind proves session ownership over UDP (client to server, unreliable).
	MsgUDPBind MessageType = 0x0004
	// MsgUDPBindAck confirms a UDP association (server to client, unreliable).
	MsgUDPBindAck MessageType = 0x0005
	// MsgDisconnect terminates a session (either direction, reliable).
	MsgDisconnect MessageType = 0x0006
	// MsgHeartbeat is a liveness probe (either direction, either channel).
	MsgHeartbeat MessageType = 0x0007
	// MsgHeartbeatAck answers a heartbeat on the same channel.
	MsgHeartbeatAck MessageType = 0x0008
	// MsgUDPBindChallenge requests (client) or carries (server) a fresh bind nonce, reliable.
	MsgUDPBindChallenge MessageType = 0x0009
)

// Time message types (0x0010-0x001F).
const (
	// MsgTimeSyncRequest starts a clock synchronisation exchange.
	MsgTimeSyncRequest MessageType = 0x0010
	// MsgTimeSyncResponse answers a time sync request.
	MsgTimeSyncResponse MessageType = 0x0011
	// MsgTickConfiguration announces simulation and network rates.
	MsgTickConfiguration MessageType = 0x0012
)

// Input message types (0x0020-0x002F).
const (
	// MsgInputCommands carries continuous per-tick input with redundancy.
	MsgInputCommands MessageType = 0x0020
	// MsgInputEvents carries discrete input events.
	MsgInputEvents MessageType = 0x0021
	// MsgInputAcknowledgment reports input receipt, acceptance and execution.
	MsgInputAcknowledgment MessageType = 0x0022
)

// Entity message types (0x0030-0x003F).
const (
	// MsgEntitySpawn creates an entity on the receiver.
	MsgEntitySpawn MessageType = 0x0030
	// MsgEntityDespawn removes an entity on the receiver.
	MsgEntityDespawn MessageType = 0x0031
	// MsgEntitySnapshot carries the state of a single entity.
	MsgEntitySnapshot MessageType = 0x0032
	// MsgWorldSnapshot carries the state of many entities at one tick.
	MsgWorldSnapshot MessageType = 0x0033
	// MsgSnapshotAcknowledgment acknowledges a world snapshot tick.
	MsgSnapshotAcknowledgment MessageType = 0x0034
)

// World message types (0x0040-0x004F).
const (
	// MsgWorldJoin requests entry into a world.
	MsgWorldJoin MessageType = 0x0040
	// MsgWorldJoinAccept grants entry into a world.
	MsgWorldJoinAccept MessageType = 0x0041
	// MsgWorldLeave leaves a world or announces removal from it.
	MsgWorldLeave MessageType = 0x0042
	// MsgWorldMetadata carries versioned world metadata.
	MsgWorldMetadata MessageType = 0x0043
	// MsgRegionSubscribe subscribes to regions.
	MsgRegionSubscribe MessageType = 0x0044
	// MsgRegionUnsubscribe unsubscribes from regions.
	MsgRegionUnsubscribe MessageType = 0x0045
	// MsgRegionSnapshot carries a full region at a revision.
	MsgRegionSnapshot MessageType = 0x0046
	// MsgRegionPatch carries an incremental region change between revisions.
	MsgRegionPatch MessageType = 0x0047
	// MsgWorldJoinReject refuses entry into a world.
	MsgWorldJoinReject MessageType = 0x0048
)

// Interaction message types (0x0050-0x005F).
const (
	// MsgInteractionRequest requests an authoritative interaction.
	MsgInteractionRequest MessageType = 0x0050
	// MsgInteractionResult reports the outcome of an interaction.
	MsgInteractionResult MessageType = 0x0051
	// MsgTransactionRequest requests an atomic transaction.
	MsgTransactionRequest MessageType = 0x0052
	// MsgTransactionResult reports the outcome of a transaction.
	MsgTransactionResult MessageType = 0x0053
)

// Recovery message types (0x0060-0x006F).
const (
	// MsgStateResyncRequest asks for a full world state resynchronisation.
	MsgStateResyncRequest MessageType = 0x0060
	// MsgRegionResyncRequest asks for a full region snapshot.
	MsgRegionResyncRequest MessageType = 0x0061
	// MsgError reports a protocol or application error.
	MsgError MessageType = 0x006F
)

// Type ranges.
const (
	// ReservedTypeMin is the first type code reserved for future protocol use.
	ReservedTypeMin MessageType = 0x0070
	// ApplicationTypeMin is the first type code available to applications.
	ApplicationTypeMin MessageType = 0x8000
)

var typeNames = map[MessageType]string{
	MsgConnect:                "CONNECT",
	MsgConnectAccept:          "CONNECT_ACCEPT",
	MsgConnectReject:          "CONNECT_REJECT",
	MsgUDPBind:                "UDP_BIND",
	MsgUDPBindAck:             "UDP_BIND_ACK",
	MsgDisconnect:             "DISCONNECT",
	MsgHeartbeat:              "HEARTBEAT",
	MsgHeartbeatAck:           "HEARTBEAT_ACK",
	MsgUDPBindChallenge:       "UDP_BIND_CHALLENGE",
	MsgTimeSyncRequest:        "TIME_SYNC_REQUEST",
	MsgTimeSyncResponse:       "TIME_SYNC_RESPONSE",
	MsgTickConfiguration:      "TICK_CONFIGURATION",
	MsgInputCommands:          "INPUT_COMMANDS",
	MsgInputEvents:            "INPUT_EVENTS",
	MsgInputAcknowledgment:    "INPUT_ACKNOWLEDGMENT",
	MsgEntitySpawn:            "ENTITY_SPAWN",
	MsgEntityDespawn:          "ENTITY_DESPAWN",
	MsgEntitySnapshot:         "ENTITY_SNAPSHOT",
	MsgWorldSnapshot:          "WORLD_SNAPSHOT",
	MsgSnapshotAcknowledgment: "SNAPSHOT_ACKNOWLEDGMENT",
	MsgWorldJoin:              "WORLD_JOIN",
	MsgWorldJoinAccept:        "WORLD_JOIN_ACCEPT",
	MsgWorldLeave:             "WORLD_LEAVE",
	MsgWorldMetadata:          "WORLD_METADATA",
	MsgRegionSubscribe:        "REGION_SUBSCRIBE",
	MsgRegionUnsubscribe:      "REGION_UNSUBSCRIBE",
	MsgRegionSnapshot:         "REGION_SNAPSHOT",
	MsgRegionPatch:            "REGION_PATCH",
	MsgWorldJoinReject:        "WORLD_JOIN_REJECT",
	MsgInteractionRequest:     "INTERACTION_REQUEST",
	MsgInteractionResult:      "INTERACTION_RESULT",
	MsgTransactionRequest:     "TRANSACTION_REQUEST",
	MsgTransactionResult:      "TRANSACTION_RESULT",
	MsgStateResyncRequest:     "STATE_RESYNC_REQUEST",
	MsgRegionResyncRequest:    "REGION_RESYNC_REQUEST",
	MsgError:                  "ERROR",
}

// String returns the protocol name of t, or a hexadecimal form for
// unnamed codes.
func (t MessageType) String() string {
	if n, ok := typeNames[t]; ok {
		return n
	}
	if t.IsApplication() {
		return fmt.Sprintf("APPLICATION(0x%04x)", uint16(t))
	}
	return fmt.Sprintf("TYPE(0x%04x)", uint16(t))
}

// IsBuiltin reports whether t is a message type defined by protocol version 1.
func (t MessageType) IsBuiltin() bool {
	_, ok := typeNames[t]
	return ok
}

// IsApplication reports whether t lies in the application range 0x8000-0xFFFF.
func (t MessageType) IsApplication() bool { return t >= ApplicationTypeMin }

// BuiltinTypes returns every built-in message type in ascending order.
func BuiltinTypes() []MessageType {
	out := make([]MessageType, 0, len(typeNames))
	for t := MessageType(1); t < ReservedTypeMin; t++ {
		if t.IsBuiltin() {
			out = append(out, t)
		}
	}
	return out
}

// Message is a protocol message with a binary payload codec.
type Message interface {
	// Type returns the message type code.
	Type() MessageType
	// AppendPayload appends the payload encoding to b and returns the extended slice.
	AppendPayload(b []byte) ([]byte, error)
	// DecodePayload reads the payload from d; the caller checks for trailing bytes.
	DecodePayload(d *Decoder) error
}

// Capability bits negotiated in CONNECT and CONNECT_ACCEPT.
const (
	// CapUDP enables the unreliable UDP channel.
	CapUDP uint32 = 1 << 0
	// CapAuthTag requires an AUTH_TAG on every UDP datagram.
	CapAuthTag uint32 = 1 << 1
	// CapResume allows resuming the session after a transport loss.
	CapResume uint32 = 1 << 2
)
