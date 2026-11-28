package protocol

import "fmt"

// RejectCode explains a CONNECT_REJECT.
type RejectCode uint16

// Connection rejection codes.
const (
	// RejectUnspecified is an unspecified rejection.
	RejectUnspecified RejectCode = 0
	// RejectUnsupportedVersion means no common protocol version exists.
	RejectUnsupportedVersion RejectCode = 1
	// RejectServerFull means the server has no capacity for another session.
	RejectServerFull RejectCode = 2
	// RejectAuthFailed means application credentials were refused.
	RejectAuthFailed RejectCode = 3
	// RejectInvalidResume means the resume session id or token is unknown, wrong or expired.
	RejectInvalidResume RejectCode = 4
	// RejectBadRequest means the CONNECT message was invalid.
	RejectBadRequest RejectCode = 5
	// RejectShuttingDown means the server is shutting down.
	RejectShuttingDown RejectCode = 6
	// RejectApplication is an application-defined rejection.
	RejectApplication RejectCode = 7
)

// DisconnectReason explains a DISCONNECT or a local session termination.
type DisconnectReason uint16

// Disconnect reasons.
const (
	// DisconnectUnspecified is an unspecified reason.
	DisconnectUnspecified DisconnectReason = 0
	// DisconnectNormal is a graceful, intentional disconnect.
	DisconnectNormal DisconnectReason = 1
	// DisconnectTimeout means the peer was inactive for too long.
	DisconnectTimeout DisconnectReason = 2
	// DisconnectServerShutdown means the server is shutting down.
	DisconnectServerShutdown DisconnectReason = 3
	// DisconnectKicked means the application removed the session.
	DisconnectKicked DisconnectReason = 4
	// DisconnectProtocolError means the peer violated the protocol.
	DisconnectProtocolError DisconnectReason = 5
	// DisconnectReplaced means a resumed connection superseded this one.
	DisconnectReplaced DisconnectReason = 6
	// DisconnectTransportError means the transport failed; never sent on the wire.
	DisconnectTransportError DisconnectReason = 7
	// DisconnectResumeExpired means the resume grace period elapsed.
	DisconnectResumeExpired DisconnectReason = 8
)

var disconnectNames = map[DisconnectReason]string{
	DisconnectUnspecified:    "unspecified",
	DisconnectNormal:         "normal",
	DisconnectTimeout:        "timeout",
	DisconnectServerShutdown: "server shutdown",
	DisconnectKicked:         "kicked",
	DisconnectProtocolError:  "protocol error",
	DisconnectReplaced:       "replaced",
	DisconnectTransportError: "transport error",
	DisconnectResumeExpired:  "resume expired",
}

// String returns a human-readable reason.
func (r DisconnectReason) String() string {
	if n, ok := disconnectNames[r]; ok {
		return n
	}
	return fmt.Sprintf("reason(%d)", uint16(r))
}

// Connect opens a session.
//
// Payload: MinVersion u8, MaxVersion u8, Capabilities u32, ClientName string,
// AuthData blob, Resume bool, and when Resume is true PreviousSessionID u64
// and ResumeToken [32].
type Connect struct {
	// MinVersion is the lowest protocol version the client supports.
	MinVersion uint8
	// MaxVersion is the highest protocol version the client supports.
	MaxVersion uint8
	// Capabilities is the bitmask of capabilities the client requests.
	Capabilities uint32
	// ClientName identifies the client software.
	ClientName string
	// AuthData is opaque application credential data.
	AuthData []byte
	// Resume requests resumption of PreviousSessionID.
	Resume bool
	// PreviousSessionID is the session to resume.
	PreviousSessionID uint64
	// ResumeToken is the session token of the session to resume.
	ResumeToken Token
}

// Type returns MsgConnect.
func (*Connect) Type() MessageType { return MsgConnect }

// AppendPayload appends the CONNECT payload to b.
func (m *Connect) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	if m.MinVersion > m.MaxVersion {
		e.Fail(fmt.Errorf("%w: min version %d above max %d", ErrInvalidField, m.MinVersion, m.MaxVersion))
	}
	e.U8(m.MinVersion)
	e.U8(m.MaxVersion)
	e.U32(m.Capabilities)
	e.String(m.ClientName)
	e.Blob(m.AuthData)
	e.Bool(m.Resume)
	if m.Resume {
		e.U64(m.PreviousSessionID)
		e.Fixed(m.ResumeToken[:])
	}
	return e.Finish()
}

// DecodePayload reads the CONNECT payload from d.
func (m *Connect) DecodePayload(d *Decoder) error {
	m.MinVersion = d.U8()
	m.MaxVersion = d.U8()
	m.Capabilities = d.U32()
	m.ClientName = d.String()
	m.AuthData = d.Blob()
	m.Resume = d.Bool()
	if m.Resume {
		m.PreviousSessionID = d.U64()
		d.Fixed(m.ResumeToken[:])
	}
	if d.Err() == nil && m.MinVersion > m.MaxVersion {
		d.Fail(fmt.Errorf("%w: min version %d above max %d", ErrMalformed, m.MinVersion, m.MaxVersion))
	}
	return d.Err()
}

// ConnectAccept accepts a session and delivers its parameters.
//
// Payload: Version u8, Capabilities u32, SessionID u64, SessionToken [32],
// BindNonce [16], UDPPort u16, HeartbeatIntervalMs u32,
// InactivityTimeoutMs u32, ResumeGraceMs u32, MaxMessageSize u32,
// MaxDatagramSize u32, Resumed bool.
type ConnectAccept struct {
	// Version is the negotiated protocol version.
	Version uint8
	// Capabilities is the negotiated capability bitmask.
	Capabilities uint32
	// SessionID is the public session identifier.
	SessionID uint64
	// SessionToken is the secret session token.
	SessionToken Token
	// BindNonce is the one-time nonce for the first UDP_BIND.
	BindNonce Nonce
	// UDPPort is the server UDP port, or 0 when UDP is unavailable.
	UDPPort uint16
	// HeartbeatIntervalMs is the heartbeat period in milliseconds.
	HeartbeatIntervalMs uint32
	// InactivityTimeoutMs is the inactivity timeout in milliseconds.
	InactivityTimeoutMs uint32
	// ResumeGraceMs is how long a lost session stays resumable, in milliseconds.
	ResumeGraceMs uint32
	// MaxMessageSize is the largest reliable frame the server accepts.
	MaxMessageSize uint32
	// MaxDatagramSize is the largest datagram the server accepts.
	MaxDatagramSize uint32
	// Resumed is true when this accept resumes an existing session.
	Resumed bool
}

// Type returns MsgConnectAccept.
func (*ConnectAccept) Type() MessageType { return MsgConnectAccept }

// AppendPayload appends the CONNECT_ACCEPT payload to b.
func (m *ConnectAccept) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U8(m.Version)
	e.U32(m.Capabilities)
	e.U64(m.SessionID)
	e.Fixed(m.SessionToken[:])
	e.Fixed(m.BindNonce[:])
	e.U16(m.UDPPort)
	e.U32(m.HeartbeatIntervalMs)
	e.U32(m.InactivityTimeoutMs)
	e.U32(m.ResumeGraceMs)
	e.U32(m.MaxMessageSize)
	e.U32(m.MaxDatagramSize)
	e.Bool(m.Resumed)
	return e.Finish()
}

// DecodePayload reads the CONNECT_ACCEPT payload from d.
func (m *ConnectAccept) DecodePayload(d *Decoder) error {
	m.Version = d.U8()
	m.Capabilities = d.U32()
	m.SessionID = d.U64()
	d.Fixed(m.SessionToken[:])
	d.Fixed(m.BindNonce[:])
	m.UDPPort = d.U16()
	m.HeartbeatIntervalMs = d.U32()
	m.InactivityTimeoutMs = d.U32()
	m.ResumeGraceMs = d.U32()
	m.MaxMessageSize = d.U32()
	m.MaxDatagramSize = d.U32()
	m.Resumed = d.Bool()
	return d.Err()
}

// ConnectReject refuses a session.
//
// Payload: Code u16, MinVersion u8, MaxVersion u8, Message string.
type ConnectReject struct {
	// Code is the rejection reason.
	Code RejectCode
	// MinVersion is the lowest version the server supports.
	MinVersion uint8
	// MaxVersion is the highest version the server supports.
	MaxVersion uint8
	// Message is a human-readable explanation.
	Message string
}

// Type returns MsgConnectReject.
func (*ConnectReject) Type() MessageType { return MsgConnectReject }

// AppendPayload appends the CONNECT_REJECT payload to b.
func (m *ConnectReject) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U16(uint16(m.Code))
	e.U8(m.MinVersion)
	e.U8(m.MaxVersion)
	e.String(m.Message)
	return e.Finish()
}

// DecodePayload reads the CONNECT_REJECT payload from d.
func (m *ConnectReject) DecodePayload(d *Decoder) error {
	m.Code = RejectCode(d.U16())
	m.MinVersion = d.U8()
	m.MaxVersion = d.U8()
	m.Message = d.String()
	return d.Err()
}

// UDPBind proves ownership of a session over UDP.
//
// Payload: SessionID u64, Nonce [16], Proof [32] where
// Proof = HMAC-SHA256(udpKey, SessionID || Nonce || "bind").
type UDPBind struct {
	// SessionID is the session being bound.
	SessionID uint64
	// Nonce is the challenge nonce received over the reliable channel.
	Nonce Nonce
	// Proof is the bind proof computed by BindProof.
	Proof Proof
}

// Type returns MsgUDPBind.
func (*UDPBind) Type() MessageType { return MsgUDPBind }

// AppendPayload appends the UDP_BIND payload to b.
func (m *UDPBind) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U64(m.SessionID)
	e.Fixed(m.Nonce[:])
	e.Fixed(m.Proof[:])
	return e.Finish()
}

// DecodePayload reads the UDP_BIND payload from d.
func (m *UDPBind) DecodePayload(d *Decoder) error {
	m.SessionID = d.U64()
	d.Fixed(m.Nonce[:])
	d.Fixed(m.Proof[:])
	return d.Err()
}

// UDPBindAck confirms a UDP association.
//
// Payload: SessionID u64, Nonce [16] (echo of the accepted nonce).
type UDPBindAck struct {
	// SessionID is the bound session.
	SessionID uint64
	// Nonce echoes the nonce of the accepted UDP_BIND.
	Nonce Nonce
}

// Type returns MsgUDPBindAck.
func (*UDPBindAck) Type() MessageType { return MsgUDPBindAck }

// AppendPayload appends the UDP_BIND_ACK payload to b.
func (m *UDPBindAck) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U64(m.SessionID)
	e.Fixed(m.Nonce[:])
	return e.Finish()
}

// DecodePayload reads the UDP_BIND_ACK payload from d.
func (m *UDPBindAck) DecodePayload(d *Decoder) error {
	m.SessionID = d.U64()
	d.Fixed(m.Nonce[:])
	return d.Err()
}

// UDPBindChallenge requests (client to server, all-zero Nonce) or delivers
// (server to client) a fresh bind nonce over the reliable channel.
//
// Payload: Nonce [16].
type UDPBindChallenge struct {
	// Nonce is the fresh one-time nonce; zero in a request.
	Nonce Nonce
}

// Type returns MsgUDPBindChallenge.
func (*UDPBindChallenge) Type() MessageType { return MsgUDPBindChallenge }

// AppendPayload appends the UDP_BIND_CHALLENGE payload to b.
func (m *UDPBindChallenge) AppendPayload(b []byte) ([]byte, error) {
	return append(b, m.Nonce[:]...), nil
}

// DecodePayload reads the UDP_BIND_CHALLENGE payload from d.
func (m *UDPBindChallenge) DecodePayload(d *Decoder) error {
	d.Fixed(m.Nonce[:])
	return d.Err()
}

// Disconnect terminates a session.
//
// Payload: Reason u16, Message string.
type Disconnect struct {
	// Reason is the termination reason.
	Reason DisconnectReason
	// Message is a human-readable explanation.
	Message string
}

// Type returns MsgDisconnect.
func (*Disconnect) Type() MessageType { return MsgDisconnect }

// AppendPayload appends the DISCONNECT payload to b.
func (m *Disconnect) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U16(uint16(m.Reason))
	e.String(m.Message)
	return e.Finish()
}

// DecodePayload reads the DISCONNECT payload from d.
func (m *Disconnect) DecodePayload(d *Decoder) error {
	m.Reason = DisconnectReason(d.U16())
	m.Message = d.String()
	return d.Err()
}

// Heartbeat is a liveness probe.
//
// Payload: ID u64, SendTimeNs i64 (sender clock, echoed back unchanged).
type Heartbeat struct {
	// ID identifies the heartbeat.
	ID uint64
	// SendTimeNs is the sender's local time in nanoseconds.
	SendTimeNs int64
}

// Type returns MsgHeartbeat.
func (*Heartbeat) Type() MessageType { return MsgHeartbeat }

// AppendPayload appends the HEARTBEAT payload to b.
func (m *Heartbeat) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U64(m.ID)
	e.I64(m.SendTimeNs)
	return e.Finish()
}

// DecodePayload reads the HEARTBEAT payload from d.
func (m *Heartbeat) DecodePayload(d *Decoder) error {
	m.ID = d.U64()
	m.SendTimeNs = d.I64()
	return d.Err()
}

// HeartbeatAck answers a heartbeat.
//
// Payload: ID u64, EchoSendTimeNs i64.
type HeartbeatAck struct {
	// ID echoes the heartbeat ID.
	ID uint64
	// EchoSendTimeNs echoes the heartbeat SendTimeNs.
	EchoSendTimeNs int64
}

// Type returns MsgHeartbeatAck.
func (*HeartbeatAck) Type() MessageType { return MsgHeartbeatAck }

// AppendPayload appends the HEARTBEAT_ACK payload to b.
func (m *HeartbeatAck) AppendPayload(b []byte) ([]byte, error) {
	e := NewEncoder(b)
	e.U64(m.ID)
	e.I64(m.EchoSendTimeNs)
	return e.Finish()
}

// DecodePayload reads the HEARTBEAT_ACK payload from d.
func (m *HeartbeatAck) DecodePayload(d *Decoder) error {
	m.ID = d.U64()
	m.EchoSendTimeNs = d.I64()
	return d.Err()
}
