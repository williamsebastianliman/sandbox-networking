package protocol

import (
	"encoding/binary"
	"fmt"
)

// Wire constants for protocol version 1.
const (
	// HeaderSize is the fixed size of the wire header in bytes.
	HeaderSize = 32
	// AuthTagSize is the size of the optional AUTH_TAG trailer in bytes.
	AuthTagSize = 16
	// Magic is the two-byte header magic "SB".
	Magic uint16 = 0x5342
	// Version1 is protocol version 1.
	Version1 uint8 = 1
	// CurrentVersion is the version written by this implementation.
	CurrentVersion = Version1
	// MinSupportedVersion is the lowest version this implementation accepts.
	MinSupportedVersion = Version1
	// MaxSupportedVersion is the highest version this implementation accepts.
	MaxSupportedVersion = Version1
)

// Flags is the header flag byte.
type Flags uint8

// Header flag bits.
const (
	// FlagAckValid marks the Ack and AckBits fields as meaningful.
	FlagAckValid Flags = 1 << 0
	// FlagAuthTag marks a 16-byte AUTH_TAG trailer after the payload.
	FlagAuthTag Flags = 1 << 1
	// FlagsReservedMask covers the bits that must be zero in version 1.
	FlagsReservedMask Flags = 0xFC
)

// Has reports whether all bits of f2 are set in f.
func (f Flags) Has(f2 Flags) bool { return f&f2 == f2 }

// Header is the decoded fixed 32-byte message header. All multi-byte fields
// are big-endian on the wire. The magic and the reserved field are implicit.
type Header struct {
	// Version is the protocol version of the frame.
	Version uint8
	// Flags holds ACK_VALID and AUTH_TAG.
	Flags Flags
	// Type is the message type code.
	Type MessageType
	// SessionID identifies the session; zero before CONNECT_ACCEPT.
	SessionID uint64
	// Sequence is the per-direction, per-channel serial number.
	Sequence uint32
	// Ack is the most recent remote sequence received; valid iff FlagAckValid.
	Ack uint32
	// AckBits has bit i set when sequence Ack-1-i was also received.
	AckBits uint32
	// PayloadLength is the payload size in bytes, excluding header and tag.
	PayloadLength uint32
}

// PutHeader writes h into the first HeaderSize bytes of b, including the
// magic and a zero reserved field. It panics if len(b) < HeaderSize.
func PutHeader(b []byte, h Header) {
	_ = b[HeaderSize-1]
	binary.BigEndian.PutUint16(b[0:], Magic)
	b[2] = h.Version
	b[3] = byte(h.Flags)
	binary.BigEndian.PutUint16(b[4:], uint16(h.Type))
	binary.BigEndian.PutUint16(b[6:], 0)
	binary.BigEndian.PutUint64(b[8:], h.SessionID)
	binary.BigEndian.PutUint32(b[16:], h.Sequence)
	binary.BigEndian.PutUint32(b[20:], h.Ack)
	binary.BigEndian.PutUint32(b[24:], h.AckBits)
	binary.BigEndian.PutUint32(b[28:], h.PayloadLength)
}

// AppendHeader appends the 32-byte encoding of h to b and returns the extended slice.
func AppendHeader(b []byte, h Header) []byte {
	var tmp [HeaderSize]byte
	PutHeader(tmp[:], h)
	return append(b, tmp[:]...)
}

// DecodeHeader parses and validates the first HeaderSize bytes of b. It checks
// the magic, the version range, the reserved flag bits and the reserved field,
// but not the payload length against limits (see Limits.CheckHeader).
// It returns an error wrapping ErrTruncated when b is shorter than HeaderSize.
func DecodeHeader(b []byte) (Header, error) {
	if len(b) < HeaderSize {
		return Header{}, fmt.Errorf("%w: header needs %d bytes, have %d", ErrTruncated, HeaderSize, len(b))
	}
	if m := binary.BigEndian.Uint16(b[0:]); m != Magic {
		return Header{}, fmt.Errorf("%w: 0x%04x", ErrBadMagic, m)
	}
	h := Header{
		Version:       b[2],
		Flags:         Flags(b[3]),
		Type:          MessageType(binary.BigEndian.Uint16(b[4:])),
		SessionID:     binary.BigEndian.Uint64(b[8:]),
		Sequence:      binary.BigEndian.Uint32(b[16:]),
		Ack:           binary.BigEndian.Uint32(b[20:]),
		AckBits:       binary.BigEndian.Uint32(b[24:]),
		PayloadLength: binary.BigEndian.Uint32(b[28:]),
	}
	if h.Version < MinSupportedVersion || h.Version > MaxSupportedVersion {
		return Header{}, fmt.Errorf("%w: %d", ErrUnsupportedVersion, h.Version)
	}
	if h.Flags&FlagsReservedMask != 0 {
		return Header{}, fmt.Errorf("%w: 0x%02x", ErrReservedFlags, uint8(h.Flags))
	}
	if r := binary.BigEndian.Uint16(b[6:]); r != 0 {
		return Header{}, fmt.Errorf("%w: 0x%04x", ErrReservedField, r)
	}
	return h, nil
}

// FrameSize returns the total encoded size of a frame with header h:
// header, payload and, when FlagAuthTag is set, the tag.
func (h Header) FrameSize() int {
	n := HeaderSize + int(h.PayloadLength)
	if h.Flags.Has(FlagAuthTag) {
		n += AuthTagSize
	}
	return n
}

// NegotiateVersion returns the highest version supported by both ranges and
// whether one exists.
func NegotiateVersion(clientMin, clientMax, serverMin, serverMax uint8) (uint8, bool) {
	hi := min(clientMax, serverMax)
	lo := max(clientMin, serverMin)
	if hi < lo || hi == 0 {
		return 0, false
	}
	return hi, true
}
