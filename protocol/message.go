package protocol

import (
	"encoding/binary"
	"fmt"
	"math"
)

// Frame is a structurally validated frame whose payload is not yet decoded.
// Payload and Tag alias the input buffer.
type Frame struct {
	// Header is the decoded header.
	Header Header
	// Payload is the raw payload.
	Payload []byte
	// Tag is the AUTH_TAG trailer, nil when absent.
	Tag []byte
	// Raw is the complete frame (header, payload and tag).
	Raw []byte
}

// ParseFrame validates the header in b, checks the frame size against the
// limit of channel ch and requires b to hold exactly one complete frame.
// It returns ErrTruncated for short input and ErrMalformed for trailing bytes.
func ParseFrame(b []byte, lim Limits, ch Channel) (Frame, error) {
	h, err := DecodeHeader(b)
	if err != nil {
		return Frame{}, err
	}
	if err := lim.CheckHeader(h, ch); err != nil {
		return Frame{}, err
	}
	n := h.FrameSize()
	if len(b) < n {
		return Frame{}, fmt.Errorf("%w: frame needs %d bytes, have %d", ErrTruncated, n, len(b))
	}
	if len(b) > n {
		return Frame{}, fmt.Errorf("%w: %d bytes after frame", ErrMalformed, len(b)-n)
	}
	f := Frame{Header: h, Raw: b[:n], Payload: b[HeaderSize : HeaderSize+int(h.PayloadLength)]}
	if h.Flags.Has(FlagAuthTag) {
		f.Tag = b[n-AuthTagSize : n]
	}
	return f, nil
}

// VerifyAuth checks the frame's AUTH_TAG with key. It returns ErrAuthRequired
// when the frame has no tag and ErrAuthFailed when the tag does not verify.
func (f Frame) VerifyAuth(key []byte) error {
	if f.Tag == nil {
		return ErrAuthRequired
	}
	if !VerifyAuthTag(key, f.Raw[:len(f.Raw)-AuthTagSize], f.Tag) {
		return ErrAuthFailed
	}
	return nil
}

// Packet is a decoded frame.
type Packet struct {
	// Header is the decoded header.
	Header Header
	// Message is the decoded message; nil when an unknown type was skipped.
	Message Message
}

// Codec encodes and decodes complete frames using a registry and limits.
// It is safe for concurrent use when its registry is not being modified.
type Codec struct {
	// Registry resolves message types; nil selects the built-in registry.
	Registry *Registry
	// Limits bounds frame and field sizes; zero fields select defaults.
	Limits Limits
}

// NewCodec returns a codec using reg (nil for built-ins only) and lim.
func NewCodec(reg *Registry, lim Limits) *Codec {
	if reg == nil {
		reg = NewRegistry()
	}
	return &Codec{Registry: reg, Limits: lim.Normalize()}
}

// registry returns the configured registry or the built-in one.
func (c *Codec) registry() *Registry {
	if c.Registry == nil {
		return builtinRegistry
	}
	return c.Registry
}

// Append encodes m with header h onto dst for channel ch and returns the
// extended slice. Type, Version (when zero) and PayloadLength are filled in;
// FlagAuthTag is set and a 16-byte tag appended when authKey is non-nil.
// It returns an error wrapping ErrMessageTooLarge when the frame exceeds the
// channel limit; on error dst is returned unchanged.
func (c *Codec) Append(dst []byte, h Header, m Message, ch Channel, authKey []byte) ([]byte, error) {
	start := len(dst)
	h.Type = m.Type()
	if h.Version == 0 {
		h.Version = CurrentVersion
	}
	if h.Flags&FlagsReservedMask != 0 {
		return dst, fmt.Errorf("%w: 0x%02x", ErrReservedFlags, uint8(h.Flags))
	}
	h.Flags &^= FlagAuthTag
	if authKey != nil {
		h.Flags |= FlagAuthTag
	}
	h.PayloadLength = 0
	out := AppendHeader(dst, h)
	out, err := m.AppendPayload(out)
	if err != nil {
		return dst[:start], err
	}
	plen := len(out) - start - HeaderSize
	h.PayloadLength = uint32(plen)
	if uint64(plen) > math.MaxUint32 {
		return dst[:start], fmt.Errorf("%w: payload of %d bytes", ErrMessageTooLarge, plen)
	}
	if err := c.Limits.CheckHeader(h, ch); err != nil {
		return dst[:start], err
	}
	binary.BigEndian.PutUint32(out[start+28:], uint32(plen))
	if authKey != nil {
		tag := ComputeAuthTag(authKey, out[start:])
		out = append(out, tag[:]...)
	}
	return out, nil
}

// Encode returns the encoding of m with header h for channel ch; see Append.
func (c *Codec) Encode(h Header, m Message, ch Channel, authKey []byte) ([]byte, error) {
	return c.Append(nil, h, m, ch, authKey)
}

// Decode parses one complete frame from b for channel ch and decodes its
// payload. When authKey is non-nil the frame must carry a valid AUTH_TAG;
// when nil any tag is ignored. Unknown types follow the registry's
// UnknownPolicy. Decoded byte fields never alias b.
func (c *Codec) Decode(b []byte, ch Channel, authKey []byte) (Packet, error) {
	f, err := ParseFrame(b, c.Limits, ch)
	if err != nil {
		return Packet{}, err
	}
	if authKey != nil {
		if err := f.VerifyAuth(authKey); err != nil {
			return Packet{}, err
		}
	}
	return c.DecodeFrame(f)
}

// DecodeFrame decodes the payload of an already parsed frame.
func (c *Codec) DecodeFrame(f Frame) (Packet, error) {
	reg := c.registry()
	p := Packet{Header: f.Header}
	m, ok := reg.New(f.Header.Type)
	if !ok {
		switch reg.UnknownPolicy() {
		case UnknownSkip:
			return p, nil
		case UnknownDeliverRaw:
			m = &RawMessage{MsgType: f.Header.Type}
		default:
			return Packet{}, fmt.Errorf("%w: %s", ErrUnknownMessageType, f.Header.Type)
		}
	}
	if err := DecodePayload(m, f.Payload, c.Limits); err != nil {
		return Packet{}, fmt.Errorf("decoding %s: %w", f.Header.Type, err)
	}
	p.Message = m
	return p, nil
}

// DecodePayload decodes payload into m enforcing lim and rejecting trailing bytes.
func DecodePayload(m Message, payload []byte, lim Limits) error {
	d := NewDecoder(payload, lim)
	if err := m.DecodePayload(&d); err != nil {
		return err
	}
	return d.Finish()
}

var (
	builtinRegistry = NewRegistry()
	defaultCodec    = &Codec{Registry: builtinRegistry, Limits: DefaultLimits()}
)

// EncodeMessage encodes m with header h for the reliable channel using
// default limits and no AUTH_TAG.
func EncodeMessage(h Header, m Message) ([]byte, error) {
	return defaultCodec.Append(nil, h, m, ChannelReliable, nil)
}

// DecodeMessage decodes one reliable-channel frame of a built-in message type
// using default limits.
func DecodeMessage(b []byte) (Packet, error) {
	return defaultCodec.Decode(b, ChannelReliable, nil)
}
