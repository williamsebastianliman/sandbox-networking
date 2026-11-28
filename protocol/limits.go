package protocol

import "fmt"

// Channel identifies the delivery channel a frame travels on.
type Channel uint8

// Delivery channels.
const (
	// ChannelReliable is the ordered reliable stream (TCP).
	ChannelReliable Channel = iota
	// ChannelUnreliable is the datagram channel (UDP).
	ChannelUnreliable
)

// String returns "reliable" or "unreliable".
func (c Channel) String() string {
	if c == ChannelUnreliable {
		return "unreliable"
	}
	return "reliable"
}

// Default limit values.
const (
	// DefaultMaxMessageSize is the default maximum reliable frame size (1 MiB).
	DefaultMaxMessageSize = 1 << 20
	// DefaultMaxDatagramSize is the default UDP datagram budget in bytes.
	DefaultMaxDatagramSize = 1200
	// DefaultMaxListCount is the default maximum element count of any list.
	DefaultMaxListCount = 4096
	// DefaultMaxBlobSize is the default maximum size of an opaque blob.
	DefaultMaxBlobSize = 1 << 20
	// DefaultMaxStringLength is the default maximum string length in bytes.
	DefaultMaxStringLength = 1024
	// MinDatagramSize is the smallest accepted datagram budget.
	MinDatagramSize = 256
)

// Limits bounds every size a decoder accepts and an encoder produces. Zero
// fields select the defaults.
type Limits struct {
	// MaxMessageSize is the maximum total reliable frame size including header and tag.
	MaxMessageSize int
	// MaxDatagramSize is the maximum total datagram size including header and tag.
	MaxDatagramSize int
	// MaxListCount is the maximum element count of any list field (at most 65535).
	MaxListCount int
	// MaxBlobSize is the maximum size of any opaque byte string.
	MaxBlobSize int
	// MaxStringLength is the maximum size in bytes of any string field (at most 65535).
	MaxStringLength int
}

// DefaultLimits returns the default limits.
func DefaultLimits() Limits {
	return Limits{
		MaxMessageSize:  DefaultMaxMessageSize,
		MaxDatagramSize: DefaultMaxDatagramSize,
		MaxListCount:    DefaultMaxListCount,
		MaxBlobSize:     DefaultMaxBlobSize,
		MaxStringLength: DefaultMaxStringLength,
	}
}

// Normalize returns l with zero fields replaced by defaults and values clamped
// to the ranges representable on the wire.
func (l Limits) Normalize() Limits {
	d := DefaultLimits()
	if l.MaxMessageSize <= 0 {
		l.MaxMessageSize = d.MaxMessageSize
	}
	if l.MaxMessageSize < HeaderSize+AuthTagSize {
		l.MaxMessageSize = HeaderSize + AuthTagSize
	}
	if l.MaxDatagramSize <= 0 {
		l.MaxDatagramSize = d.MaxDatagramSize
	}
	if l.MaxDatagramSize < MinDatagramSize {
		l.MaxDatagramSize = MinDatagramSize
	}
	if l.MaxListCount <= 0 {
		l.MaxListCount = d.MaxListCount
	}
	if l.MaxListCount > 0xFFFF {
		l.MaxListCount = 0xFFFF
	}
	if l.MaxBlobSize <= 0 {
		l.MaxBlobSize = d.MaxBlobSize
	}
	if l.MaxStringLength <= 0 {
		l.MaxStringLength = d.MaxStringLength
	}
	if l.MaxStringLength > 0xFFFF {
		l.MaxStringLength = 0xFFFF
	}
	return l
}

// MaxFrameSize returns the maximum total frame size for channel ch.
func (l Limits) MaxFrameSize(ch Channel) int {
	l = l.Normalize()
	if ch == ChannelUnreliable {
		return l.MaxDatagramSize
	}
	return l.MaxMessageSize
}

// CheckHeader verifies that the frame described by h fits the limit of
// channel ch. It returns an error wrapping ErrMessageTooLarge otherwise.
func (l Limits) CheckHeader(h Header, ch Channel) error {
	if max := l.MaxFrameSize(ch); h.FrameSize() > max {
		return fmt.Errorf("%w: frame of %d bytes exceeds %s limit %d", ErrMessageTooLarge, h.FrameSize(), ch, max)
	}
	return nil
}
