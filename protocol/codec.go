package protocol

import (
	"encoding/binary"
	"fmt"
	"math"
	"unicode/utf8"
)

// Encoder appends big-endian primitives to a byte slice. Errors are sticky:
// after the first failure further calls are no-ops and Finish reports it.
// The zero value is not usable; construct with NewEncoder.
type Encoder struct {
	buf []byte
	err error
}

// NewEncoder returns an Encoder that appends to b.
func NewEncoder(b []byte) Encoder { return Encoder{buf: b} }

// U8 appends v.
func (e *Encoder) U8(v uint8) {
	if e.err == nil {
		e.buf = append(e.buf, v)
	}
}

// Bool appends v as one byte, 1 for true and 0 for false.
func (e *Encoder) Bool(v bool) {
	if v {
		e.U8(1)
	} else {
		e.U8(0)
	}
}

// U16 appends v big-endian.
func (e *Encoder) U16(v uint16) {
	if e.err == nil {
		e.buf = binary.BigEndian.AppendUint16(e.buf, v)
	}
}

// I16 appends v as a two's-complement big-endian 16-bit integer.
func (e *Encoder) I16(v int16) { e.U16(uint16(v)) }

// U32 appends v big-endian.
func (e *Encoder) U32(v uint32) {
	if e.err == nil {
		e.buf = binary.BigEndian.AppendUint32(e.buf, v)
	}
}

// U64 appends v big-endian.
func (e *Encoder) U64(v uint64) {
	if e.err == nil {
		e.buf = binary.BigEndian.AppendUint64(e.buf, v)
	}
}

// I64 appends v as a two's-complement big-endian 64-bit integer.
func (e *Encoder) I64(v int64) { e.U64(uint64(v)) }

// Fixed appends p verbatim without a length prefix.
func (e *Encoder) Fixed(p []byte) {
	if e.err == nil {
		e.buf = append(e.buf, p...)
	}
}

// Blob appends p prefixed by its length as u32.
func (e *Encoder) Blob(p []byte) {
	if e.err != nil {
		return
	}
	if uint64(len(p)) > math.MaxUint32 {
		e.err = fmt.Errorf("%w: blob of %d bytes", ErrInvalidField, len(p))
		return
	}
	e.U32(uint32(len(p)))
	e.Fixed(p)
}

// String appends s prefixed by its byte length as u16. s must be valid UTF-8
// and at most 65535 bytes.
func (e *Encoder) String(s string) {
	if e.err != nil {
		return
	}
	if len(s) > math.MaxUint16 {
		e.err = fmt.Errorf("%w: string of %d bytes", ErrInvalidField, len(s))
		return
	}
	if !utf8.ValidString(s) {
		e.err = fmt.Errorf("%w: string is not valid UTF-8", ErrInvalidField)
		return
	}
	e.U16(uint16(len(s)))
	e.buf = append(e.buf, s...)
}

// Count appends a list element count n as u16; n must be in [0, 65535].
func (e *Encoder) Count(n int) {
	if e.err != nil {
		return
	}
	if n < 0 || n > math.MaxUint16 {
		e.err = fmt.Errorf("%w: list of %d elements", ErrInvalidField, n)
		return
	}
	e.U16(uint16(n))
}

// Fail records err as the sticky error if none is recorded yet.
func (e *Encoder) Fail(err error) {
	if e.err == nil {
		e.err = err
	}
}

// Finish returns the extended slice and the first error encountered.
func (e *Encoder) Finish() ([]byte, error) { return e.buf, e.err }

// Decoder reads big-endian primitives from a payload with strict bounds
// checking. It never panics on malformed input and never allocates based on
// an unchecked length: every length and count is checked against both the
// remaining input and the configured Limits first. Errors are sticky; after
// the first failure all reads return zero values.
type Decoder struct {
	b   []byte
	off int
	err error
	lim Limits
}

// NewDecoder returns a Decoder over b enforcing lim (normalized).
func NewDecoder(b []byte, lim Limits) Decoder {
	return Decoder{b: b, lim: lim.Normalize()}
}

// Err returns the first error encountered.
func (d *Decoder) Err() error { return d.err }

// Remaining returns the number of unread bytes.
func (d *Decoder) Remaining() int { return len(d.b) - d.off }

// Limits returns the limits enforced by the decoder.
func (d *Decoder) Limits() Limits { return d.lim }

// Fail records err as the sticky error if none is recorded yet.
func (d *Decoder) Fail(err error) {
	if d.err == nil {
		d.err = err
	}
}

// take returns the next n bytes or nil after recording ErrTruncated.
func (d *Decoder) take(n int) []byte {
	if d.err != nil {
		return nil
	}
	if n < 0 || n > d.Remaining() {
		d.err = fmt.Errorf("%w: need %d bytes at offset %d, have %d", ErrTruncated, n, d.off, d.Remaining())
		return nil
	}
	p := d.b[d.off : d.off+n]
	d.off += n
	return p
}

// U8 reads one byte.
func (d *Decoder) U8() uint8 {
	p := d.take(1)
	if p == nil {
		return 0
	}
	return p[0]
}

// Bool reads one byte that must be 0 or 1.
func (d *Decoder) Bool() bool {
	v := d.U8()
	if v > 1 {
		d.Fail(fmt.Errorf("%w: boolean byte %d", ErrMalformed, v))
		return false
	}
	return v == 1
}

// U16 reads a big-endian uint16.
func (d *Decoder) U16() uint16 {
	p := d.take(2)
	if p == nil {
		return 0
	}
	return binary.BigEndian.Uint16(p)
}

// I16 reads a two's-complement big-endian int16.
func (d *Decoder) I16() int16 { return int16(d.U16()) }

// U32 reads a big-endian uint32.
func (d *Decoder) U32() uint32 {
	p := d.take(4)
	if p == nil {
		return 0
	}
	return binary.BigEndian.Uint32(p)
}

// U64 reads a big-endian uint64.
func (d *Decoder) U64() uint64 {
	p := d.take(8)
	if p == nil {
		return 0
	}
	return binary.BigEndian.Uint64(p)
}

// I64 reads a two's-complement big-endian int64.
func (d *Decoder) I64() int64 { return int64(d.U64()) }

// Fixed fills dst with the next len(dst) bytes.
func (d *Decoder) Fixed(dst []byte) {
	p := d.take(len(dst))
	if p != nil {
		copy(dst, p)
	}
}

// Blob reads a u32 length-prefixed byte string and returns a copy of it.
// The length is checked against MaxBlobSize and the remaining input before
// any allocation. An empty blob decodes as nil.
func (d *Decoder) Blob() []byte {
	n := d.U32()
	if d.err != nil {
		return nil
	}
	if uint64(n) > uint64(d.lim.MaxBlobSize) {
		d.Fail(fmt.Errorf("%w: blob of %d bytes exceeds %d", ErrLimitExceeded, n, d.lim.MaxBlobSize))
		return nil
	}
	if uint64(n) > uint64(d.Remaining()) {
		d.Fail(fmt.Errorf("%w: blob of %d bytes, %d remaining", ErrTruncated, n, d.Remaining()))
		return nil
	}
	if n == 0 {
		return nil
	}
	p := d.take(int(n))
	out := make([]byte, len(p))
	copy(out, p)
	return out
}

// String reads a u16 length-prefixed UTF-8 string, checking the length
// against MaxStringLength and the remaining input.
func (d *Decoder) String() string {
	n := int(d.U16())
	if d.err != nil {
		return ""
	}
	if n > d.lim.MaxStringLength {
		d.Fail(fmt.Errorf("%w: string of %d bytes exceeds %d", ErrLimitExceeded, n, d.lim.MaxStringLength))
		return ""
	}
	p := d.take(n)
	if p == nil {
		return ""
	}
	if !utf8.Valid(p) {
		d.Fail(fmt.Errorf("%w: string is not valid UTF-8", ErrMalformed))
		return ""
	}
	return string(p)
}

// Count reads a u16 list count and validates it against MaxListCount and
// against the remaining input assuming each element occupies at least
// minElemSize bytes. It returns 0 after recording an error.
func (d *Decoder) Count(minElemSize int) int {
	n := int(d.U16())
	if d.err != nil {
		return 0
	}
	if n > d.lim.MaxListCount {
		d.Fail(fmt.Errorf("%w: list of %d elements exceeds %d", ErrLimitExceeded, n, d.lim.MaxListCount))
		return 0
	}
	if minElemSize < 1 {
		minElemSize = 1
	}
	if n*minElemSize > d.Remaining() {
		d.Fail(fmt.Errorf("%w: list of %d elements needs at least %d bytes, %d remaining", ErrTruncated, n, n*minElemSize, d.Remaining()))
		return 0
	}
	return n
}

// Rest returns a copy of all remaining bytes and consumes them.
func (d *Decoder) Rest() []byte {
	p := d.take(d.Remaining())
	if len(p) == 0 {
		return nil
	}
	out := make([]byte, len(p))
	copy(out, p)
	return out
}

// Finish returns the sticky error, or an error wrapping ErrMalformed when
// unread trailing bytes remain.
func (d *Decoder) Finish() error {
	if d.err != nil {
		return d.err
	}
	if d.Remaining() != 0 {
		return fmt.Errorf("%w: %d trailing bytes", ErrMalformed, d.Remaining())
	}
	return nil
}
