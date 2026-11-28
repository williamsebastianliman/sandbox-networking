package transport

import (
	"bufio"
	"errors"
	"fmt"
	"io"

	protocol "github.com/williamsebastianliman/sandbox-networking/protocol"
)

// FrameReader splits a byte stream into protocol frames. It handles partial
// reads and many frames per read, and validates every header (magic,
// version, reserved bits, size limit) before reading or allocating the
// payload.
type FrameReader struct {
	r   *bufio.Reader
	lim protocol.Limits
	hdr [protocol.HeaderSize]byte
}

// NewFrameReader returns a FrameReader over r enforcing lim with a read
// buffer of bufSize bytes (0 selects 64 KiB).
func NewFrameReader(r io.Reader, lim protocol.Limits, bufSize int) *FrameReader {
	if bufSize <= 0 {
		bufSize = 64 << 10
	}
	return &FrameReader{r: bufio.NewReaderSize(r, bufSize), lim: lim.Normalize()}
}

// ReadFrame reads the next complete frame and returns it in a new buffer.
// It returns io.EOF at a clean frame boundary, an error wrapping
// protocol.ErrTruncated when the stream ends mid-frame, and validation
// errors from protocol.DecodeHeader or Limits.CheckHeader.
func (f *FrameReader) ReadFrame() ([]byte, error) {
	if _, err := io.ReadFull(f.r, f.hdr[:]); err != nil {
		return nil, streamErr(err)
	}
	h, err := protocol.DecodeHeader(f.hdr[:])
	if err != nil {
		return nil, err
	}
	if err := f.lim.CheckHeader(h, protocol.ChannelReliable); err != nil {
		return nil, err
	}
	buf := make([]byte, h.FrameSize())
	copy(buf, f.hdr[:])
	if _, err := io.ReadFull(f.r, buf[protocol.HeaderSize:]); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, streamErr(err)
	}
	return buf, nil
}

// streamErr maps an unexpected EOF to a truncation error and passes other errors through.
func streamErr(err error) error {
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: %w", protocol.ErrTruncated, err)
	}
	return err
}

// checkFrame verifies that msg is exactly one valid frame within lim for channel ch.
func checkFrame(msg []byte, lim protocol.Limits, ch protocol.Channel) error {
	h, err := protocol.DecodeHeader(msg)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidFrame, err)
	}
	if err := lim.CheckHeader(h, ch); err != nil {
		if ch == protocol.ChannelUnreliable {
			return fmt.Errorf("%w: %d bytes", ErrDatagramTooLarge, len(msg))
		}
		return err
	}
	if h.FrameSize() != len(msg) {
		return fmt.Errorf("%w: header announces %d bytes, message has %d", ErrInvalidFrame, h.FrameSize(), len(msg))
	}
	return nil
}
