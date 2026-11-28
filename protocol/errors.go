package protocol

import "errors"

// Errors reported by header, frame and payload validation. Returned errors
// may wrap these values with additional detail; use errors.Is to test them.
var (
	// ErrBadMagic reports a header whose magic bytes are not "SB".
	ErrBadMagic = errors.New("protocol: bad magic")
	// ErrUnsupportedVersion reports a header or handshake version outside the supported range.
	ErrUnsupportedVersion = errors.New("protocol: unsupported version")
	// ErrReservedFlags reports a header with reserved flag bits set.
	ErrReservedFlags = errors.New("protocol: reserved flag bits set")
	// ErrReservedField reports a non-zero reserved header field.
	ErrReservedField = errors.New("protocol: reserved field not zero")
	// ErrTruncated reports input that ends before a complete header, payload or field.
	ErrTruncated = errors.New("protocol: truncated input")
	// ErrMalformed reports structurally invalid payload content.
	ErrMalformed = errors.New("protocol: malformed payload")
	// ErrMessageTooLarge reports a message exceeding the configured size limit for its channel.
	ErrMessageTooLarge = errors.New("protocol: message too large")
	// ErrLimitExceeded reports a list count, blob or string exceeding a configured limit.
	ErrLimitExceeded = errors.New("protocol: limit exceeded")
	// ErrUnknownMessageType reports a message type that is not registered.
	ErrUnknownMessageType = errors.New("protocol: unknown message type")
	// ErrAuthRequired reports a frame without an AUTH_TAG where one is required.
	ErrAuthRequired = errors.New("protocol: authentication tag required")
	// ErrAuthFailed reports an AUTH_TAG that does not verify.
	ErrAuthFailed = errors.New("protocol: authentication tag mismatch")
	// ErrInvalidTransition reports a session state transition that is not allowed.
	ErrInvalidTransition = errors.New("protocol: invalid state transition")
	// ErrTypeReserved reports an attempt to register a type outside the application range.
	ErrTypeReserved = errors.New("protocol: message type is reserved")
	// ErrTypeRegistered reports an attempt to register a type that is already registered.
	ErrTypeRegistered = errors.New("protocol: message type already registered")
	// ErrInvalidField reports a message field value that cannot be encoded.
	ErrInvalidField = errors.New("protocol: invalid field value")
)
