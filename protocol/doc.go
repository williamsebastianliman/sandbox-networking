// Package protocol implements the sandbox wire protocol version 1: the fixed
// 32-byte big-endian header, bounds-checked primitive encoders and decoders,
// the message type registry, payload codecs for every built-in message,
// size limits and validation, sequence and acknowledgment tracking with
// serial-number arithmetic, a pure session state machine, and the token,
// nonce and HMAC helpers used for UDP association and datagram
// authentication.
//
// The package performs no I/O. Transports live in the transport subpackage
// and the session runtime in the session subpackage.
package protocol
