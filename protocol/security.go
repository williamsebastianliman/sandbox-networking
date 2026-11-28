package protocol

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"fmt"
)

// Security sizes.
const (
	// TokenSize is the session token size in bytes.
	TokenSize = 32
	// NonceSize is the UDP bind nonce size in bytes.
	NonceSize = 16
	// ProofSize is the UDP bind proof size in bytes.
	ProofSize = 32
	// UDPKeySize is the derived UDP key size in bytes.
	UDPKeySize = 32
)

// UDPKeyLabel is the HMAC message used to derive the UDP key from the token.
const UDPKeyLabel = "sandbox-udp-v1"

// bindLabel is appended to the bind proof input.
const bindLabel = "bind"

// Token is the secret 32-byte session token.
type Token [TokenSize]byte

// Nonce is a one-time 16-byte UDP bind challenge.
type Nonce [NonceSize]byte

// Proof is a 32-byte UDP bind proof.
type Proof [ProofSize]byte

// UDPKey is the 32-byte key derived from a session token for UDP authentication.
type UDPKey [UDPKeySize]byte

// IsZero reports whether n is all zero bytes.
func (n Nonce) IsZero() bool { return n == Nonce{} }

// NewToken returns a token read from crypto/rand.
func NewToken() (Token, error) {
	var t Token
	if _, err := rand.Read(t[:]); err != nil {
		return t, fmt.Errorf("protocol: generating token: %w", err)
	}
	return t, nil
}

// NewNonce returns a non-zero nonce read from crypto/rand.
func NewNonce() (Nonce, error) {
	var n Nonce
	for n.IsZero() {
		if _, err := rand.Read(n[:]); err != nil {
			return n, fmt.Errorf("protocol: generating nonce: %w", err)
		}
	}
	return n, nil
}

// NewSessionID returns a non-zero random 64-bit session id from crypto/rand.
func NewSessionID() (uint64, error) {
	var b [8]byte
	for {
		if _, err := rand.Read(b[:]); err != nil {
			return 0, fmt.Errorf("protocol: generating session id: %w", err)
		}
		if id := binary.BigEndian.Uint64(b[:]); id != 0 {
			return id, nil
		}
	}
}

// DeriveUDPKey returns HMAC-SHA256(token, "sandbox-udp-v1").
func DeriveUDPKey(token Token) UDPKey {
	mac := hmac.New(sha256.New, token[:])
	mac.Write([]byte(UDPKeyLabel))
	var k UDPKey
	copy(k[:], mac.Sum(nil))
	return k
}

// BindProof returns HMAC-SHA256(key, sessionID (u64 big-endian) || nonce || "bind").
func BindProof(key UDPKey, sessionID uint64, nonce Nonce) Proof {
	mac := hmac.New(sha256.New, key[:])
	var id [8]byte
	binary.BigEndian.PutUint64(id[:], sessionID)
	mac.Write(id[:])
	mac.Write(nonce[:])
	mac.Write([]byte(bindLabel))
	var p Proof
	copy(p[:], mac.Sum(nil))
	return p
}

// VerifyBindProof reports in constant time whether proof is the valid bind
// proof for key, sessionID and nonce.
func VerifyBindProof(key UDPKey, sessionID uint64, nonce Nonce, proof Proof) bool {
	want := BindProof(key, sessionID, nonce)
	return subtle.ConstantTimeCompare(want[:], proof[:]) == 1
}

// ComputeAuthTag returns the first 16 bytes of HMAC-SHA256(key, data), where
// data is the encoded header and payload.
func ComputeAuthTag(key, data []byte) [AuthTagSize]byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(data)
	var t [AuthTagSize]byte
	copy(t[:], mac.Sum(nil))
	return t
}

// VerifyAuthTag reports in constant time whether tag is the AUTH_TAG of data under key.
func VerifyAuthTag(key, data, tag []byte) bool {
	if len(tag) != AuthTagSize {
		return false
	}
	want := ComputeAuthTag(key, data)
	return subtle.ConstantTimeCompare(want[:], tag) == 1
}

// EqualTokens reports in constant time whether a and b are equal.
func EqualTokens(a, b Token) bool { return subtle.ConstantTimeCompare(a[:], b[:]) == 1 }
