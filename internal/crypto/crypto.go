// Package crypto provides Ed25519 signing and SHA-256 hashing helpers for the
// BFT protocol.
//
// Signing payload convention: all payloads are built with MakePayload, which
// length-prefixes every field (4-byte big-endian length + raw bytes).  This
// prevents field-boundary ambiguity regardless of field content.
package crypto

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
)

// ── Hashing ───────────────────────────────────────────────────────────────────

// HashFields produces SHA-256( len(f₀) || f₀ || len(f₁) || f₁ || … ) where
// each length is encoded as a 4-byte big-endian uint32.
func HashFields(fields ...[]byte) []byte {
	h := sha256.New()
	var lb [4]byte
	for _, f := range fields {
		binary.BigEndian.PutUint32(lb[:], uint32(len(f)))
		h.Write(lb[:])
		h.Write(f)
	}
	return h.Sum(nil)
}

// ── Payload encoding ──────────────────────────────────────────────────────────

// MakePayload concatenates fields with 4-byte big-endian length prefixes.
// Use this to build deterministic signing inputs.
func MakePayload(fields ...[]byte) []byte {
	size := 0 // the payload's exact length, so it is allocated once
	for _, f := range fields {
		size += 4 + len(f)
	}
	buf := make([]byte, 0, size)
	for _, f := range fields {
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(f)))
		buf = append(buf, f...)
	}
	return buf
}

// Int32Bytes encodes v as a 4-byte big-endian slice.
func Int32Bytes(v int32) []byte {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, uint32(v))
	return b
}

// Int64Bytes encodes v as an 8-byte big-endian slice.
func Int64Bytes(v int64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(v))
	return b
}

// Float64Bytes encodes v as its 8-byte big-endian IEEE-754 bit pattern.
// Bit-exact (not lossy), so signer and verifier agree on the same bytes for
// the same float64 value.
func Float64Bytes(v float64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, math.Float64bits(v))
	return b
}

// ── Ed25519 helpers ───────────────────────────────────────────────────────────

// GenerateKey generates a fresh Ed25519 key pair.
func GenerateKey() (ed25519.PublicKey, ed25519.PrivateKey, error) {
	return ed25519.GenerateKey(rand.Reader)
}

// Sign returns an Ed25519 signature of payload using privKey.
func Sign(privKey ed25519.PrivateKey, payload []byte) []byte {
	return ed25519.Sign(privKey, payload)
}

// Verify reports whether sig is a valid Ed25519 signature of payload by pubKey.
func Verify(pubKey ed25519.PublicKey, payload, sig []byte) bool {
	if len(pubKey) != ed25519.PublicKeySize || len(sig) != ed25519.SignatureSize {
		return false
	}
	return ed25519.Verify(pubKey, payload, sig)
}

// ── Key persistence ───────────────────────────────────────────────────────────

// Key files are hex-encoded: a private key file holds the 32-byte Ed25519
// seed, a public key file the 32-byte public key. Nothing here generates a
// key implicitly — keys come only from the PKI generator (internal/pki), so
// a missing file is an error, never a silent new identity.

// LoadPrivateKey reads a hex-encoded Ed25519 seed from path.
func LoadPrivateKey(path string) (ed25519.PrivateKey, error) {
	seed, err := readHexFile(path, ed25519.SeedSize)
	if err != nil {
		return nil, err
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

// LoadPublicKey reads a hex-encoded Ed25519 public key from path.
func LoadPublicKey(path string) (ed25519.PublicKey, error) {
	key, err := readHexFile(path, ed25519.PublicKeySize)
	if err != nil {
		return nil, err
	}
	return ed25519.PublicKey(key), nil
}

// WritePrivateKey writes priv's seed to path (mode 0600), creating the
// parent directory (mode 0700) if needed.
func WritePrivateKey(path string, priv ed25519.PrivateKey) error {
	return writeHexFile(path, priv.Seed(), 0o600, 0o700)
}

// WritePublicKey writes pub to path (mode 0644), creating the parent
// directory (mode 0755) if needed.
func WritePublicKey(path string, pub ed25519.PublicKey) error {
	return writeHexFile(path, pub, 0o644, 0o755)
}

func readHexFile(path string, size int) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	b, err := hex.DecodeString(strings.TrimSpace(string(data)))
	if err != nil {
		return nil, fmt.Errorf("decode %s: %w", path, err)
	}
	if len(b) != size {
		return nil, fmt.Errorf("%s: expected %d bytes, got %d", path, size, len(b))
	}
	return b, nil
}

func writeHexFile(path string, b []byte, fileMode, dirMode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), dirMode); err != nil {
		return fmt.Errorf("create %s: %w", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(hex.EncodeToString(b)), fileMode); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}
