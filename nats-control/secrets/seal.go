package secrets

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"

	"golang.org/x/crypto/nacl/box"
)

// parsePub decodes the caller's ephemeral X25519 public key.
func parsePub(encoded string) (*[32]byte, error) {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(raw) != 32 {
		return nil, refuse(ReasonBadRequest, "pub must be a base64 32-byte X25519 public key")
	}
	var key [32]byte
	copy(key[:], raw)
	var zero [32]byte
	if key == zero {
		return nil, refuse(ReasonBadRequest, "pub must be a base64 32-byte X25519 public key")
	}
	return &key, nil
}

// seal builds the get/code reply: a NaCl sealed box (crypto_box_seal, a fresh
// sender key per reply) of the bound plaintext to the caller's key.
func seal(random io.Reader, recipient *[32]byte, plaintext SealedPlaintext) (SealedReply, error) {
	if random == nil {
		random = rand.Reader
	}
	body, err := json.Marshal(plaintext)
	if err != nil {
		return SealedReply{}, err
	}
	sealed, err := box.SealAnonymous(nil, body, recipient, random)
	clear(body)
	if err != nil {
		return SealedReply{}, err
	}
	return SealedReply{V: ProtocolVersion, Secret: plaintext.Secret, Sealed: base64.StdEncoding.EncodeToString(sealed)}, nil
}
