package secrets

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/crypto/curve25519"
	"golang.org/x/crypto/nacl/box"
)

// vectorPath is shared with the Python kit's suite (tests/ at the repo root).
var vectorPath = filepath.Join("..", "..", "tests", "fixtures", "secrets_protocol_vector.json")

type protocolVector struct {
	Comment           string          `json:"comment"`
	RecipientPrivate  string          `json:"recipient_private"`
	RecipientPublic   string          `json:"recipient_public"`
	GoSealedReply     SealedReply     `json:"go_sealed_reply"`
	PythonSealedReply *SealedReply    `json:"python_sealed_reply,omitempty"`
	ExpectedPlaintext SealedPlaintext `json:"expected_plaintext"`
}

func TestSealRoundTrip(t *testing.T) {
	public, private, err := box.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pub := base64.StdEncoding.EncodeToString(public[:])
	want := SealedPlaintext{Secret: "dev-google-fake-password", Pub: pub, Kind: TypeStored, Value: "canary-not-a-secret"}
	reply, err := seal(nil, public, want)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains([]byte(reply.Sealed), []byte(want.Value)) {
		t.Fatal("sealed reply carries the plaintext value")
	}
	raw, _ := base64.StdEncoding.DecodeString(reply.Sealed)
	opened, ok := box.OpenAnonymous(nil, raw, public, private)
	if !ok {
		t.Fatal("sealed reply does not open with the recipient key")
	}
	var got SealedPlaintext
	if err := json.Unmarshal(opened, &got); err != nil || got != want {
		t.Fatalf("opened plaintext mismatch: %+v", got)
	}
	other, otherPrivate, _ := box.GenerateKey(rand.Reader)
	if _, ok := box.OpenAnonymous(nil, raw, other, otherPrivate); ok {
		t.Fatal("sealed reply opened with another key")
	}
}

func TestParsePubRejectsBadKeys(t *testing.T) {
	for _, pub := range []string{"", "not base64", base64.StdEncoding.EncodeToString(make([]byte, 31)), base64.StdEncoding.EncodeToString(make([]byte, 32))} {
		if _, err := parsePub(pub); err == nil {
			t.Fatalf("accepted pub %q", pub)
		}
	}
}

// TestProtocolVector opens the shared vector: the Go-sealed reply always, and
// the PyNaCl-sealed one once the kit's suite has added it. Set
// CSL_WRITE_SECRETS_VECTOR=1 to regenerate the Go part.
func TestProtocolVector(t *testing.T) {
	if os.Getenv("CSL_WRITE_SECRETS_VECTOR") == "1" {
		writeVector(t)
	}
	raw, err := os.ReadFile(vectorPath)
	if err != nil {
		t.Fatal(err)
	}
	var vector protocolVector
	if err := json.Unmarshal(raw, &vector); err != nil {
		t.Fatal(err)
	}
	private, _ := base64.StdEncoding.DecodeString(vector.RecipientPrivate)
	var priv, pub [32]byte
	copy(priv[:], private)
	derived, err := curve25519.X25519(priv[:], curve25519.Basepoint)
	if err != nil {
		t.Fatal(err)
	}
	copy(pub[:], derived)
	if base64.StdEncoding.EncodeToString(pub[:]) != vector.RecipientPublic || vector.ExpectedPlaintext.Pub != vector.RecipientPublic {
		t.Fatal("vector public key does not match its private key")
	}
	replies := map[string]SealedReply{"go": vector.GoSealedReply}
	if vector.PythonSealedReply != nil {
		replies["python"] = *vector.PythonSealedReply
	}
	for name, reply := range replies {
		sealed, _ := base64.StdEncoding.DecodeString(reply.Sealed)
		opened, ok := box.OpenAnonymous(nil, sealed, &pub, &priv)
		if !ok {
			t.Fatalf("%s sealed reply does not open", name)
		}
		var got SealedPlaintext
		if err := json.Unmarshal(opened, &got); err != nil || got != vector.ExpectedPlaintext || reply.Secret != got.Secret {
			t.Fatalf("%s plaintext mismatch: %+v", name, got)
		}
	}
}

func writeVector(t *testing.T) {
	t.Helper()
	var priv [32]byte
	for i := range priv {
		priv[i] = byte(i + 1)
	}
	derived, _ := curve25519.X25519(priv[:], curve25519.Basepoint)
	var pub [32]byte
	copy(pub[:], derived)
	pubText := base64.StdEncoding.EncodeToString(pub[:])
	plaintext := SealedPlaintext{
		Secret: "dev-google-vector-totp", Pub: pubText, Kind: TypeTOTP,
		Value: "123456", ExpiresAt: "2026-12-03T00:00:30Z",
	}
	reply, err := seal(nil, &pub, plaintext)
	if err != nil {
		t.Fatal(err)
	}
	vector := protocolVector{
		Comment:          "Synthetic test vector for docs/SECRETS_PROTOCOL.md. Fake key and value; not a secret.",
		RecipientPrivate: base64.StdEncoding.EncodeToString(priv[:]),
		RecipientPublic:  pubText, GoSealedReply: reply, ExpectedPlaintext: plaintext,
	}
	if existing, err := os.ReadFile(vectorPath); err == nil {
		var old protocolVector
		if json.Unmarshal(existing, &old) == nil {
			vector.PythonSealedReply = old.PythonSealedReply
		}
	}
	body, _ := json.MarshalIndent(vector, "", "  ")
	if err := os.MkdirAll(filepath.Dir(vectorPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(vectorPath, append(body, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}
