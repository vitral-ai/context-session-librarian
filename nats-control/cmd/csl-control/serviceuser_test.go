package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
)

func TestIssueServiceUserWritesOnlyANewPrivateFile(t *testing.T) {
	dir := t.TempDir()
	account, err := nkeys.CreateAccount()
	if err != nil {
		t.Fatal(err)
	}
	seed, _ := account.Seed()
	public, _ := account.PublicKey()
	signer := filepath.Join(dir, "signer.nk")
	if err := os.WriteFile(signer, seed, 0o600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "csl-secrets.creds")
	if err := issueServiceUser("csl-secrets", "vi", public, signer, "comms-orchestrator", "", "", ""); err == nil {
		t.Fatal("issued without -out or -public-key")
	}
	if err := issueServiceUser("csl-secrets", "vi", public, signer, "comms-orchestrator", "", out, ""); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(out)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("credential file mode: %v %v", info, err)
	}
	data, _ := os.ReadFile(out)
	token, err := jwt.ParseDecoratedJWT(data)
	if err != nil {
		t.Fatal(err)
	}
	if claims, err := jwt.DecodeUserClaims(token); err != nil || claims.Name != "csl-secrets" || claims.Issuer != public {
		t.Fatalf("bad credential claims: %v", err)
	}
	if _, err := jwt.ParseDecoratedUserNKey(data); err != nil {
		t.Fatalf("credential lacks its seed: %v", err)
	}
	if err := issueServiceUser("csl-secrets", "vi", public, signer, "comms-orchestrator", "", out, ""); err == nil ||
		!strings.Contains(err.Error(), "must not exist") {
		t.Fatalf("existing credential was overwritten: %v", err)
	}
	if err := issueServiceUser("root", "vi", public, signer, "", "", filepath.Join(dir, "x.creds"), ""); err == nil {
		t.Fatal("unknown profile issued")
	}
	if _, err := os.Stat(filepath.Join(dir, "x.creds")); !os.IsNotExist(err) {
		t.Fatal("refused issuance left a file")
	}
}

func TestGenerateAuthSigningKeyWritesOnlyANewSeedFile(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "auth-signing.nk")
	if err := generateAuthSigningKey(""); err == nil {
		t.Fatal("generated without -out")
	}
	stdout := os.Stdout
	read, write, _ := os.Pipe()
	os.Stdout = write
	err := generateAuthSigningKey(out)
	write.Close()
	os.Stdout = stdout
	if err != nil {
		t.Fatal(err)
	}
	printed, _ := io.ReadAll(read)
	public := strings.TrimSpace(string(printed))
	info, err := os.Stat(out)
	if err != nil || info.Mode().Perm() != 0o640 {
		t.Fatalf("seed file mode: %v %v", info, err)
	}
	seed, _ := os.ReadFile(out)
	key, err := nkeys.FromSeed(trim(seed))
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := key.PublicKey(); got != public || !nkeys.IsValidPublicAccountKey(public) {
		t.Fatalf("stdout is not the account public key of the written seed")
	}
	if strings.Contains(string(printed), string(trim(seed))) {
		t.Fatal("seed printed")
	}
	if err := generateAuthSigningKey(out); err == nil || !strings.Contains(err.Error(), "must not exist") {
		t.Fatalf("existing seed overwritten: %v", err)
	}
	if again, _ := os.ReadFile(out); string(again) != string(seed) {
		t.Fatal("seed file changed")
	}
}
