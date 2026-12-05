package secrets

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base32"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/crypto/nacl/box"
)

// Canary values: if either appears in an audit record or log, the test fails.
const (
	canaryPassword = "canary-password-7f3a91"
	canaryNewValue = "canary-rotated-value-55c2"
)

var canarySeed = base32.StdEncoding.EncodeToString([]byte("canary-totp-seed-0001"))

type fakeVault struct {
	mu      sync.Mutex
	values  map[string]string
	tags    map[string]map[string]string
	failGet bool
}

func (v *fakeVault) List(context.Context) ([]VaultEntry, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	var entries []VaultEntry
	for name, tags := range v.tags {
		entries = append(entries, VaultEntry{Name: name, Tags: tags})
	}
	return entries, nil
}

func (v *fakeVault) Get(_ context.Context, name string) (string, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.failGet {
		return "", errors.New("vault down")
	}
	value, ok := v.values[name]
	if !ok {
		return "", ErrVaultNotFound
	}
	return value, nil
}

func (v *fakeVault) Set(_ context.Context, name, value string, tags map[string]string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.values[name], v.tags[name] = value, tags
	return nil
}

func (v *fakeVault) SetTags(_ context.Context, name string, tags map[string]string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.tags[name] = tags
	return nil
}

func startJetStream(t *testing.T) *nats.Conn {
	t.Helper()
	server := os.Getenv("CSL_TEST_NATS")
	if server == "" {
		t.Skip("set CSL_TEST_NATS to a local NATS server binary with JetStream TTL support")
	}
	dir := t.TempDir()
	config := fmt.Sprintf("host: 127.0.0.1\nport: -1\nports_file_dir: %q\njetstream: {store_dir: %q}\n", dir, filepath.Join(dir, "js"))
	configPath := filepath.Join(dir, "server.conf")
	if err := os.WriteFile(configPath, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(server, "-c", configPath)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Signal(os.Interrupt); _ = cmd.Wait() })
	portsPath := filepath.Join(dir, fmt.Sprintf("%s_%d.ports", filepath.Base(server), cmd.Process.Pid))
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		var ports struct {
			Nats []string `json:"nats"`
		}
		if raw, err := os.ReadFile(portsPath); err == nil && json.Unmarshal(raw, &ports) == nil && len(ports.Nats) == 1 {
			conn, err := nats.Connect(ports.Nats[0])
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(conn.Close)
			return conn
		}
	}
	t.Fatal("nats-server did not start")
	return nil
}

type harness struct {
	t       *testing.T
	ctx     context.Context
	conn    *nats.Conn
	state   jetstream.KeyValue
	store   jetstream.KeyValue
	vault   *fakeVault
	service *Service
	logs    *bytes.Buffer
	now     time.Time
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	conn := startJetStream(t)
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	state, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "CSL_STATE", History: 1})
	if err != nil {
		t.Fatal(err)
	}
	store, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "CSL_SECRETS", History: 1, LimitMarkerTTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	vault := &fakeVault{
		values: map[string]string{
			"dev-google-a-password": canaryPassword,
			"dev-google-a-totp":     canarySeed,
			"dev-google-a-sms":      "unused",
		},
		tags: map[string]map[string]string{
			"dev-google-a-password": {"type": "stored", "provider": "google", "account": "a@example.test", "step": "password", "usage": "sign-in password", "collections": "dev-google-a,dev-core"},
			"dev-google-a-totp":     {"type": "totp", "provider": "google", "step": "second-factor", "collections": "dev-google-a"},
			"dev-google-a-sms":      {"type": "received", "channel": "sms", "collections": "dev-google-a"},
			"staging-key":           {"type": "stored", "collections": "staging-core"},
		},
	}
	logs := &bytes.Buffer{}
	h := &harness{t: t, ctx: ctx, conn: conn, state: state, store: store, vault: vault, logs: logs,
		now: time.Unix(59, 0).UTC()}
	service, err := New(state, store, vault, Options{
		Tenant: "vi", PersonIdentity: "laptop-person", Logger: slog.New(slog.NewJSONHandler(logs, nil)),
		Clock: func() time.Time { return h.now },
	})
	if err != nil {
		t.Fatal(err)
	}
	h.service = service
	for name, coordinators := range map[string][]string{"runner": {"lead", "coord"}, "other": nil, "coord": nil, "lead": nil, "gone": nil} {
		h.putState("agent."+name, map[string]any{"role": "worker", "cli": "codex", "machine": "fixture", "coordinators": coordinators})
	}
	h.putState("revoked.gone", map[string]any{"blocked": true})
	return h
}

func (h *harness) putState(key string, value any) {
	body, _ := json.Marshal(value)
	if _, err := h.state.Put(h.ctx, key, body); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) call(caller string, request map[string]any) map[string]any {
	h.t.Helper()
	if _, ok := request["v"]; !ok {
		request["v"] = 1
	}
	body, _ := json.Marshal(request)
	reply := h.service.Handle(h.ctx, caller, body)
	raw, _ := json.Marshal(reply)
	var decoded map[string]any
	_ = json.Unmarshal(raw, &decoded)
	return decoded
}

// assigner holds the role-assigner role from setup.
const assigner = "lead"

func (h *harness) expect(caller string, request map[string]any, code string) map[string]any {
	h.t.Helper()
	reply := h.call(caller, request)
	got, _ := reply["error"].(string)
	if got != code {
		h.t.Fatalf("%s %v: error=%q message=%v, want %q", caller, request["op"], got, reply["message"], code)
	}
	return reply
}

func newKey(t *testing.T) (string, *[32]byte, *[32]byte) {
	public, private, err := box.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(public[:]), public, private
}

func open(t *testing.T, reply map[string]any, public, private *[32]byte) SealedPlaintext {
	t.Helper()
	sealed, _ := base64.StdEncoding.DecodeString(reply["sealed"].(string))
	opened, ok := box.OpenAnonymous(nil, sealed, public, private)
	if !ok {
		t.Fatal("reply does not open")
	}
	var plaintext SealedPlaintext
	if err := json.Unmarshal(opened, &plaintext); err != nil {
		t.Fatal(err)
	}
	return plaintext
}

func (h *harness) setup() {
	h.t.Helper()
	if err := h.service.RefreshIndex(h.ctx); err != nil {
		h.t.Fatal(err)
	}
	h.expect("owner", map[string]any{"op": "admin.role.put", "role": "runner-dev", "grants": []map[string]string{
		{"collection": "dev-google-a", "mode": "use"}, {"collection": "dev-google-a", "mode": "code"},
	}}, "")
	h.expect("owner", map[string]any{"op": "admin.role.put", "role": "codes-only", "coordinator_assignable": true,
		"grants": []map[string]string{{"collection": "dev-google-a", "mode": "code"}}}, "")
	h.expect("owner", map[string]any{"op": "admin.role.put", "role": "core-admin",
		"grants": []map[string]string{{"collection": "dev-core", "mode": "admin"}}}, "")
	h.expect("owner", map[string]any{"op": "admin.role.put", "role": "role-assigner", "assigns_roles": true}, "")
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": assigner, "role": "role-assigner"}, "")
	h.expect(assigner, map[string]any{"op": "admin.assign.add", "identity": "runner", "role": "runner-dev"}, "")
}

func TestServiceGetCodeAndRefusals(t *testing.T) {
	h := newHarness(t)
	pub, public, private := newKey(t)

	// Before the index loads, value requests are unavailable, not unknown.
	h.expect("runner", map[string]any{"op": "get", "secret": "dev-google-a-password", "pub": pub}, ReasonUnavailable)
	h.setup()

	reply := h.expect("runner", map[string]any{"op": "get", "secret": "dev-google-a-password", "pub": pub}, "")
	if strings.Contains(fmt.Sprint(reply), canaryPassword) {
		t.Fatal("get reply carries the value in clear")
	}
	if plaintext := open(t, reply, public, private); plaintext.Value != canaryPassword || plaintext.Pub != pub || plaintext.Secret != "dev-google-a-password" {
		t.Fatalf("get plaintext binding: %+v", plaintext)
	}
	reply = h.expect("runner", map[string]any{"op": "code", "secret": "dev-google-a-totp", "pub": pub}, "")
	code := open(t, reply, public, private)
	if code.Kind != TypeTOTP || len(code.Value) != 6 || code.ExpiresAt != "1970-01-01T00:01:00Z" {
		t.Fatalf("code plaintext: %+v", code)
	}

	list := h.expect("runner", map[string]any{"op": "list"}, "")
	listed := fmt.Sprint(list)
	if strings.Contains(listed, canaryPassword) || strings.Contains(listed, "staging-key") || strings.Contains(listed, "dev-core") {
		t.Fatalf("list leaks a value, an ungranted secret or an ungranted collection: %s", listed)
	}
	if n := len(list["secrets"].([]any)); n != 3 {
		t.Fatalf("list has %d secrets, want 3", n)
	}

	h.expect("runner", map[string]any{"op": "get", "secret": "staging-key", "pub": pub}, ReasonNotAssigned)
	// Unknown names look like ungranted ones to everyone but the owner.
	h.expect("runner", map[string]any{"op": "get", "secret": "no-such", "pub": pub}, ReasonNotAssigned)
	h.expect("owner", map[string]any{"op": "get", "secret": "no-such", "pub": pub}, ReasonUnknownSecret)
	h.expect("runner", map[string]any{"op": "get", "secret": "dev-google-a-totp", "pub": pub}, ReasonWrongType)
	h.expect("runner", map[string]any{"op": "code", "secret": "dev-google-a-password", "pub": pub}, ReasonWrongType)
	h.expect("runner", map[string]any{"op": "code", "secret": "dev-google-a-sms", "pub": pub}, ReasonChannelNotConnected)
	h.expect("runner", map[string]any{"op": "get", "secret": "dev-google-a-password"}, ReasonBadRequest)
	h.expect("runner", map[string]any{"op": "get", "secret": "dev-google-a-password", "pub": "short"}, ReasonBadRequest)
	h.expect("runner", map[string]any{"op": "get", "v": 2}, ReasonBadRequest)
	h.expect("runner", map[string]any{"op": "nope"}, ReasonBadRequest)
	h.expect("gone", map[string]any{"op": "list"}, ReasonRevoked)
	h.expect("stranger", map[string]any{"op": "list"}, ReasonRevoked)

	// Code-only grant: code works, get is wrong_mode.
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "other", "role": "codes-only"}, "")
	h.expect("other", map[string]any{"op": "code", "secret": "dev-google-a-totp", "pub": pub}, "")
	h.expect("other", map[string]any{"op": "get", "secret": "dev-google-a-password", "pub": pub}, ReasonWrongMode)

	// Revocation of the assignment acts at the next request.
	h.expect("owner", map[string]any{"op": "admin.assign.remove", "identity": "other", "role": "codes-only"}, "")
	h.expect("other", map[string]any{"op": "code", "secret": "dev-google-a-totp", "pub": pub}, ReasonNotAssigned)
	// A re-enrolled agent with the same name does not inherit assignments.
	h.putState("agent.runner", map[string]any{"role": "worker", "cli": "codex", "machine": "fixture",
		"coordinators": []string{"lead", "coord"}, "registered_at": h.now.Add(time.Second).Format(time.RFC3339)})
	h.expect("runner", map[string]any{"op": "get", "secret": "dev-google-a-password", "pub": pub}, ReasonNotAssigned)
	h.putState("agent.runner", map[string]any{"role": "worker", "cli": "codex", "machine": "fixture", "coordinators": []string{"lead", "coord"}})
	// Revoking the identity acts at the next request too.
	h.putState("revoked.runner", map[string]any{"blocked": true})
	h.expect("runner", map[string]any{"op": "get", "secret": "dev-google-a-password", "pub": pub}, ReasonRevoked)
	_ = h.state.Delete(h.ctx, "revoked.runner")

	// Expiring assignment.
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "other", "role": "codes-only", "until": "1970-01-01T00:02:00Z"}, "")
	h.expect("other", map[string]any{"op": "code", "secret": "dev-google-a-totp", "pub": pub}, "")
	h.now = time.Unix(120, 0).UTC()
	h.expect("other", map[string]any{"op": "code", "secret": "dev-google-a-totp", "pub": pub}, ReasonNotAssigned)
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "other", "role": "codes-only", "until": "1970-01-01T00:01:00Z"}, ReasonBadRequest)

	// Vault failure is unavailable, never a value or a stack.
	h.vault.failGet = true
	h.expect("runner", map[string]any{"op": "get", "secret": "dev-google-a-password", "pub": pub}, ReasonUnavailable)
	h.vault.failGet = false

	h.assertAuditClean()
}

func TestServiceAdminLimits(t *testing.T) {
	h := newHarness(t)
	h.setup()
	grants := []map[string]string{{"collection": "dev-google-a", "mode": "use"}}
	h.expect("runner", map[string]any{"op": "admin.role.put", "role": "mine", "grants": grants}, ReasonWrongMode)
	h.expect("coord", map[string]any{"op": "admin.role.delete", "role": "runner-dev"}, ReasonWrongMode)
	// A role assigner defines no roles, writes no secrets and never assigns to itself.
	h.expect(assigner, map[string]any{"op": "admin.role.put", "role": "mine", "grants": grants}, ReasonWrongMode)
	h.expect(assigner, map[string]any{"op": "admin.role.delete", "role": "runner-dev"}, ReasonWrongMode)
	h.expect(assigner, map[string]any{"op": "admin.assign.add", "identity": assigner, "role": "runner-dev"}, ReasonWrongMode)
	h.expect(assigner, map[string]any{"op": "admin.put.key", "secret": "dev-x"}, ReasonWrongMode)
	h.expect(assigner, map[string]any{"op": "admin.role.list"}, "")
	// It assigns broad roles to others, but never role-assigner roles.
	h.expect(assigner, map[string]any{"op": "admin.assign.add", "identity": "other", "role": "core-admin"}, "")
	h.expect(assigner, map[string]any{"op": "admin.assign.remove", "identity": "other", "role": "core-admin"}, "")
	h.expect(assigner, map[string]any{"op": "admin.assign.add", "identity": "other", "role": "role-assigner"}, ReasonWrongMode)
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "coord", "role": "role-assigner"}, "")
	h.expect(assigner, map[string]any{"op": "admin.assign.remove", "identity": "coord", "role": "role-assigner"}, ReasonWrongMode)
	h.expect("owner", map[string]any{"op": "admin.assign.remove", "identity": "coord", "role": "role-assigner"}, "")
	// A role-assigner role is never coordinator-assignable.
	h.expect("owner", map[string]any{"op": "admin.role.put", "role": "bad-assigner", "assigns_roles": true, "coordinator_assignable": true}, ReasonBadRequest)
	// Runtime and machine identities get no assigner power from the role.
	h.putState("agent.svc-runtime", map[string]any{"role": "worker", "cli": "none", "machine": "fixture", "kind": "runtime"})
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "svc-runtime", "role": "role-assigner"}, "")
	h.expect("svc-runtime", map[string]any{"op": "admin.role.list"}, ReasonWrongMode)
	h.expect("svc-runtime", map[string]any{"op": "admin.assign.add", "identity": "other", "role": "codes-only"}, ReasonWrongMode)
	h.expect("coord", map[string]any{"op": "admin.role.list"}, ReasonWrongMode)
	h.expect("coord", map[string]any{"op": "admin.reindex"}, ReasonWrongMode)
	// Coordinator: assignable role to its own team only.
	h.expect("coord", map[string]any{"op": "admin.assign.add", "identity": "runner", "role": "runner-dev"}, ReasonWrongMode)
	h.expect("coord", map[string]any{"op": "admin.assign.add", "identity": "other", "role": "codes-only"}, ReasonWrongMode)
	h.putState("agent.coord", map[string]any{"role": "worker", "cli": "codex", "machine": "fixture", "coordinators": []string{"coord"}})
	h.expect("coord", map[string]any{"op": "admin.assign.add", "identity": "coord", "role": "codes-only"}, ReasonWrongMode)
	h.expect("coord", map[string]any{"op": "admin.assign.add", "identity": "runner", "role": "codes-only"}, "")
	h.expect("coord", map[string]any{"op": "admin.assign.list", "identity": "runner"}, "")
	h.expect("coord", map[string]any{"op": "admin.assign.list", "identity": "other"}, ReasonWrongMode)
	h.expect("coord", map[string]any{"op": "admin.assign.list"}, ReasonWrongMode)
	h.expect("coord", map[string]any{"op": "admin.assign.remove", "identity": "runner", "role": "codes-only"}, "")
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "runner", "role": "no-such-role"}, ReasonBadRequest)
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "owner", "role": "runner-dev"}, ReasonBadRequest)
	h.expect("owner", map[string]any{"op": "admin.role.put", "role": "bad", "grants": []map[string]string{{"collection": "x", "mode": "read"}}}, ReasonBadRequest)
	roles := h.expect("owner", map[string]any{"op": "admin.role.list"}, "")
	if len(roles["roles"].(map[string]any)) != 4 {
		t.Fatalf("roles: %v", roles)
	}
	all := h.expect(assigner, map[string]any{"op": "admin.assign.list"}, "")
	if _, ok := all["assignments"].(map[string]any)["runner"]; !ok {
		t.Fatalf("assignments: %v", all)
	}
	// Removing the role takes the power away at the next request.
	h.expect("owner", map[string]any{"op": "admin.assign.remove", "identity": assigner, "role": "role-assigner"}, "")
	h.expect(assigner, map[string]any{"op": "admin.role.list"}, ReasonWrongMode)
	h.expect(assigner, map[string]any{"op": "admin.assign.list"}, ReasonWrongMode)
	h.expect(assigner, map[string]any{"op": "admin.assign.add", "identity": "other", "role": "runner-dev"}, ReasonWrongMode)
	// Deleting a role revokes it at the next request.
	pub, _, _ := newKey(t)
	h.expect("runner", map[string]any{"op": "get", "secret": "dev-google-a-password", "pub": pub}, "")
	h.expect("owner", map[string]any{"op": "admin.role.delete", "role": "runner-dev"}, "")
	h.expect("runner", map[string]any{"op": "get", "secret": "dev-google-a-password", "pub": pub}, ReasonNotAssigned)
	h.assertAuditClean()
}

func sealIngest(t *testing.T, pubIn, secret, value string) string {
	t.Helper()
	raw, _ := base64.StdEncoding.DecodeString(pubIn)
	var key [32]byte
	copy(key[:], raw)
	body, _ := json.Marshal(IngestPlaintext{Secret: secret, PubIn: pubIn, Value: value})
	sealed, err := box.SealAnonymous(nil, body, &key, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(sealed)
}

func TestServiceIngestion(t *testing.T) {
	h := newHarness(t)
	h.setup()
	tags := map[string]string{"type": "stored", "provider": "github", "collections": "dev-core"}
	put := func(caller, op, secret, value string, tags map[string]string, want string) {
		t.Helper()
		key := h.expect(caller, map[string]any{"op": "admin.put.key", "secret": secret}, "")
		pubIn := key["pub_in"].(string)
		request := map[string]any{"op": op, "secret": secret, "pub_in": pubIn, "sealed_in": sealIngest(t, pubIn, secret, value)}
		if tags != nil {
			request["tags"] = tags
		}
		h.expect(caller, request, want)
		if want == "" {
			// The key is single use.
			request["sealed_in"] = sealIngest(t, pubIn, secret, value)
			h.expect(caller, request, ReasonBadRequest)
		}
	}
	// Without any admin grant even the key is refused.
	h.expect("other", map[string]any{"op": "admin.put.key", "secret": "dev-github-review-token"}, ReasonWrongMode)
	put("owner", "admin.put", "dev-github-review-token", canaryNewValue, tags, "")
	if h.vault.values["dev-github-review-token"] != canaryNewValue {
		t.Fatal("put did not reach the vault")
	}
	put("owner", "admin.put", "dev-github-review-token", canaryNewValue, tags, ReasonBadRequest) // exists: use rotate
	put("owner", "admin.rotate", "dev-github-review-token", canaryNewValue+"2", nil, "")
	put("owner", "admin.rotate", "no-such-secret", canaryNewValue, nil, ReasonUnknownSecret)
	put("owner", "admin.put", "dev-bad-totp", "not base32!", map[string]string{"type": "totp", "collections": "dev-core"}, ReasonBadRequest)
	put("owner", "admin.put", "dev-bad-tags", canaryNewValue, map[string]string{"type": "stored", "collections": "dev-core", "secret": "x"}, ReasonBadRequest)

	// A caller with admin mode on dev-core may put there but not elsewhere.
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "other", "role": "core-admin"}, "")
	put("other", "admin.put", "dev-other-token", canaryNewValue, tags, "")
	put("other", "admin.put", "dev-other-token-2", canaryNewValue, map[string]string{"type": "stored", "collections": "dev-core,staging-core"}, ReasonWrongMode)
	h.expect("other", map[string]any{"op": "admin.tag", "secret": "dev-other-token", "tags": map[string]string{"collections": "staging-core"}}, ReasonWrongMode)
	h.expect("other", map[string]any{"op": "admin.tag", "secret": "dev-other-token", "tags": map[string]string{"collections": "dev-core,dev-google-a"}}, ReasonWrongMode)
	h.expect("other", map[string]any{"op": "admin.tag", "secret": "dev-other-token", "tags": map[string]string{"usage": "review token"}}, "")
	if h.vault.tags["dev-other-token"]["usage"] != "review token" || h.vault.tags["dev-other-token"]["provider"] != "github" {
		t.Fatalf("tag did not merge: %v", h.vault.tags["dev-other-token"])
	}
	// Type is immutable: a totp seed must never become gettable.
	h.expect("owner", map[string]any{"op": "admin.tag", "secret": "dev-google-a-totp", "tags": map[string]string{"type": "stored"}}, ReasonBadRequest)
	pubT, _, _ := newKey(t)
	h.expect("runner", map[string]any{"op": "get", "secret": "dev-google-a-totp", "pub": pubT}, ReasonWrongType)
	// A role assigner has no write bypass.
	h.expect(assigner, map[string]any{"op": "admin.put.key", "secret": "dev-lead-token"}, ReasonWrongMode)
	h.expect("other", map[string]any{"op": "admin.tag", "secret": "dev-google-a-password", "tags": tags}, ReasonWrongMode)
	h.expect("owner", map[string]any{"op": "admin.tag", "secret": "dev-other-token", "tags": map[string]string{"collections": "dev-core,dev-google-a"}}, "")
	// The new tag is indexed at once: runner (dev-google-a use) now sees it.
	pub, public, private := newKey(t)
	reply := h.expect("runner", map[string]any{"op": "get", "secret": "dev-other-token", "pub": pub}, "")
	if open(t, reply, public, private).Value != canaryNewValue {
		t.Fatal("tagged secret value mismatch")
	}
	// Provenance tags from consolidation survive a tag merge.
	h.expect("owner", map[string]any{"op": "admin.tag", "secret": "dev-other-token", "tags": map[string]string{"migrated-from": "kv-old/old-name"}}, "")
	h.expect("owner", map[string]any{"op": "admin.tag", "secret": "dev-other-token", "tags": map[string]string{"usage": "still taggable"}}, "")
	// A rotation-locked shared credential: only the owner rotates it or unlocks it.
	h.expect("owner", map[string]any{"op": "admin.tag", "secret": "dev-other-token", "tags": map[string]string{"rotate": "locked"}}, "")
	put("other", "admin.rotate", "dev-other-token", canaryNewValue+"3", nil, ReasonWrongMode)
	h.expect("other", map[string]any{"op": "admin.tag", "secret": "dev-other-token", "tags": map[string]string{"rotate": ""}}, ReasonWrongMode)
	h.expect("owner", map[string]any{"op": "admin.tag", "secret": "dev-other-token", "tags": map[string]string{"rotate": "maybe"}}, ReasonBadRequest)
	if listed := fmt.Sprint(h.expect("runner", map[string]any{"op": "list"}, "")); !strings.Contains(listed, "rotate:locked") {
		t.Fatalf("list does not show the rotation lock: %s", listed)
	}
	put("owner", "admin.rotate", "dev-other-token", canaryNewValue, nil, "")
	// A key for one secret does not open another's put.
	key := h.expect("owner", map[string]any{"op": "admin.put.key", "secret": "dev-one"}, "")
	pubIn := key["pub_in"].(string)
	h.expect("owner", map[string]any{"op": "admin.put", "secret": "dev-two", "tags": tags, "pub_in": pubIn,
		"sealed_in": sealIngest(t, pubIn, "dev-two", canaryNewValue)}, ReasonBadRequest)
	h.assertAuditClean()
}

func TestServiceOverNATS(t *testing.T) {
	h := newHarness(t)
	h.setup()
	if _, err := h.service.Subscribe(h.conn); err != nil {
		t.Fatal(err)
	}
	if err := h.conn.Flush(); err != nil {
		t.Fatal(err)
	}
	pub, public, private := newKey(t)
	body, _ := json.Marshal(map[string]any{"v": 1, "op": "get", "secret": "dev-google-a-password", "pub": pub})
	inbox := "_INBOX.csl.vi.runner." + nats.NewInbox()[len("_INBOX."):]
	sub, err := h.conn.SubscribeSync(inbox)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.conn.PublishRequest("csl.vi.ctl.secrets.runner", inbox, body); err != nil {
		t.Fatal(err)
	}
	msg, err := sub.NextMsg(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var reply map[string]any
	_ = json.Unmarshal(msg.Data, &reply)
	if open(t, reply, public, private).Value != canaryPassword {
		t.Fatal("value mismatch over NATS")
	}
	// A reply inbox that is not the caller's own gets no answer.
	foreign := "_INBOX.csl.vi.other.x1"
	fsub, _ := h.conn.SubscribeSync(foreign)
	_ = h.conn.PublishRequest("csl.vi.ctl.secrets.runner", foreign, body)
	if _, err := fsub.NextMsg(300 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
		t.Fatalf("service answered a foreign inbox: %v", err)
	}
}

// assertAuditClean checks one audit record per request with no value or code
// in records or logs, and that audit keys carry a TTL.
func (h *harness) assertAuditClean() {
	h.t.Helper()
	keys, err := h.store.ListKeysFiltered(h.ctx, "audit.>")
	if err != nil {
		h.t.Fatal(err)
	}
	count, started := 0, 0
	for key := range keys.Keys() {
		entry, err := h.store.Get(h.ctx, key)
		if err != nil {
			h.t.Fatal(err)
		}
		count++
		var record auditRecord
		if err := json.Unmarshal(entry.Value(), &record); err != nil || record.Caller == "" || record.Op == "" || record.Result == "" {
			h.t.Fatalf("bad audit record %s", entry.Value())
		}
		h.assertClean("audit record", entry.Value())
		if record.Result == "started" {
			started++
		}
	}
	if started == 0 {
		h.t.Fatal("no write was audited before it happened")
	}
	if count == 0 {
		h.t.Fatal("no audit records")
	}
	h.assertClean("service log", h.logs.Bytes())
	js, _ := jetstream.New(h.conn)
	stream, err := js.Stream(h.ctx, "KV_CSL_SECRETS")
	if err != nil {
		h.t.Fatal(err)
	}
	last, err := stream.GetLastMsgForSubject(h.ctx, "$KV.CSL_SECRETS.audit.>")
	if err != nil {
		h.t.Fatal(err)
	}
	if last.Header.Get("Nats-TTL") == "" {
		h.t.Fatal("audit record has no TTL")
	}
}

func (h *harness) assertClean(what string, data []byte) {
	h.t.Helper()
	key, params, _ := parseTOTP(canarySeed, TOTPParams{})
	var codes []string
	for _, at := range []int64{59, 60, 120} {
		code, _ := totpCode(key, params, time.Unix(at, 0))
		codes = append(codes, code)
	}
	for _, needle := range []string{canaryPassword, canaryNewValue, canarySeed} {
		if bytes.Contains(data, []byte(needle)) {
			h.t.Fatalf("%s contains a value", what)
		}
	}
	// Codes are short digit runs: match them whole, not inside timestamps.
	for _, code := range codes {
		if regexp.MustCompile(`(^|\D)` + code + `(\D|$)`).Match(data) {
			h.t.Fatalf("%s contains a code", what)
		}
	}
}

type failingAudit struct{ jetstream.KeyValue }

func (f failingAudit) Create(ctx context.Context, key string, value []byte, opts ...jetstream.KVCreateOpt) (uint64, error) {
	if strings.HasPrefix(key, "audit.") {
		return 0, errors.New("audit store down")
	}
	return f.KeyValue.Create(ctx, key, value, opts...)
}

func TestServiceRefusesWritesAndValuesWithoutAudit(t *testing.T) {
	h := newHarness(t)
	h.setup()
	service, err := New(h.state, failingAudit{h.store}, h.vault, Options{Tenant: "vi", Logger: slog.New(slog.NewJSONHandler(h.logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.RefreshIndex(h.ctx); err != nil {
		t.Fatal(err)
	}
	h.service = service
	h.expect("owner", map[string]any{"op": "admin.role.put", "role": "unaudited", "grants": []map[string]string{{"collection": "c", "mode": "use"}}}, ReasonUnavailable)
	if _, err := h.store.Get(h.ctx, "role.unaudited"); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatal("role was written without an audit record")
	}
	pub, _, _ := newKey(t)
	h.expect("runner", map[string]any{"op": "get", "secret": "dev-google-a-password", "pub": pub}, ReasonUnavailable)
}

func TestServiceIdentityKinds(t *testing.T) {
	h := newHarness(t)
	h.putState("agent.hosted-slot", map[string]any{"role": "worker", "cli": "none", "machine": "fixture", "kind": "runtime"})
	h.putState("agent.build-host", map[string]any{"role": "worker", "cli": "none", "machine": "fixture", "kind": "machine"})
	h.putState("agent.laptop-person", map[string]any{"role": "worker", "cli": "none", "machine": "laptop", "kind": "machine"})
	h.putState("agent.runner-fork", map[string]any{"role": "worker", "cli": "codex", "machine": "fixture", "forked_from": "runner"})
	h.setup()
	pub, public, private := newKey(t)

	// Runtime and machine identities use roles like anyone else...
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "hosted-slot", "role": "runner-dev"}, "")
	reply := h.expect("hosted-slot", map[string]any{"op": "get", "secret": "dev-google-a-password", "pub": pub}, "")
	if open(t, reply, public, private).Value != canaryPassword {
		t.Fatal("runtime get value mismatch")
	}
	// ...but never manage anything, even with an admin-mode grant.
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "build-host", "role": "core-admin"}, "")
	for _, op := range []map[string]any{
		{"op": "admin.assign.list", "identity": "build-host"},
		{"op": "admin.put.key", "secret": "dev-x"},
		{"op": "admin.role.list"},
	} {
		h.expect("build-host", op, ReasonWrongMode)
		h.expect("hosted-slot", op, ReasonWrongMode)
	}

	// Forks get no secret roles: refused at assignment, and void if stored anyway.
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "runner-fork", "role": "runner-dev"}, ReasonBadRequest)
	body, _ := json.Marshal(Assignments{Roles: []Assignment{{Role: "runner-dev", CreatedAt: h.now}}})
	if _, err := h.store.Put(h.ctx, "assign.runner-fork", body); err != nil {
		t.Fatal(err)
	}
	h.expect("runner-fork", map[string]any{"op": "get", "secret": "dev-google-a-password", "pub": pub}, ReasonNotAssigned)
	if listed := h.expect("runner-fork", map[string]any{"op": "list"}, ""); len(listed["secrets"].([]any)) != 0 {
		t.Fatalf("fork lists secrets: %v", listed)
	}

	// The person identity is refused everything today and holds no roles.
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "laptop-person", "role": "runner-dev"}, ReasonBadRequest)
	h.expect("laptop-person", map[string]any{"op": "list"}, ReasonWrongMode)
	h.expect("laptop-person", map[string]any{"op": "code", "secret": "dev-google-a-totp", "pub": pub}, ReasonWrongMode)

	// Assignments go only to enrolled identities.
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "not-enrolled", "role": "runner-dev"}, ReasonBadRequest)
	h.assertAuditClean()
}

func TestServiceLoginCodex(t *testing.T) {
	h := newHarness(t)
	h.putState("agent.laptop-person", map[string]any{"role": "worker", "cli": "none", "machine": "laptop", "kind": "machine"})
	h.setup()
	if _, err := h.service.Subscribe(h.conn); err != nil {
		t.Fatal(err)
	}
	const code = "ABCD-12345"
	forwarded := make(chan approverRequest, 4)
	approver, err := h.conn.Subscribe("csl.vi.approve.codex", func(msg *nats.Msg) {
		var request approverRequest
		_ = json.Unmarshal(msg.Data, &request)
		forwarded <- request
		_ = msg.Respond([]byte(`{"state":"approved","message":"device approved\nfor runner","attempt_id":"` + request.Attempt + `"}`))
	})
	if err != nil {
		t.Fatal(err)
	}
	h.expect("owner", map[string]any{"op": "admin.role.put", "role": "codex-approve", "grants": []map[string]string{{"collection": "codex-login", "mode": "use"}}}, "")
	h.expect("owner", map[string]any{"op": "admin.role.put", "role": "codex-code-only", "grants": []map[string]string{{"collection": "codex-login", "mode": "code"}}}, "")
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "runner", "role": "codex-approve"}, "")
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "coord", "role": "codex-code-only"}, "")

	result := func(caller, id string) LoginResult {
		t.Helper()
		sub, err := h.conn.SubscribeSync("_INBOX.csl.vi." + caller + ".secrets." + id)
		if err != nil {
			t.Fatal(err)
		}
		_ = h.conn.Flush()
		reply := h.expect(caller, map[string]any{"op": "login.codex", "code": code, "request_id": id}, "")
		if reply["pending"] != true || reply["request_id"] != id {
			t.Fatalf("pending reply: %v", reply)
		}
		msg, err := sub.NextMsg(5 * time.Second)
		if err != nil {
			t.Fatal(err)
		}
		var got LoginResult
		if err := json.Unmarshal(msg.Data, &got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	got := result("runner", "req-0001")
	if got.State != "approved" || got.RequestID != "req-0001" || strings.ContainsAny(got.Message, "\n") {
		t.Fatalf("result: %+v", got)
	}
	if request := <-forwarded; request.Target != "runner" || request.Code != code || request.RequestID != "req-0001" {
		t.Fatalf("forwarded: %+v", request)
	}

	// Refusals.
	h.expect("runner", map[string]any{"op": "login.codex", "code": "abcd-12345", "request_id": "req-0002"}, ReasonBadRequest)
	h.expect("runner", map[string]any{"op": "login.codex", "code": code, "request_id": "bad.id"}, ReasonBadRequest)
	h.expect("other", map[string]any{"op": "login.codex", "code": code, "request_id": "req-0003"}, ReasonNotAssigned)
	h.expect("coord", map[string]any{"op": "login.codex", "code": code, "request_id": "req-0004"}, ReasonWrongMode)
	h.expect(assigner, map[string]any{"op": "login.codex", "code": code, "request_id": "req-0005"}, ReasonNotAssigned)
	h.expect("laptop-person", map[string]any{"op": "login.codex", "code": code, "request_id": "req-0006"}, ReasonWrongMode)

	// No approver within the timeout: the result is failed.
	_ = approver.Unsubscribe()
	h.service.opts.ApproverTimeout = 300 * time.Millisecond
	if got := result("runner", "req-0007"); got.State != "failed" {
		t.Fatalf("timeout result: %+v", got)
	}

	// The device code never reaches audit or logs.
	time.Sleep(100 * time.Millisecond)
	keys, _ := h.store.ListKeysFiltered(h.ctx, "audit.>")
	results := 0
	for key := range keys.Keys() {
		entry, _ := h.store.Get(h.ctx, key)
		if bytes.Contains(entry.Value(), []byte(code)) {
			t.Fatal("audit record holds the device code")
		}
		if bytes.Contains(entry.Value(), []byte("login.codex.result")) {
			results++
		}
	}
	if results != 2 {
		t.Fatalf("want 2 login result audit records, got %d", results)
	}
	if bytes.Contains(h.logs.Bytes(), []byte(code)) {
		t.Fatal("service log holds the device code")
	}
	h.assertAuditClean()
}

func TestServiceTagKeepsLegacyTags(t *testing.T) {
	h := newHarness(t)
	h.vault.tags["dev-google-a-password"]["file-encoding"] = "utf-8"
	h.setup()
	// A supported change succeeds and the legacy tag is kept.
	h.expect("owner", map[string]any{"op": "admin.tag", "secret": "dev-google-a-password", "tags": map[string]string{"account": "b@example.test"}}, "")
	tags := h.vault.tags["dev-google-a-password"]
	if tags["account"] != "b@example.test" || tags["file-encoding"] != "utf-8" {
		t.Fatalf("tags: %v", tags)
	}
	// A request still cannot set an unsupported tag, but may remove a legacy one.
	h.expect("owner", map[string]any{"op": "admin.tag", "secret": "dev-google-a-password", "tags": map[string]string{"file-encoding": "latin-1"}}, ReasonBadRequest)
	h.expect("owner", map[string]any{"op": "admin.tag", "secret": "dev-google-a-password", "tags": map[string]string{"file-encoding": ""}}, "")
	if _, ok := h.vault.tags["dev-google-a-password"]["file-encoding"]; ok {
		t.Fatal("legacy tag not removed")
	}
	h.assertAuditClean()
}

type fakeAlerter struct{ sent chan [2]string }

func (a fakeAlerter) Alert(_ context.Context, subject, body string) error {
	a.sent <- [2]string{subject, body}
	return nil
}

func TestServiceLoginCodexPersonNotice(t *testing.T) {
	h := newHarness(t)
	h.service.opts.CodexPersonHint = "ssh -L 9222:localhost:9222 approver"
	alerts := fakeAlerter{sent: make(chan [2]string, 4)}
	h.service.opts.Alerter = alerts
	h.putState("agent.codex-approver", map[string]any{"role": "worker", "cli": "none", "machine": "approver", "kind": "machine"})
	h.setup()
	if _, err := h.service.Subscribe(h.conn); err != nil {
		t.Fatal(err)
	}
	notice := func(caller string, fields map[string]any) map[string]any {
		fields["op"] = "login.codex.notice"
		return h.call(caller, fields)
	}
	replies := make(chan []string, 1)
	release := make(chan struct{})
	approver, err := h.conn.Subscribe("csl.vi.approve.codex", func(msg *nats.Msg) {
		var request approverRequest
		_ = json.Unmarshal(msg.Data, &request)
		id := request.RequestID
		got := []string{}
		for _, try := range []struct {
			caller string
			fields map[string]any
		}{
			{"runner", map[string]any{"request_id": id, "attempt_id": request.Attempt, "page": "cloudflare", "wait_seconds": 60}},
			{"codex-approver", map[string]any{"request_id": "req-unknown", "attempt_id": request.Attempt, "page": "cloudflare", "wait_seconds": 60}},
			{"codex-approver", map[string]any{"request_id": id, "attempt_id": request.Attempt, "page": "Bad Page!", "wait_seconds": 60}},
			{"codex-approver", map[string]any{"request_id": id, "page": "cloudflare", "wait_seconds": 60}},
			{"codex-approver", map[string]any{"request_id": id, "attempt_id": request.Attempt, "page": "cloudflare", "account": "dev7@example.test", "wait_seconds": 600}},
			{"codex-approver", map[string]any{"request_id": id, "attempt_id": request.Attempt, "page": "cloudflare", "account": "dev7@example.test", "wait_seconds": 300}},
		} {
			reply := notice(try.caller, try.fields)
			code, _ := reply["error"].(string)
			got = append(got, code)
		}
		replies <- got
		<-release
		_ = msg.Respond([]byte(`{"state":"approved","message":"approved","attempt_id":"` + request.Attempt + `"}`))
	})
	if err != nil {
		t.Fatal(err)
	}
	defer approver.Unsubscribe()
	h.expect("owner", map[string]any{"op": "admin.role.put", "role": "codex-approve", "grants": []map[string]string{{"collection": "codex-login", "mode": "use"}}}, "")
	h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": "runner", "role": "codex-approve"}, "")
	sub, err := h.conn.SubscribeSync("_INBOX.csl.vi.runner.secrets.req-p001")
	if err != nil {
		t.Fatal(err)
	}
	_ = h.conn.Flush()
	h.expect("runner", map[string]any{"op": "login.codex", "code": "ABCD-12345", "request_id": "req-p001"}, "")
	if got := <-replies; !slices.Equal(got, []string{ReasonWrongMode, ReasonBadRequest, ReasonBadRequest, ReasonBadRequest, "", ""}) {
		t.Fatalf("notice replies: %v", got)
	}
	var msg *nats.Msg
	for _, wait := range []int{600, 300} {
		msg, err = sub.NextMsg(5 * time.Second)
		if err != nil {
			t.Fatal(err)
		}
		var forwarded PersonNotice
		if err := json.Unmarshal(msg.Data, &forwarded); err != nil {
			t.Fatal(err)
		}
		// Only the target's registry coordinators are named; "other" never is.
		if forwarded.State != "person_wait" || forwarded.Page != "cloudflare" || forwarded.Account != "dev7@example.test" ||
			forwarded.WaitSeconds != wait || forwarded.Hint != h.service.opts.CodexPersonHint ||
			!slices.Equal(forwarded.Coordinators, []string{"lead", "coord"}) {
			t.Fatalf("notice: %+v", forwarded)
		}
	}
	// One email per attempt, naming agent, reason, request id and deadline;
	// never the code, its hash, the hint, the account or a link.
	alert := <-alerts.sent
	want := "Agent runner is blocked: Codex login needs a person (cloudflare check).\nRequest id: req-p001\n" +
		"Deadline: " + h.now.Add(600*time.Second).Format("2006-01-02 15:04 UTC") + "\nGo to that agent's session for the code.\n"
	if alert[0] != "CSL: agent runner is blocked" || alert[1] != want {
		t.Fatalf("alert: %q", alert)
	}
	for _, leak := range []string{"ABCD-12345", codeRef("ABCD-12345"), "ssh", "dev7", "http"} {
		if strings.Contains(alert[0]+alert[1], leak) {
			t.Fatalf("alert leaks %q", leak)
		}
	}
	select {
	case extra := <-alerts.sent:
		t.Fatalf("second alert for one attempt: %q", extra)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	msg, err = sub.NextMsg(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var result LoginResult
	if err := json.Unmarshal(msg.Data, &result); err != nil || result.State != "approved" {
		t.Fatalf("result: %s", msg.Data)
	}
	if extra, err := sub.NextMsg(200 * time.Millisecond); err == nil {
		t.Fatalf("unexpected extra message: %s", extra.Data)
	}
	// After the login ends, a late notice is refused.
	time.Sleep(50 * time.Millisecond)
	if reply := notice("codex-approver", map[string]any{"request_id": "req-p001", "attempt_id": strings.Repeat("a", 32), "page": "cloudflare", "wait_seconds": 60}); reply["error"] != ReasonBadRequest {
		t.Fatalf("late notice: %v", reply)
	}
	h.assertAuditClean()
}

func TestServiceLoginCodexRequestIDIsolation(t *testing.T) {
	h := newHarness(t)
	h.putState("agent.codex-approver", map[string]any{"role": "worker", "cli": "none", "machine": "approver", "kind": "machine"})
	h.setup()
	if _, err := h.service.Subscribe(h.conn); err != nil {
		t.Fatal(err)
	}
	type forward struct {
		request approverRequest
		answer  chan string
	}
	forwards := make(chan forward, 4)
	approver, err := h.conn.Subscribe("csl.vi.approve.codex", func(msg *nats.Msg) {
		var request approverRequest
		_ = json.Unmarshal(msg.Data, &request)
		f := forward{request, make(chan string, 1)}
		forwards <- f
		_ = msg.Respond([]byte(<-f.answer))
	})
	if err != nil {
		t.Fatal(err)
	}
	defer approver.Unsubscribe()
	h.expect("owner", map[string]any{"op": "admin.role.put", "role": "codex-approve", "grants": []map[string]string{{"collection": "codex-login", "mode": "use"}}}, "")
	for _, identity := range []string{"runner", "other"} {
		h.expect("owner", map[string]any{"op": "admin.assign.add", "identity": identity, "role": "codex-approve"}, "")
	}
	notice := func(id, attempt string) any {
		return h.call("codex-approver", map[string]any{"op": "login.codex.notice", "request_id": id, "attempt_id": attempt, "page": "cloudflare", "wait_seconds": 60})["error"]
	}
	runnerInbox, _ := h.conn.SubscribeSync("_INBOX.csl.vi.runner.secrets.req-same1")
	otherInbox, _ := h.conn.SubscribeSync("_INBOX.csl.vi.other.secrets.req-same1")
	_ = h.conn.Flush()

	// First attempt.
	h.expect("runner", map[string]any{"op": "login.codex", "code": "ABCD-12345", "request_id": "req-same1"}, "")
	first := <-forwards
	if first.request.Target != "runner" || !attemptID.MatchString(first.request.Attempt) {
		t.Fatalf("forward: %+v", first.request)
	}
	// The same caller id is refused while pending, from anyone.
	h.expect("other", map[string]any{"op": "login.codex", "code": "ABCD-12345", "request_id": "req-same1"}, ReasonBadRequest)
	h.expect("runner", map[string]any{"op": "login.codex", "code": "ABCD-12345", "request_id": "req-same1"}, ReasonBadRequest)
	if got := notice("req-same1", first.request.Attempt); got != nil {
		t.Fatalf("notice: %v", got)
	}
	if _, err := runnerInbox.NextMsg(5 * time.Second); err != nil {
		t.Fatalf("runner missed its notice: %v", err)
	}
	if msg, err := otherInbox.NextMsg(300 * time.Millisecond); err == nil {
		t.Fatalf("notice crossed to other: %s", msg.Data)
	}
	// A reply for another attempt is not accepted.
	first.answer <- `{"state":"approved","message":"approved","attempt_id":"` + strings.Repeat("b", 32) + `"}`
	msg, err := runnerInbox.NextMsg(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var result LoginResult
	if json.Unmarshal(msg.Data, &result); result.State != "failed" {
		t.Fatalf("mismatched reply accepted: %s", msg.Data)
	}
	time.Sleep(50 * time.Millisecond)

	// A delayed notice after cleanup is dropped.
	if got := notice("req-same1", first.request.Attempt); got != ReasonBadRequest {
		t.Fatalf("delayed notice after cleanup: %v", got)
	}
	// A new attempt reusing the caller id gets a new attempt id; the old
	// attempt's late notice never reaches it.
	h.expect("other", map[string]any{"op": "login.codex", "code": "ABCD-12345", "request_id": "req-same1"}, "")
	second := <-forwards
	if second.request.Attempt == first.request.Attempt || second.request.Target != "other" {
		t.Fatalf("second forward: %+v", second.request)
	}
	if got := notice("req-same1", first.request.Attempt); got != ReasonBadRequest {
		t.Fatalf("stale notice routed to the new attempt: %v", got)
	}
	if msg, err := otherInbox.NextMsg(300 * time.Millisecond); err == nil {
		t.Fatalf("stale notice reached the new caller: %s", msg.Data)
	}
	if got := notice("req-same1", second.request.Attempt); got != nil {
		t.Fatalf("notice for the open attempt: %v", got)
	}
	if _, err := otherInbox.NextMsg(5 * time.Second); err != nil {
		t.Fatalf("other missed its notice: %v", err)
	}
	second.answer <- `{"state":"failed","message":"stopped","attempt_id":"` + second.request.Attempt + `"}`
	if _, err := otherInbox.NextMsg(5 * time.Second); err != nil {
		t.Fatalf("other missed its result: %v", err)
	}
	h.assertAuditClean()
}

func TestNoticeCoordinatorsFromRegistry(t *testing.T) {
	h := newHarness(t)
	h.putState("agent.wide", map[string]any{"role": "worker", "cli": "codex", "machine": "fixture",
		"coordinators": []string{"wide", "Bad Name", "a1", "a1", "b2", "c3", "d4", "e5"}})
	for target, want := range map[string][]string{"wide": {"a1", "b2", "c3", "d4"}, "runner": {"lead", "coord"}, "other": {}} {
		got, err := h.service.noticeCoordinators(h.ctx, target)
		if err != nil || !slices.Equal(got, want) || got == nil {
			t.Fatalf("%s: %v %v", target, got, err)
		}
	}
	if _, err := h.service.noticeCoordinators(h.ctx, "gone"); err == nil {
		t.Fatal("revoked target resolved")
	}
}
