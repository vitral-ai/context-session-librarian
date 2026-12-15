package control

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"
)

func TestOperatorMode(t *testing.T) {
	// All operator-mode subtests share one broker and context. Leave time for
	// the entire suite under the hosted race detector.
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	broker := localBroker(t)
	url, account := broker.url, broker.account
	public, err := account.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	control := fixtureConnect(t, url, "csl-control", fixtureCredentials(t, account, "csl-control", nil, nil))
	js, err := jetstream.New(control)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "CSL_MSG", Subjects: []string{"csl.vi.agent.*.inbox"}, Storage: jetstream.FileStorage,
		MaxAge: messageAge, Duplicates: 2 * time.Minute, MaxMsgSize: 1024 * 1024,
	}); err != nil {
		t.Fatal(err)
	}
	archiveStream, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: hubArchiveName, Subjects: []string{"csl.vi.archive.>"}, Storage: jetstream.FileStorage,
		Discard: jetstream.DiscardNew, MaxBytes: 2048, MaxMsgSize: 1024 * 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: "CSL_STATE", History: 1, LimitMarkerTTL: time.Minute,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: "CSL_FILES", TTL: messageAge}); err != nil {
		t.Fatal(err)
	}
	sys := fixtureConnect(t, url, "fixture-sys", fixtureCredentials(t, broker.system, "fixture-sys", nil, nil))
	provisioner := Provisioner{
		Operator: broker.operator, System: sys, Directory: t.TempDir(),
		ConnectTenant: func(path string) (*nats.Conn, error) {
			return nats.Connect(url, nats.UserCredentials(path))
		},
	}
	auditPath := filepath.Join(t.TempDir(), "audit.jsonl")
	auditFile, err := os.OpenFile(auditPath, os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer auditFile.Close()
	service, err := Open(ctx, control, Config{
		Logger:        slog.New(slog.NewJSONHandler(auditFile, nil)),
		CreateTenant:  provisioner.Create,
		OwnerDelegate: "comms-orchestrator",
		Tenant:        "vi", Account: public, Signer: account, Domains: []string{"fixture"},
		Upgrade: "csl self-upgrade",
		RevokeUsers: func(ctx context.Context, keys []string, at time.Time) error {
			for _, key := range keys {
				broker.claims.RevokeAt(key, at)
			}
			return pushFixtureAccount(ctx, sys, broker.operator, broker.claims)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	readGate := &conversationReadGate{
		KeyValue: service.state, started: make(chan struct{}, 2), release: make(chan struct{}),
		filters: []string{"message.*"},
	}
	service.config.CommsJoinConn = fixtureConnect(t, url, "fixture-join-control",
		fixtureCredentials(t, account, "fixture-join-control",
			[]string{"_INBOX.csl.vi.csl-control.comms.join.*.>"},
			[]string{"csl.vi.comms.join.*"}))
	deliveryGate := &conversationReadGate{
		KeyValue: readGate, started: make(chan struct{}, 1), release: make(chan struct{}),
		filters: []string{"message.*", "msg.*"},
	}
	statusGate := &conversationReadGate{
		KeyValue: deliveryGate, started: make(chan struct{}, 1), release: make(chan struct{}),
		filters: []string{"agent.*", "revoked.*", "credential.*.*", "session.*", "native-window.*.*"},
	}
	fleetGate := &conversationReadGate{
		KeyValue: statusGate, started: make(chan struct{}, 1), release: make(chan struct{}, 1),
		filters: []string{"session.*.*"},
	}
	service.state = fleetGate
	if _, err := service.Subscribe(); err != nil {
		t.Fatal(err)
	}
	owner := fixtureConnect(t, url, "owner", fixtureCredentials(t, account, "owner",
		[]string{"csl.vi.ctl.admin.owner"}, []string{"_INBOX.csl.vi.owner.>"}))
	admin := func(request map[string]any) []byte {
		result := fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner", request)
		assertResponseCode(t, result, "")
		return result
	}
	admin(map[string]any{"action": "versions", "minimum": "1.2.0", "recommended": "1.3.0"})
	register := func(name, role string, opts ...nats.Option) *nats.Conn {
		result := admin(map[string]any{"action": "register", "name": name, "role": role, "cli": "codex", "machine": "fixture"})
		var cred credentials
		if json.Unmarshal(result, &cred) != nil || cred.JWT == "" || cred.Seed == "" {
			t.Fatal("registration did not return credentials")
		}
		return fixtureConnect(t, url, name, cred, opts...)
	}
	violations := make(chan error, 4)
	sender := register("sender", "orchestrator", nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
		violations <- err
	}))
	peer := register("worker-a", "worker")
	revoked := make(chan struct{})
	third := register("worker-b", "worker", nats.NoReconnect(), nats.ClosedHandler(func(_ *nats.Conn) { close(revoked) }))
	t.Run("DeliverySnapshot", func(t *testing.T) {
		id, removed, added := randomID(), randomID(), randomID()
		template := messageRecord{
			Envelope:   Envelope{Kind: "message", From: "sender", To: "worker-a"},
			AcceptedAt: time.Now().UTC(), Sequence: 1,
		}
		put := func(id string, sequence, revision uint64) {
			t.Helper()
			record := template
			record.Envelope.ID, record.Sequence = id, sequence
			if _, err := service.writeExpiring(ctx, "message."+id, record, revision, messageAge); err != nil {
				t.Fatal(err)
			}
			if err := service.ensureMessageState(ctx, record); err != nil {
				t.Fatal(err)
			}
		}
		put(id, 1, 0)
		put(removed, 1, 0)
		t.Cleanup(func() {
			for _, id := range []string{id, removed, added} {
				for _, prefix := range []string{"message.", "msg."} {
					if err := service.state.Delete(ctx, prefix+id); err != nil {
						t.Error(err)
					}
				}
			}
		})

		snapshot, err := service.collectDeliverySnapshot(ctx)
		if err != nil || snapshot == nil || len(snapshot.messages) != 2 || len(snapshot.receipts) != 2 {
			t.Fatalf("initial snapshot: %v", err)
		}
		put(id, 2, snapshot.messages[id].revision)
		put(added, 3, 0)
		if err := service.state.Delete(ctx, "message."+removed); err != nil {
			t.Fatal(err)
		}

		// A real receipt must finish while the next tick is held at the
		// beginning of its retained-state scan.
		tickCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		deliveryGate.enabled.Store(true)
		defer deliveryGate.enabled.Store(false)
		done := make(chan error, 1)
		go func() { done <- service.deliveryTick(tickCtx) }()
		select {
		case <-deliveryGate.started:
		case <-tickCtx.Done():
			t.Fatal("delivery tick did not enter the snapshot")
		}
		assertResponseCode(t, fixtureRequest(t, tickCtx, peer, "csl.vi.ctl.receipt.worker-a",
			map[string]string{"id": id, "state": "acked"}), "")
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("stopping gated tick: %v", err)
		}
		service.mu.Lock()
		defer service.mu.Unlock()
		entries, err := service.deliveryEntries(ctx, snapshot)
		if err != nil || len(entries) != 2 || snapshot.messages[id].record.Sequence != 2 ||
			snapshot.messages[added].record.Sequence != 3 || snapshot.messages[removed].revision != 0 {
			t.Fatalf("message changes missed by snapshot refresh: %+v, %v", entries, err)
		}
		var receipt messageState
		err = service.visitQueuedReceipts(ctx, snapshot, map[string]messageRecord{id: snapshot.messages[id].record},
			func(entry jetstream.KeyValueEntry) error { return json.Unmarshal(entry.Value(), &receipt) })
		if err != nil || receipt.State != "acked" {
			t.Fatalf("receipt change missed by snapshot refresh: %+v, %v", receipt, err)
		}
	})
	t.Run("ConversationReadIsolation", func(t *testing.T) {
		readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		id := stableID("conversation-read-isolation")
		record := messageRecord{
			Envelope:   Envelope{ID: id, Kind: "message", From: "sender", To: "worker-a"},
			AcceptedAt: time.Now().UTC(), Sequence: 1,
		}
		if _, err := service.writeExpiring(readCtx, "message."+id, record, 0, messageAge); err != nil {
			t.Fatal(err)
		}
		if err := service.ensureMessageState(readCtx, record); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			for _, key := range []string{"message." + id, "msg." + id, "revoked.worker-a"} {
				if err := service.state.Delete(ctx, key); err != nil {
					t.Error(err)
				}
			}
		})
		readGate.enabled.Store(true)
		defer func() {
			if readGate.enabled.Swap(false) {
				close(readGate.release)
			}
		}()
		request := []byte(`{"with":"sender"}`)
		type result struct {
			msg *nats.Msg
			err error
		}
		replies := make(chan result, 2)
		for _, verb := range []string{"unread", "history"} {
			go func() {
				msg, err := peer.RequestWithContext(readCtx, "csl.vi.ctl."+verb+".worker-a", request)
				replies <- result{msg, err}
			}()
		}
		for range 2 {
			select {
			case <-readGate.started:
			case <-readCtx.Done():
				t.Fatal("the two conversation reads did not enter their scans")
			}
		}
		assertResponseCode(t, fixtureRequest(t, readCtx, peer, "csl.vi.ctl.unread.worker-a",
			map[string]string{"with": "sender"}), "busy")
		assertResponseCode(t, fixtureRequest(t, readCtx, peer, "csl.vi.ctl.receipt.worker-a",
			map[string]string{"id": id, "state": "acked"}), "")
		service.mu.Lock()
		_, err := service.writeExpiring(readCtx, "revoked.worker-a", revocation{Blocked: true}, 0, messageAge)
		service.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		readGate.enabled.Store(false)
		close(readGate.release)
		for range 2 {
			reply := <-replies
			if reply.err != nil {
				t.Fatal(reply.err)
			}
			assertResponseCode(t, reply.msg.Data, "forbidden")
		}
	})
	// A runtime identity: cli none, no delivery, no mailbox consumer, no coordinators.
	if raw := admin(map[string]any{"action": "register", "name": "uxv-slot-1", "role": "worker", "cli": "none",
		"machine": "github", "kind": "runtime"}); !strings.Contains(string(raw), `"jwt"`) {
		t.Fatalf("runtime registration returned no credential: %s", raw)
	}
	if record, _, err := readState[Agent](ctx, service.state, "agent.uxv-slot-1"); err != nil ||
		record.Kind != KindRuntime || record.Delivery != "" || record.CLI != "none" {
		t.Fatalf("runtime record: %+v %v", record, err)
	}
	if _, err := service.stream.Consumer(ctx, "agent-uxv-slot-1"); !errors.Is(err, jetstream.ErrConsumerNotFound) {
		t.Fatalf("runtime got a mailbox consumer: %v", err)
	}
	t.Run("RuntimeOIDCExchange", func(t *testing.T) {
		now := time.Now().Truncate(time.Second)
		issuer := newFakeIssuer(t)
		authAccount, _ := nkeys.CreateAccount()
		defer authAccount.Wipe()
		callout := CalloutConfig{Issuer: authAccount, Verifier: issuer.verifier(now), replays: &replayGuard{}}
		binding := map[string]any{"repository": "vitral-ai/uxv", "environment": "dev",
			"job_workflow_ref": "vitral-ai/uxv/.github/workflows/slot.yml@refs/heads/main", "audience": "csl-vi",
			"repository_id": "1001", "repository_owner_id": "2002"}
		exchange := func(token string) (*jwt.AuthorizationResponseClaims, string) {
			t.Helper()
			client, _ := nkeys.CreateUser()
			defer client.Wipe()
			clientKey, _ := client.PublicKey()
			request := jwt.NewAuthorizationRequestClaims("server-key")
			request.UserNkey = clientKey
			request.Server = jwt.ServerID{ID: "server-id", Name: "fixture"}
			request.ConnectOptions.Token = token
			server, _ := nkeys.CreateServer()
			defer server.Wipe()
			encoded, err := request.Encode(server)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := service.authorize(ctx, callout, []byte(encoded))
			if err != nil {
				t.Fatal(err)
			}
			response, err := jwt.DecodeAuthorizationResponseClaims(string(raw))
			if err != nil {
				t.Fatal(err)
			}
			authKey, _ := authAccount.PublicKey()
			if response.Issuer != authKey || response.Subject != clientKey || response.Audience != "server-id" {
				t.Fatalf("response is not addressed to this client and server: %+v", response)
			}
			return response, clientKey
		}
		refused := func(label, token string) {
			t.Helper()
			if response, _ := exchange(token); response.Jwt != "" || response.Error == "" {
				t.Fatalf("%s was exchanged for a credential", label)
			}
		}
		good := issuer.sign(t, issuer.kid, githubTokenClaims(now))
		refused("no binding", "uxv-slot-1:"+good)
		assertResponseCode(t, fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner",
			map[string]any{"action": "runtime-binding", "name": "worker-a", "binding": binding}), "invalid")
		bad := maps.Clone(binding)
		bad["job_workflow_ref"] = "other/repo/.github/workflows/x.yml@refs/heads/main"
		assertResponseCode(t, fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner",
			map[string]any{"action": "runtime-binding", "name": "uxv-slot-1", "binding": bad}), "invalid")
		admin(map[string]any{"action": "runtime-binding", "name": "uxv-slot-1", "binding": binding})

		response, clientKey := exchange("uxv-slot-1:" + good)
		if response.Error != "" || response.Jwt == "" {
			t.Fatalf("bound workflow was refused: %q", response.Error)
		}
		user, err := jwt.DecodeUserClaims(response.Jwt)
		if err != nil {
			t.Fatal(err)
		}
		if user.Subject != clientKey || user.Name != "uxv-slot-1" || user.Audience != public ||
			user.Expires < now.Add(time.Hour).Unix() || user.Expires > now.Add(time.Hour+5*time.Second).Unix() ||
			!slices.Equal(user.Tags, jwt.TagList{"role:worker", "cli:none", "machine:github", "kind:runtime"}) ||
			!slices.Equal(user.Pub.Allow, jwt.StringList{"csl.vi.ctl.*.uxv-slot-1"}) ||
			!slices.Equal(user.Sub.Allow, jwt.StringList{"_INBOX.csl.vi.uxv-slot-1.>"}) {
			t.Fatalf("runtime credential: %+v", user)
		}
		refused("replayed token", "uxv-slot-1:"+good)
		renamed := githubTokenClaims(now)
		renamed["repository_id"] = "9999"
		refused("re-created repository", "uxv-slot-1:"+issuer.sign(t, issuer.kid, renamed))
		other := githubTokenClaims(now)
		other["environment"] = "prod"
		refused("other environment", "uxv-slot-1:"+issuer.sign(t, issuer.kid, other))
		other = githubTokenClaims(now)
		other["aud"] = "something-else"
		refused("other audience", "uxv-slot-1:"+issuer.sign(t, issuer.kid, other))
		refused("conversation agent", "worker-a:"+good)
		refused("no runtime name", good)
		refused("unknown runtime", "uxv-slot-9:"+good)
		if err := writeState(ctx, service.state, "revoked.uxv-slot-1", revocation{Blocked: true}, 0); err != nil {
			t.Fatal(err)
		}
		refused("revoked runtime", "uxv-slot-1:"+issuer.sign(t, issuer.kid, githubTokenClaims(now)))
		if err := service.state.Delete(ctx, "revoked.uxv-slot-1"); err != nil {
			t.Fatal(err)
		}
		client, _ := nkeys.CreateUser()
		clientKey, _ = client.PublicKey()
		forged := jwt.NewAuthorizationRequestClaims("server-key")
		forged.UserNkey, forged.Server = clientKey, jwt.ServerID{ID: "server-id"}
		forged.ConnectOptions.Token = "uxv-slot-1:" + issuer.sign(t, issuer.kid, githubTokenClaims(now))
		notServer, _ := nkeys.CreateAccount()
		encoded, _ := forged.Encode(notServer)
		if _, err := service.authorize(ctx, callout, []byte(encoded)); err == nil {
			t.Fatal("authorization request not signed by a server was answered")
		}
		admin(map[string]any{"action": "runtime-binding", "name": "uxv-slot-1"})
		refused("deleted binding", "uxv-slot-1:"+issuer.sign(t, issuer.kid, githubTokenClaims(now)))
	})
	// Non-conversation identities: a runtime cannot renew (or use any control verb);
	// a machine identity may only renew its own credential.
	if _, err := service.control(ctx, "uxv-slot-1", "renew", []byte(`{}`)); err == nil {
		t.Fatal("runtime renewed its credential")
	}
	// The person identity: the laptop makes its own key; control signs only the public key.
	laptopKey, _ := nkeys.CreateUser()
	laptopPublic, _ := laptopKey.PublicKey()
	assertResponseCode(t, fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner", map[string]any{"action": "register",
		"name": "uxv-slot-3", "role": "worker", "cli": "none", "machine": "github", "kind": "runtime", "public_key": laptopPublic}), "invalid")
	assertResponseCode(t, fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner", map[string]any{"action": "register",
		"name": "person-luis", "role": "worker", "cli": "none", "machine": "laptop", "kind": "machine", "public_key": "not-a-key"}), "invalid")
	var person credentials
	if err := json.Unmarshal(admin(map[string]any{"action": "register", "name": "person-luis", "role": "worker", "cli": "none",
		"machine": "laptop", "kind": "machine", "public_key": laptopPublic}), &person); err != nil || person.JWT == "" || person.Seed != "" {
		t.Fatalf("person registration must return only a JWT: %v", err)
	}
	if claims, err := jwt.DecodeUserClaims(person.JWT); err != nil || claims.Subject != laptopPublic ||
		!slices.Contains(claims.Tags, "kind:machine") {
		t.Fatalf("person credential is not for the laptop key: %v", err)
	}
	if _, _, err := readState[time.Time](ctx, service.state, "credential.person-luis."+laptopPublic); err != nil {
		t.Fatalf("person credential not recorded for revocation: %v", err)
	}
	nextKey, _ := nkeys.CreateUser()
	nextPublic, _ := nextKey.PublicKey()
	// The real client body (csl_nats_renewal) carries client_version.
	if renewed, err := service.control(ctx, "person-luis", "renew", []byte(`{"client_version":"1.4.0"}`)); err != nil {
		t.Fatalf("standard client renewal of a machine identity refused: %v", err)
	} else if cred, ok := renewed.(credentials); !ok || cred.JWT == "" {
		t.Fatalf("standard renewal returned %T", renewed)
	}
	if renewed, err := service.control(ctx, "person-luis", "renew", []byte(`{"client_version":"1.4.0","public_key":"`+nextPublic+`"}`)); err != nil {
		t.Fatalf("person renew with its own key failed: %v", err)
	} else if cred, ok := renewed.(credentials); !ok || cred.Seed != "" {
		t.Fatalf("person renew returned a seed")
	} else if claims, _ := jwt.DecodeUserClaims(cred.JWT); claims.Subject != nextPublic {
		t.Fatal("person renew did not sign the new key")
	}
	for _, verb := range []string{"hello", "ensure_consumer", "onboard", "pairs"} {
		if _, err := service.control(ctx, "person-luis", verb, []byte(`{}`)); err == nil {
			t.Fatalf("machine identity used ctl.%s", verb)
		}
	}
	if renewed, err := service.control(ctx, "person-luis", "renew", []byte(`{}`)); err != nil {
		t.Fatalf("machine identity could not renew: %v", err)
	} else if cred, ok := renewed.(credentials); !ok || cred.JWT == "" {
		t.Fatalf("machine renew returned %T", renewed)
	}
	for _, request := range []map[string]any{
		{"action": "register", "name": "uxv-slot-2", "role": "worker", "cli": "codex", "machine": "github", "kind": "runtime"},
		{"action": "register", "name": "uxv-slot-1", "role": "worker", "cli": "none", "machine": "github", "kind": "machine"},
	} {
		if raw := fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner", request); strings.Contains(string(raw), `"jwt"`) {
			t.Fatalf("bad runtime registration accepted: %v %s", request, raw)
		}
	}
	if err := sender.Publish("csl.vi.agent.worker-a.inbox", []byte("forbidden by account permissions")); err != nil {
		t.Fatal(err)
	}
	if err := sender.FlushWithContext(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-violations:
		if !strings.Contains(strings.ToLower(err.Error()), "permissions violation") {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("broker did not deny direct inbox publish")
	}
	call := func(conn *nats.Conn, subject string, request any, errorCode string) []byte {
		t.Helper()
		result := fixtureRequest(t, ctx, conn, "csl.vi."+subject, request)
		assertResponseCode(t, result, errorCode)
		return result
	}
	call(sender, "ctl.hello.sender", map[string]string{"client_version": "1.1.0+abc", "status": "working"}, "outdated_client")
	call(sender, "ctl.hello.sender", map[string]string{"client_version": "1.3.0+abc", "status": "working"}, "")
	call(peer, "ctl.status.worker-a", map[string]string{}, "forbidden")
	// The secrets verb belongs to csl-secrets: nats-control must not answer it.
	secretsCtx, secretsCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	if reply, err := peer.RequestWithContext(secretsCtx, "csl.vi.ctl.secrets.worker-a", []byte(`{"verb":"list"}`)); err == nil {
		t.Fatalf("nats-control answered the secrets verb: %s", reply.Data)
	} else if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("secrets verb request: %v", err)
	}
	secretsCancel()
	// Neither secrets requests nor their replies may be captured by any stream
	// (and so by mirror, hub history or export) or by the control log.
	const secretsCanary = "canary-secrets-exclusion-7d1e"
	if err := peer.Publish("csl.vi.ctl.secrets.worker-a", []byte(`{"v":1,"op":"get","note":"`+secretsCanary+`"}`)); err != nil {
		t.Fatal(err)
	}
	if err := control.Publish(agentInboxPrefix("vi", "worker-a")+".secrets-reply", []byte(secretsCanary)); err != nil {
		t.Fatal(err)
	}
	if err := control.FlushWithContext(ctx); err != nil {
		t.Fatal(err)
	}
	if err := peer.FlushWithContext(ctx); err != nil {
		t.Fatal(err)
	}
	for names := js.StreamNames(ctx); ; {
		name, ok := <-names.Name()
		if !ok {
			break
		}
		stream, err := js.Stream(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		for _, filter := range []string{"csl.vi.ctl.secrets.>", "_INBOX.>"} {
			info, err := stream.Info(ctx, jetstream.WithSubjectFilter(filter))
			if err != nil {
				t.Fatal(err)
			}
			if len(info.State.Subjects) != 0 {
				t.Fatalf("stream %s captured %s: %v", name, filter, info.State.Subjects)
			}
		}
	}
	if exported := admin(map[string]any{"action": "export", "tenant": "vi"}); bytes.Contains(exported, []byte(secretsCanary)) {
		t.Fatal("export carries a secrets request or reply")
	}
	if logged, err := os.ReadFile(auditPath); err != nil || bytes.Contains(logged, []byte(secretsCanary)) || bytes.Contains(logged, []byte(`"operation":"secrets"`)) {
		t.Fatalf("control log records the secrets verb (err=%v)", err)
	}
	call(peer, "ctl.admin.worker-a", map[string]string{"action": "register"}, "forbidden")

	t.Run("HubHistoryImport", func(t *testing.T) {
		stamp := time.Now().UTC().Add(-time.Hour)
		row := hubHistoryRow{ID: "f0000000-0000-4000-8000-000000000001", From: "worker-a", To: "worker-b",
			FromMachine: "fixture", ToMachine: "fixture", CreatedAt: stamp, State: "delivered", Body: "old Hub body"}
		req := map[string]any{"action": "import-hub-history", "history": &row}
		call(peer, "ctl.admin.worker-a", req, "forbidden")
		row.ToMachine = "another-machine"
		call(owner, "ctl.admin.owner", req, "forbidden")
		row.ToMachine = "fixture"
		row.State = "queued"
		call(owner, "ctl.admin.owner", req, "invalid")
		row.State = "delivered"
		var plan hubHistoryPlan
		if err := json.Unmarshal(admin(map[string]any{"action": "plan-hub-history", "history": &row}), &plan); err != nil ||
			plan.ID != row.ID || plan.PayloadBytes <= 0 || plan.ReserveBytes <= plan.PayloadBytes || plan.Available != 2048 {
			t.Fatalf("archive plan: %#v, %v", plan, err)
		}
		info, err := archiveStream.Info(ctx)
		if err != nil || info.State.Msgs != 0 {
			t.Fatalf("archive plan performed a write: %v, %v", info, err)
		}
		tooLarge := row
		tooLarge.ID, tooLarge.Body = randomID(), strings.Repeat("x", 2048)
		call(owner, "ctl.admin.owner", map[string]any{"action": "import-hub-history", "history": &tooLarge}, "invalid")
		liveSubject := "csl.vi.agent.worker-a.inbox"
		pending, err := js.Publish(ctx, liveSubject, []byte("pending live delivery"))
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"imported", "existing"} {
			var result sendResult
			if err := json.Unmarshal(admin(req), &result); err != nil || result != (sendResult{row.ID, want}) {
				t.Fatalf("import: %#v, %v", result, err)
			}
		}
		row.Body = "mismatched"
		call(owner, "ctl.admin.owner", req, "invalid")
		row.Body = "old Hub body"
		history := map[string]string{"id": row.ID}
		for name, conn := range map[string]*nats.Conn{"worker-a": peer, "worker-b": third} {
			var result struct{ Messages []historyEntry }
			if err := json.Unmarshal(call(conn, "ctl.history."+name, history, ""), &result); err != nil ||
				len(result.Messages) != 1 || result.Messages[0].Body != row.Body ||
				result.Messages[0].State != row.State || !result.Messages[0].CreatedAt.Equal(stamp) {
				t.Fatalf("history: %#v, %v", result, err)
			}
		}
		call(sender, "ctl.history.sender", history, "not_found")
		var latest []latestEntry
		if raw := fixtureRequest(t, ctx, third, "csl.vi.ctl.latest.worker-b", map[string]string{}); json.Unmarshal(raw, &latest) != nil ||
			len(latest) != 1 || latest[0].With != row.From || latest[0].ID != row.ID ||
			latest[0].From != row.From || latest[0].Preview != row.Body || !latest[0].At.Equal(stamp) {
			t.Fatalf("latest archive response: %s", raw)
		}
		if raw := fixtureRequest(t, ctx, sender, "csl.vi.ctl.latest.sender", map[string]string{}); string(raw) != "[]" {
			t.Fatalf("empty latest response: %s", raw)
		}
		call(third, "ctl.history.worker-b", map[string]string{"with": "worker-a", "since": "1h"}, "invalid")
		call(third, "ctl.history.worker-b", map[string]any{"id": row.ID, "since": stamp}, "invalid")
		for _, check := range []struct {
			since time.Time
			want  int
		}{{stamp.Add(-time.Second), 1}, {stamp, 0}} {
			var result struct{ Messages []historyEntry }
			raw := call(third, "ctl.history.worker-b", map[string]any{"with": "worker-a", "since": check.since}, "")
			if err := json.Unmarshal(raw, &result); err != nil || len(result.Messages) != check.want {
				t.Fatalf("history since %s: %s", check.since, raw)
			}
		}
		call(third, "ctl.receipt.worker-b", sendResult{row.ID, "acked"}, "forbidden")
		call(sender, "ctl.receipt.sender", sendResult{row.ID, "acked"}, "not_found")
		t.Run("Unread", func(t *testing.T) {
			request := map[string]string{"with": "worker-a"}
			check := func(want []string) {
				t.Helper()
				var result unreadResult
				raw := call(third, "ctl.unread.worker-b", request, "")
				if err := json.Unmarshal(raw, &result); err != nil ||
					result.Count != len(want) || result.IDs == nil || !slices.Equal(result.IDs, want) {
					t.Fatalf("unread got %s, want %v", raw, want)
				}
			}
			check([]string{}) // The delivered archive row was never a NATS inbox message.
			add := func(from, to, state string, createdAt time.Time) string {
				t.Helper()
				id := randomID()
				record := messageRecord{Envelope: Envelope{ID: id, From: from, To: to, CreatedAt: createdAt},
					AcceptedAt: time.Now().UTC()}
				if err := writeState(ctx, service.state, "message."+id, record, 0); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					for _, key := range []string{"message." + id, "msg." + id} {
						if err := service.state.Delete(ctx, key); err != nil {
							t.Error(err)
						}
					}
				})
				if err := writeState(ctx, service.state, "msg."+id, messageState{State: state}, 0); err != nil {
					t.Fatal(err)
				}
				return id
			}
			newer := add("worker-a", "worker-b", "queued", stamp.Add(time.Minute))
			older := add("worker-a", "worker-b", "delivered", stamp)
			add("worker-b", "worker-a", "queued", stamp)
			add("sender", "worker-b", "queued", stamp)
			add("worker-a", "sender", "delivered", stamp)
			add("worker-a", "worker-b", "acked", stamp)
			add("worker-a", "worker-b", "dropped", stamp)
			check([]string{older, newer})
			call(third, "ctl.unread.worker-b", map[string]string{"with": "worker-b"}, "invalid")
			call(third, "ctl.unread.worker-b", map[string]string{"with": "worker-a", "recipient": "sender"}, "invalid")
		})
		unread, err := service.stream.GetMsg(ctx, pending.Sequence)
		if err != nil || !bytes.Equal(unread.Data, []byte("pending live delivery")) {
			t.Fatalf("archive import evicted a pending live message: %v", err)
		}
		if err := service.stream.DeleteMsg(ctx, pending.Sequence); err != nil {
			t.Fatal(err)
		}
		if err := service.deliveryTick(ctx); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"worker-a", "worker-b"} {
			c, err := service.stream.Consumer(ctx, "agent-"+name)
			if err != nil {
				t.Fatal(err)
			}
			info, err := c.Info(ctx)
			if err != nil || info.NumPending != 0 {
				t.Fatalf("history reached %s inbox: %v, %v", name, info, err)
			}
		}
		archive, err := service.archiveMessage(ctx, archiveStream, row.ID)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := readState[messageRecord](ctx, service.state, "message."+row.ID); !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatalf("archive modified live history index: %v", err)
		}
		info, err = archiveStream.Info(ctx)
		if err != nil || info.State.Msgs != 1 {
			t.Fatalf("expected one archived copy: %v, %v", info, err)
		}
		live, err := service.stream.Info(ctx)
		if err != nil || live.State.Msgs != 0 {
			t.Fatalf("import wrote to the live stream: %v, %v", live, err)
		}
		admin(map[string]any{"action": "allow", "from": "worker-a", "to": "worker-b"})
		duplicate := Envelope{V: 1, ID: row.ID, To: "worker-b", Kind: "message",
			Urgency: "normal", CreatedAt: stamp, Body: row.Body, ClientVersion: "1.3.0+abc"}
		call(peer, "send.worker-a", duplicate, "invalid")

		reply := Envelope{V: 1, ID: "f0000000-0000-4000-8000-000000000002", To: "worker-a", Kind: "reply",
			Urgency: "normal", CreatedAt: stamp, Body: "reply to imported Hub message",
			ReplyTo: &row.ID, ClientVersion: "1.3.0+abc"}
		call(third, "send.worker-b", reply, "forbidden")
		admin(map[string]any{"action": "allow", "from": "worker-b", "to": "worker-a"})
		worker, revision, err := readState[Agent](ctx, service.state, "agent.worker-a")
		if err != nil {
			t.Fatal(err)
		}
		rebound := worker
		rebound.Machine = "replacement"
		if err := writeState(ctx, service.state, "agent.worker-a", rebound, revision); err != nil {
			t.Fatal(err)
		}
		call(third, "send.worker-b", reply, "not_found")
		_, revision, err = readState[Agent](ctx, service.state, "agent.worker-a")
		if err != nil {
			t.Fatal(err)
		}
		if err := writeState(ctx, service.state, "agent.worker-a", worker, revision); err != nil {
			t.Fatal(err)
		}
		refused := row
		refused.ID, refused.State = "10000000-0000-4000-8000-000000000001", "refused"
		admin(map[string]any{"action": "import-hub-history", "history": &refused})
		reply.ReplyTo = &row.ID
		call(third, "send.worker-b", reply, "")
		saved, _, err := readState[messageRecord](ctx, service.state, "message."+reply.ID)
		if err != nil || saved.Envelope.ReplyTo == nil || *saved.Envelope.ReplyTo != row.ID || saved.Sequence == 0 {
			t.Fatalf("reply to archive did not reach the live stream: %#v, %v", saved, err)
		}
		call(peer, "ctl.receipt.worker-a", sendResult{reply.ID, "acked"}, "")
		tied := duplicate
		tied.ID, tied.Kind, tied.ReplyTo = "10000000-0000-4000-8000-000000000002", "message", nil
		queued := tied
		queued.ID = randomID()
		call(third, "ctl.settings.worker-b", map[string]string{"delivery": "grouped:15"}, "")
		call(peer, "send.worker-a", queued, "")
		waiting, revision, err := readState[messageRecord](ctx, service.state, "message."+queued.ID)
		if err != nil || waiting.Sequence != 0 {
			t.Fatalf("fixture was not queued: %#v, %v", waiting, err)
		}
		call(third, "ctl.settings.worker-b", map[string]string{"delivery": "immediate"}, "")
		earlier := tied
		earlier.ID, earlier.CreatedAt = randomID(), stamp.Add(-time.Minute)
		for _, message := range []Envelope{tied, earlier} {
			call(peer, "send.worker-a", message, "")
			record, _, err := readState[messageRecord](ctx, service.state, "message."+message.ID)
			if err != nil || record.Sequence == 0 {
				t.Fatalf("fixture did not reach live stream: %#v, %v", record, err)
			}
			call(third, "ctl.receipt.worker-b", sendResult{message.ID, "acked"}, "")
			if err := service.stream.DeleteMsg(ctx, record.Sequence); err != nil {
				t.Fatal(err)
			}
		}
		checkPage := func(before string, last int, next string, want ...string) {
			t.Helper()
			var page struct {
				Messages   []historyEntry
				NextBefore string `json:"next_before"`
			}
			body := call(peer, "ctl.history.worker-a", map[string]any{"with": "worker-b", "last": last, "before": before}, "")
			if err := json.Unmarshal(body, &page); err != nil {
				t.Fatal(err)
			}
			var ids []string
			for _, message := range page.Messages {
				ids = append(ids, message.ID)
			}
			if !slices.Equal(ids, want) || page.NextBefore != next {
				t.Fatalf("history before %q: got %v (next %q), want %v (next %q)", before, ids, page.NextBefore, want, next)
			}
		}
		checkPage("", 1, tied.ID, tied.ID)
		// Publish the queued digest without advancing the shared reminder clock.
		service.mu.Lock()
		err = service.flushGroup(ctx, queued.To, []messageEntry{{record: waiting, revision: revision}}, waiting.ReadyAt)
		service.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		published, _, err := readState[messageRecord](ctx, service.state, "message."+queued.ID)
		if err != nil || published.Sequence == 0 {
			t.Fatalf("fixture did not leave the queue: %#v, %v", published, err)
		}
		checkPage(tied.ID, 2, reply.ID, reply.ID, queued.ID)
		checkPage(reply.ID, 3, "", earlier.ID, row.ID, refused.ID)
		call(third, "ctl.receipt.worker-b", sendResult{queued.ID, "acked"}, "")
		if err := service.stream.DeleteMsg(ctx, published.Sequence); err != nil {
			t.Fatal(err)
		}
		call(peer, "ctl.complete.worker-a", map[string]string{"with": "worker-b"}, "")
		call(third, "ctl.complete.worker-b", map[string]string{"with": "worker-a"}, "")
		if err := service.stream.DeleteMsg(ctx, saved.Sequence); err != nil {
			t.Fatal(err)
		}
		refusedMessage, err := service.archiveMessage(ctx, archiveStream, refused.ID)
		if err != nil {
			t.Fatal(err)
		}
		if err := archiveStream.DeleteMsg(ctx, refusedMessage.Sequence); err != nil {
			t.Fatal(err)
		}
		if err := archiveStream.DeleteMsg(ctx, archive.Sequence); err != nil {
			t.Fatal(err)
		}
	})

	text := strings.Repeat("x", maxBody-1) + "\n"
	message := Envelope{V: 1, ID: randomID(), From: "sender", To: "worker-a", Kind: "message",
		Urgency: "normal", CreatedAt: time.Now().UTC(), Body: text, ClientVersion: "1.3.0+abc"}
	refusal := call(sender, "send.sender", message, "forbidden")
	var pairError apiError
	if err := json.Unmarshal(refusal, &pairError); err != nil ||
		pairError.Message != "pair permission is required for sender -> worker-a. Ask the owner via nats-control to approve this direction." {
		t.Fatalf("unexpected pair refusal: %s", refusal)
	}
	admin(map[string]any{"action": "allow", "from": "sender", "to": "worker-a"})
	message.From = "worker-b"
	call(sender, "send.sender", message, "forbidden")
	message.From = "sender"
	call(sender, "send.sender", message, "")
	call(sender, "send.sender", message, "")
	// A restored stream has retained messages but no durable consumers.
	if err := service.stream.DeleteConsumer(ctx, "agent-worker-a"); err != nil {
		t.Fatal(err)
	}
	call(third, "ctl.ensure_consumer.worker-b", map[string]string{"name": "worker-a"}, "invalid")
	peerJS, err := jetstream.New(peer)
	if err != nil {
		t.Fatal(err)
	}
	call(peer, "ctl.ensure_consumer.worker-a", struct{}{}, "")
	consumer, err := peerJS.Consumer(ctx, "CSL_MSG", "agent-worker-a")
	if err != nil {
		t.Fatal(err)
	}
	config := consumer.CachedInfo().Config
	if config.Durable != "agent-worker-a" || config.FilterSubject != "csl.vi.agent.worker-a.inbox" ||
		config.DeliverSubject != "" || config.AckPolicy != jetstream.AckExplicitPolicy ||
		config.DeliverPolicy != jetstream.DeliverAllPolicy || config.AckWait != 5*time.Minute || config.MaxDeliver != -1 {
		t.Fatalf("unexpected restored consumer config: %+v", config)
	}
	receive := func(kind string) (Envelope, jetstream.Msg) {
		t.Helper()
		got, err := consumer.Next(jetstream.FetchMaxWait(2 * time.Second))
		if err != nil {
			t.Fatal(err)
		}
		var env Envelope
		if json.Unmarshal(got.Data(), &env) != nil || env.Kind != kind {
			t.Fatalf("expected %s, got %q", kind, env.Kind)
		}
		return env, got
	}
	delivered, msg := receive("message")
	if delivered.Body != text || delivered.From != "sender" || delivered.SessionID == "" || delivered.ID != message.ID {
		t.Fatal("near-limit body or authenticated envelope did not survive")
	}
	call(third, "ctl.receipt.worker-b", sendResult{message.ID, "acked"}, "not_found")
	call(peer, "ctl.receipt.worker-a", sendResult{message.ID, "delivered"}, "")
	if err := msg.DoubleAck(ctx); err != nil {
		t.Fatal(err)
	}
	call(peer, "ctl.receipt.worker-a", sendResult{message.ID, "acked"}, "")
	call(peer, "ctl.ensure_consumer.worker-a", struct{}{}, "")
	info, err := consumer.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.AckFloor.Stream == 0 {
		t.Fatal("repeated ensure reset the consumer's acknowledged position")
	}
	call(third, "ctl.history.worker-b", map[string]string{"id": message.ID}, "not_found")
	call(peer, "ctl.history.worker-a", map[string]string{"id": message.ID[:8]}, "")
	call(peer, "ctl.history.worker-a", map[string]string{"id": message.ID[:24]}, "")
	call(peer, "ctl.history.worker-a", map[string]string{"id": message.ID[:9] + "-"}, "invalid")

	admin(map[string]any{"action": "quotas", "retention": 200, "urgent_cap": 1})
	call(peer, "ctl.settings.worker-a", map[string]string{"delivery": "grouped:15"}, "")
	first := Envelope{V: 1, ID: randomID(), To: "worker-a", Kind: "message", Urgency: "normal",
		CreatedAt: time.Now().UTC(), Body: "first", ClientVersion: "1.3.0+abc"}
	second := first
	second.ID, second.Body = randomID(), "second"
	call(sender, "send.sender", first, "")
	call(sender, "send.sender", second, "")
	urgent := first
	urgent.ID, urgent.Urgency, urgent.Reason = randomID(), "urgent", "blocked"
	call(sender, "send.sender", urgent, "")
	immediate, rawUrgent := receive("message")
	if immediate.ID != urgent.ID {
		t.Fatal("urgent message did not bypass grouping")
	}
	pendingUrgent := func(expected int) {
		t.Helper()
		raw := call(sender, "ctl.status.sender", map[string]string{}, "")
		var status struct {
			Agents []agentStatus `json:"agents"`
		}
		if json.Unmarshal(raw, &status) != nil || len(status.Agents) != 3 ||
			status.Agents[1].Name != "worker-a" || status.Agents[1].PendingUrgent != expected {
			t.Fatalf("status did not report %d pending urgent item(s) for worker-a", expected)
		}
	}
	pendingUrgent(1)
	call(peer, "ctl.receipt.worker-a", sendResult{urgent.ID, "delivered"}, "")
	pendingUrgent(1)
	if err := rawUrgent.DoubleAck(ctx); err != nil {
		t.Fatal(err)
	}
	call(peer, "ctl.receipt.worker-a", sendResult{urgent.ID, "acked"}, "")
	pendingUrgent(0)

	limited := urgent
	limited.ID = randomID()
	call(sender, "send.sender", limited, "")
	service.mu.Lock()
	future := time.Now().Add(21 * time.Minute)
	service.clock = func() time.Time { return future }
	service.mu.Unlock()
	if err := service.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	digest, packet := receive("digest")
	if len(digest.Items) != 3 || digest.Items[0].ID != first.ID || digest.Items[1].ID != second.ID ||
		digest.Items[2].ID != limited.ID || digest.Items[2].Urgency != "normal" {
		t.Fatal("digest did not preserve input order")
	}
	if err := packet.DoubleAck(ctx); err != nil {
		t.Fatal(err)
	}
	// Loss of item bookkeeping after an accepted digest must not publish a
	// differently grouped digest on the following scheduling pass.
	partial, revision, err := readState[messageRecord](ctx, service.state, "message."+first.ID)
	if err != nil {
		t.Fatal(err)
	}
	partial.Sequence = 0
	if _, err := service.writeExpiring(ctx, "message."+first.ID, partial, revision, messageAge); err != nil {
		t.Fatal(err)
	}

	reminder, packet := receive("reminder")
	if !strings.Contains(reminder.Body, "Unanswered message from sender.") {
		t.Fatal("eligible worker did not receive its reminder")
	}
	if err := packet.DoubleAck(ctx); err != nil {
		t.Fatal(err)
	}
	if err := service.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if pending, err := consumer.Info(ctx); err != nil || pending.NumPending != 0 {
		t.Fatalf("reminder repeated for the same message: %v", err)
	}
	service.mu.Lock()
	future = future.Add(unansweredDelay)
	service.mu.Unlock()
	if err := service.deliveryTick(ctx); err != nil {
		t.Fatal(err)
	}
	if pending, err := consumer.Info(ctx); err != nil || pending.NumPending != 0 {
		t.Fatalf("reminder repeated after the old interval: %v", err)
	}

	recovered, _, err := readState[messageRecord](ctx, service.state, "message."+first.ID)
	if err != nil || recovered.Sequence == 0 {
		t.Fatal("digest item bookkeeping did not recover")
	}

	// Simulate JetStream acceptance followed by a crash before saving the
	// publish sequence. A later permission change cannot undo the accepted write.
	saved, revision, err := readState[messageRecord](ctx, service.state, "message."+digest.ID)
	if err != nil || saved.PublishFrom == 0 || saved.Sequence == 0 {
		t.Fatal("digest lacked publication intent and sequence")
	}
	expectedSequence := saved.Sequence
	saved.Sequence = 0
	if _, err := service.writeExpiring(ctx, "message."+digest.ID, saved, revision, messageAge); err != nil {
		t.Fatal(err)
	}
	recovered.Sequence = 0
	_, revision, err = readState[messageRecord](ctx, service.state, "message."+first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.writeExpiring(ctx, "message."+first.ID, recovered, revision, messageAge); err != nil {
		t.Fatal(err)
	}
	admin(map[string]any{"action": "deny", "from": "sender", "to": "worker-a"})
	if err := service.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{digest.ID, first.ID} {
		got, _, err := readState[messageRecord](ctx, service.state, "message."+id)
		if err != nil || got.Sequence != expectedSequence {
			t.Fatalf("accepted digest recovery for %s: sequence=%d err=%v", id, got.Sequence, err)
		}
	}
	admin(map[string]any{"action": "allow", "from": "sender", "to": "worker-a"})

	call(peer, "ctl.settings.worker-a", map[string]string{"delivery": "immediate"}, "")
	ci := fixtureConnect(t, url, "csl-ci", fixtureCredentials(t, account, "csl-ci", []string{"csl.vi.ci.>"}, nil))
	noticeID := randomID()
	if err := PublishCINotice(ctx, ci, "vi", "worker-a", []byte(`{"id":"`+noticeID+`","body":"fixture CI passed"}`)); err != nil {
		t.Fatal(err)
	}
	notice, packet := receive("ci")
	if notice.ID != noticeID || notice.From != "ci-notices" {
		t.Fatal("CI notice was not routed through the control service")
	}
	if err := packet.DoubleAck(ctx); err != nil {
		t.Fatal(err)
	}

	content := bytes.Repeat([]byte("file-content"), 24*1024)
	id := fmt.Sprintf("%x", sha256.Sum256(content))
	for offset := 0; offset < len(content); offset += maxChunk {
		call(sender, "ctl.put.sender", fileRequest{ID: id, Name: "fixture.txt", Size: int64(len(content)),
			Allowed: []string{"worker-a"}, Offset: int64(offset), Data: content[offset:min(offset+maxChunk, len(content))]}, "")
	}
	call(third, "ctl.fetch.worker-b", fileRequest{ID: id}, "not_found")
	var received bytes.Buffer
	for offset := int64(0); offset < int64(len(content)); {
		result := call(peer, "ctl.fetch.worker-a", fileRequest{ID: id, Offset: offset}, "")
		var chunk fileResult
		if err := json.Unmarshal(result, &chunk); err != nil {
			t.Fatal(err)
		}
		received.Write(chunk.Data)
		if chunk.NextOffset == nil {
			break
		}
		offset = *chunk.NextOffset
	}
	if !bytes.Equal(content, received.Bytes()) {
		t.Fatal("download failed SHA-256 witness")
	}
	var ownerChunk fileResult
	if err := json.Unmarshal(admin(map[string]any{"action": "fetch", "id": id, "offset": 7}), &ownerChunk); err != nil ||
		!bytes.Equal(ownerChunk.Data, content[7:7+maxChunk]) {
		t.Fatal("scoped owner could not fetch a file through admin")
	}
	admin(map[string]any{"action": "file-acl", "id": id, "allowed": []string{"worker-a", "worker-b"}})
	call(third, "ctl.fetch.worker-b", fileRequest{ID: id}, "")
	admin(map[string]any{"action": "file-acl", "id": id, "allowed": []string{"worker-a"}})
	call(third, "ctl.fetch.worker-b", fileRequest{ID: id}, "not_found")
	call(third, "ctl.admin.worker-b", map[string]any{"action": "fetch", "id": id}, "forbidden")

	exported := admin(map[string]any{"action": "export", "tenant": "vi"})
	if !bytes.Contains(exported, []byte("file."+id)) || !bytes.Contains(exported, []byte("message."+message.ID)) {
		t.Fatal("owner export did not contain message and file metadata")
	}
	assertResponseCode(t, fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner",
		map[string]any{"action": "export", "tenant": "foreign"}), "forbidden")

	testTenantLifecycle(t, ctx, url, owner, control, js, provisioner, broker.system)

	if contents := admin(map[string]any{"action": "export", "tenant": "vi"}); !bytes.Contains(contents, []byte("file."+id)) {
		t.Fatal("erasing the disposable tenant changed vi data")
	}

	expiring := []byte("resume after checkpoint expiration")
	expireID := fmt.Sprintf("%x", sha256.Sum256(expiring))
	upload := fileRequest{ID: expireID, Name: "resume.txt", Size: int64(len(expiring)), Data: expiring[:5]}
	call(sender, "ctl.put.sender", upload, "")
	service.mu.Lock()
	future = future.Add(uploadTTL + time.Second)
	service.mu.Unlock()
	resumed := upload
	resumed.Offset, resumed.Data = 5, expiring[5:]
	call(sender, "ctl.put.sender", resumed, "invalid")
	call(sender, "ctl.put.sender", upload, "")
	call(sender, "ctl.put.sender", resumed, "")

	call(peer, "ctl.complete.worker-a", map[string]string{"with": "sender"}, "")
	status := call(sender, "ctl.status.sender", map[string]string{}, "")
	var fleet struct {
		Agents []agentStatus `json:"agents"`
	}
	if json.Unmarshal(status, &fleet) != nil || len(fleet.Agents) != 3 || !fleet.Agents[1].TaskComplete ||
		len(fleet.Agents[1].OpenSessions) != 0 {
		t.Fatal("status did not show the completed pair")
	}
	call(peer, "ctl.settings.worker-a", map[string]string{"delivery": "grouped:15"}, "")
	big := first
	big.Body = strings.Repeat("\x01", maxBody)
	for i := range 2 {
		big.ID = randomID()
		big.CreatedAt = future.Add(time.Duration(i+1) * time.Second)
		call(sender, "send.sender", big, "")
	}
	history := call(peer, "ctl.history.worker-a", map[string]any{"with": "sender", "last": 2}, "")
	var page struct {
		Messages []historyEntry `json:"messages"`
		Next     string         `json:"next_before"`
	}
	if err := json.Unmarshal(history, &page); err != nil || len(page.Messages) != 1 ||
		page.Messages[0].Body != big.Body || page.Next != big.ID || len(history) >= maxDigest {
		t.Fatal("history page did not retain a complete near-limit body or cursor")
	}
	history = call(peer, "ctl.history.worker-a", map[string]any{"with": "sender", "last": 1, "before": page.Next}, "")
	if err := json.Unmarshal(history, &page); err != nil || len(page.Messages) != 1 || page.Messages[0].Body != big.Body {
		t.Fatal("history continuation lost a complete body")
	}

	admin(map[string]any{"action": "allow", "from": "sender", "to": "worker-b"})
	call(third, "ctl.settings.worker-b", map[string]string{"delivery": "grouped:15"}, "")
	pending := first
	pending.ID, pending.To = randomID(), "worker-b"
	call(sender, "send.sender", pending, "")
	admin(map[string]any{"action": "revoke", "name": "worker-b"})
	var visible struct{ Agents []agentStatus }
	if raw := call(sender, "ctl.versions.sender", map[string]string{}, ""); json.Unmarshal(raw, &visible) != nil ||
		!slices.ContainsFunc(visible.Agents, func(item agentStatus) bool { return item.Name == "worker-a" }) ||
		slices.ContainsFunc(visible.Agents, func(item agentStatus) bool { return item.Name == "worker-b" }) {
		t.Fatalf("versions roster after revoke: %s", raw)
	}
	if raw := call(sender, "ctl.status.sender", map[string]string{}, ""); json.Unmarshal(raw, &visible) != nil ||
		slices.ContainsFunc(visible.Agents, func(item agentStatus) bool { return item.Name == "worker-b" }) {
		t.Fatalf("status roster after revoke: %s", raw)
	}
	if err := service.ApplyRevocations(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-revoked:
	case <-time.After(2 * time.Second):
		t.Fatal("broker did not disconnect the revoked active credential")
	}
	service.mu.Lock()
	future = future.Add(16 * time.Minute)
	service.mu.Unlock()
	if err := service.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	dropped, _, err := readState[messageState](ctx, service.state, "msg."+pending.ID)
	if err != nil || dropped.State != "dropped" {
		t.Fatalf("revoked recipient digest state=%q err=%v", dropped.State, err)
	}
	admin(map[string]any{"action": "register", "name": "worker-a", "role": "worker", "cli": "codex", "machine": "fixture"})

	foreignAccount, err := nkeys.CreateAccount()
	if err != nil {
		t.Fatal(err)
	}
	defer foreignAccount.Wipe()
	foreignKey, _ := foreignAccount.PublicKey()
	foreignClaims := jwt.NewAccountClaims(foreignKey)
	foreignClaims.Limits.DiskStorage = 4 * 1024 * 1024
	foreignClaims.Limits.Streams, foreignClaims.Limits.Consumer = -1, -1
	if err := pushFixtureAccount(ctx, sys, broker.operator, foreignClaims); err != nil {
		t.Fatal(err)
	}
	foreign := fixtureConnect(t, url, "foreign-owner", fixtureCredentials(t, foreignAccount, "foreign-owner", nil, nil))
	foreignJS, err := jetstream.New(foreign)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := foreignJS.Stream(ctx, "CSL_MSG"); err == nil {
		t.Fatal("foreign tenant discovered the primary tenant stream")
	}
	if _, err := foreignJS.ObjectStore(ctx, "CSL_FILES"); err == nil {
		t.Fatal("foreign tenant discovered the primary tenant files")
	}
	if _, err := foreign.Request("csl.vi.ctl.admin.owner", []byte(`{"action":"versions"}`), 500*time.Millisecond); err == nil {
		t.Fatal("foreign tenant reached the primary control subjects")
	}
	assertResponseCode(t, fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner",
		map[string]any{"action": "settings", "notices_to": "unregistered"}), "not_found")
	admin(map[string]any{"action": "settings", "notices_to": "sender"})
	noticeRequest := first
	noticeRequest.ID, noticeRequest.Body, noticeRequest.To = randomID(), "private text", "unregistered"
	for range 2 {
		call(sender, "send.sender", noticeRequest, "not_found")
	}
	admin(map[string]any{"action": "deny", "from": "sender", "to": "worker-a"})
	noticeRequest.To = "worker-a"
	for range 2 {
		call(sender, "send.sender", noticeRequest, "forbidden")
		call(sender, "ctl.hello.sender", map[string]string{"client_version": "1.1.0+abc"}, "outdated_client")
	}
	admin(map[string]any{"action": "allow", "from": "sender", "to": "worker-a"})
	noticeRequest.Urgency, noticeRequest.Reason = "urgent", "blocked"
	for range 3 {
		noticeRequest.ID = randomID()
		call(sender, "send.sender", noticeRequest, "")
	}
	ciUnknown := []byte(`{"id":"` + randomID() + `","body":"quiet CI drop"}`)
	if err := ci.Publish("csl.vi.ci.unregistered", ciUnknown); err != nil {
		t.Fatal(err)
	}
	if err := ci.FlushWithContext(ctx); err != nil {
		t.Fatal(err)
	}
	entries, err := service.messages(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wantNotices := map[string]bool{
		"Unknown target (sender to unregistered).": false,
		"Unapproved pair (sender to worker-a).":    false,
		"Outdated client (sender).":                false,
		"Urgent cap reached (sender to worker-a).": false,
	}
	for _, entry := range entries {
		env := entry.record.Envelope
		if env.To != "sender" || env.Kind != "system" {
			continue
		}
		if strings.HasPrefix(env.Body, "Message ") &&
			(strings.HasSuffix(env.Body, "for 10 min; its adapter may be down.") ||
				strings.HasSuffix(env.Body, "expired undelivered.")) {
			continue
		}
		seen, expected := wantNotices[env.Body]
		if seen || !expected || entry.record.Sequence == 0 {
			t.Fatalf("unexpected or repeated sanitized system notice: %q", env.Body)
		}
		wantNotices[env.Body] = true
	}
	for body, seen := range wantNotices {
		if !seen {
			t.Fatalf("missing system notice: %q", body)
		}
	}
	admin(map[string]any{"action": "quotas", "retention": 1, "urgent_cap": 1})
	call(peer, "ctl.settings.worker-a", map[string]string{"delivery": "immediate"}, "")
	unattached := []byte("unattached file")
	unattachedID := fmt.Sprintf("%x", sha256.Sum256(unattached))
	call(sender, "ctl.put.sender", fileRequest{ID: unattachedID, Name: "unattached.txt",
		Size: int64(len(unattached)), Data: unattached}, "")
	reference := first
	reference.ID = randomID()
	reference.Attachments = []attachment{{ID: id, Name: "fixture.txt", Size: int64(len(content))}}
	call(sender, "send.sender", reference, "")
	replacement := first
	replacement.ID = randomID()
	call(sender, "send.sender", replacement, "")
	if err := service.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	call(peer, "ctl.fetch.worker-a", fileRequest{ID: id}, "")
	call(peer, "ctl.receipt.worker-a", sendResult{reference.ID, "acked"}, "")
	if err := service.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	call(peer, "ctl.fetch.worker-a", fileRequest{ID: id}, "not_found")
	call(sender, "ctl.fetch.sender", fileRequest{ID: unattachedID}, "")

	verifyMirrorNotices(t, ctx, service)
	t.Run("PromiseWatches", func(t *testing.T) {
		create := func(note string) promiseWatch {
			t.Helper()
			var watch promiseWatch
			raw := call(sender, "ctl.watch.sender", map[string]any{
				"action": "create", "agent": "worker-a", "after_seconds": 60, "note": note,
			}, "")
			if err := json.Unmarshal(raw, &watch); err != nil || !messageID.MatchString(watch.ID) ||
				watch.DueAt.Sub(watch.CreatedAt) != time.Minute {
				t.Fatalf("watch response: %s", raw)
			}
			return watch
		}
		call(peer, "ctl.watch.worker-a", map[string]string{"action": "list"}, "forbidden")
		silent := create("send proof")
		cancelled := create("cancel this")
		call(sender, "ctl.watch.sender", map[string]string{"action": "cancel", "id": cancelled.ID}, "")
		noticeID := func(watch promiseWatch) string { return stableID("watch.sender." + watch.ID) }
		expected := noticeID(silent)
		advance := func(entries []messageEntry, now time.Time) {
			t.Helper()
			service.mu.Lock()
			defer service.mu.Unlock()
			if err := service.advanceWatches(ctx, entries, now, false); err != nil {
				t.Fatal(err)
			}
		}
		advance(nil, silent.DueAt)
		record, revision, err := readState[messageRecord](ctx, service.state, "message."+expected)
		if err != nil || record.Sequence == 0 || record.Envelope.Body !=
			"worker-a promised \"send proof\" 1m ago and has not reported; ping it." {
			t.Fatalf("watch notice: %+v %v", record, err)
		}
		advance(nil, silent.DueAt.Add(time.Minute))
		if _, after, err := readState[messageRecord](ctx, service.state, "message."+expected); err != nil || after != revision {
			t.Fatal("silent watch repeated")
		}
		reported := create("will report")
		advance([]messageEntry{{record: messageRecord{
			Envelope:   Envelope{From: "worker-a", To: "sender", Kind: "message"},
			AcceptedAt: reported.CreatedAt.Add(time.Second),
		}}}, reported.DueAt)
		for _, watch := range []promiseWatch{cancelled, reported} {
			if _, _, err := readState[messageRecord](ctx, service.state, "message."+noticeID(watch)); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("unexpected notice for %s: %v", watch.Note, err)
			}
		}
		if raw := call(sender, "ctl.watch.sender", map[string]string{"action": "list"}, ""); string(raw) != "{\"watches\":[]}" {
			t.Fatalf("settled watches still listed: %s", raw)
		}
		call(sender, "ctl.watch.sender", map[string]any{
			"action": "create", "agent": "worker-a", "after_seconds": 60,
			"note": strings.Repeat("<", maxWatchNoteJSON/6+1),
		}, "invalid")
		for range maxPromiseWatches {
			create(strings.Repeat("x", maxWatchNoteJSON-2))
		}
		var listed struct{ Watches []promiseWatch }
		raw := call(sender, "ctl.watch.sender", map[string]string{"action": "list"}, "")
		if err := json.Unmarshal(raw, &listed); err != nil || len(listed.Watches) != maxPromiseWatches {
			t.Fatalf("full watch list size=%d bytes watches=%d: %v", len(raw), len(listed.Watches), err)
		}
		call(sender, "ctl.watch.sender", map[string]any{
			"action": "create", "agent": "worker-a", "after_seconds": 60, "note": "over cap",
		}, "invalid")
	})
	verifyQueuedRevocations(t, ctx, service, owner)

	t.Run("CoordinatedPairs", func(t *testing.T) {
		if err := service.BackfillMessageIndexes(ctx); err != nil {
			t.Fatal(err)
		}
		defer service.messageIndex.invalidate()
		pairSender := register("pair-worker-a", "worker")
		pairRecipient := register("pair-worker-b", "worker")
		for _, name := range []string{"pair-worker-a", "pair-worker-b"} {
			admin(map[string]any{"action": "set-coordinators", "name": name, "coordinators": []string{"sender"}})
		}
		admin(map[string]any{"action": "settings", "notices_to": "sender"})
		failMirror := true
		service.mu.Lock()
		service.config.VerifyPairs = func(_ context.Context, expected []PairReadback) error {
			if len(expected) != 0 && failMirror {
				return errors.New("fixture mirror unavailable")
			}
			return nil
		}
		service.mu.Unlock()
		allow := pairRequest{Action: "allow", A: "pair-worker-a", B: "pair-worker-b"}
		legacy := map[string]string{"action": "allow", "from": allow.A, "to": allow.B}
		call(owner, "ctl.admin.owner", legacy, "invalid")
		pairKey := "pair." + allow.A + "." + allow.B
		if _, _, err := readState[bool](ctx, service.state, pairKey); !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatalf("legacy allow changed verified pair: %v", err)
		}
		call(pairSender, "ctl.pairs.pair-worker-a", allow, "forbidden")
		call(sender, "ctl.pairs.sender", pairRequest{Action: "allow", A: "worker-a", B: "worker-b"}, "forbidden")
		now := time.Now().UTC()
		send := func(stamp time.Time) Envelope {
			t.Helper()
			env := Envelope{V: 1, ID: randomID(), To: "pair-worker-b", Kind: "message",
				CreatedAt: stamp, Urgency: "normal", Body: "pending approval", ClientVersion: "1.3.0+abc"}
			var result sendResult
			raw := call(pairSender, "send.pair-worker-a", env, "")
			if err := json.Unmarshal(raw, &result); err != nil || result != (sendResult{env.ID, "pending_pair"}) {
				t.Fatalf("held send: %s", raw)
			}
			return env
		}
		newer := send(now)
		older := send(now.Add(-time.Second))
		call(pairSender, "ctl.settings.pair-worker-a", map[string]string{"delivery": "grouped:15"}, "")
		heldEntries, err := service.messages(ctx)
		if err != nil {
			t.Fatal(err)
		}
		groups := map[string][]messageEntry{}
		service.mu.Lock()
		_, err = service.teamStatus(ctx, heldEntries, groups, service.clock())
		service.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		sections := groups["pair-worker-a"]
		if len(sections) != 1 || strings.Count(sections[0].record.Envelope.Body, "held  pair-worker-b  since ") != 1 {
			t.Fatalf("expected one Team Status line for both open holds: %+v", sections)
		}
		var list struct{ Pending []pendingPair }
		raw := call(sender, "ctl.pairs.sender", pairRequest{Action: "list", Pending: true}, "")
		if err := json.Unmarshal(raw, &list); err != nil || len(list.Pending) != 1 || list.Pending[0].Count != 2 {
			t.Fatalf("pending list: %s", raw)
		}
		call(sender, "ctl.pairs.sender", allow, "invalid")
		middle := send(now.Add(-500 * time.Millisecond))
		service.mu.Lock()
		failMirror = false
		service.mu.Unlock()
		call(sender, "ctl.pairs.sender", allow, "")
		legacy["action"] = "deny"
		call(owner, "ctl.admin.owner", legacy, "invalid")
		if allowed, _, err := readState[bool](ctx, service.state, pairKey); err != nil || !allowed {
			t.Fatalf("legacy deny changed verified pair: allowed=%t err=%v", allowed, err)
		}
		previous := uint64(0)
		for _, env := range []Envelope{older, middle, newer} {
			record, _, err := readState[messageRecord](ctx, service.state, "message."+env.ID)
			if err != nil || record.Sequence <= previous || !record.HeldUntil.IsZero() {
				t.Fatalf("release order: %s sequence=%d after=%d err=%v", env.ID, record.Sequence, previous, err)
			}
			previous = record.Sequence
		}
		entries, err := service.messages(ctx)
		if err != nil {
			t.Fatal(err)
		}
		requests := 0
		for _, entry := range entries {
			env := entry.record.Envelope
			if env.Kind == "system" && strings.Contains(env.Body, "csl agents allow pair-worker-a pair-worker-b") {
				requests++
				if env.To != "sender" || env.Urgency != "urgent" {
					t.Fatalf("bad approval request: %+v", env)
				}
			}
		}
		if requests != 1 {
			t.Fatalf("approval requests=%d, want 1", requests)
		}
		deny := allow
		deny.Action = "deny"
		call(sender, "ctl.pairs.sender", deny, "")
		denied := send(now)
		call(sender, "ctl.pairs.sender", deny, "")
		if state, _, err := readState[messageState](ctx, service.state, "msg."+denied.ID); err != nil || state.State != "dropped" {
			t.Fatalf("denied hold state=%s err=%v", state.State, err)
		}
		readDrop := func(id, reason string) messageRecord {
			t.Helper()
			noticeID := stableID("held.dropped." + id)
			notice, _, err := readState[messageRecord](ctx, service.state, "message."+noticeID)
			if err != nil || notice.Envelope.To != "pair-worker-a" || notice.Sequence == 0 ||
				notice.Envelope.Urgency != "urgent" || !strings.Contains(notice.Envelope.Body, "pair-worker-a -> pair-worker-b") ||
				!strings.Contains(notice.Envelope.Body, reason+". Coordinators asked: sender.") {
				t.Fatalf("expected exact urgent drop notice despite grouped mode: %+v, %v", notice, err)
			}
			msg, err := service.stream.GetMsg(ctx, notice.Sequence)
			if err != nil {
				t.Fatal(err)
			}
			var envelope Envelope
			if err := json.Unmarshal(msg.Data, &envelope); err != nil || envelope.ID != noticeID || envelope.Kind != "system" {
				t.Fatalf("expected standalone system delivery: %+v, %v", envelope, err)
			}
			return notice
		}
		deniedNotice := readDrop(denied.ID, "approval was denied")
		call(sender, "ctl.pairs.sender", deny, "")
		if retry := readDrop(denied.ID, "approval was denied"); retry.Sequence != deniedNotice.Sequence {
			t.Fatal("denial retry published a second notice")
		}
		expiring := send(now)
		requestKey := "pair-request.pair-worker-a.pair-worker-b"
		if err := service.state.Delete(ctx, requestKey); err != nil {
			t.Fatal(err)
		}
		entries, err = service.messages(ctx)
		if err != nil {
			t.Fatal(err)
		}
		service.mu.Lock()
		err = service.advanceHeldPairs(ctx, entries, service.clock().Add(pairHold+time.Second), "", "")
		service.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		state, _, err := readState[messageState](ctx, service.state, "msg."+expiring.ID)
		if err != nil || state.State != "dropped" {
			t.Fatalf("expired hold state=%s err=%v", state.State, err)
		}
		readDrop(expiring.ID, "approval expired")
		ineligible := send(now)
		endpointKey := "agent.pair-worker-b"
		endpoint, endpointRevision, err := readState[Agent](ctx, service.state, endpointKey)
		if err != nil {
			t.Fatal(err)
		}
		changedEndpoint := endpoint
		changedEndpoint.Kind = KindRuntime
		if err := writeState(ctx, service.state, endpointKey, changedEndpoint, endpointRevision); err != nil {
			t.Fatal(err)
		}
		entries, err = service.messages(ctx)
		if err != nil {
			t.Fatal(err)
		}
		service.mu.Lock()
		err = service.advanceHeldPairs(ctx, entries, service.clock(), "", "")
		service.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		readDrop(ineligible.ID, "the pair is no longer eligible")
		_, endpointRevision, err = readState[Agent](ctx, service.state, endpointKey)
		if err != nil {
			t.Fatal(err)
		}
		if err := writeState(ctx, service.state, endpointKey, endpoint, endpointRevision); err != nil {
			t.Fatal(err)
		}
		call(pairSender, "ctl.settings.pair-worker-a", map[string]string{"delivery": "immediate"}, "")

		call(sender, "ctl.pairs.sender", allow, "")
		call(pairRecipient, "ctl.settings.pair-worker-b", map[string]string{"delivery": "grouped:15"}, "")
		queued := Envelope{V: 1, ID: randomID(), To: allow.B, Kind: "message",
			CreatedAt: now, Urgency: "normal", Body: "already queued", ClientVersion: "1.3.0+abc"}
		call(pairSender, "send.pair-worker-a", queued, "")
		waiting, _, err := readState[messageRecord](ctx, service.state, "message."+queued.ID)
		if err != nil || waiting.Sequence != 0 || !waiting.HeldUntil.IsZero() {
			t.Fatalf("expected ordinary queued message: %+v, %v", waiting, err)
		}
		service.mu.Lock()
		failMirror = true
		previousClock := service.clock
		service.clock = func() time.Time { return waiting.ReadyAt.Add(time.Second) }
		service.mu.Unlock()
		t.Cleanup(func() {
			service.mu.Lock()
			service.clock = previousClock
			service.mu.Unlock()
		})
		call(sender, "ctl.pairs.sender", allow, "invalid")
		if err := service.deliveryTick(ctx); err != nil {
			t.Fatal(err)
		}
		if state, _, err := readState[messageState](ctx, service.state, "msg."+queued.ID); err != nil || state.State != "queued" {
			t.Fatalf("unresolved pair changed queued state to %q: %v", state.State, err)
		}
		service.mu.Lock()
		failMirror = false
		service.mu.Unlock()
		call(sender, "ctl.pairs.sender", allow, "")
		if err := service.deliveryTick(ctx); err != nil {
			t.Fatal(err)
		}
		if saved, _, err := readState[messageRecord](ctx, service.state, "message."+queued.ID); err != nil || saved.Sequence == 0 {
			t.Fatalf("queued message did not publish after confirmation: %+v, %v", saved, err)
		}

		register("other-coordinator", "orchestrator")
		register("other-worker", "worker")
		admin(map[string]any{"action": "set-coordinators", "name": "other-worker", "coordinators": []string{"other-coordinator"}})
		crossTeam := pairRequest{Action: "allow", A: "other-worker", B: "pair-worker-a"}
		call(sender, "ctl.pairs.sender", crossTeam, "forbidden")
		admin(map[string]any{"action": "pairs", "pair_action": "allow", "a": crossTeam.A, "b": crossTeam.B})
		listed := call(sender, "ctl.pairs.sender", pairRequest{Action: "list"}, "")
		if !strings.Contains(string(listed), "other-worker") {
			t.Fatalf("cross-team pair missing from list: %s", listed)
		}
		crossTeam.Action = "deny"
		call(sender, "ctl.pairs.sender", crossTeam, "")
		entries, err = service.messages(ctx)
		if err != nil {
			t.Fatal(err)
		}
		notices := make(map[string]int)
		for _, entry := range entries {
			env := entry.record.Envelope
			if env.To == "other-coordinator" && env.Kind == "system" && entry.record.Sequence > 0 {
				notices[env.Body]++
			}
		}
		body := "sender applied deny to the pair other-worker ↔ pair-worker-a."
		if notices[body] != 1 {
			t.Fatalf("expected one cross-team deny notice, got %d", notices[body])
		}
	})

	t.Run("ReviewSummaries", func(t *testing.T) {
		worker := register("review-worker", "worker")
		reviewer := register("review-agent", "worker")
		ordinary := register("review-ordinary", "worker")
		admin(map[string]any{"action": "set-coordinators", "name": "review-worker", "coordinators": []string{"sender"}})
		for _, endpoint := range []string{"review-agent", "review-ordinary"} {
			admin(map[string]any{"action": "pairs", "pair_action": "allow", "a": "review-worker", "b": endpoint})
		}
		mark := map[string]string{"name": "review-agent"}
		call(worker, "ctl.set-reviewer.review-worker", mark, "forbidden")
		other := register("review-other", "orchestrator")
		call(other, "ctl.set-reviewer.review-other", mark, "")
		earlier := Envelope{V: 1, ID: randomID(), To: "review-agent", Kind: "message",
			CreatedAt: time.Now(), Urgency: "normal", Body: "READY before own coordinator marks reviewer", ClientVersion: "1.3.0+abc"}
		call(worker, "send.review-worker", earlier, "")
		if _, _, err := readState[messageRecord](ctx, service.state, "message."+stableID("review-summary."+earlier.ID+".sender")); !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatalf("other coordinator activated summaries for this team: %v", err)
		}
		call(sender, "ctl.set-reviewer.sender", mark, "")
		record, _, err := readState[Agent](ctx, service.state, "agent.review-agent")
		if err != nil || !record.Reviewer {
			t.Fatalf("reviewer mark not stored: %v", err)
		}
		for _, test := range []struct {
			conn     *nats.Conn
			from, to string
			body     string
			expected string
		}{
			{worker, "review-worker", "review-agent", "READY check this\nextra detail", "READY check this"},
			{reviewer, "review-agent", "review-worker", "APPROVE passed", "APPROVE passed"},
			{reviewer, "review-agent", "review-worker", "CHANGES requested", "CHANGES requested"},
			{reviewer, "review-agent", "review-worker", "Working through changes", ""},
			{ordinary, "review-ordinary", "review-worker", "READY ordinary note", ""},
		} {
			env := Envelope{V: 1, ID: randomID(), To: test.to, Kind: "message",
				CreatedAt: time.Now(), Urgency: "normal", Body: test.body, ClientVersion: "1.3.0+abc"}
			call(test.conn, "send."+test.from, env, "")
			call(test.conn, "send."+test.from, env, "")
			entry, _, err := readState[messageRecord](ctx, service.state, "message."+stableID("review-summary."+env.ID+".sender"))
			if test.expected == "" {
				if !errors.Is(err, jetstream.ErrKeyNotFound) {
					t.Fatalf("ordinary message emitted a review notice: %v", err)
				}
				continue
			}
			want := fmt.Sprintf("%s → %s (%s) %s", test.from, test.to, env.ID[:8], test.expected)
			if err != nil || entry.Sequence == 0 || entry.Envelope.Kind != "system" || entry.Envelope.Body != want {
				t.Fatalf("review summary mismatch: %v", err)
			}
		}
	})

	t.Run("DeliveryProgress", func(t *testing.T) {
		admin(map[string]any{"action": "quotas", "retention": 5, "urgent_cap": 1})
		a := register("progress-a", "worker")
		b := register("progress-b", "worker")
		admin(map[string]any{"action": "pairs", "pair_action": "allow", "a": "progress-a", "b": "progress-b"})
		service.mu.Lock()
		clock := service.clock
		now := clock().Add(time.Minute)
		if !now.After(service.lastAccepted) {
			now = service.lastAccepted.Add(time.Minute)
		}
		service.clock = func() time.Time { return now }
		service.mu.Unlock()
		t.Cleanup(func() {
			service.mu.Lock()
			service.clock = clock
			service.mu.Unlock()
		})
		advance := func(by time.Duration) {
			service.mu.Lock()
			now = now.Add(by)
			service.mu.Unlock()
		}
		message := Envelope{V: 1, ID: randomID(), To: "progress-b", Kind: "message",
			CreatedAt: time.Now(), Urgency: "normal", Body: "progress", ClientVersion: "1.3.0+abc"}
		assertHistoryStage := func(id, stage string, expected map[string]time.Time) {
			t.Helper()
			raw := call(a, "ctl.history.progress-a", map[string]string{"id": id}, "")
			var history struct{ Messages []historyEntry }
			if err := json.Unmarshal(raw, &history); err != nil || len(history.Messages) != 1 {
				t.Fatalf("could not read %s from history: %s", stage, raw)
			}
			entry := history.Messages[0]
			if entry.State != stage || !maps.Equal(entry.Times, expected) {
				t.Fatalf("history immediately after %s: state=%s times=%v, want %v", stage, entry.State, entry.Times, expected)
			}
		}
		call(a, "send.progress-a", message, "")
		call(a, "ctl.receipt.progress-a", sendResult{message.ID, "woken"}, "not_found")
		for _, stage := range []string{"delivered", "woken", "acked"} {
			advance(time.Second)
			raw := call(b, "ctl.receipt.progress-b", sendResult{message.ID, stage}, "")
			var receipt deliveryReceipt
			if err := json.Unmarshal(raw, &receipt); err != nil || receipt.State != stage || receipt.Times[stage].IsZero() {
				t.Fatalf("invalid %s receipt: %s", stage, raw)
			}
			// There is no scheduler tick, retry, or sleep between the
			// receipt response and either history lookup.
			assertHistoryStage(message.ID, stage, receipt.Times)
			assertHistoryStage(message.ID[:8], stage, receipt.Times)
		}
		call(b, "ctl.receipt.progress-b", sendResult{message.ID, "delivered"}, "")
		advance(time.Second)
		reply := message
		reply.ID, reply.To, reply.Kind, reply.ReplyTo = randomID(), "progress-a", "reply", &message.ID
		call(b, "send.progress-b", reply, "")
		var history struct{ Messages []historyEntry }
		raw := call(a, "ctl.history.progress-a", map[string]string{"id": message.ID}, "")
		if err := json.Unmarshal(raw, &history); err != nil || len(history.Messages) != 1 ||
			history.Messages[0].State != "replied" {
			t.Fatalf("history missing replied state: %s", raw)
		}
		var replay deliveryReceipt
		replayed := call(a, "send.progress-a", message, "")
		if err := json.Unmarshal(replayed, &replay); err != nil || replay.State != "replied" || replay.ID != message.ID ||
			!maps.Equal(replay.Times, history.Messages[0].Times) {
			t.Fatalf("sender replay did not return stage timestamps: %s", replayed)
		}
		var prior time.Time
		for _, stage := range []string{"queued", "delivered", "woken", "acked", "replied"} {
			at := history.Messages[0].Times[stage]
			if !at.After(prior) {
				t.Fatalf("history missing ordered %s timestamp: %s", stage, raw)
			}
			prior = at
		}
		call(a, "ctl.receipt.progress-a", sendResult{reply.ID, "acked"}, "")
		undelivered := message
		undelivered.ID = randomID()
		call(a, "send.progress-a", undelivered, "")
		testNotice := func(expected bool) uint64 {
			t.Helper()
			snapshot, err := service.collectDeliverySnapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			service.mu.Lock()
			entries, err := service.deliveryEntries(ctx, snapshot)
			if err == nil {
				err = service.noticeQueued(ctx, entries, now, snapshot)
			}
			service.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			record, _, err := readState[messageRecord](ctx, service.state, "message."+stableID("queued-notice."+undelivered.ID))
			if !expected && !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("notice before ten minutes: %v", err)
			}
			if expected && (err != nil || record.Sequence == 0 || record.Envelope.To != "progress-a") {
				t.Fatalf("missing queued notice: %v", err)
			}
			return record.Sequence
		}
		testNotice(false)
		advance(10*time.Minute + time.Second)
		first := testNotice(true)
		advance(time.Minute)
		if testNotice(true) != first {
			t.Fatal("queued notice repeated")
		}
		revokedTarget := undelivered
		revokedTarget.ID = randomID()
		call(a, "send.progress-a", revokedTarget, "")
		admin(map[string]any{"action": "revoke", "name": "progress-b"})
		advance(10*time.Minute + time.Second)
		testNotice(true)
		if _, _, err := readState[messageRecord](ctx, service.state, "message."+stableID("queued-notice."+revokedTarget.ID)); !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatalf("queued notice for a revoked recipient: %v", err)
		}

		register("progress-group", "orchestrator")
		admin(map[string]any{"action": "settings", "name": "progress-group", "delivery": "grouped:15"})
		admin(map[string]any{"action": "pairs", "pair_action": "allow", "a": "progress-a", "b": "progress-group"})
		advance(now.Truncate(15 * time.Minute).Add(15*time.Minute + time.Second).Sub(now))
		grouped := message
		grouped.ID, grouped.To = randomID(), "progress-group"
		call(a, "send.progress-a", grouped, "")
		undelivered = grouped
		advance(10*time.Minute + time.Second)
		testNotice(false)
		advance(5 * time.Minute)
		if err := service.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		record, _, err := readState[messageRecord](ctx, service.state, "message."+grouped.ID)
		if err != nil || record.Sequence == 0 {
			t.Fatalf("grouped message was not published in its digest: %v", err)
		}
		testNotice(false)
		advance(10 * time.Minute)
		testNotice(true)
	})

	t.Run("VisibleReplyAndGlobalHistory", func(t *testing.T) {
		a := register("visible-a", "worker")
		b := register("visible-b", "worker")
		c := register("visible-c", "worker")
		for _, direction := range [][2]string{
			{"visible-a", "visible-b"}, {"visible-a", "visible-c"}, {"visible-b", "visible-c"},
		} {
			admin(map[string]any{"action": "pairs", "pair_action": "allow", "a": direction[0], "b": direction[1]})
		}
		stamp := time.Now().UTC()
		parent := Envelope{V: 1, ID: randomID(), To: "visible-b", Kind: "message",
			CreatedAt: stamp, Urgency: "normal", Body: "visible parent", ClientVersion: "1.3.0+abc"}
		call(a, "send.visible-a", parent, "")
		reply := Envelope{V: 1, ID: randomID(), To: "visible-c", Kind: "reply", ReplyTo: &parent.ID,
			CreatedAt: stamp.Add(time.Second), Urgency: "urgent", Reason: "blocked",
			Body: "reply across pairs", ClientVersion: "1.3.0+abc"}
		call(a, "send.visible-a", reply, "")
		call(c, "ctl.settings.visible-c", map[string]string{"delivery": "grouped:15"}, "")
		reply.ID, reply.CreatedAt = randomID(), stamp.Add(2*time.Second)
		reply.Urgency, reply.Reason = "now", ""
		call(b, "send.visible-b", reply, "")
		record, _, err := readState[messageRecord](ctx, service.state, "message."+reply.ID)
		if err != nil || record.Sequence == 0 || record.Envelope.Urgency != "now" {
			t.Fatalf("now reply did not bypass grouping: sequence=%d err=%v", record.Sequence, err)
		}
		unrelated := reply.ID
		reply.ID, reply.ReplyTo = randomID(), &unrelated
		call(a, "send.visible-a", reply, "not_found")
		reply.ReplyTo, reply.Reason = &parent.ID, "blocked"
		call(a, "send.visible-a", reply, "invalid")

		var page struct {
			Messages   []historyEntry
			NextBefore string `json:"next_before"`
		}
		request := map[string]any{"since": stamp.Add(-time.Second), "last": 1}
		got := call(a, "ctl.history.visible-a", request, "")
		if err := json.Unmarshal(got, &page); err != nil || len(page.Messages) != 1 ||
			page.Messages[0].To != "visible-c" || page.Messages[0].Urgency != "urgent" ||
			page.NextBefore != page.Messages[0].ID {
			t.Fatalf("newest page: %s", got)
		}
		request["before"] = page.NextBefore
		page.NextBefore = ""
		got = call(a, "ctl.history.visible-a", request, "")
		if err := json.Unmarshal(got, &page); err != nil || len(page.Messages) != 1 ||
			page.Messages[0].ID != parent.ID || page.NextBefore != "" {
			t.Fatalf("previous page: %s", got)
		}
		request["since"] = stamp
		got = call(a, "ctl.history.visible-a", request, "")
		if err := json.Unmarshal(got, &page); err != nil || len(page.Messages) != 0 {
			t.Fatalf("strict lower bound: %s", got)
		}
	})

	t.Run("UnloadedDelivery", func(t *testing.T) {
		service.mu.Lock()
		originalClock, originalAccepted := service.clock, service.lastAccepted
		verifyPairs := service.config.VerifyPairs
		service.config.VerifyPairs = func(context.Context, []PairReadback) error { return nil }
		now := time.Now().UTC()
		if !now.After(service.lastAccepted) {
			now = service.lastAccepted.Add(time.Minute)
		}
		service.clock = func() time.Time { return now }
		service.mu.Unlock()
		t.Cleanup(func() {
			service.mu.Lock()
			service.clock, service.lastAccepted = originalClock, originalAccepted
			service.config.VerifyPairs = verifyPairs
			service.mu.Unlock()
		})
		a := register("expiry-sender", "worker")
		b := register("expiry-recipient", "worker")
		admin(map[string]any{"action": "pairs", "pair_action": "allow", "a": "expiry-sender", "b": "expiry-recipient"})
		advance := func(delta time.Duration) {
			service.mu.Lock()
			now = now.Add(delta)
			service.mu.Unlock()
		}
		send := func(label string) string {
			t.Helper()
			env := Envelope{V: 1, ID: randomID(), To: "expiry-recipient", Kind: "message", Body: label,
				Urgency: "normal", CreatedAt: time.Now().UTC(), ClientVersion: "1.3.0+abc"}
			call(a, "send.expiry-sender", env, "")
			return env.ID
		}
		status := func(ids, want []string) {
			t.Helper()
			raw := call(b, "ctl.delivery_status.expiry-recipient", map[string]any{"ids": ids}, "")
			var result struct{ Expired []string }
			if err := json.Unmarshal(raw, &result); err != nil || !slices.Equal(result.Expired, want) {
				t.Fatalf("delivery status %s, want expired %v", raw, want)
			}
		}
		admit := func(ids []string, action, handoff string, wantExpired, wantBusy []string) {
			t.Helper()
			raw := call(b, "ctl.delivery_status.expiry-recipient",
				deliveryStatusRequest{IDs: ids, Action: action, Handoff: handoff}, "")
			var result struct{ Expired, Busy []string }
			if err := json.Unmarshal(raw, &result); err != nil || !slices.Equal(result.Expired, wantExpired) ||
				!slices.Equal(result.Busy, wantBusy) {
				t.Fatalf("%s handoff result %s, want expired %v busy %v", action, raw, wantExpired, wantBusy)
			}
		}
		noticePass := func() {
			t.Helper()
			snapshot, err := service.collectDeliverySnapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			service.mu.Lock()
			entries, err := service.deliveryEntries(ctx, snapshot)
			if err == nil {
				err = service.noticeQueued(ctx, entries, now, snapshot)
			}
			service.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
		}
		readNotice := func(id string) messageRecord {
			t.Helper()
			record, _, err := readState[messageRecord](ctx, service.state, "message."+id)
			if err != nil || record.Sequence == 0 || record.Envelope.To != "expiry-sender" {
				t.Fatalf("missing published sender notice %s: %v", id, err)
			}
			return record
		}

		first := send("original while recipient is unloaded")
		stream, err := js.Stream(ctx, "CSL_MSG")
		if err != nil {
			t.Fatal(err)
		}
		consumer, err := stream.Consumer(ctx, "agent-expiry-recipient")
		if err != nil {
			t.Fatal(err)
		}
		info, err := consumer.Info(ctx)
		if err != nil || info.Config.MaxDeliver != -1 {
			t.Fatalf("created durable lost unlimited delivery: %v", err)
		}
		for attempt := uint64(1); attempt <= 21; attempt++ {
			msg, err := consumer.Next(jetstream.FetchMaxWait(time.Second))
			if err != nil {
				t.Fatalf("original unavailable on delivery attempt %d: %v", attempt, err)
			}
			meta, err := msg.Metadata()
			if err != nil || meta.NumDelivered != attempt || msg.Headers().Get("Nats-Msg-Id") != first {
				t.Fatalf("unexpected original delivery on attempt %d", attempt)
			}
			if err := msg.Nak(); err != nil {
				t.Fatal(err)
			}
		}
		status([]string{first}, nil)
		call(a, "ctl.delivery_status.expiry-sender", map[string]any{"ids": []string{first}}, "not_found")
		call(b, "ctl.delivery_status.expiry-recipient", map[string]any{"ids": []string{first, first}}, "invalid")
		advance(10*time.Minute + time.Second)
		noticePass()
		queued := readNotice(stableID("queued-notice." + first))
		noticePass()
		if readNotice(stableID("queued-notice."+first)).Sequence != queued.Sequence {
			t.Fatal("ten-minute notice repeated")
		}

		advance(2 * time.Hour)
		later := send("new activity extends the same pair session")
		advance(2 * time.Hour)
		noticePass()
		status([]string{first, later}, nil)

		resuming := send("admitted native outcome is unconfirmed")
		releasable := send("admitted but never invoked")
		protected := []string{resuming, releasable}
		token, competitor := randomID(), randomID()
		admit(protected, "admit", token, nil, nil)
		admit([]string{first, resuming}, "admit", competitor, nil, []string{resuming})
		unclaimed, _, err := readState[messageState](ctx, service.state, "msg."+first)
		if err != nil || unclaimed.Handoff != "" {
			t.Fatal("busy digest request partially admitted another member")
		}

		call(a, "ctl.close.expiry-sender", map[string]string{"with": "expiry-recipient"}, "")
		status([]string{first}, nil) // Read-only status does not commit a new expiry.
		admit([]string{first}, "admit", competitor, []string{first}, nil)
		admit(protected, "admit", token, nil, nil)
		admit([]string{releasable}, "release", competitor, nil, []string{releasable})
		admit([]string{releasable}, "release", token, []string{releasable}, nil)
		advance(time.Second)
		fresh := send("new pair session")
		admit([]string{later}, "admit", competitor, []string{later}, nil)
		noticePass()
		status([]string{first, later, fresh, resuming, releasable}, []string{first, later, releasable})
		// Reopening and scheduler passes cannot expire the exact admitted
		// operation before its delayed native receipt arrives.
		admit([]string{resuming}, "admit", token, nil, nil)
		raw := call(b, "ctl.receipt.expiry-recipient", sendResult{resuming, "delivered"}, "")
		var deliveredReceipt deliveryReceipt
		if err := json.Unmarshal(raw, &deliveredReceipt); err != nil ||
			deliveredReceipt.State != "delivered" || deliveredReceipt.Times["delivered"].IsZero() {
			t.Fatalf("recovered delivery failed after close: %s", raw)
		}
		resolved, _, err := readState[messageState](ctx, service.state, "msg."+resuming)
		if err != nil || resolved.Handoff != "" {
			t.Fatal("delivered receipt did not resolve its admission")
		}
		once := readNotice(expiredNoticeID(first))
		if !strings.Contains(once.Envelope.Body, "expired undelivered") {
			t.Fatal("expiry notice omitted its reason")
		}
		noticePass()
		if readNotice(expiredNoticeID(first)).Sequence != once.Sequence {
			t.Fatal("terminal notice repeated")
		}
		status([]string{first}, []string{first})
		state, _, err := readState[messageState](ctx, service.state, "msg."+first)
		if err != nil || state.State != "dropped" || state.Times["expired"].IsZero() || state.Times["queued"].IsZero() {
			t.Fatalf("durable terminal expiry missing: %#v, %v", state, err)
		}

		delivered := send("already delivered to native")
		call(b, "ctl.receipt.expiry-recipient", sendResult{delivered, "delivered"}, "")
		systemID := randomID()
		service.mu.Lock()
		err = service.recordServiceMessage(ctx, serviceEnvelope(systemID, "expiry-recipient", "system", "internal notice", now))
		service.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		advance(pairIdleLimit + time.Second)
		noticePass()
		status([]string{fresh, delivered, systemID, resuming}, []string{fresh})
		readNotice(expiredNoticeID(fresh))

		t.Run("StagedExpiry", func(t *testing.T) {
			setStaged := func(staged bool) {
				service.mu.Lock()
				service.config.DisableDeliveryExpiry = staged
				service.mu.Unlock()
			}
			setStaged(true)
			t.Cleanup(func() { setStaged(false) })

			readMode := func(want bool) {
				var report struct {
					Enabled *bool `json:"delivery_expiry_enabled"`
				}
				raw := admin(map[string]any{"action": "status"})
				if err := json.Unmarshal(raw, &report); err != nil || report.Enabled == nil || *report.Enabled != want {
					t.Fatalf("expected delivery expiry enabled=%t, got %v", want, report.Enabled)
				}
			}
			readMode(false)
			claimed := send("admit against closed session in staged mode")
			unclaimed := send("keep queued against closed session in staged mode")
			call(a, "ctl.close.expiry-sender", map[string]string{"with": "expiry-recipient"}, "")
			advance(10*time.Minute + time.Second)
			stagedToken := randomID()
			admit([]string{claimed, unclaimed}, "admit", stagedToken, nil, nil)
			admit([]string{claimed}, "admit", randomID(), nil, []string{claimed})
			admit([]string{unclaimed}, "release", stagedToken, nil, nil)

			// Simulate a notice recorded before a prior process could publish it.
			interruptedID := randomID()
			interrupted := serviceEnvelope(expiredNoticeID(interruptedID), "expiry-sender", "system",
				"Message "+interruptedID+" to expiry-recipient expired undelivered.", now)
			service.mu.Lock()
			_, err := service.writeExpiring(ctx, "message."+interrupted.ID,
				messageRecord{Envelope: interrupted, AcceptedAt: now, ReadyAt: now}, 0, messageAge)
			service.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			if err := service.deliveryTick(ctx); err != nil {
				t.Fatal(err)
			}
			status([]string{claimed, unclaimed, fresh}, []string{fresh})
			readNotice(stableID("queued-notice." + unclaimed))
			if _, err := service.state.Get(ctx, "message."+expiredNoticeID(unclaimed)); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("staged tick created an expiry notice: %v", err)
			}
			pending, _, err := readState[messageRecord](ctx, service.state, "message."+interrupted.ID)
			if err != nil || pending.Sequence != 0 {
				t.Fatalf("staged tick published an interrupted expiry notice: seq=%d err=%v", pending.Sequence, err)
			}
			setStaged(false)
			readMode(true)
			if err := service.deliveryTick(ctx); err != nil {
				t.Fatal(err)
			}
			status([]string{claimed, unclaimed, fresh}, []string{unclaimed, fresh})
			readNotice(expiredNoticeID(unclaimed))
			readNotice(interrupted.ID)
			call(b, "ctl.receipt.expiry-recipient", sendResult{claimed, "delivered"}, "")
		})
	})

	t.Run("SameMachineRebind", func(t *testing.T) {
		const machine = "hot-rebind-fixture"
		const name = "hot-rebind-worker"
		admin(map[string]any{"action": "register", "name": name, "role": "worker", "cli": "codex", "machine": machine})
		before, revision, err := readState[Agent](ctx, service.state, "agent."+name)
		if err != nil {
			t.Fatal(err)
		}
		old := randomID()
		if err := writeState(ctx, service.state, "session."+old, name, 0); err != nil {
			t.Fatal(err)
		}
		subject := "csl.vi.adapter." + machine + ".provision"
		adapter := fixtureConnect(t, url, machine, fixtureCredentials(t, account, machine,
			[]string{"_INBOX.csl.vi.csl-control.provision.>"}, []string{subject}))
		requesterCreds := fixtureCredentials(t, account, "same-machine-requester", []string{subject},
			[]string{"_INBOX.csl.vi.csl-control.provision.>"})
		requester, err := nats.Connect(url, nats.UserJWTAndSeed(requesterCreds.JWT, requesterCreds.Seed),
			nats.CustomInboxPrefix("_INBOX.csl.vi.csl-control.provision"))
		if err != nil {
			t.Fatal(err)
		}
		defer requester.Close()
		service.mu.Lock()
		priorConn, priorMachines := service.config.ProvisionConn, service.config.RebindMachines
		service.config.ProvisionConn, service.config.RebindMachines = requester, []string{machine}
		service.mu.Unlock()
		defer func() {
			service.mu.Lock()
			service.config.ProvisionConn, service.config.RebindMachines = priorConn, priorMachines
			service.mu.Unlock()
		}()
		missing, busy, vanished, target := randomID(), randomID(), randomID(), randomID()
		admin(map[string]any{"action": "register", "name": "hot-rebind-other", "role": "worker", "cli": "codex", "machine": machine})
		if err := writeState(ctx, service.state, "session."+busy, "hot-rebind-other", 0); err != nil {
			t.Fatal(err)
		}
		var prepareCount, commitCount, abortCount atomic.Int32
		sub, err := adapter.Subscribe(subject, func(msg *nats.Msg) {
			var request provisionRequest
			if err := json.Unmarshal(msg.Data, &request); err != nil || request.Name != name ||
				request.CLI != "codex" || request.FromThread != old || request.JWT != "" || request.Seed != "" {
				t.Error("unexpected provision request")
				return
			}
			result := provisionResult{OperationID: request.OperationID}
			switch request.Action {
			case "rebind-prepare":
				prepareCount.Add(1)
				result.State = "prepared"
				if request.Thread == missing {
					result.State, result.Step = "failed", "native_attachment"
				}
			case "rebind-commit":
				result.State = "ready"
				count := commitCount.Add(1)
				if request.Thread == vanished {
					result.State, result.Step = "failed", "native_thread_not_loaded"
				} else if count == 2 {
					result.OperationID = randomID()
				}
			case "rebind-abort":
				abortCount.Add(1)
				result.State = "aborted"
			default:
				t.Error("unexpected provision action")
			}
			body, _ := json.Marshal(result)
			if err := msg.Respond(body); err != nil {
				t.Error(err)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Unsubscribe()
		if err := adapter.FlushWithContext(ctx); err != nil {
			t.Fatal(err)
		}

		input := rebindRequest{Action: "rebind", ID: randomID(), Name: name, Machine: machine,
			FromMachine: machine, FromThread: old}
		check := func(request rebindRequest, state, step string) {
			t.Helper()
			var response enrollmentResult
			if err := json.Unmarshal(fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner", request), &response); err != nil ||
				response.State != state || response.Step != step || response.ID != request.ID {
				t.Fatalf("rebind response = %+v, %v", response, err)
			}
		}
		claim := func(thread, want string) {
			t.Helper()
			held, _, err := readState[string](ctx, service.state, "session."+thread)
			if want == "" {
				if !errors.Is(err, jetstream.ErrKeyNotFound) {
					t.Fatalf("expected no claim, got %s: %v", held, err)
				}
			} else if err != nil || held != want {
				t.Fatalf("expected claim %s, got %s: %v", want, held, err)
			}
		}

		input.Thread = missing
		check(input, "failed", "native_attachment")
		claim(missing, "")
		claim(old, name)
		input.ID, input.Thread = randomID(), busy
		check(input, "failed", "session_owned")
		claim(busy, "hot-rebind-other")
		claim(old, name)
		input.ID, input.Thread = randomID(), vanished
		check(input, "failed", "native_thread_not_loaded")
		claim(vanished, "")
		claim(old, name)
		input.ID, input.Thread = randomID(), target
		check(input, "pending", "rebind_commit")
		claim(target, name)
		claim(old, name)
		competing := input
		competing.ID = randomID()
		assertResponseCode(t, fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner", competing), "forbidden")
		check(input, "rebound", "complete")
		check(input, "rebound", "complete")
		claim(target, name)
		claim(old, "")
		after, updatedRevision, err := readState[Agent](ctx, service.state, "agent."+name)
		if err != nil || revision != updatedRevision || before.RegisteredAt != after.RegisteredAt ||
			before.RebindID != after.RebindID || prepareCount.Load() != 4 || commitCount.Load() != 3 || abortCount.Load() != 2 {
			t.Fatalf("unexpected route handoff or registry change: %v", err)
		}
	})

	for _, cli := range []string{"claude", "codex"} {
		t.Run("OwnerEnrollment/"+cli, func(t *testing.T) {
			provisionCred := fixtureCredentials(t, account, "provision",
				[]string{"csl.vi.adapter.*.provision"}, []string{"_INBOX.csl.vi.csl-control.provision.>"})
			provision, err := nats.Connect(url, nats.UserJWTAndSeed(provisionCred.JWT, provisionCred.Seed),
				nats.CustomInboxPrefix("_INBOX.csl.vi.csl-control.provision"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(provision.Close)
			adapter := fixtureConnect(t, url, "fixture-machine", fixtureCredentials(t, account, "fixture-machine",
				[]string{"_INBOX.csl.vi.csl-control.provision.>"}, []string{"csl.vi.adapter.fixture.provision", "csl.vi.adapter.destination.provision"}))
			requests, err := adapter.SubscribeSync("csl.vi.adapter.fixture.provision")
			if err != nil {
				t.Fatal(err)
			}
			if err := adapter.Flush(); err != nil {
				t.Fatal(err)
			}
			destination, err := adapter.SubscribeSync("csl.vi.adapter.destination.provision")
			if err != nil {
				t.Fatal(err)
			}
			if err := adapter.Flush(); err != nil {
				t.Fatal(err)
			}
			service.mu.Lock()
			service.config.ProvisionConn = provision
			service.config.RebindMachines = []string{"destination"}
			verifyPairs := service.config.VerifyPairs
			service.config.VerifyPairs = func(context.Context, []PairReadback) error { return nil }
			service.mu.Unlock()
			defer func() {
				service.mu.Lock()
				service.config.VerifyPairs = verifyPairs
				service.mu.Unlock()
			}()
			admin(map[string]any{"action": "settings", "notices_to": "sender"})
			name := "enrolled-" + cli
			input := enrollmentRequest{Action: "onboard", Name: name, Machine: "fixture", CLI: cli,
				Thread: "6f84c0a7-a072-418c-8cb6-0a1fcfa62f95", Coordinator: "sender"}
			foreign := input
			foreign.Coordinator = "other-coordinator"
			call(sender, "ctl.onboard.sender", foreign, "forbidden")
			var requested enrollmentResult
			raw := call(sender, "ctl.onboard.sender", input, "")
			if err := json.Unmarshal(raw, &requested); err != nil || requested.State != "pending_approval" ||
				!strings.HasPrefix(requested.ApprovalLine, "csl agents onboard "+name+" ") {
				t.Fatalf("bad approval response: %s", raw)
			}
			if _, _, err := readState[Agent](ctx, service.state, "agent."+name); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("coordinator request created an agent: %v", err)
			}
			sendOwner := func(request any) <-chan *nats.Msg {
				t.Helper()
				body, err := json.Marshal(request)
				if err != nil {
					t.Fatal(err)
				}
				out := make(chan *nats.Msg, 1)
				go func() {
					reply, _ := owner.RequestWithContext(ctx, "csl.vi.ctl.admin.owner", body)
					out <- reply
				}()
				return out
			}
			if cli == "claude" {
				conflicted := input
				conflicted.Name, conflicted.Thread, conflicted.Coordinator = "legacy-hook-conflict", randomID(), "none"
				replies := sendOwner(conflicted)
				probe, err := requests.NextMsg(5 * time.Second)
				if err != nil {
					t.Fatal(err)
				}
				if err := probe.Respond([]byte(`{"state":"failed","step":"claude_hook_preflight"}`)); err != nil {
					t.Fatal(err)
				}
				if unexpected, err := requests.NextMsg(300 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
					if unexpected != nil {
						_ = unexpected.Respond([]byte(`{"state":"ready"}`))
					}
					t.Fatalf("preflight refusal sent a second machine mutation: %v", err)
				}
				var result enrollmentResult
				reply := <-replies
				if reply == nil || json.Unmarshal(reply.Data, &result) != nil || result.State != "failed" ||
					result.Step != "install_mapping" || result.Detail != "claude_hook_preflight" {
					t.Fatalf("unexpected preflight refusal: %+v", result)
				}
				if _, _, err := readState[Agent](ctx, service.state, "agent."+conflicted.Name); !errors.Is(err, jetstream.ErrKeyNotFound) {
					t.Fatalf("preflight refusal left broker registration: %v", err)
				}
			}
			expectProvision := func(subscription *nats.Subscription, action string) provisionRequest {
				t.Helper()
				msg, err := subscription.NextMsg(5 * time.Second)
				if err != nil {
					t.Fatal(err)
				}
				var payload provisionRequest
				if err := json.Unmarshal(msg.Data, &payload); err != nil || payload.Action != action || payload.Name != name {
					t.Fatalf("invalid machine RPC for %s: %v", action, err)
				}
				if err := msg.Respond([]byte(`{"state":"ready"}`)); err != nil {
					t.Fatal(err)
				}
				return payload
			}
			expectResult := func(replies <-chan *nats.Msg, state string) {
				t.Helper()
				var result enrollmentResult
				reply := <-replies
				if reply == nil || json.Unmarshal(reply.Data, &result) != nil || result.State != state || result.Step != "complete" {
					t.Fatalf("unexpected owner enrollment result: %+v", result)
				}
				if strings.Contains(string(reply.Data), "seed") || strings.Contains(string(reply.Data), "jwt") {
					t.Fatal("owner response included credentials")
				}
			}
			testReceipt := func(installed provisionRequest, id string) map[string]string {
				t.Helper()
				key, err := nkeys.FromSeed([]byte(installed.Seed))
				if err != nil {
					t.Fatal(err)
				}
				defer key.Wipe()
				signature, err := key.Sign([]byte("csl-onboard:" + id))
				if err != nil {
					t.Fatal(err)
				}
				return map[string]string{"id": id, "state": "acked", "proof": base64.StdEncoding.EncodeToString(signature)}
			}
			witnessID := func(installed provisionRequest) string {
				t.Helper()
				claims, err := jwt.DecodeUserClaims(installed.JWT)
				if err != nil {
					t.Fatal(err)
				}
				return enrollmentTestID(name, input.Thread, claims.Subject)
			}
			onboard := sendOwner(input)
			payload := expectProvision(requests, "onboard")
			if payload.JWT == "" || payload.Seed == "" || payload.Thread != input.Thread || payload.CLI != input.CLI {
				t.Fatal("machine RPC missing mapper fields")
			}
			worker := fixtureConnect(t, url, name, credentials{JWT: payload.JWT, Seed: payload.Seed})
			testID := witnessID(payload)
			oldPayload := payload
			if !awaitEnrollment(ctx, func() (bool, error) {
				record, _, err := readState[messageRecord](ctx, service.state, "message."+testID)
				if errors.Is(err, jetstream.ErrKeyNotFound) {
					return false, nil
				}
				return record.Sequence != 0, err
			}) {
				t.Fatal("test failed to reach the inbox")
			}
			select {
			case <-onboard:
				t.Fatal("owner received success before the delivery ACK")
			default:
			}
			call(worker, "ctl.receipt."+name, testReceipt(payload, testID), "")
			expectResult(onboard, "onboarded")
			for _, key := range []string{"pair." + name + ".sender", "pair.sender." + name} {
				if allowed, _, err := readState[bool](ctx, service.state, key); err != nil || !allowed {
					t.Fatalf("coordinator pair %s was not allowed by onboarding: %v", key, err)
				}
			}
			// Back-to-back onboards on one machine: the second waits for the
			// enrollment lock, and a busy machine reply is retried.
			nextProvision := func(action string) (*nats.Msg, provisionRequest) {
				t.Helper()
				msg, err := requests.NextMsg(10 * time.Second)
				if err != nil {
					t.Fatal(err)
				}
				var payload provisionRequest
				if err := json.Unmarshal(msg.Data, &payload); err != nil || payload.Action != action {
					t.Fatalf("invalid machine RPC for %s: %s", action, msg.Data)
				}
				return msg, payload
			}
			ackTest := func(installed provisionRequest) {
				t.Helper()
				claims, err := jwt.DecodeUserClaims(installed.JWT)
				if err != nil {
					t.Fatal(err)
				}
				id := enrollmentTestID(installed.Name, installed.Thread, claims.Subject)
				if !awaitEnrollment(ctx, func() (bool, error) {
					record, _, err := readState[messageRecord](ctx, service.state, "message."+id)
					if errors.Is(err, jetstream.ErrKeyNotFound) {
						return false, nil
					}
					return record.Sequence != 0, err
				}) {
					t.Fatal("test failed to reach the inbox")
				}
				conn := fixtureConnect(t, url, installed.Name, credentials{JWT: installed.JWT, Seed: installed.Seed})
				call(conn, "ctl.receipt."+installed.Name, testReceipt(installed, id), "")
			}
			first := input
			first.Name, first.Thread = name+"-b", randomID()
			second := input
			second.Name, second.Thread = name+"-c", randomID()
			firstReply, secondReply := sendOwner(first), sendOwner(second)
			busy, _ := nextProvision("onboard")
			if err := busy.Respond([]byte(`{"state":"failed","step":"machine_busy"}`)); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				msg, installed := nextProvision("onboard")
				if err := msg.Respond([]byte(`{"state":"ready"}`)); err != nil {
					t.Fatal(err)
				}
				ackTest(installed)
			}
			for _, reply := range []<-chan *nats.Msg{firstReply, secondReply} {
				var result enrollmentResult
				msg := <-reply
				if msg == nil || json.Unmarshal(msg.Data, &result) != nil || result.State != "onboarded" {
					t.Fatalf("back-to-back onboard did not succeed: %+v", result)
				}
			}
			// A failed delivery test undoes the new registration: machine
			// mapping, credential, test message and agent record.
			lost := input
			lost.Name, lost.Thread = name+"-lost", randomID()
			body, err := json.Marshal(lost)
			if err != nil {
				t.Fatal(err)
			}
			short, stop := context.WithTimeout(ctx, rollbackReserve+2*time.Second)
			defer stop()
			abandoned := make(chan enrollmentResult, 1)
			go func() {
				result, _ := service.enrollmentAs(short, body, "owner")
				abandoned <- result
			}()
			msg, lostInstall := nextProvision("onboard")
			if err := msg.Respond([]byte(`{"state":"ready"}`)); err != nil {
				t.Fatal(err)
			}
			removal, _ := nextProvision("offboard")
			if err := removal.Respond([]byte(`{"state":"ready"}`)); err != nil {
				t.Fatal(err)
			}
			if result := <-abandoned; result.State != "failed" || result.Step != "delivery_ack" || result.Detail != "" {
				t.Fatalf("expected a clean delivery_ack failure: %+v", result)
			}
			if _, _, err := readState[Agent](ctx, service.state, "agent."+lost.Name); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("failed enrollment left its agent record: %v", err)
			}
			if _, _, err := readState[revocation](ctx, service.state, "revoked."+lost.Name); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatal("rollback blocked the name for a retry")
			}
			if _, _, err := readState[string](ctx, service.state, "session."+lost.Thread); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("rollback kept the session claim: %v", err)
			}
			claims, err := jwt.DecodeUserClaims(lostInstall.JWT)
			if err != nil {
				t.Fatal(err)
			}
			lostID := enrollmentTestID(lost.Name, lost.Thread, claims.Subject)
			if record, _, err := readState[messageRecord](ctx, service.state, "message."+lostID); err != nil || !record.OnboardAbandoned {
				t.Fatalf("delivery test was not abandoned: %v", err)
			}
			if _, err := nats.Connect(url, nats.UserJWTAndSeed(lostInstall.JWT, lostInstall.Seed)); err == nil {
				t.Fatal("abandoned credential still authenticates")
			}
			// inspect and doctor relay the machine's answer without the control lock.
			for _, action := range []string{"inspect", "doctor"} {
				reply := sendOwner(map[string]any{"action": action, "name": name})
				msg, err := requests.NextMsg(5 * time.Second)
				if err != nil {
					t.Fatal(err)
				}
				var asked map[string]string
				if json.Unmarshal(msg.Data, &asked) != nil || asked["action"] != action || asked["name"] != name || len(asked) != 2 {
					t.Fatalf("bad machine %s request: %s", action, msg.Data)
				}
				call(sender, "ctl.status.sender", map[string]any{}, "")
				facts := `{"session":"` + input.Thread + `","adapter":"ready","hooks":"ok"}`
				answer := `{"state":"ready","step":"inspect","inspect":` + facts + `}`
				if action == "doctor" {
					answer = `{"state":"ready","step":"doctor","doctor":{"inspect":` + facts +
						`,"findings":[{"check":"adapter","state":"fixed","detail":"stopped -> ready"}]}}`
				}
				if err := msg.Respond([]byte(answer)); err != nil {
					t.Fatal(err)
				}
				var result inspection
				got := <-reply
				if got == nil || json.Unmarshal(got.Data, &result) != nil || result.Name != name || result.Machine != "fixture" ||
					!bytes.Contains(result.Inspect, []byte(input.Thread)) {
					t.Fatalf("bad %s result: %v", action, got)
				}
				if action == "doctor" && (len(result.Findings) != 1 || result.Findings[0].State != "fixed") {
					t.Fatalf("doctor findings not relayed: %+v", result.Findings)
				}
			}
			var unknown inspection
			missingReply := <-sendOwner(map[string]any{"action": "inspect", "name": "inspect-nobody"})
			if missingReply == nil || json.Unmarshal(missingReply.Data, &unknown) != nil {
				t.Fatal("inspect of an unknown agent did not answer")
			}
			assertResponseCode(t, missingReply.Data, "not_found")
			// fork: the source machine forks the session, then the fork is
			// onboarded as a new agent; its session cannot be bound twice.
			forkName := name + "-fork"
			forkSession := randomID()
			forked := sendOwner(map[string]any{"action": "fork", "source": name, "name": forkName})
			forkMsg, err := requests.NextMsg(5 * time.Second)
			if err != nil {
				t.Fatal(err)
			}
			var forkAsk map[string]string
			if json.Unmarshal(forkMsg.Data, &forkAsk) != nil || forkAsk["action"] != "fork" || forkAsk["name"] != name ||
				forkAsk["as"] != forkName || len(forkAsk) != 3 {
				t.Fatalf("bad machine fork request: %s", forkMsg.Data)
			}
			if err := forkMsg.Respond([]byte(`{"state":"ready","step":"forked","session":"` + forkSession + `"}`)); err != nil {
				t.Fatal(err)
			}
			installMsg, err := requests.NextMsg(5 * time.Second)
			if err != nil {
				t.Fatal(err)
			}
			var forkInstall provisionRequest
			if json.Unmarshal(installMsg.Data, &forkInstall) != nil || forkInstall.Action != "onboard" ||
				forkInstall.Name != forkName || forkInstall.Thread != forkSession || forkInstall.CLI != cli {
				t.Fatalf("fork was not onboarded on its new session: %s", installMsg.Data)
			}
			if err := installMsg.Respond([]byte(`{"state":"ready"}`)); err != nil {
				t.Fatal(err)
			}
			forkClaims, err := jwt.DecodeUserClaims(forkInstall.JWT)
			if err != nil {
				t.Fatal(err)
			}
			forkTest := enrollmentTestID(forkName, forkSession, forkClaims.Subject)
			if !awaitEnrollment(ctx, func() (bool, error) {
				record, _, err := readState[messageRecord](ctx, service.state, "message."+forkTest)
				if errors.Is(err, jetstream.ErrKeyNotFound) {
					return false, nil
				}
				return record.Sequence != 0, err
			}) {
				t.Fatal("fork test failed to reach the inbox")
			}
			forkConn := fixtureConnect(t, url, forkName, credentials{JWT: forkInstall.JWT, Seed: forkInstall.Seed})
			call(forkConn, "ctl.receipt."+forkName, testReceipt(forkInstall, forkTest), "")
			var forkResult enrollmentResult
			if got := <-forked; got == nil || json.Unmarshal(got.Data, &forkResult) != nil ||
				forkResult.State != "forked" || forkResult.ID != forkSession {
				t.Fatalf("fork did not complete: %+v", forkResult)
			}
			if record, _, err := readState[Agent](ctx, service.state, "agent."+forkName); err != nil ||
				!slices.Contains(record.Coordinators, "sender") || record.Machine != "fixture" || record.ForkedFrom != name {
				t.Fatalf("fork did not inherit the source coordinator and machine: %+v", record)
			}
			var duplicate enrollmentResult
			twice := input
			twice.Name, twice.Thread = name+"-twice", forkSession
			if got := <-sendOwner(twice); got == nil || json.Unmarshal(got.Data, &duplicate) != nil ||
				duplicate.Step != "session_owned" || duplicate.Detail != forkName {
				t.Fatalf("second binding of a session was not refused with its owner: %+v", duplicate)
			}
			var again enrollmentResult
			if got := <-sendOwner(map[string]any{"action": "fork", "source": name, "name": forkName}); got == nil ||
				json.Unmarshal(got.Data, &again) != nil || again.State != "failed" || again.Step != "validate" {
				t.Fatalf("fork onto an existing name was not refused: %+v", again)
			}
			retry := sendOwner(input)
			payload = expectProvision(requests, "onboard")
			retryID := witnessID(payload)
			if retryID == testID {
				t.Fatal("re-enrollment reused a previous delivery witness")
			}
			if !awaitEnrollment(ctx, func() (bool, error) {
				record, _, err := readState[messageRecord](ctx, service.state, "message."+retryID)
				if errors.Is(err, jetstream.ErrKeyNotFound) {
					return false, nil
				}
				return record.Sequence != 0, err
			}) {
				t.Fatal("re-enrollment did not publish a new delivery test")
			}
			select {
			case <-retry:
				t.Fatal("previous ACK satisfied the new enrollment")
			default:
			}
			reloaded := fixtureConnect(t, url, name, credentials{JWT: payload.JWT, Seed: payload.Seed})
			call(worker, "ctl.receipt."+name, sendResult{retryID, "acked"}, "forbidden")
			call(worker, "ctl.receipt."+name, testReceipt(oldPayload, retryID), "forbidden")
			call(reloaded, "ctl.receipt."+name, testReceipt(payload, retryID), "")
			expectResult(retry, "onboarded")
			archiveID := randomID()
			stamp := time.Now().UTC().Add(-time.Hour)
			row := hubHistoryRow{ID: archiveID, From: name, To: "sender", FromMachine: "fixture",
				ToMachine: "fixture", CreatedAt: stamp, State: "delivered", Body: "history before move"}
			admin(map[string]any{"action": "import-hub-history", "history": &row})
			admin(map[string]any{"action": "pairs", "pair_action": "allow", "a": name, "b": "sender"})
			move := rebindRequest{Action: "rebind", ID: randomID(), Name: name, FromMachine: "fixture",
				Machine: "destination", Thread: randomID()}
			call(peer, "ctl.move.worker-a", map[string]string{"name": name, "to": move.Machine, "id": move.ID}, "forbidden")
			var approval enrollmentResult
			got := call(sender, "ctl.move.sender", map[string]any{"name": name, "to": move.Machine,
				"id": move.ID, "now_if_idle": true}, "")
			if err := json.Unmarshal(got, &approval); err != nil || approval.State != "pending_approval" ||
				approval.ID != move.ID || !strings.HasSuffix(approval.ApprovalLine, move.ID+" --now-if-idle") {
				t.Fatal("coordinator did not receive the scoped move approval line")
			}
			unsupported := move
			unsupported.ID, unsupported.Machine = randomID(), "unsupported"
			got = call(owner, "ctl.admin.owner", unsupported, "")
			var preflight enrollmentResult
			if err := json.Unmarshal(got, &preflight); err != nil || preflight.ID != unsupported.ID ||
				preflight.State != "failed" || preflight.Step != "pre_fence" || !preflight.SourceResumeSafe {
				t.Fatal("unavailable destination did not return a definitive pre-fence result")
			}
			// Test a credential issued by the older expiry-only writer.
			var legacy credentials
			if cli == "claude" {
				agent, _, err := readState[Agent](ctx, service.state, "agent."+name)
				if err != nil {
					t.Fatal(err)
				}
				var public string
				legacy, public, err = issueCredentials(account, service.config.Account, "vi", name, agent, time.Now())
				if err != nil {
					t.Fatal(err)
				}
				if err := writeState(ctx, service.state, "credential."+name+"."+public, legacy.ExpiresAt, 0); err != nil {
					t.Fatal(err)
				}
			}
			answerSource := func(result provisionResult) {
				t.Helper()
				if cli != "codex" {
					return
				}
				message, err := requests.NextMsg(5 * time.Second)
				if err != nil {
					t.Fatal(err)
				}
				var request provisionRequest
				if err := json.Unmarshal(message.Data, &request); err != nil ||
					request != (provisionRequest{Action: "rebind-source-check", Name: name, OperationID: move.ID}) {
					t.Fatalf("unexpected source guard request: %+v, %v", request, err)
				}
				body, err := json.Marshal(result)
				if err != nil {
					t.Fatal(err)
				}
				if err := message.Respond(body); err != nil {
					t.Fatal(err)
				}
			}
			if cli == "codex" {
				blocker := randomID()
				for _, probe := range []struct {
					reply provisionResult
					step  string
					ids   []string
				}{
					{provisionResult{State: "ready", Step: "source_guard", OperationID: randomID()}, "source_guard", nil},
					{provisionResult{State: "busy", Step: "source_inflight", OperationID: move.ID, BlockingIDs: []string{blocker}},
						"source_inflight", []string{blocker}},
				} {
					result := sendOwner(move)
					answerSource(probe.reply)
					var refused enrollmentResult
					if res := <-result; res == nil || json.Unmarshal(res.Data, &refused) != nil ||
						refused.State != "pending" || refused.Step != probe.step || !slices.Equal(refused.BlockingIDs, probe.ids) {
						t.Fatalf("source guard returned %+v", refused)
					}
					agent, _, err := readState[Agent](ctx, service.state, "agent."+name)
					if err != nil || agent.Machine != "fixture" || agent.RebindID != "" {
						t.Fatalf("blocked source changed the live identity: %+v, %v", agent, err)
					}
					state, _, _, err := service.readRebind(ctx, "rebind."+move.ID)
					if err != nil || state.Key != "" || len(state.Batch) != 0 {
						t.Fatalf("blocked source advanced credential mutation: %+v, %v", state, err)
					}
				}
			}
			sourceReady := provisionResult{State: "ready", Step: "source_guard", OperationID: move.ID}

			// Source JWT issuance precedes this simulated backward clock step.
			originalClock := service.clock
			backwardClock := func() time.Time { return time.Now().Add(-time.Hour) }
			setClock := func(clock func() time.Time) {
				service.mu.Lock()
				defer service.mu.Unlock()
				service.clock = clock
			}
			setClock(backwardClock)
			defer setClock(originalClock)
			revoke := service.config.RevokeUsers
			service.config.RevokeUsers = func(context.Context, []string, time.Time) error {
				return errors.New("injected peer unavailable")
			}
			result := sendOwner(move)
			answerSource(sourceReady)
			reply := <-result
			if reply == nil {
				t.Fatal("source guard did not reach the revocation path")
			}
			got = reply.Data
			service.config.RevokeUsers = revoke
			var pending enrollmentResult
			if err := json.Unmarshal(got, &pending); err != nil || pending.State != "pending" ||
				pending.Step != "broker_revocation" || pending.SourceResumeSafe {
				t.Fatal("failed cutoff was reported as safe to resume")
			}
			opKey := "rebind." + move.ID
			op, _, err := readState[rebindOperation](ctx, service.state, opKey)
			expectedBatch := 2
			if legacy.JWT != "" {
				expectedBatch++
			}
			if err != nil || op.Phase != "fence" || len(op.Batch) != expectedBatch || op.Key != "" ||
				op.Cutoff.Before(time.Now().Add(-time.Minute)) {
				t.Fatal("failed cutoff did not keep an effective old-key batch")
			}
			call(owner, "ctl.admin.owner", map[string]any{"action": "register", "name": name,
				"role": "worker", "cli": cli, "machine": "fixture"}, "forbidden")
			moving := make(chan enrollmentResult, 1)
			go func() {
				callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				body, _ := json.Marshal(move)
				result, _ := service.runEnrollment(callCtx, "rebind", body, "owner")
				moving <- result
			}()
			answerSource(sourceReady)
			installed := expectProvision(destination, "onboard")
			if installed.Thread != move.Thread || installed.CLI != cli {
				t.Fatal("destination did not receive the requested thread")
			}
			assertDenied := func(rawJWT, seed string) {
				t.Helper()
				conn, err := nats.Connect(url, nats.UserJWTAndSeed(rawJWT, seed))
				if err == nil {
					conn.Close()
					t.Fatal("credential still connects after fencing")
				}
			}
			for _, old := range []provisionRequest{oldPayload, payload} {
				assertDenied(old.JWT, old.Seed)
			}
			if legacy.JWT != "" {
				assertDenied(legacy.JWT, legacy.Seed)
			}
			witness := func(cred provisionRequest) string {
				t.Helper()
				claims, err := jwt.DecodeUserClaims(cred.JWT)
				if err != nil {
					t.Fatal(err)
				}
				id := enrollmentTestID(name, move.Thread, claims.Subject)
				if !awaitEnrollment(ctx, func() (bool, error) {
					record, _, err := readState[messageRecord](ctx, service.state, "message."+id)
					if errors.Is(err, jetstream.ErrKeyNotFound) {
						return false, nil
					}
					return record.Sequence != 0, err
				}) {
					t.Fatal("move witness was not published")
				}
				return id
			}
			expiredID := witness(installed)
			if settled := <-moving; settled.State != "pending" || settled.Step != "delivery_ack" {
				t.Fatalf("unacknowledged move did not remain pending: %+v", settled)
			}
			op, opRevision, err := readState[rebindOperation](ctx, service.state, opKey)
			claims, claimErr := jwt.DecodeUserClaims(installed.JWT)
			if err != nil || claimErr != nil || op.KeyCutoff.Unix() != claims.IssuedAt || op.KeyExpires.Unix() != claims.Expires {
				t.Fatal("candidate timestamps do not match its JWT")
			}
			oldState := "dropped"
			if cli == "claude" {
				// The late signed ACK is durable. Simulate a release write
				// that committed after expiry and whose response was lost.
				previous := fixtureConnect(t, url, name, credentials{JWT: installed.JWT, Seed: installed.Seed})
				call(previous, "ctl.receipt."+name, testReceipt(installed, expiredID), "")
				op.Phase = "released"
				op.KeyExpires = time.Now().Add(-time.Second)
				if err := writeState(ctx, service.state, opKey, op, opRevision); err != nil {
					t.Fatal(err)
				}
				call(owner, "ctl.admin.owner", map[string]any{"action": "register", "name": name,
					"role": "worker", "cli": cli, "machine": "destination"}, "forbidden")
				oldState = "acked"
			}
			setClock(func() time.Time { return op.KeyExpires.Add(time.Second) })
			if err := json.Unmarshal(call(owner, "ctl.admin.owner", move, ""), &pending); err != nil ||
				pending.State != "pending" || pending.Step != "replace_expired_key" {
				t.Fatal("expired witness did not enter replacement")
			}
			setClock(backwardClock)
			resumed := sendOwner(move)
			replacement := expectProvision(destination, "onboard")
			assertDenied(installed.JWT, installed.Seed)
			movedID := witness(replacement)
			if movedID == expiredID {
				t.Fatal("replacement reused expired witness ID")
			}
			moved := fixtureConnect(t, url, name, credentials{JWT: replacement.JWT, Seed: replacement.Seed})
			var superseded sendResult
			lookup := map[string]string{"id": expiredID}
			if err := json.Unmarshal(call(moved, "ctl.enrollment_witness."+name, lookup, ""), &superseded); err != nil ||
				superseded.ID != expiredID || superseded.State != "abandoned" {
				t.Fatal("receiver cannot distinguish the abandoned witness")
			}
			call(sender, "ctl.enrollment_witness.sender", lookup, "not_found")
			late := call(moved, "ctl.receipt."+name, testReceipt(installed, expiredID), "")
			if err := json.Unmarshal(late, &superseded); err != nil || superseded.State != oldState {
				t.Fatal("abandoned witness did not preserve its historical state")
			}
			call(moved, "ctl.receipt."+name, testReceipt(installed, movedID), "forbidden")
			call(moved, "ctl.receipt."+name, testReceipt(replacement, movedID), "")
			expectResult(resumed, "rebound")
			committed, _, committedAt, err := service.readRebind(ctx, opKey)
			if err != nil || !rebindReleased(committed, committedAt) {
				t.Fatal("successful release has no valid durable timestamp")
			}
			setClock(func() time.Time { return committed.KeyExpires.Add(time.Hour) })
			expectResult(sendOwner(move), "rebound")
			setClock(originalClock)
			move.Thread = randomID()
			call(owner, "ctl.admin.owner", move, "invalid")
			agent, _, err := readState[Agent](ctx, service.state, "agent."+name)
			if err != nil || agent.Machine != "destination" || agent.RebindID != committed.Request.ID ||
				!slices.Equal(agent.Coordinators, []string{"sender"}) || !slices.Equal(agent.HistoryPins, []string{"fixture"}) {
				t.Fatal("rebind did not preserve the registry and archive pins")
			}
			rawHistory := call(moved, "ctl.history."+name, map[string]string{"id": archiveID}, "")
			var history struct{ Messages []historyEntry }
			if err := json.Unmarshal(rawHistory, &history); err != nil || len(history.Messages) != 1 ||
				history.Messages[0].ID != archiveID {
				t.Fatal("rebind did not preserve original archived history")
			}
			allowed, _, pendingPair, err := service.pairAllowed(ctx, name, "sender")
			if err != nil || !allowed || pendingPair {
				t.Fatal("rebind did not preserve the original pair grant")
			}
			offboard := sendOwner(enrollmentRequest{Action: "offboard", Name: name})
			payload = expectProvision(destination, "offboard")
			if payload.JWT != "" || payload.Seed != "" {
				t.Fatal("offboard unnecessarily included credentials")
			}
			if err := service.ApplyRevocations(ctx); err != nil {
				t.Fatal(err)
			}
			expectResult(offboard, "offboarded")
		})
	}

	t.Run("PublishedHierarchy", func(t *testing.T) {
		coordinator := register("hierarchy-orch", "orchestrator")
		worker := register("hierarchy-worker", "worker")
		updates, err := worker.SubscribeSync("csl.vi.agent.hierarchy-worker.wake")
		if err != nil {
			t.Fatal(err)
		}
		defer updates.Unsubscribe()
		if err := worker.FlushWithContext(ctx); err != nil {
			t.Fatal(err)
		}
		policy := hierarchyPolicy{Owner: "Luis", Orchestrators: map[string]delegationEntry{
			"hierarchy-orch": {Lane: "CSL comms", Since: "2026-11-29", Scopes: []string{"Pairs and onboarding"}},
		}}
		set := map[string]any{"action": "delegations-set", "delegations": policy}
		call(worker, "ctl.admin.hierarchy-worker", set, "forbidden")
		bad := hierarchyPolicy{Owner: "Luis", Orchestrators: map[string]delegationEntry{
			"hierarchy-worker": {Lane: "CSL comms", Since: "2026-11-29"},
		}}
		call(owner, "ctl.admin.owner", map[string]any{"action": "delegations-set", "delegations": bad}, "invalid")
		admin(set)
		read := func(revision uint64) hierarchyDocument {
			var result hierarchyDocument
			raw := call(worker, "ctl.hierarchy.hierarchy-worker", map[string]uint64{"revision": revision}, "")
			if err := json.Unmarshal(raw, &result); err != nil || result.Revision == 0 {
				t.Fatalf("invalid hierarchy response: %s", raw)
			}
			return result
		}
		hint := func(revision uint64) {
			t.Helper()
			message, err := updates.NextMsgWithContext(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]uint64
			if err := json.Unmarshal(message.Data, &fields); err != nil || fields["hierarchy_revision"] != revision || len(fields) != 1 {
				t.Fatalf("unexpected hierarchy hint: %s", message.Data)
			}
		}
		first := read(0)
		for _, expected := range []string{"Luis alone decides", "CSL comms (since 2026-11-29)", "hierarchy-worker (worker, fixture)"} {
			if !strings.Contains(first.Markdown, expected) {
				t.Fatalf("hierarchy omitted %q: %s", expected, first.Markdown)
			}
		}
		hint(first.Revision)
		if same := read(first.Revision); same.Revision != first.Revision || same.Markdown != "" {
			t.Fatalf("unchanged revision returned the document: %#v", same)
		}
		admin(map[string]any{"action": "set-coordinators", "name": "hierarchy-worker", "coordinators": []string{"hierarchy-orch"}})
		call(coordinator, "ctl.set-reviewer.hierarchy-orch", map[string]string{"name": "hierarchy-worker"}, "")
		if err := service.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		next := read(first.Revision)
		if next.Revision <= first.Revision || !strings.Contains(next.Markdown, "coordinators hierarchy-orch. Reviewer for hierarchy-orch.") {
			t.Fatalf("registry change did not advance hierarchy: %#v", next)
		}
		hint(next.Revision)
		admin(set)
		if same := read(next.Revision); same.Revision != next.Revision || same.Markdown != "" {
			t.Fatalf("identical policy unexpectedly republished the file: %#v", same)
		}
		// Seed a large roster in one batch under the active writer lock.
		service.mu.Lock()
		service.invalidateHierarchy("roster_write", "agent.*")
		for i := range 480 {
			name := fmt.Sprintf("hierarchy-growth-%03d", i)
			agent := Agent{Role: "worker", CLI: "codex", Machine: strings.Repeat("x", 120), Delivery: "immediate"}
			if err := writeState(ctx, service.state, "agent."+name, agent, 0); err != nil {
				service.mu.Unlock()
				t.Fatal(err)
			}
		}
		service.mu.Unlock()
		paged := read(next.Revision)
		if paged.Revision <= next.Revision || paged.NextOffset == 0 || paged.NextOffset != len(paged.Markdown) {
			t.Fatalf("roster growth did not publish a new paged revision: %d offset %d", paged.Revision, paged.NextOffset)
		}
		follow := func(revision uint64, offset int, expected string) hierarchyDocument {
			t.Helper()
			raw := call(worker, "ctl.hierarchy.hierarchy-worker", map[string]any{"revision": revision, "offset": offset}, expected)
			var page hierarchyDocument
			if err := json.Unmarshal(raw, &page); err != nil || len(raw) > maxHierarchy {
				t.Fatalf("invalid encoded page with %d bytes: %v", len(raw), err)
			}
			return page
		}
		follow(paged.Revision, 10000000, "invalid")
		joined := paged.Markdown
		for offset := paged.NextOffset; offset != 0; {
			page := follow(paged.Revision, offset, "")
			if page.Revision != paged.Revision || page.Restart || page.Markdown == "" {
				t.Fatal("failed to continue across hierarchy pages")
			}
			joined += page.Markdown
			offset = page.NextOffset
		}
		if len(joined) <= maxHierarchy || !strings.Contains(joined, "hierarchy-growth-479") {
			t.Fatal("paged hierarchy omitted valid roster growth")
		}
		register("hierarchy-after-page", "worker")
		restart := follow(paged.Revision, paged.NextOffset, "")
		if !restart.Restart || restart.Revision <= paged.Revision || restart.Markdown != "" {
			t.Fatalf("changed document did not require restart: %#v", restart)
		}
	})

	t.Run("ScopedOwnerDelegate", func(t *testing.T) {
		ordinary := register("comms-orchestrator", "orchestrator")
		register("delegated-worker-a", "worker")
		register("delegated-worker-b", "worker")
		subject := "csl.vi.delegated.comms-orchestrator"
		prefix := "_INBOX.csl.vi.delegated.comms-orchestrator"
		cred := fixtureCredentials(t, account, "delegate-key", []string{subject}, []string{prefix + ".>"})
		delegate, err := nats.Connect(url, nats.UserJWTAndSeed(cred.JWT, cred.Seed), nats.CustomInboxPrefix(prefix))
		if err != nil {
			t.Fatal(err)
		}
		defer delegate.Close()
		check := func(request map[string]any, expected string) []byte {
			t.Helper()
			raw := fixtureRequest(t, ctx, delegate, subject, request)
			assertResponseCode(t, raw, expected)
			return raw
		}
		check(map[string]any{"action": "create-tenant", "tenant": "forbidden"}, "forbidden")
		check(map[string]any{"action": "revoke", "name": "delegated-worker-a"}, "forbidden")
		check(map[string]any{"action": "pairs", "pair_action": "list"}, "forbidden")
		// Read-only fleet status, as the owner sees it.
		if raw := check(map[string]any{"action": "status"}, ""); !strings.Contains(string(raw), "delegated-worker-a") {
			t.Fatalf("delegated status does not list the fleet: %s", raw)
		}
		t.Run("CommsStatusIdentityFence", func(t *testing.T) {
			request := map[string]any{"action": "comms-status"}
			check(request, "")
			for _, change := range []string{"rebind", "revoke"} {
				t.Run(change, func(t *testing.T) {
					payload, err := json.Marshal(request)
					if err != nil {
						t.Fatal(err)
					}
					statusGate.enabled.Store(true)
					defer statusGate.enabled.Store(false)
					readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
					defer cancel()
					type reply struct {
						message *nats.Msg
						err     error
					}
					done := make(chan reply, 1)
					go func() {
						message, err := delegate.RequestWithContext(readCtx, subject, payload)
						done <- reply{message, err}
					}()
					select {
					case <-statusGate.started:
					case <-readCtx.Done():
						t.Fatal("delegated status did not reach its scan")
					}

					const caller = "comms-orchestrator"
					var restore func() error
					func() {
						service.mu.Lock()
						defer service.mu.Unlock()
						if change == "revoke" {
							key := "revoked." + caller
							_, err := service.writeExpiring(ctx, key, revocation{Blocked: true}, 0, messageAge)
							if err != nil {
								t.Fatal(err)
							}
							restore = func() error { return service.state.Delete(ctx, key) }
							return
						}
						key := "agent." + caller
						original, revision, err := readState[Agent](ctx, service.state, key)
						if err != nil {
							t.Fatal(err)
						}
						changed := original
						changed.RebindID = randomID()
						if err := writeState(ctx, service.state, key, changed, revision); err != nil {
							t.Fatal(err)
						}
						restore = func() error {
							_, revision, err := readState[Agent](ctx, service.state, key)
							if err != nil {
								return err
							}
							return writeState(ctx, service.state, key, original, revision)
						}
					}()
					defer func() {
						service.mu.Lock()
						defer service.mu.Unlock()
						if err := restore(); err != nil {
							t.Error(err)
						}
					}()
					statusGate.release <- struct{}{}
					result := <-done
					if result.err != nil {
						t.Fatal(result.err)
					}
					assertResponseCode(t, result.message.Data, "forbidden")
				})
			}
		})
		t.Run("RoleInPlace", func(t *testing.T) {
			const lead, member = "role-change-lead", "role-change-member"
			leadConn := register(lead, "worker")
			register(member, "worker")
			check(map[string]any{"action": "role", "name": lead, "role": "boss"}, "invalid")
			check(map[string]any{"action": "role", "name": "role-change-unknown", "role": "orchestrator"}, "not_found")
			var promoted Agent
			if err := json.Unmarshal(check(map[string]any{"action": "role", "name": lead, "role": "orchestrator"}, ""), &promoted); err != nil ||
				promoted.Role != "orchestrator" || promoted.Delivery != defaultDelivery("orchestrator") {
				t.Fatalf("role change did not apply in place: %+v", promoted)
			}
			// The same identity can now coordinate: its existing credential works.
			admin(map[string]any{"action": "set-coordinators", "name": member, "coordinators": []string{lead}})
			// A coordinator change allows the coordinator pair, like onboard.
			for _, key := range []string{"pair." + member + "." + lead, "pair." + lead + "." + member} {
				if value, _, err := readState[bool](ctx, service.state, key); err != nil || !value {
					t.Fatalf("coordinator change did not allow %s: %v", key, err)
				}
			}
			call(leadConn, "ctl.status."+lead, map[string]any{}, "")
			check(map[string]any{"action": "role", "name": lead, "role": "worker"}, "forbidden")
			admin(map[string]any{"action": "set-coordinators", "name": member, "coordinators": []string{}})
			var demoted Agent
			if err := json.Unmarshal(check(map[string]any{"action": "role", "name": lead, "role": "worker"}, ""), &demoted); err != nil ||
				demoted.Role != "worker" || demoted.Delivery != "immediate" {
				t.Fatalf("demotion failed: %+v", demoted)
			}
		})
		t.Run("DeliverySettings", func(t *testing.T) {
			const name = "delivery-scope-worker"
			worker := register(name, "worker")
			coordinator := register("delivery-scope-orch", "orchestrator")
			admin(map[string]any{"action": "set-coordinators", "name": name, "coordinators": []string{"delivery-scope-orch"}})
			expect := func(raw []byte, want deliverySetting) {
				t.Helper()
				var got deliverySetting
				if err := json.Unmarshal(raw, &got); err != nil || got != want {
					t.Fatalf("delivery response = %s, want %#v", raw, want)
				}
			}
			expect(call(worker, "ctl.settings."+name, map[string]string{"delivery": "immediate"}, ""),
				deliverySetting{Delivery: "immediate"})
			call(ordinary, "ctl.settings.comms-orchestrator", map[string]string{"name": name}, "not_found")
			call(ordinary, "ctl.settings.comms-orchestrator", map[string]string{"name": name, "delivery": "grouped:3"}, "not_found")
			expect(call(coordinator, "ctl.settings.delivery-scope-orch", map[string]string{"name": name, "delivery": "grouped:3"}, ""),
				deliverySetting{Name: name, Delivery: "grouped:3"})
			expect(call(worker, "ctl.settings."+name, map[string]string{"name": name}, ""),
				deliverySetting{Name: name, Delivery: "grouped:3"})
			check(map[string]any{"action": "delivery", "name": name, "delivery": "grouped:0"}, "invalid")
			check(map[string]any{"action": "delivery", "name": name, "role": "orchestrator"}, "invalid")
			expect(check(map[string]any{"action": "delivery", "name": name}, ""),
				deliverySetting{Name: name, Delivery: "grouped:3"})
			expect(check(map[string]any{"action": "delivery", "name": name, "delivery": "immediate"}, ""),
				deliverySetting{Name: name, Delivery: "immediate"})
			record, _, err := readState[Agent](ctx, service.state, "agent."+name)
			if err != nil || record.Role != "worker" || record.Delivery != "immediate" ||
				!slices.Equal(record.Coordinators, []string{"delivery-scope-orch"}) {
				t.Fatalf("unexpected persisted delivery setting: %#v, %v", record, err)
			}
		})
		delegatedChecks := check(map[string]any{"action": "check", "machine": "fixture"}, "")
		if !bytes.Contains(delegatedChecks, []byte(`"name":"delegated-worker-a"`)) {
			t.Fatalf("delegated check discovery omitted a worker: %s", delegatedChecks)
		}
		check(map[string]any{"action": "pairs", "pair_action": "allow", "a": "delegated-worker-a", "b": "delegated-worker-b"}, "")
		for _, key := range []string{"pair.delegated-worker-a.delegated-worker-b", "pair.delegated-worker-b.delegated-worker-a"} {
			value, _, err := readState[bool](ctx, service.state, key)
			if err != nil || !value {
				t.Fatalf("delegated pair approval failed for %s: %v", key, err)
			}
		}
		assertBrokerDenies := func(conn *nats.Conn, subject string) {
			t.Helper()
			rejected := make(chan error, 1)
			conn.SetErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
				select {
				case rejected <- err:
				default:
				}
			})
			if err := conn.Publish(subject, []byte("{}")); err != nil {
				t.Fatal(err)
			}
			if err := conn.FlushWithContext(ctx); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-rejected:
				if !strings.Contains(strings.ToLower(err.Error()), "permissions violation") {
					t.Fatal(err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("broker did not enforce the delegated subject boundary")
			}
		}
		service.mu.Lock()
		service.config.ProvisionConn = control
		service.config.VerifyPairs = func(context.Context, []PairReadback) error { return nil }
		service.mu.Unlock()
		const worker = "delegate-audit-worker"
		const pairPeer = "delegated-worker-a"
		if raw := check(map[string]any{
			"action": "onboard", "name": worker, "cli": "codex", "machine": "fixture-unavailable",
			"thread": randomID(), "coordinator": "comms-orchestrator", "role": "boss",
		}, ""); !strings.Contains(string(raw), `"step":"validate"`) {
			t.Fatalf("onboard with an unknown role was not refused at validate: %s", raw)
		}
		raw := check(map[string]any{
			"action": "onboard", "name": worker, "cli": "codex", "machine": "fixture-unavailable",
			"thread": randomID(), "coordinator": "comms-orchestrator", "pairs": []string{pairPeer},
		}, "")
		var partial enrollmentResult
		if err := json.Unmarshal(raw, &partial); err != nil || partial.State != "failed" ||
			partial.Step != "install_mapping" || partial.Detail != "machine_unreachable" {
			t.Fatalf("expected a failed install naming the machine step: %s", raw)
		}
		if _, _, err := readState[Agent](ctx, service.state, "agent."+worker); !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatalf("failed enrollment left its registration behind: %v", err)
		}
		for _, key := range []string{"pair." + worker + "." + pairPeer, "pair." + worker + ".comms-orchestrator", "revoked." + worker} {
			if _, _, err := readState[bool](ctx, service.state, key); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("failed enrollment left %s behind: %v", key, err)
			}
		}
		if keys, err := stateKeys(ctx, service.state, "credential."+worker+".*"); err != nil || len(keys) != 0 {
			t.Fatalf("failed enrollment left credential records: %v %v", keys, err)
		}
		if _, err := service.stream.Consumer(ctx, "agent-"+worker); !errors.Is(err, jetstream.ErrConsumerNotFound) {
			t.Fatalf("failed enrollment left its consumer: %v", err)
		}
		logged, err := os.ReadFile(auditPath)
		if err != nil {
			t.Fatal(err)
		}
		var abandoned, partialAudit bool
		for _, line := range bytes.Split(bytes.TrimSpace(logged), []byte{'\n'}) {
			var row map[string]any
			if err := json.Unmarshal(line, &row); err != nil {
				t.Fatal(err)
			}
			if row["msg"] == "control enrollment abandoned" && row["agent"] == worker && row["complete"] == true {
				abandoned = true
			}
			if row["msg"] == "control delegated action" && row["action"] == "onboard" && row["agent"] == worker &&
				row["step"] == "install_mapping" && row["actor"] == "comms-orchestrator for owner" && row["success"] == false {
				partialAudit = true
			}
		}
		if !abandoned || !partialAudit {
			t.Fatalf("missing rollback or failed enrollment audit: rollback=%t audit=%t", abandoned, partialAudit)
		}

		t.Run("LaptopIssue", func(t *testing.T) {
			service.mu.Lock()
			service.config.UnprovisionedMachines = []string{"laptop"}
			service.mu.Unlock()
			const laptopAgent = "laptop-issued-worker"
			thread := randomID()
			issue := map[string]any{"action": "issue", "name": laptopAgent, "cli": "claude", "machine": "fixture",
				"role": "worker", "thread": thread, "coordinator": "comms-orchestrator", "delivery": "grouped:5"}
			refused := check(issue, "forbidden")
			if !bytes.Contains(refused, []byte("csl agents onboard "+laptopAgent)) {
				t.Fatalf("provisioned refusal does not name onboard: %s", refused)
			}
			if _, _, err := readState[Agent](ctx, service.state, "agent."+laptopAgent); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatal("refused issue registered the agent")
			}
			issue["machine"] = "laptop"
			var issued issueResult
			if err := json.Unmarshal(check(issue, ""), &issued); err != nil || issued.JWT == "" || issued.Seed == "" || issued.TestID == "" {
				t.Fatalf("issue did not return a credential and test: %v", err)
			}
			record, _, err := readState[Agent](ctx, service.state, "agent."+laptopAgent)
			if err != nil || record.Machine != "laptop" || record.Delivery != "grouped:5" || record.RegisteredAt.IsZero() ||
				!slices.Contains(record.Coordinators, "comms-orchestrator") {
				t.Fatalf("issued registration is wrong: %+v %v", record, err)
			}
			if allowed, _, _, err := service.pairAllowed(ctx, laptopAgent, "comms-orchestrator"); err != nil || !allowed {
				t.Fatal("issue did not allow the coordinator pair")
			}
			check(issue, "forbidden")
			check(map[string]any{"action": "issue", "name": "delegated-worker-a", "cli": "codex", "machine": "laptop",
				"role": "worker", "thread": randomID()}, "forbidden")
			var pending sendResult
			if json.Unmarshal(check(map[string]any{"action": "issue-check", "name": laptopAgent, "id": issued.TestID}, ""), &pending) != nil ||
				pending.State != "pending" {
				t.Fatalf("test reported before ACK: %+v", pending)
			}
			conn := fixtureConnect(t, url, laptopAgent, issued.credentials)
			key, err := nkeys.FromSeed([]byte(issued.Seed))
			if err != nil {
				t.Fatal(err)
			}
			signature, err := key.Sign([]byte("csl-onboard:" + issued.TestID))
			key.Wipe()
			if err != nil {
				t.Fatal(err)
			}
			call(conn, "ctl.receipt."+laptopAgent, map[string]string{"id": issued.TestID, "state": "acked",
				"proof": base64.StdEncoding.EncodeToString(signature)}, "")
			var acked sendResult
			if json.Unmarshal(check(map[string]any{"action": "issue-check", "name": laptopAgent, "id": issued.TestID}, ""), &acked) != nil ||
				acked.State != "acked" {
				t.Fatalf("ACK not reported: %+v", acked)
			}
			check(map[string]any{"action": "issue-check", "name": "delegated-worker-a", "id": issued.TestID}, "not_found")
			// A failed laptop install aborts its never-ACKed issue: no registration,
			// pair, session claim or usable key is left, and the name can be issued again.
			check(map[string]any{"action": "issue-abort", "name": laptopAgent, "session": thread, "id": issued.TestID}, "forbidden")
			// Replied after the ACK: still live, still reported acked, still not abortable.
			testRecord, _, err := readState[messageRecord](ctx, service.state, "message."+issued.TestID)
			if err != nil {
				t.Fatal(err)
			}
			if receipt, err := service.recordMessageProgress(ctx, testRecord, "replied", time.Now().UTC()); err != nil || receipt.State != "replied" {
				t.Fatalf("could not mark the test replied: %+v %v", receipt, err)
			}
			var replied sendResult
			if json.Unmarshal(check(map[string]any{"action": "issue-check", "name": laptopAgent, "id": issued.TestID}, ""), &replied) != nil ||
				replied.State != "acked" {
				t.Fatalf("replied test not reported acked: %+v", replied)
			}
			check(map[string]any{"action": "issue-abort", "name": laptopAgent, "session": thread, "id": issued.TestID}, "forbidden")
			if _, _, err := readState[Agent](ctx, service.state, "agent."+laptopAgent); err != nil {
				t.Fatalf("refused abort removed the live agent: %v", err)
			}
			const abortedAgent = "laptop-aborted-worker"
			abortThread := randomID()
			abortIssue := map[string]any{"action": "issue", "name": abortedAgent, "cli": "claude", "machine": "laptop",
				"role": "worker", "thread": abortThread, "coordinator": "comms-orchestrator"}
			var dropped issueResult
			if err := json.Unmarshal(check(abortIssue, ""), &dropped); err != nil || dropped.TestID == "" {
				t.Fatalf("second issue failed: %v", err)
			}
			check(map[string]any{"action": "issue-abort", "name": abortedAgent, "session": randomID(), "id": dropped.TestID}, "not_found")
			var aborted enrollmentResult
			if err := json.Unmarshal(check(map[string]any{"action": "issue-abort", "name": abortedAgent, "session": abortThread,
				"id": dropped.TestID}, ""), &aborted); err != nil || aborted.State != "aborted" {
				t.Fatalf("issue-abort failed: %+v %v", aborted, err)
			}
			if _, _, err := readState[Agent](ctx, service.state, "agent."+abortedAgent); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("aborted issue left its agent record: %v", err)
			}
			if _, _, err := readState[string](ctx, service.state, "session."+abortThread); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("aborted issue left its session claim: %v", err)
			}
			if keys, err := stateKeys(ctx, service.state, "pair."+abortedAgent+".*"); err != nil || len(keys) != 0 {
				t.Fatalf("aborted issue left pairs: %v %v", keys, err)
			}
			if _, _, err := readState[revocation](ctx, service.state, "revoked."+abortedAgent); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("aborted issue blocked the name: %v", err)
			}
			if conn, err := nats.Connect(url, nats.UserJWTAndSeed(dropped.JWT, dropped.Seed)); err == nil {
				conn.Close()
				t.Fatal("aborted issue key still connects")
			}
			var again issueResult
			if err := json.Unmarshal(check(abortIssue, ""), &again); err != nil || again.TestID == "" {
				t.Fatalf("name not reusable after abort: %v", err)
			}
			check(map[string]any{"action": "issue-abort", "name": abortedAgent, "session": abortThread, "id": again.TestID}, "")
			logged, err := os.ReadFile(auditPath)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Contains(logged, []byte(`"actor":"comms-orchestrator for owner","action":"issue","agent":"`+laptopAgent+`","step":"","success":true,"machine":"laptop"`)) {
				t.Fatal("issue audit lacks actor, agent and machine")
			}
			offboard := make(chan []byte, 1)
			go func() {
				offboard <- fixtureRequest(t, ctx, delegate, subject, map[string]any{"action": "offboard", "name": laptopAgent})
			}()
			var result enrollmentResult
			if !awaitEnrollment(ctx, func() (bool, error) {
				select {
				case raw := <-offboard:
					return true, json.Unmarshal(raw, &result)
				default:
					return false, service.ApplyRevocations(ctx)
				}
			}) || result.State != "offboarded" {
				t.Fatalf("laptop offboard failed: %+v", result)
			}
		})
		assertBrokerDenies(ordinary, subject)
		assertBrokerDenies(delegate, "csl.vi.ctl.admin.owner")
		t.Run("DrainLease", func(t *testing.T) {
			now := time.Now().UTC().Truncate(time.Second)
			elapsed := 24 * time.Hour
			boot := func() (leaseStamp, error) { return leaseStamp{"fixture-boot", elapsed}, nil }
			service.mu.Lock()
			originalClock, originalLeaseClock := service.clock, service.leaseClock
			service.clock = func() time.Time { return now }
			service.leaseClock = boot
			service.mu.Unlock()
			t.Cleanup(func() {
				service.mu.Lock()
				service.clock = originalClock
				service.leaseClock = originalLeaseClock
				service.mu.Unlock()
			})
			read := func(conn *nats.Conn, subject string, req map[string]any, id, state string) drainReceipt {
				t.Helper()
				var response drainReceipt
				raw := call(conn, subject, req, "")
				if err := json.Unmarshal(raw, &response); err != nil || response.Machine != req["machine"] ||
					response.ID != id || response.State != state || !response.Now.Equal(now) {
					t.Fatalf("unexpected drain receipt: %s", raw)
				}
				return response
			}
			const ownerSubject = "ctl.admin.owner"
			delegateSubject := "delegated.comms-orchestrator"
			laptop, tr := randomID(), randomID()
			laptopStatus := map[string]any{"action": "drain", "mode": "status", "machine": "laptop"}
			read(owner, ownerSubject, laptopStatus, "", "idle")
			if _, err := service.state.Get(ctx, drainKey); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("status should not create a lease record: %v", err)
			}
			deadline := now.Add(10 * time.Minute)
			acquire := map[string]any{"action": "drain", "mode": "acquire", "id": laptop, "machine": "laptop", "until": deadline}
			if got := read(delegate, delegateSubject, acquire, laptop, "active"); !got.ExpiresAt.Equal(deadline) {
				t.Fatalf("wrong deadline: %s", got.ExpiresAt)
			}
			before, err := service.state.Get(ctx, drainKey)
			if err != nil {
				t.Fatal(err)
			}
			read(delegate, delegateSubject, acquire, laptop, "active")
			if after, err := service.state.Get(ctx, drainKey); err != nil || after.Revision() != before.Revision() {
				t.Fatalf("exact acquire replay updated the lease: %v", err)
			}
			second := map[string]any{"action": "drain", "mode": "acquire", "id": tr, "machine": "threadripper", "until": deadline}
			call(owner, ownerSubject, second, "forbidden")
			second["force"] = true
			call(delegate, delegateSubject, second, "forbidden")
			second["until"] = now.Add(maxDrain + time.Second)
			call(owner, ownerSubject, second, "invalid")
			second["until"] = now.Add(5 * time.Minute)
			read(owner, ownerSubject, second, tr, "active")
			logged, err := os.ReadFile(auditPath)
			if err != nil || !bytes.Contains(logged, []byte(`"lease_id":"`+tr+`","force":true`)) {
				t.Fatalf("owner force was not audited: %v", err)
			}
			renew := map[string]any{"action": "drain", "mode": "renew", "id": laptop, "machine": "laptop", "until": now.Add(maxDrain)}
			call(delegate, delegateSubject, renew, "forbidden")
			release := map[string]any{"action": "drain", "mode": "release", "id": tr, "machine": "threadripper"}
			read(owner, ownerSubject, release, tr, "released")
			read(owner, ownerSubject, release, tr, "released")
			replacement := randomID()
			read(owner, ownerSubject, map[string]any{"action": "drain", "mode": "acquire", "id": replacement,
				"machine": "threadripper", "until": deadline, "force": true}, replacement, "active")
			call(owner, ownerSubject, second, "forbidden")
			call(owner, ownerSubject, release, "forbidden")
			read(owner, ownerSubject, map[string]any{"action": "drain", "mode": "release", "id": replacement,
				"machine": "threadripper"}, replacement, "released")
			read(delegate, delegateSubject, renew, laptop, "active")
			read(delegate, delegateSubject, renew, laptop, "active")
			read(delegate, delegateSubject, acquire, laptop, "active")
			service.mu.Lock()
			now = now.Add(maxDrain)
			elapsed += maxDrain
			service.mu.Unlock()
			read(owner, ownerSubject, laptopStatus, laptop, "expired")
			expiredAt := now
			// An expiry observed via status must survive a process restart
			// even before a second-machine acquisition persists another write.
			behind := expiredAt.Add(-time.Second)
			restarted := &Service{state: service.state, config: service.config, leaseClock: boot, clock: func() time.Time { return behind }}
			statusRequest := adminRequest{Action: "drain", Mode: "status", Machine: "laptop"}
			assertExpired := func(result drainReceipt, err error) {
				t.Helper()
				if err != nil || result.ID != laptop || result.State != "expired" || result.Now.Before(expiredAt) {
					t.Fatalf("expired lease resurrected after clock rollback: %#v, %v", result, err)
				}
			}
			assertExpired(restarted.drainLease(ctx, statusRequest, "owner"))
			call(delegate, delegateSubject, renew, "forbidden")
			second["id"] = randomID()
			second["until"] = now.Add(time.Minute)
			delete(second, "force")
			read(owner, ownerSubject, second, second["id"].(string), "active")
			call(owner, ownerSubject, release, "forbidden")
			service.mu.Lock()
			now = behind
			service.mu.Unlock()
			var afterRollback drainReceipt
			err = json.Unmarshal(call(owner, ownerSubject, laptopStatus, ""), &afterRollback)
			assertExpired(afterRollback, err)
			restarted = &Service{state: service.state, config: service.config, leaseClock: boot, clock: func() time.Time { return behind }}
			assertExpired(restarted.drainLease(ctx, statusRequest, "owner"))
			active, err := restarted.drainLease(ctx, adminRequest{Action: "drain", Mode: "status", Machine: "threadripper"}, "owner")
			if err != nil || active.State != "active" || active.ID != second["id"] {
				t.Fatalf("normal second-machine lease changed on rollback: %#v, %v", active, err)
			}
			service.mu.Lock()
			now = expiredAt.Add(45 * time.Second)
			elapsed += 45 * time.Second
			service.mu.Unlock()
			threadStatus := map[string]any{"action": "drain", "mode": "status", "machine": "threadripper"}
			beforeRestart := read(owner, ownerSubject, threadStatus, second["id"].(string), "active")
			if remaining := beforeRestart.ExpiresAt.Sub(beforeRestart.Now); remaining != 15*time.Second {
				t.Fatalf("expected 15 seconds before restart, got %s", remaining)
			}
			behindActive := now.Add(-40 * time.Second)
			restarted = &Service{state: service.state, config: service.config, leaseClock: boot, clock: func() time.Time { return behindActive }}
			afterRestart, err := restarted.drainLease(ctx, adminRequest{Action: "drain", Mode: "status", Machine: "threadripper"}, "owner")
			if err != nil || afterRestart.State != "active" || afterRestart.ID != beforeRestart.ID ||
				!afterRestart.ExpiresAt.Equal(beforeRestart.ExpiresAt) || afterRestart.Now.Before(beforeRestart.Now) ||
				afterRestart.ExpiresAt.Sub(afterRestart.Now) > 15*time.Second {
				t.Fatalf("restart increased an active lease's remaining time: %#v -> %#v, %v", beforeRestart, afterRestart, err)
			}
			release["id"] = second["id"]
			read(owner, ownerSubject, release, second["id"].(string), "released")
			shortID := randomID()
			read(owner, ownerSubject, map[string]any{"action": "drain", "mode": "acquire", "id": shortID,
				"machine": "threadripper", "until": now.Add(500 * time.Millisecond)}, shortID, "active")
			// Time elapses without any status read or mutation before restart.
			service.mu.Lock()
			elapsed += 651 * time.Millisecond
			service.mu.Unlock()
			threadRequest := adminRequest{Mode: "status", Machine: "threadripper"}
			expired, err := restarted.drainLease(ctx, threadRequest, "owner")
			if err != nil || expired.State != "expired" || expired.ID != shortID {
				t.Fatalf("elapsed time between RPCs was lost: %#v, %v", expired, err)
			}
			rebootID := randomID()
			service.mu.Lock()
			now = expired.Now
			service.mu.Unlock()
			read(owner, ownerSubject, map[string]any{"action": "drain", "mode": "acquire", "id": rebootID,
				"machine": "threadripper", "until": now.Add(time.Minute)}, rebootID, "active")
			rebootElapsed := 5 * time.Second
			reboot := func() (leaseStamp, error) { return leaseStamp{"new-fixture-boot", rebootElapsed}, nil }
			restarted = &Service{state: service.state, config: service.config, leaseClock: reboot, clock: func() time.Time { return behindActive }}
			for _, request := range []adminRequest{threadRequest, {Mode: "acquire", Machine: "laptop", ID: randomID(), Until: now.Add(time.Minute), Force: true}} {
				_, err := restarted.drainLease(ctx, request, "owner")
				var rejected *apiError
				if !errors.As(err, &rejected) || rejected.Code != "clock_uncertain" {
					t.Fatalf("different clock epoch authorized an uncertain drain: %v", err)
				}
			}
			rebootElapsed += maxDrain
			restarted = &Service{state: service.state, config: service.config, leaseClock: reboot, clock: func() time.Time { return behindActive }}
			expired, err = restarted.drainLease(ctx, threadRequest, "owner")
			if err != nil || expired.State != "expired" || expired.ID != rebootID {
				t.Fatalf("durable clock quarantine did not age out: %#v, %v", expired, err)
			}
			real := &Service{state: service.state, config: service.config, clock: time.Now}
			initial, err := real.drainLease(ctx, threadRequest, "owner")
			if err != nil {
				t.Fatal(err)
			}
			shortID = randomID()
			short, err := real.drainLease(ctx, adminRequest{Mode: "acquire", Machine: "threadripper",
				ID: shortID, Until: initial.Now.Add(500 * time.Millisecond)}, "owner")
			if err != nil || short.State != "active" {
				t.Fatalf("could not grant a short runtime-clock lease: %#v, %v", short, err)
			}
			time.Sleep(651 * time.Millisecond)
			real = &Service{state: service.state, config: service.config,
				clock: func() time.Time { return initial.Now.Add(-40 * time.Second) }}
			expired, err = real.drainLease(ctx, threadRequest, "owner")
			if err != nil || expired.State != "expired" || expired.ID != shortID {
				t.Fatalf("runtime lease outlived its elapsed deadline after restart: %#v, %v", expired, err)
			}
		})
		t.Run("MoveRetentionAudit", func(t *testing.T) {
			const name = "move-retention-worker"
			var credential credentials
			if err := json.Unmarshal(admin(map[string]any{"action": "register", "name": name, "role": "worker",
				"cli": "codex", "machine": "laptop"}), &credential); err != nil {
				t.Fatal(err)
			}
			source := fixtureConnect(t, url, name, credential)
			service.mu.Lock()
			machines := service.config.RebindMachines
			service.config.RebindMachines = []string{"threadripper"}
			service.mu.Unlock()
			t.Cleanup(func() {
				service.mu.Lock()
				service.config.RebindMachines = machines
				service.mu.Unlock()
			})
			id := randomID()
			thread, transcript := randomID(), strings.Repeat("ab", 32)
			req := map[string]any{"action": "move-retain-findings", "id": id, "name": name,
				"from_machine": "laptop", "machine": "external", "thread": thread, "transcript": transcript}
			check(req, "forbidden")
			req["machine"] = "threadripper"
			req["from_machine"] = "threadripper"
			check(req, "forbidden")
			req["from_machine"] = "laptop"
			req["transcript"] = "bad hash"
			check(req, "invalid")
			req["transcript"] = transcript
			call(ordinary, "ctl.admin.comms-orchestrator", req, "forbidden")
			key := "move-retention." + id
			lookup := map[string]string{"id": id}
			call(source, "ctl.move_retention."+name, lookup, "not_found")
			if _, err := service.state.Get(ctx, key); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("refused requests wrote an audit: %v", err)
			}
			want := moveRetentionReceipt{ID: id, State: "recorded", Actor: "comms-orchestrator for owner",
				Audit: "retain-secret-findings by comms-orchestrator for owner"}
			var receipt moveRetentionReceipt
			if err := json.Unmarshal(check(req, ""), &receipt); err != nil || receipt != want {
				t.Fatalf("delegated audit receipt: %#v, %v", receipt, err)
			}
			saved, revision, err := readState[moveRetentionAudit](ctx, service.state, key)
			if err != nil || saved.moveRetentionReceipt != want || saved.Name != name ||
				saved.FromMachine != "laptop" || saved.Machine != "threadripper" ||
				saved.Thread != thread || saved.Transcript != transcript {
				t.Fatalf("durable audit: %#v, %v", saved, err)
			}
			var record moveRetentionAudit
			if err := json.Unmarshal(call(source, "ctl.move_retention."+name, lookup, ""), &record); err != nil || record != saved {
				t.Fatalf("source audit read: %#v, %v", record, err)
			}
			call(ordinary, "ctl.move_retention.comms-orchestrator", lookup, "not_found")
			assertBrokerDenies(ordinary, "csl.vi.ctl.move_retention."+name)
			check(req, "")
			call(owner, "ctl.admin.owner", req, "invalid")
			req["thread"] = randomID()
			check(req, "invalid")
			req["thread"] = thread
			req["transcript"] = strings.Repeat("ba", 32)
			check(req, "invalid")
			req["transcript"] = transcript
			if _, replayRevision, err := readState[moveRetentionAudit](ctx, service.state, key); err != nil || replayRevision != revision {
				t.Fatalf("replay changed audit revision: %d, %v", replayRevision, err)
			}
			if _, err := service.state.Get(ctx, "rebind."+id); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("pre-export audit changed rebind state: %v", err)
			}
			req["id"] = randomID()
			if err := json.Unmarshal(admin(req), &receipt); err != nil || receipt.ID != req["id"] ||
				receipt.Actor != "owner" || receipt.Audit != "retain-secret-findings by owner" {
				t.Fatalf("owner audit receipt: %#v, %v", receipt, err)
			}
			service.mu.Lock()
			agent, agentRevision, err := readState[Agent](ctx, service.state, "agent."+name)
			if err == nil {
				agent.Machine = "threadripper"
				err = writeState(ctx, service.state, "agent."+name, agent, agentRevision)
			}
			service.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			call(source, "ctl.move_retention."+name, lookup, "forbidden")
		})
		admin(map[string]any{"action": "settings", "name": "comms-orchestrator", "role": "worker"})
		check(map[string]any{"action": "pairs", "pair_action": "deny", "a": "delegated-worker-a", "b": "delegated-worker-b"}, "forbidden")
	})

	t.Run("AcknowledgementReminders", func(t *testing.T) {
		orch := register("ack-orch", "orchestrator")
		register("ack-worker", "worker")
		admin(map[string]any{"action": "pairs", "pair_action": "allow", "a": "ack-orch", "b": "ack-worker"})
		service.mu.Lock()
		oldClock := service.clock
		now := later(oldClock(), service.lastAccepted).Add(time.Second)
		service.clock = func() time.Time { return now }
		service.mu.Unlock()
		t.Cleanup(func() {
			service.mu.Lock()
			service.clock = oldClock
			service.mu.Unlock()
		})
		for _, fixture := range []struct {
			body string
			want bool
		}{
			{"ok", false}, {"Closed, no reply needed.", false}, {"OK, can you deploy?", true},
		} {
			call(orch, "send.ack-orch", Envelope{V: 1, ID: randomID(), To: "ack-worker", Kind: "message",
				CreatedAt: now, Urgency: "normal", Body: fixture.body, ClientVersion: "1.3.0+abc"}, "")
			session, _, err := readState[PairSession](ctx, service.state, "session.ack-orch.ack-worker")
			if err != nil || session.LastFrom != "ack-orch" {
				t.Fatalf("acknowledgement failed to advance the pair session: %+v, %v", session, err)
			}
			id := stableID("unanswered.ack-worker.ack-orch." + session.LastMsgAt.UTC().Format(time.RFC3339Nano))
			service.mu.Lock()
			now = now.Add(unansweredDelay + time.Second)
			service.mu.Unlock()
			if err := service.Tick(ctx); err != nil {
				t.Fatal(err)
			}
			record, _, err := readState[messageRecord](ctx, service.state, "message."+id)
			if fixture.want && (err != nil || record.Sequence == 0) || !fixture.want && !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("reminder for %q: want=%t record=%+v err=%v", fixture.body, fixture.want, record, err)
			}
		}
	})

	t.Run("MessagePurpose", func(t *testing.T) {
		service.mu.Lock()
		originalVerify := service.config.VerifyPairs
		service.config.VerifyPairs = func(context.Context, []PairReadback) error { return nil }
		service.mu.Unlock()
		t.Cleanup(func() {
			service.mu.Lock()
			service.config.VerifyPairs = originalVerify
			service.mu.Unlock()
		})
		const worker, orch = "purpose-worker", "purpose-orch"
		a, b := register(worker, "worker"), register(orch, "orchestrator")
		admin(map[string]any{"action": "pairs", "pair_action": "allow", "a": worker, "b": orch})
		stamp := time.Now().UTC()
		message := func(to, body string) Envelope {
			stamp = stamp.Add(time.Second)
			return Envelope{V: 1, ID: randomID(), To: to, Kind: "message", Urgency: "normal",
				Body: body, CreatedAt: stamp, ClientVersion: "1.3.0+abc"}
		}
		send := func(conn *nats.Conn, caller string, msg Envelope, purpose string) messageRecord {
			t.Helper()
			raw := call(conn, "send."+caller, msg, "")
			var receipt deliveryReceipt
			if err := json.Unmarshal(raw, &receipt); err != nil || receipt.Kind != purpose || receipt.ID != msg.ID {
				t.Fatalf("unexpected purpose receipt: %s", raw)
			}
			record, _, err := readState[messageRecord](ctx, service.state, "message."+msg.ID)
			if err != nil || record.Envelope.MessageKind != purpose {
				t.Fatalf("stored purpose: %q, %v", record.Envelope.MessageKind, err)
			}
			return record
		}
		hello := call(a, "ctl.hello."+worker, map[string]string{"client_version": "1.3.0+abc"}, "")
		var capability struct {
			MessageKinds bool `json:"message_kinds"`
		}
		if err := json.Unmarshal(hello, &capability); err != nil || !capability.MessageKinds {
			t.Fatalf("missing capability: %s", hello)
		}
		dialog := message(orch, "QUESTION Can we use the new fixture?")
		dialog.MessageKind, dialog.Agreed = "dialog", " Use the new fixture "
		record := send(a, worker, dialog, "dialog")
		if record.Sequence == 0 || record.Envelope.SessionID != "" || record.Envelope.Agreed != "Use the new fixture" {
			t.Fatalf("dialog must publish directly and carry a one-line summary: %#v", record)
		}
		if replay := send(a, worker, dialog, "dialog"); replay.Sequence != record.Sequence {
			t.Fatal("exact agreed replay republished the message")
		}
		changed := dialog
		changed.Agreed = "Changed decision"
		call(a, "send."+worker, changed, "invalid")
		reply := message(worker, "Yes")
		reply.Kind, reply.ReplyTo = "reply", &dialog.ID
		if got := send(b, orch, reply, "dialog"); got.Sequence == 0 || got.Envelope.SessionID != "" {
			t.Fatal("unflagged reply did not inherit dialog")
		}
		key, _ := pairKey(worker, orch)
		if _, err := service.state.Get(ctx, key); !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatalf("dialog opened a pair session: %v", err)
		}
		task := message(orch, "Run the new fixture")
		task.Kind, task.ReplyTo, task.MessageKind = "reply", &reply.ID, "task"
		if got := send(a, worker, task, "task"); got.Sequence != 0 || got.Envelope.SessionID == "" {
			t.Fatal("explicit task reply did not return to grouped delivery")
		}
		legacy := message(orch, "Immediate follow-up")
		legacy.Urgency = "now"
		if got := send(a, worker, legacy, "dialog"); got.Sequence == 0 {
			t.Fatal("legacy now did not publish as dialog")
		}
		legacyKey := "message." + legacy.ID
		old, revision, err := readState[messageRecord](ctx, service.state, legacyKey)
		if err != nil {
			t.Fatal(err)
		}
		old.Envelope.MessageKind = ""
		if _, err := service.writeExpiring(ctx, legacyKey, old, revision, messageAge); err != nil {
			t.Fatal(err)
		}
		raw := call(a, "send."+worker, legacy, "")
		var legacyReceipt deliveryReceipt
		if err := json.Unmarshal(raw, &legacyReceipt); err != nil || legacyReceipt.Kind != "dialog" {
			t.Fatalf("legacy accepted replay: %s", raw)
		}
		if got, _, err := readState[messageRecord](ctx, service.state, legacyKey); err != nil ||
			got.Fingerprint != old.Fingerprint || got.Sequence != old.Sequence || got.Envelope.MessageKind != "" {
			t.Fatalf("legacy replay changed the persisted record: %#v, %v", got, err)
		}
		bad := message(orch, "bad summary")
		bad.Agreed = "unexpected task agreement"
		call(a, "send."+worker, bad, "invalid")
		bad.MessageKind, bad.Agreed = "dialog", "multiple\nlines"
		call(a, "send."+worker, bad, "invalid")

		agreement := func(conn *nats.Conn, name string, request map[string]any, want bool) {
			t.Helper()
			raw := call(conn, "ctl.history."+name, request, "")
			var result struct{ Messages []historyEntry }
			if err := json.Unmarshal(raw, &result); err != nil {
				t.Fatal(err)
			}
			if !want && len(result.Messages) == 0 {
				return
			}
			if !want || len(result.Messages) != 1 || result.Messages[0].ID != dialog.ID ||
				result.Messages[0].Agreed != "Use the new fixture" {
				t.Fatalf("unexpected agreed history: %s", raw)
			}
		}
		agreement(a, worker, map[string]any{"agreed": true, "last": 1}, true)
		agreement(b, orch, map[string]any{"agreed": true, "with": worker}, true)
		agreement(peer, "worker-a", map[string]any{"agreed": true, "with": worker}, false)

		closed := map[string]PairSession{key: {Closed: true}}
		for _, elapsed := range []time.Duration{time.Minute, pairIdleLimit} {
			expired, err := service.deliveryExpired(ctx, record, closed, record.AcceptedAt.Add(elapsed))
			if err != nil || expired != (elapsed == pairIdleLimit) {
				t.Fatalf("dialog expiry depends on its own age: %t, %v", expired, err)
			}
		}
	})

	t.Run("CommsChannelCheck", func(t *testing.T) {
		service.mu.Lock()
		originalVerify := service.config.VerifyPairs
		service.config.VerifyPairs = func(context.Context, []PairReadback) error { return nil }
		service.mu.Unlock()
		defer func() {
			service.mu.Lock()
			service.config.VerifyPairs = originalVerify
			service.mu.Unlock()
		}()
		const a, b = "check-channel-a", "check-channel-b"
		left, right := register(a, "worker"), register(b, "worker")
		check := func(from, to, id, code string) []byte {
			return call(owner, "ctl.admin.owner", adminRequest{Action: "comms-channel-check", From: from, To: to, ID: id}, code)
		}
		id, reverse := randomID(), randomID()
		check(a, b, id, "forbidden")
		check(b, a, reverse, "forbidden")
		admin(map[string]any{"action": "pairs", "pair_action": "allow", "a": a, "b": b})
		for _, probe := range []struct {
			from, to, id string
			conn         *nats.Conn
		}{{a, b, id, right}, {b, a, reverse, left}} {
			check(probe.from, probe.to, probe.id, "")
			for _, stage := range []string{"delivered", "acked"} {
				call(probe.conn, "ctl.receipt."+probe.to, sendResult{probe.id, stage}, "")
			}
			call(probe.conn, "ctl.check_result."+probe.to, map[string]string{"id": probe.id, "state": "replied"}, "")
			var receipt checkReceipt
			raw := check(probe.from, probe.to, probe.id, "")
			if err := json.Unmarshal(raw, &receipt); err != nil || receipt.State != "replied" {
				t.Fatalf("channel receipt: %s (%v)", raw, err)
			}
		}
		check(b, a, id, "not_found")
		call(left, "ctl.check."+a, checkRequest{ID: id}, "not_found")
		unpublished, ackLost := randomID(), randomID()
		record, _, err := readState[messageRecord](ctx, service.state, "message."+id)
		if err != nil || !record.ReadyAt.After(time.Now().Add(messageAge)) {
			t.Fatalf("channel check missing old-writer ready fence: %v, %v", record.ReadyAt, err)
		}
		info, err := service.stream.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		record.Sequence, record.PublishFrom = 0, info.State.LastSeq+1
		for _, fixtureID := range []string{unpublished, ackLost} {
			record.Envelope.ID = fixtureID
			if _, err := service.writeExpiring(ctx, "message."+fixtureID, record, 0, messageAge); err != nil {
				t.Fatal(err)
			}
			if err := service.ensureMessageState(ctx, record); err != nil {
				t.Fatal(err)
			}
		}
		brokerSequence, err := service.publish(ctx, record.Envelope)
		if err != nil {
			t.Fatal(err)
		}
		admin(map[string]any{"action": "pairs", "pair_action": "deny", "a": a, "b": b})
		for _, direction := range [][2]string{{a, b}, {b, a}} {
			var result struct {
				From, To         string
				Allowed, Pending bool
			}
			raw := check(direction[0], direction[1], "", "")
			if err := json.Unmarshal(raw, &result); err != nil || result.From != direction[0] ||
				result.To != direction[1] || result.Allowed || result.Pending {
				t.Fatalf("channel denial readback: %s (%v)", raw, err)
			}
			check(direction[0], direction[1], randomID(), "forbidden")
		}
		admin(map[string]any{"action": "pairs", "pair_action": "allow", "a": a, "b": b})
		check(a, b, unpublished, "not_found")
		if err := service.deliveryTick(ctx); err != nil {
			t.Fatal(err)
		}
		lostRecord, _, err := readState[messageRecord](ctx, service.state, "message."+ackLost)
		if err != nil || lostRecord.Sequence != brokerSequence {
			t.Fatalf("lost publish ACK did not recover original sequence: %+v, %v", lostRecord.Sequence, err)
		}
		unpublishedRecord, _, err := readState[messageRecord](ctx, service.state, "message."+unpublished)
		if err != nil || unpublishedRecord.Sequence != 0 {
			t.Fatalf("unpublished check crossed pair revision change: %+v, %v", unpublishedRecord.Sequence, err)
		}
		state, _, err := readState[messageState](ctx, service.state, "msg."+unpublished)
		if err != nil || state.State != "dropped" {
			t.Fatalf("invalidated unpublished check state: %q, %v", state.State, err)
		}
	})

	t.Run("DeliveryCheck", func(t *testing.T) {
		coordinator := register("check-orch", "orchestrator")
		worker := register("check-worker", "worker")
		outsider := register("check-other", "worker")
		admin(map[string]any{"action": "set-coordinators", "name": "check-worker", "coordinators": []string{"check-orch"}})
		discovery := call(coordinator, "ctl.check.check-orch", map[string]string{"machine": "fixture"}, "")
		if !bytes.Contains(discovery, []byte(`"name":"check-worker"`)) || bytes.Contains(discovery, []byte(`"name":"check-other"`)) {
			t.Fatalf("incorrect check discovery scope: %s", discovery)
		}
		ownerDiscovery := admin(map[string]any{"action": "check", "machine": "fixture"})
		if !bytes.Contains(ownerDiscovery, []byte(`"name":"check-worker"`)) ||
			!bytes.Contains(ownerDiscovery, []byte(`"name":"check-other"`)) {
			t.Fatalf("owner check discovery omitted a worker: %s", ownerDiscovery)
		}
		id := randomID()
		create := checkRequest{ID: id, To: "check-worker"}
		call(outsider, "ctl.check.check-other", create, "forbidden")
		call(coordinator, "ctl.check.check-orch", create, "")
		record, _, err := readState[messageRecord](ctx, service.state, "message."+id)
		if err != nil || record.Sequence == 0 || record.CheckCaller != "check-orch" ||
			record.Envelope.Kind != "check" || record.Envelope.From != "csl-control" || record.Envelope.Body != "CSL delivery check." {
			t.Fatalf("incorrect control-authored delivery check: %#v, %v", record, err)
		}
		done := map[string]string{"id": id, "state": "replied"}
		call(outsider, "ctl.check_result.check-other", done, "not_found")
		call(outsider, "ctl.check.check-other", checkRequest{ID: id}, "not_found")
		call(worker, "ctl.receipt.check-worker", sendResult{id, "acked"}, "invalid")
		call(worker, "ctl.receipt.check-worker", sendResult{id, "woken"}, "invalid")
		call(worker, "ctl.check_result.check-worker", done, "invalid")
		for _, stage := range []string{"delivered", "acked"} {
			call(worker, "ctl.receipt.check-worker", sendResult{id, stage}, "")
		}
		call(worker, "ctl.check_result.check-worker", done, "")
		var receipt checkReceipt
		raw := call(coordinator, "ctl.check.check-orch", checkRequest{ID: id}, "")
		if err := json.Unmarshal(raw, &receipt); err != nil || receipt.State != "replied" ||
			!receipt.Times["acked"].After(receipt.Times["delivered"]) || !receipt.Times["replied"].After(receipt.Times["acked"]) {
			t.Fatalf("check result missed ordered progress: %s", raw)
		}
		call(worker, "ctl.check_result.check-worker", done, "")
		call(coordinator, "ctl.check.check-orch", create, "")
		same, _, err := readState[messageRecord](ctx, service.state, "message."+id)
		if err != nil || same.Sequence != record.Sequence {
			t.Fatalf("check retry published a second envelope: %#v, %v", same, err)
		}
		for _, step := range []string{"agent_not_loaded", "hierarchy_instructions_missing", windowDuplicate, windowMissing, "reopen_required"} {
			failed := randomID()
			call(coordinator, "ctl.check.check-orch", checkRequest{ID: failed, To: "check-worker"}, "")
			call(worker, "ctl.receipt.check-worker", sendResult{failed, "delivered"}, "")
			outcome := map[string]string{"id": failed, "state": "failed", "step": step}
			call(worker, "ctl.check_result.check-worker", outcome, "invalid")
			call(worker, "ctl.receipt.check-worker", sendResult{failed, "acked"}, "")
			call(outsider, "ctl.check_result.check-other", outcome, "not_found")
			call(worker, "ctl.check_result.check-worker", outcome, "")
			raw := call(coordinator, "ctl.check.check-orch", checkRequest{ID: failed}, "")
			receipt := checkReceipt{}
			if err := json.Unmarshal(raw, &receipt); err != nil || receipt.State != "failed" ||
				receipt.Step != step || !receipt.Times["acked"].After(receipt.Times["delivered"]) {
				t.Fatalf("failed check did not retain its exact step and stages: %s", raw)
			}
		}
	})

	t.Run("TeamStatus", func(t *testing.T) {
		group := register("team-group", "orchestrator")
		register("team-live", "orchestrator")
		admin(map[string]any{"action": "settings", "name": "team-live", "delivery": "immediate"})
		codex := register("team-codex", "worker")
		var claudeCred credentials
		raw := admin(map[string]any{"action": "register", "name": "team-claude", "role": "worker", "cli": "claude", "machine": "fixture"})
		if err := json.Unmarshal(raw, &claudeCred); err != nil {
			t.Fatal(err)
		}
		claude := fixtureConnect(t, url, "team-claude", claudeCred)
		for _, worker := range []string{"team-codex", "team-claude"} {
			admin(map[string]any{"action": "set-coordinators", "name": worker, "coordinators": []string{"team-group", "team-live"}})
			admin(map[string]any{"action": "pairs", "pair_action": "allow", "a": worker, "b": "team-group"})
		}

		service.mu.Lock()
		realClock := service.clock
		now := later(realClock(), service.lastAccepted).Truncate(15 * time.Minute).Add(15*time.Minute + time.Second)
		service.clock = func() time.Time { return now }
		service.mu.Unlock()
		t.Cleanup(func() {
			service.mu.Lock()
			service.clock = realClock
			service.mu.Unlock()
		})
		advance := func(by time.Duration) {
			service.mu.Lock()
			now = now.Add(by)
			service.mu.Unlock()
		}
		turn := func(conn *nats.Conn, name, state string, at time.Time) {
			id := randomID()
			payload := map[string]any{"id": id, "state": state, "at": at}
			for range 2 {
				var reply sendResult
				if err := json.Unmarshal(call(conn, "ctl.turn."+name, payload, ""), &reply); err != nil || reply != (sendResult{id, state}) {
					t.Fatalf("unexpected turn acknowledgment: %#v, %v", reply, err)
				}
			}
		}
		tick := func() {
			if err := service.Tick(ctx); err != nil {
				t.Fatal(err)
			}
		}
		read := func(name string, exists bool) (messageRecord, string) {
			id := stableID("team-status." + name + "." + now.Truncate(15*time.Minute).Format(time.RFC3339))
			record, _, err := readState[messageRecord](ctx, service.state, "message."+id)
			if !exists {
				if !errors.Is(err, jetstream.ErrKeyNotFound) {
					t.Fatalf("unexpected team section %s: %v", name, err)
				}
				return record, ""
			}
			if err != nil || record.Sequence == 0 {
				t.Fatalf("missing team section %s: %v", name, err)
			}
			msg, err := service.stream.GetMsg(ctx, record.Sequence)
			if err != nil {
				t.Fatal(err)
			}
			var envelope Envelope
			if err := json.Unmarshal(msg.Data, &envelope); err != nil {
				t.Fatal(err)
			}
			if name == "team-live" && (envelope.Kind != "system" || envelope.ID != id) {
				t.Fatalf("immediate section was not a standalone system message: %#v", envelope)
			}
			if name == "team-group" && (envelope.Kind != "digest" || envelope.Items[len(envelope.Items)-1].ID != id) {
				t.Fatalf("grouped section was not inside its digest: %#v", envelope)
			}
			return record, record.Envelope.Body
		}
		turn(codex, "team-codex", "idle", now)
		turn(claude, "team-claude", "running", now)
		turn(codex, "team-codex", "running", now.Add(-time.Second))
		tick()
		initial, body := read("team-group", true)
		if !strings.Contains(body, "idle  team-codex") || !initial.TeamSlot.Before(now) {
			t.Fatalf("idle recorded inside the slot was omitted: %s", body)
		}
		advance(15 * time.Minute)
		turn(codex, "team-codex", "running", now)
		turn(claude, "team-claude", "running", now)
		advance(time.Nanosecond)
		turn(codex, "team-codex", "idle", now)
		turn(claude, "team-claude", "idle", now)
		tick()
		first, body := read("team-group", true)
		if strings.Count(body, "  idle  ") != 2 || !strings.Contains(body, "— 0 working:") {
			t.Fatalf("expected both new idle workers: %s", body)
		}
		read("team-live", true)
		tick()
		if again, _ := read("team-group", true); again.Sequence != first.Sequence {
			t.Fatal("team digest repeated within the same slot")
		}
		expect := map[string]any{"agent": "team-claude", "reason": "Waiting for deployment", "until": now.Add(20 * time.Minute)}
		call(codex, "ctl.expect.team-codex", expect, "forbidden")
		call(group, "ctl.expect.team-group", expect, "")
		for _, deadline := range []any{
			"2099-01-01T00:00:00+00:60", "0001-01-01T00:00:00Z",
			"2099-01-01T00:00:00+24:00", "2099-01-01T00:00:00,1Z", "", nil,
		} {
			call(group, "ctl.expect.team-group", map[string]any{
				"agent": "team-claude", "reason": "Invalid update", "until": deadline,
			}, "invalid")
		}
		call(group, "ctl.expect.team-group", map[string]any{
			"agent": "team-claude", "clear": true, "until": nil,
		}, "invalid")
		preserved, _, err := readState[teamExpectation](ctx, service.state, teamExpectationKey("team-group", "team-claude"))
		if err != nil || preserved.Reason != "Waiting for deployment" || !preserved.Until.Equal(now.Add(20*time.Minute)) {
			t.Fatalf("invalid deadline altered expectation: %#v, %v", preserved, err)
		}
		advance(15 * time.Minute)
		turn(codex, "team-codex", "idle", now)
		turn(claude, "team-claude", "idle", now)
		tick()
		_, body = read("team-group", true)
		if !strings.Contains(body, "still idle: team-codex") || strings.Contains(body, "team-claude") {
			t.Fatalf("expect did not hide the worker from the grouped report: %s", body)
		}
		_, body = read("team-live", true)
		if !strings.Contains(body, "team-claude") {
			t.Fatalf("expect incorrectly hid worker from its other coordinator: %s", body)
		}
		call(group, "ctl.expect.team-group", map[string]any{"agent": "team-claude", "clear": true}, "")
		advance(time.Second)
		turn(codex, "team-codex", "running", now)
		question := Envelope{V: 1, ID: randomID(), To: "team-group", Kind: "message", CreatedAt: now, Urgency: "urgent", Reason: "blocked", Body: "Can you check this " + strings.Repeat("é", 100) + "?", ClientVersion: "1.3.0+abc"}
		dialog := question
		dialog.ID, dialog.Urgency, dialog.Reason = randomID(), "now", ""
		call(codex, "send.team-codex", dialog, "")
		call(codex, "send.team-codex", question, "")
		waitID := stableID("team.waiting.team-group.team-codex." + question.ID)
		if _, _, err := readState[messageRecord](ctx, service.state, "message."+waitID); !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatalf("working worker triggered a waiting notice: %v", err)
		}
		advance(time.Second)
		turn(codex, "team-codex", "idle", now)
		dialogWaitID := stableID("team.waiting.team-group.team-codex." + dialog.ID)
		if _, err := service.state.Get(ctx, "message."+dialogWaitID); !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatalf("dialog created a waiting notice: %v", err)
		}
		wait, _, err := readState[messageRecord](ctx, service.state, "message."+waitID)
		if err != nil || wait.Sequence == 0 || !strings.Contains(wait.Envelope.Body, teamQuote(question.Body, question.ID)) {
			t.Fatalf("idle event did not publish its waiting notice immediately: %v", err)
		}
		admin(map[string]any{"action": "pairs", "pair_action": "allow", "a": "team-codex", "b": "team-live"})
		newest := dialog
		newest.ID, newest.To, newest.Body = randomID(), "team-live", "Newer outgoing to a different coordinator."
		call(codex, "send.team-codex", newest, "")
		unrelated := question
		unrelated.ID, unrelated.To, unrelated.Body = randomID(), "team-codex", "An unrelated update."
		call(group, "send.team-group", unrelated, "")
		turn(claude, "team-claude", "running", now)
		futureOrder := now.Add(24 * time.Hour)
		completeID := randomID()
		completion := map[string]any{"id": completeID, "at": futureOrder}
		for range 2 {
			var reply sendResult
			if err := json.Unmarshal(call(claude, "ctl.complete.team-claude", completion, ""), &reply); err != nil || reply != (sendResult{completeID, "complete"}) {
				t.Fatalf("unexpected ordered complete acknowledgment: %#v, %v", reply, err)
			}
		}
		turn(claude, "team-claude", "running", futureOrder.Add(-time.Microsecond))
		advance(time.Second)
		turn(claude, "team-claude", "idle", futureOrder.Add(time.Microsecond))
		advance(15*time.Minute - time.Second)
		turn(codex, "team-codex", "idle", now)
		turn(claude, "team-claude", "idle", futureOrder.Add(2*time.Microsecond))
		tick()
		_, body = read("team-group", true)
		if !strings.Contains(body, "waiting on you  team-codex") || !strings.Contains(body, "free  team-claude") ||
			!strings.Contains(body, teamQuote(question.Body, question.ID)) ||
			strings.Index(body, "waiting on you") > strings.Index(body, "free  team-claude") {
			t.Fatalf("expected waiting and free: %s", body)
		}
		_, body = read("team-live", true)
		if !strings.Contains(body, "idle  team-codex") || !strings.Contains(body, "free  team-claude") {
			t.Fatalf("expected a fresh idle line and a free entry: %s", body)
		}
		advance(15 * time.Minute)
		turn(codex, "team-codex", "idle", now)
		tick()
		_, body = read("team-group", true)
		if !strings.Contains(body, "offline  team-claude") || strings.Contains(body, "free  team-claude") {
			t.Fatalf("expected offline without repeat free: %s", body)
		}
		reply := unrelated
		reply.ID, reply.Kind, reply.ReplyTo = randomID(), "reply", &question.ID
		call(group, "send.team-group", reply, "")
		advance(15 * time.Minute)
		turn(codex, "team-codex", "idle", now)
		tick()
		read("team-group", false)
		persisted, _, err := readState[messageRecord](ctx, service.state, "message."+waitID)
		if err != nil || persisted.Sequence != wait.Sequence {
			t.Fatalf("waiting notice was duplicated: %v", err)
		}
		advance(15 * time.Minute)
		turn(codex, "team-codex", "idle", now)
		tick()
		_, body = read("team-group", true)
		if strings.Contains(body, "waiting on you") || strings.Contains(body, "offline  team-claude") ||
			!strings.Contains(body, "still idle: team-codex") || !strings.Contains(body, teamQuote(newest.Body, newest.ID)) {
			t.Fatalf("expected a quoted hourly still-idle line only: %s", body)
		}
		advance(time.Hour)
		turn(codex, "team-codex", "idle", now)
		tick()
		read("team-group", false)
		newest.ID, newest.Body = randomID(), "Updated quote after the unchanged slot."
		call(codex, "send.team-codex", newest, "")
		tick()
		_, body = read("team-group", true)
		if !strings.Contains(body, teamQuote(newest.Body, newest.ID)) {
			t.Fatalf("expected changed still-idle quote: %s", body)
		}
		turn(claude, "team-claude", "running", futureOrder.Add(3*time.Microsecond))
		call(claude, "ctl.complete.team-claude", completion, "")
		agent, _, err := readState[Agent](ctx, service.state, "agent.team-claude")
		if err != nil || agent.TurnState != "running" || !agent.TeamFreeAt.IsZero() || !agent.TurnRecorded.Equal(now) {
			t.Fatalf("new running did not clear free or a replay reverted it: %#v, %v", agent, err)
		}
	})

	t.Run("TeamNotActing", func(t *testing.T) {
		orch := register("turn-orch", "orchestrator")
		worker := register("turn-worker", "worker")
		admin(map[string]any{"action": "set-coordinators", "name": "turn-worker", "coordinators": []string{"turn-orch"}})
		admin(map[string]any{"action": "pairs", "pair_action": "allow", "a": "turn-orch", "b": "turn-worker"})
		admin(map[string]any{"action": "settings", "name": "turn-orch", "delivery": "immediate"})
		if hello := call(worker, "ctl.hello.turn-worker", map[string]string{"client_version": "1.3.0+abc"}, ""); !strings.Contains(string(hello), `"turn_completion_v1":true`) {
			t.Fatalf("completion capability missing: %s", hello)
		}
		service.mu.Lock()
		oldClock := service.clock
		now := later(oldClock(), service.lastAccepted).Truncate(15 * time.Minute).Add(15*time.Minute + time.Second)
		service.clock = func() time.Time { return now }
		service.mu.Unlock()
		t.Cleanup(func() {
			service.mu.Lock()
			service.clock = oldClock
			service.mu.Unlock()
		})
		advance := func(by time.Duration) {
			service.mu.Lock()
			now = now.Add(by)
			service.mu.Unlock()
		}
		send := func(conn *nats.Conn, from, to, urgency string) string {
			id := randomID()
			call(conn, "send."+from, Envelope{V: 1, ID: id, To: to, Kind: "message", CreatedAt: now,
				Urgency: urgency, Body: "Digest turn witness.", ClientVersion: "1.3.0+abc"}, "")
			return id
		}
		progress := func(id, state string) {
			call(worker, "ctl.receipt.turn-worker", sendResult{id, state}, "")
		}
		finish := func(id string, ids []string, duration int, tools any, final string) {
			advance(time.Second)
			call(worker, "ctl.turn.turn-worker", map[string]any{
				"id": randomID(), "state": "idle", "at": now,
				"completion": map[string]any{
					"provider": "codex", "turn_id": randomID(), "handoff_id": id, "incoming_ids": ids,
					"started_at": now.Add(-time.Second), "duration_ms": duration, "tool_activity": tools,
					"final_text": final,
				},
			}, "")
		}
		quick := send(orch, "turn-orch", "turn-worker", "now")
		progress(quick, "delivered")
		finish(quick, []string{quick}, 1000, false, "I saw this.")
		entries, err := service.messages(ctx)
		if err != nil {
			t.Fatal(err)
		}
		ready, err := service.teamNotActing(ctx, entries, map[[2]string]bool{{"turn-worker", "turn-orch"}: true})
		if err != nil || len(ready["turn-orch"]) != 0 {
			t.Fatalf("completion became visible before ACK: %+v, %v", ready, err)
		}
		progress(quick, "acked")
		finish(quick, []string{quick}, 1000, false, "Forged second completion")
		refused := send(orch, "turn-orch", "turn-worker", "normal")
		progress(refused, "delivered")
		progress(refused, "acked")
		finish(refused, []string{refused}, 25000, true, "Blocked: delegation does not permit it.")
		normal := send(orch, "turn-orch", "turn-worker", "now")
		progress(normal, "delivered")
		progress(normal, "acked")
		send(worker, "turn-worker", "turn-orch", "now")
		finish(normal, []string{normal}, 1000, false, "I acted.")
		unknown := send(orch, "turn-orch", "turn-worker", "now")
		progress(unknown, "delivered")
		progress(unknown, "acked")
		finish(unknown, []string{unknown}, 1000, nil, "Unknown tools.")
		worked := send(orch, "turn-orch", "turn-worker", "now")
		progress(worked, "delivered")
		progress(worked, "acked")
		finish(worked, []string{worked}, 1000, true, "Worked with a tool.")
		foreign := send(orch, "turn-orch", "turn-worker", "now")
		progress(foreign, "delivered")
		progress(foreign, "acked")
		finish(quick, []string{foreign}, 1000, false, "Blocked unrelated handoff.")
		ambiguous := send(orch, "turn-orch", "turn-worker", "now")
		progress(ambiguous, "delivered")
		progress(ambiguous, "acked")
		finish(ambiguous, []string{ambiguous, unknown}, 1000, false, "Blocked ambiguous")
		if err := service.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		readSection := func() (messageRecord, error) {
			id := stableID("team-status.turn-orch." + now.Truncate(15*time.Minute).Format(time.RFC3339))
			record, _, err := readState[messageRecord](ctx, service.state, "message."+id)
			return record, err
		}
		section, err := readSection()
		body := section.Envelope.Body
		if err != nil || section.Sequence == 0 || !slices.Equal(section.TeamNotActing, []string{quick, refused}) ||
			!strings.Contains(body, teamQuote("I saw this.", quick)) ||
			!strings.Contains(body, teamQuote("Blocked: delegation does not permit it.", refused)) ||
			strings.Count(body, "  not acting  turn-worker") != 2 {
			t.Fatalf("wrong Team Status evidence: %+v, %v", section, err)
		}
		advance(15 * time.Minute)
		if err := service.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		section, err = readSection()
		if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) || len(section.TeamNotActing) != 0 {
			t.Fatalf("completion appeared in more than one report: %+v, %v", section, err)
		}
	})

	t.Run("MachineProvisionIdentity", func(t *testing.T) {
		service.mu.Lock()
		service.config.ProvisionIdentityMachines = []string{"existing-laptop", "existing-joined"}
		service.mu.Unlock()
		defer func() {
			service.mu.Lock()
			service.config.ProvisionIdentityMachines = nil
			service.mu.Unlock()
		}()
		request := func(machine string) map[string]string {
			t.Helper()
			key, err := nkeys.CreateUser()
			if err != nil {
				t.Fatal(err)
			}
			defer key.Wipe()
			publicKey, err := key.PublicKey()
			if err != nil {
				t.Fatal(err)
			}
			proof, err := key.Sign([]byte("csl-machine-provision-v1\nvi\n" + machine + "\n" + publicKey))
			if err != nil {
				t.Fatal(err)
			}
			return map[string]string{"action": "machine-provision-issue", "machine": machine,
				"public_key": publicKey, "proof": base64.StdEncoding.EncodeToString(proof)}
		}
		subject := "csl.vi.ctl.admin.owner"
		assertResponseCode(t, fixtureRequest(t, ctx, owner, subject, request("outside-migration")), "forbidden")
		const machine = "existing-laptop"
		bad := request(machine)
		bad["proof"] = request(machine)["proof"]
		assertResponseCode(t, fixtureRequest(t, ctx, owner, subject, bad), "forbidden")

		valid := request(machine)
		read := func() machineProvisionIdentity {
			t.Helper()
			payload := fixtureRequest(t, ctx, owner, subject, valid)
			var identity machineProvisionIdentity
			if err := json.Unmarshal(payload, &identity); err != nil || identity.JWT == "" {
				t.Fatal("expected signed machine identity")
			}
			return identity
		}
		identity := read()
		claims, err := jwt.DecodeUserClaims(identity.JWT)
		if err != nil || identity.Machine != machine || identity.PublicKey != valid["public_key"] ||
			claims.Subject != valid["public_key"] || claims.Name != "csl-adapter-"+machine+"-provision" ||
			!slices.Equal(claims.Sub.Allow, jwt.StringList{"csl.vi.adapter." + machine + ".provision"}) ||
			!claims.Pub.Empty() || claims.Resp == nil || claims.Resp.MaxMsgs != 1 || claims.Resp.Expires != 15*time.Second {
			t.Fatal("machine provisioning claim does not match the exact listener scope")
		}
		if replay := read(); replay != identity {
			t.Fatal("exact replay changed the persisted identity")
		}
		assertResponseCode(t, fixtureRequest(t, ctx, owner, subject, request(machine)), "forbidden")
		if err := writeState(ctx, service.state, "comms-machine.existing-joined",
			commsMachineReservation{Committed: true}, 0); err != nil {
			t.Fatal(err)
		}
		assertResponseCode(t, fixtureRequest(t, ctx, owner, subject, request("existing-joined")), "forbidden")
		service.mu.Lock()
		err = service.reserveCommsMachine(ctx, commsInvite{Machine: machine})
		service.mu.Unlock()
		var rejected *apiError
		if !errors.As(err, &rejected) || rejected.Code != "forbidden" {
			t.Fatal("join can reserve a machine with a migrated identity")
		}
	})
	t.Run("EnrollmentPreservesCoordinatorHierarchy", func(t *testing.T) {
		register("preserved-coordinator-a", "orchestrator")
		register("preserved-coordinator-b", "orchestrator")
		request := enrollmentRequest{Name: "preserved-top-level", CLI: "codex", Machine: "laptop",
			Thread: randomID(), Coordinator: "none", Role: "orchestrator"}
		if err := service.validateEnrollment(ctx, request); err != nil {
			t.Fatal(err)
		}
		if _, created, step := service.registerEnrollment(ctx, request); !created || step != "" {
			t.Fatalf("top-level enrollment failed at %q", step)
		}
		assertCoordinators := func(want []string) {
			t.Helper()
			got, _, err := readState[Agent](ctx, service.state, "agent."+request.Name)
			if err != nil || got.Role != "orchestrator" || !slices.Equal(got.Coordinators, want) {
				t.Fatalf("unexpected registration for %s: %#v, %v", request.Name, got, err)
			}
		}
		assertCoordinators(nil)
		request.Coordinator, request.Role = "", ""
		if _, created, step := service.registerEnrollment(ctx, request); created || step != "" {
			t.Fatalf("top-level re-enrollment failed at %q", step)
		}
		assertCoordinators(nil)
		want := []string{"preserved-coordinator-a", "preserved-coordinator-b"}
		admin(map[string]any{"action": "set-coordinators", "name": request.Name, "coordinators": want})
		if _, created, step := service.registerEnrollment(ctx, request); created || step != "" {
			t.Fatalf("existing re-enrollment failed at %q", step)
		}
		assertCoordinators(want)
		request.Coordinator = "none"
		if _, _, step := service.registerEnrollment(ctx, request); step != "coordinator_conflict" {
			t.Fatalf("coordinator removal returned %q", step)
		}
		assertCoordinators(want)
	})
	t.Run("CredentialExpiryNotices", func(t *testing.T) {
		now := time.Now().UTC()
		var clockTime atomic.Int64
		clockTime.Store(now.UnixNano())
		service.mu.Lock()
		originalClock := service.clock
		service.clock = func() time.Time { return time.Unix(0, clockTime.Load()).UTC() }
		service.mu.Unlock()
		t.Cleanup(func() {
			service.mu.Lock()
			service.clock = originalClock
			service.mu.Unlock()
		})
		service.credentialNoticeNext = time.Time{}
		const coordinator = "expiry-coordinator"
		const coordinated = "expiry-coordinated"
		const top = "expiry-top-level"
		const rotated = "expiry-already-rotated"
		const renewing = "expiry-renewing"
		const stalled = "expiry-renewal-stalled"
		const renewalRemaining = 4*time.Hour - 90*time.Second
		register(coordinator, "orchestrator")
		if _, _, err := readState[Agent](ctx, service.state, "agent.comms-orchestrator"); errors.Is(err, jetstream.ErrKeyNotFound) {
			register("comms-orchestrator", "orchestrator")
		} else if err != nil {
			t.Fatal(err)
		}
		// Seed the verified directional grant in this single-broker fixture.
		if err := writeState(ctx, service.state, "pair."+coordinator+".comms-orchestrator", true, 0); err != nil {
			t.Fatal(err)
		}
		for _, test := range []struct {
			name   string
			role   string
			window time.Duration
		}{
			{coordinated, "worker", 3 * time.Hour},
			{top, "orchestrator", 2 * time.Hour},
			{rotated, "worker", 0},
			{renewing, "worker", renewalRemaining},
			{stalled, "worker", renewalRemaining},
		} {
			raw := admin(map[string]any{"action": "register", "name": test.name, "role": test.role,
				"cli": "codex", "machine": "fixture"})
			var cred credentials
			if err := json.Unmarshal(raw, &cred); err != nil {
				t.Fatal(err)
			}
			claims, err := jwt.DecodeUserClaims(cred.JWT)
			if err != nil {
				t.Fatal(err)
			}
			if test.window == 0 {
				// A newer issuance already exists. Its long validity should
				// suppress the alert about the overlapping older key.
				if err := writeState(ctx, service.state, "credential."+test.name+".overlap", now.Add(time.Hour), 0); err != nil {
					t.Fatal(err)
				}
			} else {
				key := "credential." + test.name + "." + claims.Subject
				if err := service.state.Delete(ctx, key); err != nil {
					t.Fatal(err)
				}
				if err := writeState(ctx, service.state, key, now.Add(test.window), 0); err != nil {
					t.Fatal(err)
				}
			}
		}
		admin(map[string]any{"action": "set-coordinators", "name": coordinated, "coordinators": []string{coordinator}})
		admin(map[string]any{"action": "set-coordinators", "name": rotated, "coordinators": []string{coordinator}})
		for _, name := range []string{renewing, stalled} {
			admin(map[string]any{"action": "set-coordinators", "name": name, "coordinators": []string{coordinator}})
		}

		// Pending pulls are needed even for the live relay. No window or
		// contents are synthesized, and notices are recorded on the real broker.
		consumer, err := service.stream.Consumer(ctx, "agent-"+coordinator)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := consumer.Fetch(3, jetstream.FetchMaxWait(8*time.Second)); err != nil {
			t.Fatal(err)
		}
		for {
			info, err := consumer.Info(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if info.NumWaiting > 0 {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal("no live notice pull")
			case <-time.After(5 * time.Millisecond):
			}
		}

		if err := service.credentialExpiryNotices(ctx); err != nil {
			t.Fatal(err)
		}
		for _, test := range []struct {
			name     string
			deadline time.Duration
			relay    bool
		}{{coordinated, 3 * time.Hour, false}, {top, 2 * time.Hour, true}} {
			id := stableID("credential-expiry." + test.name + "." + now.Add(test.deadline).Format(time.RFC3339Nano) + "." + coordinator)
			record, revision, err := readState[messageRecord](ctx, service.state, "message."+id)
			if err != nil || record.Sequence == 0 || record.Envelope.To != coordinator ||
				record.Envelope.Urgency != "urgent" ||
				strings.Contains(record.Envelope.Body, "relay this notice") != test.relay {
				t.Fatalf("missing exact expiry notice for %s: %#v, %v", test.name, record, err)
			}
			service.credentialNoticeNext = time.Time{}
			if err := service.credentialExpiryNotices(ctx); err != nil {
				t.Fatal(err)
			}
			_, repeated, err := readState[messageRecord](ctx, service.state, "message."+id)
			if err != nil || repeated != revision {
				t.Fatalf("expiry notice repeated for %s: %d vs %d, %v", test.name, repeated, revision, err)
			}
		}

		oldDeadline := now.Add(time.Hour)
		suppressed := stableID("credential-expiry." + rotated + "." + oldDeadline.Format(time.RFC3339Nano) + "." + coordinator)
		if _, _, err := readState[messageRecord](ctx, service.state, "message."+suppressed); !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatalf("overlapping older credential emitted an expiry notice: %v", err)
		}
		// Model a rotation completing after an earlier scan selected a warning.
		stale := serviceEnvelope(suppressed, coordinator, "system", "stale warning", now)
		if err := service.recordCredentialExpiryNotice(ctx, rotated, oldDeadline, stale); err != nil {
			t.Fatal(err)
		}
		if _, _, err := readState[messageRecord](ctx, service.state, "message."+suppressed); !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatalf("pre-publication renewal did not suppress the stale candidate: %v", err)
		}

		renewalDeadline := now.Add(renewalRemaining)
		noticeID := func(name string) string {
			return stableID("credential-expiry." + name + "." + renewalDeadline.Format(time.RFC3339Nano) + "." + coordinator)
		}
		expectNoNotice := func(name string) {
			t.Helper()
			if _, _, err := readState[messageRecord](ctx, service.state, "message."+noticeID(name)); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("unexpected expiry notice for %s: %v", name, err)
			}
		}
		expectNoNotice(renewing)
		expectNoNotice(stalled)

		// A client can renew after the first tick observes a due credential.
		agent, _, err := readState[Agent](ctx, service.state, "agent."+renewing)
		if err != nil {
			t.Fatal(err)
		}
		service.mu.Lock()
		_, _, err = service.issueForAgent(ctx, renewing, agent)
		service.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}

		clockTime.Store(now.Add(4 * time.Minute).UnixNano())
		service.credentialNoticeNext = time.Time{}
		if err := service.credentialExpiryNotices(ctx); err != nil {
			t.Fatal(err)
		}
		expectNoNotice(renewing)
		record, _, err := readState[messageRecord](ctx, service.state, "message."+noticeID(stalled))
		if err != nil || record.Sequence == 0 || record.Envelope.To != coordinator || record.Envelope.Urgency != "urgent" {
			t.Fatalf("expected expiry notice after grace for %s: %#v, %v", stalled, record, err)
		}
		recipient, relay := expiryNoticeRecipient(top, []string{coordinator}, "", "comms-orchestrator", []commsStatusAgent{
			{Name: coordinator, CLI: "claude", CredentialState: "current_issuance", WaitingPulls: 1, LatestIssuedExpiry: now},
			{Name: "comms-orchestrator", CLI: "codex", CredentialState: "current_issuance", WaitingPulls: 1,
				LatestIssuedExpiry: now.Add(time.Hour)},
		}, now, func(string) bool { return false })
		if recipient != "comms-orchestrator" || relay {
			t.Fatalf("expired coordinator did not fall back to the live comms delegate: %s, %t", recipient, relay)
		}
	})
	t.Run("CommsReissue", func(t *testing.T) {
		service.mu.Lock()
		originalClock := service.clock
		service.clock = time.Now
		service.mu.Unlock()
		defer func() {
			service.mu.Lock()
			service.clock = originalClock
			service.mu.Unlock()
		}()
		const name = "expired-credential-fixture"
		body := admin(map[string]any{"action": "register", "name": name, "role": "worker", "cli": "codex", "machine": "fixture"})
		var old credentials
		if err := json.Unmarshal(body, &old); err != nil {
			t.Fatal(err)
		}
		claims, err := jwt.DecodeUserClaims(old.JWT)
		if err != nil {
			t.Fatal(err)
		}
		current, revision, err := readState[Agent](ctx, service.state, "agent."+name)
		if err != nil {
			t.Fatal(err)
		}
		consumer, err := service.stream.Consumer(ctx, "agent-"+name)
		if err != nil {
			t.Fatal(err)
		}
		before, err := consumer.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		local, err := nkeys.CreateUser()
		if err != nil {
			t.Fatal(err)
		}
		defer local.Wipe()
		public, err := local.PublicKey()
		if err != nil {
			t.Fatal(err)
		}
		req := commsReissueRequest{Action: "comms-reissue", ID: randomID(), Name: name,
			Machine: "fixture", PublicKey: public, ExpiredJWT: old.JWT}
		payload := strings.Join([]string{"csl-comms-reissue-v1", "vi", req.ID, name, req.Machine, claims.Subject, public}, "\n")
		signed, err := local.Sign([]byte(payload))
		if err != nil {
			t.Fatal(err)
		}
		req.Proof = base64.StdEncoding.EncodeToString(signed)
		subject := "csl.vi.ctl.admin.owner"
		assertResponseCode(t, fixtureRequest(t, ctx, owner, subject, req), "forbidden")
		service.mu.Lock()
		service.clock = func() time.Time { return old.ExpiresAt.Add(time.Second) }
		service.mu.Unlock()
		bad := req
		bad.Proof = ""
		assertResponseCode(t, fixtureRequest(t, ctx, owner, subject, bad), "forbidden")
		assertResponseCode(t, fixtureRequest(t, ctx, peer, "csl.vi.ctl.admin.worker-a", req), "forbidden")
		delegateSubject := "csl.vi.delegated.comms-orchestrator"
		prefix := "_INBOX.csl.vi.delegated.comms-orchestrator"
		delegateCred := fixtureCredentials(t, account, "repair-delegate", []string{delegateSubject}, []string{prefix + ".>"})
		delegate, err := nats.Connect(url, nats.UserJWTAndSeed(delegateCred.JWT, delegateCred.Seed), nats.CustomInboxPrefix(prefix))
		if err != nil {
			t.Fatal(err)
		}
		defer delegate.Close()
		const delegateKey = "agent.comms-orchestrator"
		delegateRecord, delegateRevision, err := readState[Agent](ctx, service.state, delegateKey)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			register("comms-orchestrator", "orchestrator")
			delegateRecord, delegateRevision, err = readState[Agent](ctx, service.state, delegateKey)
		}
		if err != nil {
			t.Fatal(err)
		}
		originalDelegate := delegateRecord
		delegateRecord.Role, delegateRecord.Machine = "orchestrator", "other-fixture"
		if err := writeState(ctx, service.state, delegateKey, delegateRecord, delegateRevision); err != nil {
			t.Fatal(err)
		}
		assertResponseCode(t, fixtureRequest(t, ctx, delegate, delegateSubject, req), "forbidden")
		delegateRecord, delegateRevision, err = readState[Agent](ctx, service.state, delegateKey)
		if err != nil {
			t.Fatal(err)
		}
		delegateRecord.Machine = req.Machine
		if err := writeState(ctx, service.state, delegateKey, delegateRecord, delegateRevision); err != nil {
			t.Fatal(err)
		}
		defer func() {
			_, revision, err := readState[Agent](ctx, service.state, "agent.comms-orchestrator")
			if err != nil {
				t.Error(err)
			} else if err := writeState(ctx, service.state, "agent.comms-orchestrator", originalDelegate, revision); err != nil {
				t.Error(err)
			}
		}()
		var issued struct {
			JWT       string
			ExpiresAt time.Time `json:"expires_at"`
		}
		var firstJWT string
		for attempt := range 2 {
			result := fixtureRequest(t, ctx, delegate, delegateSubject, req)
			assertResponseCode(t, result, "")
			if err := json.Unmarshal(result, &issued); err != nil || issued.JWT == "" ||
				!issued.ExpiresAt.Equal(old.ExpiresAt.Add(credentialLifetime+time.Second)) {
				t.Fatal("reissue did not return the scoped JWT and anchored expiration")
			}
			if bytes.Contains(result, []byte(`"seed"`)) {
				t.Fatal("reissue returned a seed")
			}
			updated, err := jwt.DecodeUserClaims(issued.JWT)
			if err != nil || updated.Subject != public || updated.Name != name {
				t.Fatal("reissue JWT identity mismatch")
			}
			stamp, _, err := readState[time.Time](ctx, service.state, "credential_issued."+name+"."+public)
			if err != nil || stamp.Unix() != updated.IssuedAt {
				t.Fatal("issuance marker does not match the signed IAT")
			}
			if attempt == 0 {
				firstJWT = issued.JWT
				// Model a crash after writing the issuance marker and before
				// writing the credential expiration marker.
				if err := service.state.Delete(ctx, "credential."+name+"."+public); err != nil {
					t.Fatal(err)
				}
				time.Sleep(time.Second)
			} else if issued.JWT != firstJWT {
				t.Fatal("reissue replay replaced the signed JWT")
			}
		}
		_, afterRevision, err := readState[Agent](ctx, service.state, "agent."+name)
		after, consumerErr := consumer.Info(ctx)
		if err != nil || afterRevision != revision || consumerErr != nil || !after.Created.Equal(before.Created) ||
			current.Machine != req.Machine {
			t.Fatal("reissue changed registration or durable creation")
		}
	})
	t.Run("MessageSnapshot", func(t *testing.T) {
		const count = 512
		want := make(map[string]uint64, count)
		stamp := time.Now().UTC()
		for i := count; i > 0; i-- {
			id := fmt.Sprintf("snapshot-test-%04d", i)
			record := messageRecord{Envelope: Envelope{ID: id}, AcceptedAt: stamp.Add(time.Duration(i))}
			revision, err := service.writeExpiring(ctx, "message."+id, record, 0, messageAge)
			if err != nil {
				t.Fatal(err)
			}
			want[id] = revision
		}
		deleted := "message.snapshot-test-0001"
		if err := service.state.Delete(ctx, deleted); err != nil {
			t.Fatal(err)
		}
		delete(want, "snapshot-test-0001")

		cancelled, stop := context.WithCancel(ctx)
		defer stop()
		backpressure := &cancelSnapshotKV{KeyValue: service.state, cancel: stop}
		snapshotService := &Service{state: backpressure}
		if _, err := snapshotService.messages(cancelled); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled snapshot returned %v", err)
		}
		select {
		case _, open := <-backpressure.updates:
			if open {
				for range backpressure.updates {
				}
				t.Fatal("cancelled snapshot left buffered updates")
			}
		case <-time.After(time.Second):
			t.Fatal("cancelled snapshot did not release its watcher")
		}

		start := time.Now()
		for id, expected := range want {
			_, revision, err := readState[messageRecord](ctx, service.state, "message."+id)
			if err != nil || revision != expected {
				t.Fatalf("fixture record %s: revision=%d err=%v", id, revision, err)
			}
		}
		t.Logf("individual reads loaded %d records in %s", len(want), time.Since(start))
		start = time.Now()
		entries, err := service.messages(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("snapshot loaded %d retained records in %s", len(entries), time.Since(start))
		last := ""
		for _, entry := range entries {
			id := entry.record.Envelope.ID
			if !strings.HasPrefix(id, "snapshot-test-") {
				continue
			}
			if id <= last || want[id] != entry.revision {
				t.Fatalf("snapshot returned unexpected order or revision for %s", id)
			}
			last = id
			delete(want, id)
		}
		if len(want) != 0 {
			t.Fatalf("snapshot missed %d records", len(want))
		}
	})
	t.Run("CommsChannelSettle", func(t *testing.T) {
		if err := service.BackfillMessageIndexes(ctx); err != nil {
			t.Fatal(err)
		}
		defer service.messageIndex.invalidate()
		service.mu.Lock()
		verify, previousClock := service.config.VerifyPairs, service.clock
		service.config.VerifyPairs = func(context.Context, []PairReadback) error { return nil }
		service.clock = time.Now
		service.mu.Unlock()
		defer func() {
			service.mu.Lock()
			service.config.VerifyPairs, service.clock = verify, previousClock
			service.mu.Unlock()
		}()
		const a, b, c = "settle-member-a", "settle-member-b", "settle-member-c"
		creator, peer, other := register(a, "worker"), register(b, "worker"), register(c, "worker")
		openChannel := func(from, to *nats.Conn, a, b string) {
			t.Helper()
			raw := fixtureRequest(t, ctx, from, "csl.vi.ctl.channels."+a, channelRequest{Action: "create", A: a, B: b})
			var proposal channelProposal
			if err := json.Unmarshal(raw, &proposal); err != nil || proposal.State != "pending" ||
				proposal.CreatedBy != a || proposal.Recipient != b || proposal.RequestID == "" {
				t.Fatalf("expected a cross-team proposal, got %s", raw)
			}
			raw = fixtureRequest(t, ctx, to, "csl.vi.ctl.channels."+b, channelRequest{Action: "accept", RequestID: proposal.RequestID})
			var record channelRecord
			if err := json.Unmarshal(raw, &record); err != nil || record.State != "open" || record.CreatedBy != a || record.OpenedBy != b {
				t.Fatalf("expected accepted channel, got %s", raw)
			}
		}
		openChannel(creator, peer, a, b)
		openChannel(creator, other, a, c)
		openChannel(peer, other, b, c)
		pair := []settleChannel{{a, b}}
		settle := func(conn *nats.Conn, verb string, request settleRequest) settleStatus {
			t.Helper()
			var response settleStatus
			raw := call(conn, verb, request, "")
			if err := json.Unmarshal(raw, &response); err != nil || response.CreatedBy != a || response.Channels == nil {
				t.Fatalf("unexpected settle response: %s", raw)
			}
			return response
		}
		var lastAccepted time.Time
		var lastWire Envelope
		send := func(conn *nats.Conn, from, to, body, urgency, reason string, attachments ...attachment) string {
			t.Helper()
			id := randomID()
			lastAccepted = time.Now().UTC()
			env := Envelope{V: 1, ID: id, From: from, To: to, Kind: "message", Urgency: urgency, Reason: reason,
				CreatedAt: lastAccepted, ClientVersion: "1.3.0+fixture", Body: body, Attachments: attachments}
			lastWire = env
			call(conn, "send."+from, env, "")
			return id
		}
		read := func(id string) messageRecord {
			t.Helper()
			record, _, err := readState[messageRecord](ctx, service.state, "message."+id)
			if err != nil {
				t.Fatal(err)
			}
			return record
		}
		admin(map[string]any{"action": "settings", "name": a, "delivery": "grouped:60"})
		scheduled := send(peer, b, a, "already scheduled before settle", "normal", "")
		if read(scheduled).Sequence != 0 {
			t.Fatal("grouped fixture published before settle")
		}
		settle(creator, "ctl.settle."+a, settleRequest{Action: "settle", CreatedBy: a, Channels: pair})
		call(peer, "ctl.settle."+b, settleRequest{Action: "status", CreatedBy: a}, "forbidden")
		content := []byte("held attachment fixture")
		fileID := fmt.Sprintf("%x", sha256.Sum256(content))
		file := fileInfo{Name: "held.txt", Size: int64(len(content)), From: b, Allowed: []string{a}, Created: time.Now().UTC()}
		if _, err := service.files.Put(ctx, objectMeta(fileID, file), bytes.NewReader(content)); err != nil {
			t.Fatal(err)
		}
		first := send(peer, b, a, "first lane update", "now", "", attachment{ID: fileID, Name: file.Name, Size: file.Size})
		firstWire := lastWire
		// Exhaust the reservation budget without allocating a large fixture.
		// An interrupted copy's reservation must count even without a manifest.
		bucket, err := service.state.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		budget := settledAttachmentBudget
		if bucket.Config().MaxBytes > 0 {
			budget = min(budget, bucket.Config().MaxBytes/8)
		}
		reservedID := strings.Repeat("9", 64)
		reservationKey := settledFileRoot(reservedID) + "reserve"
		if err := writeState(ctx, service.state, reservationKey, budget-settledFileCost(file.Size), 0); err != nil {
			t.Fatal(err)
		}
		extraBytes := []byte("another held attachment")
		extraID := fmt.Sprintf("%x", sha256.Sum256(extraBytes))
		extraFile := fileInfo{Name: "extra.txt", Size: int64(len(extraBytes)), From: b, Allowed: []string{a}, Created: time.Now().UTC()}
		if _, err := service.files.Put(ctx, objectMeta(extraID, extraFile), bytes.NewReader(extraBytes)); err != nil {
			t.Fatal(err)
		}
		rejected := firstWire
		rejected.ID = randomID()
		rejected.Attachments = []attachment{{ID: extraID, Name: extraFile.Name, Size: extraFile.Size}}
		call(peer, "send."+b, rejected, "invalid")
		for _, key := range []string{"message." + rejected.ID, settledFileRoot(extraID) + "reserve"} {
			if _, err := service.state.Get(ctx, key); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatalf("over-budget send consumed %s: %v", key, err)
			}
		}
		if err := service.state.Delete(ctx, reservationKey); err != nil {
			t.Fatal(err)
		}
		stale := send(peer, b, a, "stale lane update", "now", "")
		last := send(peer, b, a, "latest lane update", "now", "")
		unheld := send(other, c, a, "same creator other channel", "now", "")
		unrelated := send(other, c, b, "other creator", "now", "")
		urgent := send(peer, b, a, "person needed", "urgent", "needs_approval")
		if read(first).Sequence != 0 || read(stale).Sequence != 0 || read(last).Sequence != 0 ||
			read(unheld).Sequence == 0 || read(unrelated).Sequence == 0 || read(urgent).Sequence == 0 {
			t.Fatal("channel hold leaked delivery or blocked another lane")
		}
		status := settle(creator, "ctl.settle."+a, settleRequest{Action: "status", CreatedBy: a})
		if status.HeldCount != 4 || len(status.Channels) != 1 || !status.Channels[0].ExpiresAt.IsZero() ||
			len(status.LatestStatus) != 1 || status.LatestStatus[0].ID != last {
			t.Fatalf("indefinite hold status mismatch: %+v", status)
		}
		held := settle(creator, "ctl.settle."+a, settleRequest{Action: "held", CreatedBy: a})
		if held.Held == nil || len(*held.Held) != 4 || len(held.LatestStatus) != 0 {
			t.Fatal("held list did not retain exact IDs as metadata only")
		}
		ownerStatus := settle(owner, "ctl.admin.owner", settleRequest{Action: "comms-settle", SettleAction: "status", CreatedBy: a})
		if ownerStatus.HeldCount != 4 || len(ownerStatus.LatestStatus) != 0 {
			t.Fatal("owner status exposed a creator's private update")
		}
		call(creator, "ctl.settle."+a, settleRequest{Action: "resume", CreatedBy: a, Mode: "select", DropIDs: []string{stale, unrelated}}, "invalid")
		if read(stale).SettleDropped {
			t.Fatal("invalid selection changed a held message")
		}
		selected := settle(creator, "ctl.settle."+a, settleRequest{Action: "resume", CreatedBy: a, Mode: "select", DropIDs: []string{stale}})
		if selected.HeldCount != 3 || !slices.Equal(selected.Dropped, []string{stale}) {
			t.Fatalf("selective resume changed unselected rows: %+v", selected)
		}

		// Simulate expiry of the normal object during a long hold. The
		// durable copy must restore the exact payload before publication.
		if err := service.files.Delete(ctx, fileID); err != nil {
			t.Fatal(err)
		}
		call(peer, "send."+b, firstWire, "")
		call(peer, "ctl.file-acl."+b, fileRequest{ID: fileID}, "")
		call(creator, "ctl.settle."+a, settleRequest{Action: "resume", CreatedBy: a, Mode: "select", DeliverIDs: []string{first}}, "forbidden")
		if read(first).Sequence != 0 {
			t.Fatal("resume published a held attachment after its ACL was revoked")
		}
		call(peer, "ctl.file-acl."+b, fileRequest{ID: fileID, Allowed: []string{a}}, "")
		released := settle(creator, "ctl.settle."+a, settleRequest{Action: "resume", CreatedBy: a, Mode: "all"})
		if released.HeldCount != 0 || len(released.Channels) != 0 || !slices.Equal(released.Delivered, []string{scheduled, first, last}) ||
			read(scheduled).Sequence == 0 || read(scheduled).Sequence >= read(first).Sequence || read(first).Sequence >= read(last).Sequence || read(stale).Sequence != 0 {
			t.Fatalf("full resume did not publish the original messages in order: %+v", released)
		}
		restored, err := service.files.GetBytes(ctx, fileID)
		if err != nil || !bytes.Equal(restored, content) {
			t.Fatal("held attachment did not survive normal file expiry")
		}
		seconds := int64(60)
		settle(creator, "ctl.settle."+a, settleRequest{Action: "settle", CreatedBy: a, Channels: pair, TTLSeconds: &seconds})
		timed := send(peer, b, a, "timed hold", "now", "")
		if read(timed).Sequence != 0 {
			t.Fatal("timed hold did not defer delivery")
		}
		service.mu.Lock()
		service.clock = func() time.Time { return lastAccepted.Add(2 * time.Minute) }
		service.mu.Unlock()
		if err := service.deliveryTick(ctx); err != nil {
			t.Fatal(err)
		}
		if read(timed).Sequence == 0 {
			t.Fatal("timed hold did not resume when it expired")
		}

		const lead, successor, memberA, memberB = "settle-scope-lead", "settle-scope-next", "settle-scope-a", "settle-scope-b"
		leadConn := register(lead, "orchestrator")
		successorConn := register(successor, "orchestrator")
		memberConn := register(memberA, "worker")
		register(memberB, "worker")
		for _, name := range []string{memberA, memberB} {
			admin(map[string]any{"action": "set-coordinators", "name": name, "coordinators": []string{lead}})
		}
		call(leadConn, "ctl.channels."+lead, channelRequest{Action: "create", A: memberA, B: memberB}, "")
		scopeHold := settleRequest{Action: "settle", CreatedBy: lead, Channels: []settleChannel{{memberA, memberB}}}
		call(leadConn, "ctl.settle."+lead, scopeHold, "")
		former := send(memberConn, memberA, memberB, "private held status", "now", "")
		admin(map[string]any{"action": "set-coordinators", "name": memberB, "coordinators": []string{successor}})
		for _, action := range []string{"settle", "renew", "status", "held", "resume"} {
			request := scopeHold
			request.Action = action
			if action == "resume" {
				request.Mode, request.DropIDs = "select", []string{former}
			}
			call(leadConn, "ctl.settle."+lead, request, "forbidden")
		}
		call(successorConn, "ctl.settle."+successor, settleRequest{Action: "status", CreatedBy: lead}, "forbidden")
		if read(former).SettleDropped || read(former).Sequence != 0 {
			t.Fatal("former coordinator changed a held original")
		}
		raw := admin(map[string]any{"action": "comms-settle", "settle_action": "resume", "created_by": lead, "mode": "all"})
		var ownerResume settleStatus
		if err := json.Unmarshal(raw, &ownerResume); err != nil || !slices.Equal(ownerResume.Delivered, []string{former}) ||
			read(former).Sequence == 0 {
			t.Fatalf("owner could not recover the reassigned hold: %s", raw)
		}
	})

	t.Run("CommsChannelRegistry", func(t *testing.T) {
		service.mu.Lock()
		verify := service.config.VerifyPairs
		service.config.VerifyPairs = func(context.Context, []PairReadback) error { return nil }
		service.mu.Unlock()
		defer func() {
			service.mu.Lock()
			service.config.VerifyPairs = verify
			service.mu.Unlock()
		}()
		const a, b, c, leader = "channel-member-a", "channel-member-b", "channel-member-c", "channel-lead"
		member := register(a, "worker")
		other := register(b, "worker")
		unrelated := register(c, "worker")
		coordinator := register(leader, "orchestrator")
		for _, name := range []string{a, b} {
			admin(map[string]any{"action": "set-coordinators", "name": name, "coordinators": []string{leader}})
		}

		ownerVerb := "csl.vi.ctl.admin.owner"
		assertResponseCode(t, fixtureRequest(t, ctx, unrelated, "csl.vi.ctl.channels."+c, channelRequest{Action: "create", A: a, B: b}), "forbidden")
		assertResponseCode(t, fixtureRequest(t, ctx, coordinator, "csl.vi.ctl.channels."+leader, channelRequest{Action: "create", A: b, B: c}), "forbidden")
		mutation := func(conn *nats.Conn, name string, request channelRequest, creator, opener, state string) channelRecord {
			t.Helper()
			var record channelRecord
			raw := fixtureRequest(t, ctx, conn, "csl.vi.ctl.channels."+name, request)
			if err := json.Unmarshal(raw, &record); err != nil || record.CreatedBy != creator ||
				record.OpenedBy != opener || record.State != state || record.OpenedAt.IsZero() {
				t.Fatalf("unexpected channel record: %s", raw)
			}
			return record
		}
		created := mutation(coordinator, leader, channelRequest{Action: "create", A: b, B: a}, leader, leader, "open")
		if retried := mutation(member, a, channelRequest{Action: "create", A: a, B: b}, leader, leader, "open"); retried != created {
			t.Fatal("repeated create changed the creator or opener")
		}
		assertResponseCode(t, fixtureRequest(t, ctx, other, "csl.vi.ctl.channels."+b, channelRequest{Action: "remove", A: a, B: b}), "forbidden")
		mutation(coordinator, leader, channelRequest{Action: "remove", A: a, B: b}, leader, leader, "closed")
		mutation(member, a, channelRequest{Action: "create", A: a, B: b}, leader, a, "open")
		propose := func(conn *nats.Conn, caller, a, b string) channelProposal {
			t.Helper()
			raw := fixtureRequest(t, ctx, conn, "csl.vi.ctl.channels."+caller, channelRequest{Action: "create", A: a, B: b})
			var proposal channelProposal
			if err := json.Unmarshal(raw, &proposal); err != nil || proposal.State != "pending" ||
				proposal.CreatedBy != caller || proposal.ExpiresAt.Sub(proposal.RequestedAt) != 24*time.Hour {
				t.Fatalf("unexpected channel proposal: %s", raw)
			}
			return proposal
		}
		requireClosed := func(a, b string) {
			t.Helper()
			for _, pair := range [][2]string{{a, b}, {b, a}} {
				allowed, _, _, err := service.pairAllowed(ctx, pair[0], pair[1])
				if err != nil || allowed {
					t.Fatalf("unaccepted channel allowed %v: %v", pair, err)
				}
			}
		}
		proposal := propose(member, a, a, c)
		if proposal.Recipient != c || propose(member, a, c, a) != proposal {
			t.Fatal("proposal changed on retry")
		}
		requireClosed(a, c)
		noticeID := stableID("channel-request." + proposal.RequestID)
		notice, _, err := readState[messageRecord](ctx, service.state, "message."+noticeID)
		if err != nil || notice.Envelope.To != c || notice.Sequence == 0 {
			t.Fatalf("expected one published notice to the requested peer: %v", err)
		}
		accept := channelRequest{Action: "accept", RequestID: proposal.RequestID}
		for _, witness := range []struct {
			conn *nats.Conn
			name string
			want int
		}{{member, a, 1}, {unrelated, c, 1}, {other, b, 0}, {coordinator, leader, 0}} {
			raw := fixtureRequest(t, ctx, witness.conn, "csl.vi.ctl.channels."+witness.name, channelRequest{Action: "requests"})
			var result struct{ Requests []channelProposal }
			if err := json.Unmarshal(raw, &result); err != nil || len(result.Requests) != witness.want {
				t.Fatalf("unexpected request list for %s: %s", witness.name, raw)
			}
		}
		assertResponseCode(t, fixtureRequest(t, ctx, member, "csl.vi.ctl.channels."+a, accept), "forbidden")
		assertResponseCode(t, fixtureRequest(t, ctx, coordinator, "csl.vi.ctl.channels."+leader, accept), "forbidden")
		opened := mutation(unrelated, c, accept, a, c, "open")
		if mutation(unrelated, c, accept, a, c, "open") != opened {
			t.Fatal("accepted replay changed provenance")
		}

		const declineName, expiryName = "channel-decline", "channel-expiry"
		decliner := register(declineName, "worker")
		expirer := register(expiryName, "worker")
		declined := propose(member, a, a, declineName)
		decline := channelRequest{Action: "decline", RequestID: declined.RequestID}
		assertResponseCode(t, fixtureRequest(t, ctx, other, "csl.vi.ctl.channels."+b, decline), "forbidden")
		raw := fixtureRequest(t, ctx, decliner, "csl.vi.ctl.channels."+declineName, decline)
		var response channelProposal
		if err := json.Unmarshal(raw, &response); err != nil || response.State != "declined" {
			t.Fatalf("unexpected decline: %s", raw)
		}
		requireClosed(a, declineName)
		assertResponseCode(t, fixtureRequest(t, ctx, decliner, "csl.vi.ctl.channels."+declineName, channelRequest{Action: "accept", RequestID: declined.RequestID}), "forbidden")

		expired := propose(member, a, a, expiryName)
		service.mu.Lock()
		oldClock := service.clock
		service.clock = func() time.Time { return expired.ExpiresAt }
		service.mu.Unlock()
		raw = fixtureRequest(t, ctx, expirer, "csl.vi.ctl.channels."+expiryName, channelRequest{Action: "accept", RequestID: expired.RequestID})
		service.mu.Lock()
		service.clock = oldClock
		service.mu.Unlock()
		assertResponseCode(t, raw, "not_found")
		requireClosed(a, expiryName)
		for _, pair := range [][2]string{{a, b}, {b, a}, {a, c}, {c, a}} {
			allowed, _, pending, err := service.pairAllowed(ctx, pair[0], pair[1])
			if err != nil || pending || !allowed {
				t.Fatalf("channel mutation left pair %v inconsistent: %v", pair, err)
			}
		}
		list := channelRequest{Action: "list", CreatedBy: leader}
		for _, witness := range []struct {
			conn *nats.Conn
			name string
			want int
		}{{member, a, 1}, {coordinator, leader, 1}, {unrelated, c, 0}} {
			var result struct{ Channels []channelRecord }
			raw := fixtureRequest(t, ctx, witness.conn, "csl.vi.ctl.channels."+witness.name, list)
			if err := json.Unmarshal(raw, &result); err != nil || len(result.Channels) != witness.want {
				t.Fatalf("unexpected scoped list for %s: %s", witness.name, raw)
			}
		}
		hello := call(member, "ctl.hello."+a, map[string]string{"client_version": "1.3.0+fixture"}, "")
		if !bytes.Contains(hello, []byte(`"comms_channel_requests_v1":true`)) ||
			!bytes.Contains(hello, []byte(`"comms_channels_v1":true`)) ||
			!bytes.Contains(admin(map[string]any{"action": "versions"}), []byte(`"comms_channels_v1":true`)) {
			t.Fatal("channel capability missing")
		}

		for _, names := range [][2]string{{b, c}, {c, b}} {
			if err := writeState(ctx, service.state, "pair."+names[0]+"."+names[1], true, 0); err != nil {
				t.Fatal(err)
			}
		}
		after := ""
		for {
			var page struct {
				NextAfter string `json:"next_after"`
			}
			raw := fixtureRequest(t, ctx, owner, ownerVerb, channelRequest{Action: "comms-channels", ChannelAction: "backfill", After: after})
			if err := json.Unmarshal(raw, &page); err != nil {
				t.Fatal(err)
			}
			if page.NextAfter == "" {
				break
			}
			if page.NextAfter <= after {
				t.Fatal("backfill page did not advance")
			}
			after = page.NextAfter
		}
		fixtureRequest(t, ctx, owner, ownerVerb, channelRequest{Action: "comms-channels", ChannelAction: "remove", A: a, B: c})
		assertResponseCode(t, fixtureRequest(t, ctx, unrelated, "csl.vi.ctl.channels."+c, accept), "forbidden")
		requireClosed(a, c)

		legacy, _, err := readState[channelRecord](ctx, service.state, channelKey(b, c))
		if err != nil || legacy.CreatedBy != "owner" || legacy.OpenedBy != "owner" || legacy.OpenedAt.IsZero() {
			t.Fatalf("unexpected legacy channel record: %+v, %v", legacy, err)
		}
	})

	t.Run("OwnerChannelOpenCommitsBeforeHeldDelivery", func(t *testing.T) {
		const from = "channel-commit-sender"
		sender := register(from, "worker")
		var heldReadbackBlocked atomic.Bool
		heldReadbackBlocked.Store(true)
		var verifiedCommits atomic.Int32
		service.mu.Lock()
		originalVerify := service.config.VerifyPairs
		service.config.VerifyPairs = func(_ context.Context, expected []PairReadback) error {
			if len(expected) == 2 && (strings.HasPrefix(expected[0].Key, "pair."+from+".") ||
				strings.HasPrefix(expected[1].Key, "pair."+from+".")) {
				for _, grant := range expected {
					if !grant.Allowed || grant.Revision == 0 {
						return errors.New("expected both local grant revisions")
					}
				}
				verifiedCommits.Add(1)
			}
			if len(expected) == 1 && strings.HasPrefix(expected[0].Key, "pair."+from+".") && heldReadbackBlocked.Load() {
				return context.DeadlineExceeded
			}
			return nil
		}
		service.mu.Unlock()
		t.Cleanup(func() {
			service.mu.Lock()
			service.config.VerifyPairs = originalVerify
			service.mu.Unlock()
		})

		if err := service.BackfillMessageIndexes(ctx); err != nil {
			t.Fatal(err)
		}
		held := make([]Envelope, 0, 5)
		for i := 1; i <= 5; i++ {
			to := fmt.Sprintf("channel-commit-peer-%d", i)
			register(to, "worker")
			env := Envelope{V: 1, ID: randomID(), To: to, Kind: "message",
				CreatedAt: time.Now().UTC(), Urgency: "normal", Body: "held until channel open", ClientVersion: "1.3.0+abc"}
			var accepted sendResult
			raw := call(sender, "send."+from, env, "")
			if err := json.Unmarshal(raw, &accepted); err != nil || accepted != (sendResult{env.ID, "pending_pair"}) {
				t.Fatalf("held send: %s", raw)
			}
			held = append(held, env)
			create := func(a, b string) channelRecord {
				t.Helper()
				var record channelRecord
				raw := call(owner, "ctl.admin.owner", channelRequest{Action: "comms-channels", ChannelAction: "create", A: a, B: b}, "")
				if err := json.Unmarshal(raw, &record); err != nil || record.State != "open" ||
					record.A != min(from, to) || record.B != max(from, to) || record.CreatedBy != "owner" || record.OpenedAt.IsZero() {
					t.Fatalf("expected committed channel on create: %s", raw)
				}
				return record
			}
			opened := create(from, to)
			if i == 1 && create(to, from) != opened {
				t.Fatal("reversed retry changed channel provenance")
			}
			for _, direction := range [][2]string{{from, to}, {to, from}} {
				allowed, _, pending, err := service.pairAllowed(ctx, direction[0], direction[1])
				if err != nil || !allowed || pending {
					t.Fatalf("pair %v not committed: allowed=%t pending=%t err=%v", direction, allowed, pending, err)
				}
			}
			record, _, err := readState[messageRecord](ctx, service.state, "message."+env.ID)
			if err != nil || record.Sequence != 0 || record.HeldUntil.IsZero() {
				t.Fatalf("delivery must remain held after create: %#v, %v", record, err)
			}
		}
		if got := verifiedCommits.Load(); got != int32(len(held)+1) {
			t.Fatalf("expected mirror verification for all creates and the retry, got %d", got)
		}

		// A later tick still needs its own directional mirror readback.
		if err := service.deliveryTick(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected the delayed held-message readback to fail in the tick: %v", err)
		}
		for _, env := range held {
			record, _, err := readState[messageRecord](ctx, service.state, "message."+env.ID)
			if err != nil || record.Sequence != 0 || record.HeldUntil.IsZero() {
				t.Fatalf("failed mirror readback must keep %s held: %#v, %v", env.ID, record, err)
			}
		}

		heldReadbackBlocked.Store(false)
		if err := service.deliveryTick(ctx); err != nil {
			t.Fatal(err)
		}
		for _, env := range held {
			record, _, err := readState[messageRecord](ctx, service.state, "message."+env.ID)
			if err != nil || record.Sequence == 0 || !record.HeldUntil.IsZero() {
				t.Fatalf("tick did not publish held original %s: %#v, %v", env.ID, record, err)
			}
		}
	})
	t.Run("OwnerFleetStatus", func(t *testing.T) {
		const route = "csl.vi.ctl.admin.owner"
		status := map[string]string{"action": "status"}
		t.Run("Warming", func(t *testing.T) {
			service.messageIndex.invalidate()
			raw := fixtureRequest(t, ctx, owner, route, status)
			var result apiError
			if err := json.Unmarshal(raw, &result); err != nil || result.Code != "busy" ||
				result.Message != "fleet status index warming; retry" {
				t.Fatalf("expected retryable index warming response: %s", raw)
			}
		})
		t.Run("ConcurrentOpen", func(t *testing.T) {
			if err := service.BackfillMessageIndexes(ctx); err != nil {
				t.Fatal(err)
			}
			const a, b = "fleet-open-a", "fleet-open-b"
			register(a, "worker")
			register(b, "worker")
			service.mu.Lock()
			originalVerify := service.config.VerifyPairs
			service.config.VerifyPairs = func(context.Context, []PairReadback) error { return nil }
			service.mu.Unlock()
			t.Cleanup(func() {
				service.mu.Lock()
				service.config.VerifyPairs = originalVerify
				service.mu.Unlock()
			})

			fleetGate.enabled.Store(true)
			released := false
			defer func() {
				fleetGate.enabled.Store(false)
				if !released {
					fleetGate.release <- struct{}{}
				}
			}()
			type reply struct {
				message *nats.Msg
				err     error
			}
			result := make(chan reply, 1)
			readCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
			defer cancel()
			go func() {
				message, err := owner.RequestWithContext(readCtx, route, []byte(`{"action":"status"}`))
				result <- reply{message, err}
			}()
			select {
			case <-fleetGate.started:
			case <-readCtx.Done():
				t.Fatal("fleet status never reached the pair-session snapshot")
			}

			body, err := json.Marshal(channelRequest{Action: "comms-channels", ChannelAction: "create", A: a, B: b})
			if err != nil {
				t.Fatal(err)
			}
			openCtx, cancelOpen := context.WithTimeout(ctx, 2*time.Second)
			defer cancelOpen()
			response, err := owner.RequestWithContext(openCtx, route, body)
			if err != nil {
				t.Fatalf("channel open blocked by full owner status: %v", err)
			}
			var channel channelRecord
			if err := json.Unmarshal(response.Data, &channel); err != nil || channel.State != "open" || channel.A != a || channel.B != b {
				t.Fatalf("expected committed channel during fleet read: %s", response.Data)
			}
			select {
			case <-result:
				t.Fatal("fleet read finished before the snapshot was released")
			default:
			}
			fleetGate.release <- struct{}{}
			released = true
			read := <-result
			if read.err != nil {
				t.Fatal(read.err)
			}
			var fleet struct {
				Agents []agentStatus `json:"agents"`
			}
			if err := json.Unmarshal(read.message.Data, &fleet); err != nil || len(fleet.Agents) == 0 {
				t.Fatalf("expected a complete fleet response after release: %s", read.message.Data)
			}
		})
	})
	t.Run("CommsChannelOffboardCleanup", func(t *testing.T) {
		service.mu.Lock()
		previous := service.config.VerifyPairs
		service.config.VerifyPairs = func(context.Context, []PairReadback) error { return nil }
		service.mu.Unlock()
		defer func() {
			service.mu.Lock()
			service.config.VerifyPairs = previous
			service.mu.Unlock()
		}()

		const a, b, c = "offboard-channel-a", "offboard-channel-b", "offboard-channel-c"
		left := register(a, "worker")
		register(b, "worker")
		register(c, "worker")
		const route = "csl.vi.ctl.admin.owner"
		change := func(action, from, to string) []byte {
			t.Helper()
			return fixtureRequest(t, ctx, owner, route, channelRequest{Action: "comms-channels", ChannelAction: action, A: from, B: to})
		}
		for _, names := range [][2]string{{a, b}, {b, c}, {a, c}} {
			assertResponseCode(t, change("create", names[0], names[1]), "")
		}
		admin(map[string]any{"action": "revoke", "name": b})

		// Revoked registrations are retained after offboard. A historical
		// channel can also outlive a registration altogether.
		service.mu.Lock()
		err := service.state.Delete(ctx, "agent."+c)
		service.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		assertResponseCode(t, change("create", a, b), "not_found")
		assertResponseCode(t, fixtureRequest(t, ctx, left, "csl.vi.ctl.channels."+a,
			channelRequest{Action: "remove", A: a, B: b}), "not_found")
		for _, names := range [][2]string{{a, b}, {a, c}} {
			before, _, err := readState[channelRecord](ctx, service.state, channelKey(names[0], names[1]))
			if err != nil || before.State != "open" {
				t.Fatalf("expected retained open fixture metadata: %+v, %v", before, err)
			}
			for range 2 {
				raw := change("remove", names[0], names[1])
				var closed channelRecord
				if err := json.Unmarshal(raw, &closed); err != nil {
					t.Fatal(err)
				}
				want := before
				want.State = "closed"
				if closed != want {
					t.Fatalf("owner removal changed provenance or was refused: %s", raw)
				}
			}
			for _, direction := range [][2]string{{names[0], names[1]}, {names[1], names[0]}} {
				probe := adminRequest{Action: "comms-channel-check", From: direction[0], To: direction[1]}
				raw := fixtureRequest(t, ctx, owner, route, probe)
				var decision struct {
					Allowed *bool
					Pending *bool
				}
				if err := json.Unmarshal(raw, &decision); err != nil || decision.Allowed == nil || *decision.Allowed ||
					decision.Pending == nil || *decision.Pending {
					t.Fatalf("exact directional denial was not verified: %s", raw)
				}
				probe.ID = randomID()
				assertResponseCode(t, fixtureRequest(t, ctx, owner, route, probe), map[string]string{b: "forbidden", c: "not_found"}[names[1]])
			}
		}
		raw := fixtureRequest(t, ctx, owner, route, channelRequest{Action: "comms-channels", ChannelAction: "list", CreatedBy: "owner"})
		var result struct{ Channels []channelRecord }
		if err := json.Unmarshal(raw, &result); err != nil {
			t.Fatal(err)
		}
		for _, record := range result.Channels {
			if record.A == b || record.B == b || record.A == c || record.B == c {
				t.Fatalf("offboarded endpoint appeared in channel list: %+v", record)
			}
		}
	})

	t.Run("CommsInvite", func(t *testing.T) {
		service.mu.Lock()
		previousClock := service.clock
		service.clock = time.Now
		service.mu.Unlock()
		defer func() {
			service.mu.Lock()
			service.clock = previousClock
			service.mu.Unlock()
		}()
		register("invite-peer", "worker")
		id := randomID()
		token := strings.Repeat("32", 32)
		tokenHash := fmt.Sprintf("%x", sha256.Sum256(bytes.Repeat([]byte{0x32}, 32)))
		request := commsInviteRequest{
			Action: "comms-invite", TokenSHA256: tokenHash,
			commsInvitePlan: commsInvitePlan{ID: id, Machine: "fixture-new", Name: "invite-worker",
				CLI: "codex", Channels: []string{"invite-peer"}, Coordinator: "sender", ReleaseSHA256: strings.Repeat("a", 64)},
		}
		invite := fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner", request)
		var initial commsInviteReply
		if err := json.Unmarshal(invite, &initial); err != nil || initial.State != "prepared" ||
			initial.Name != request.Name || !slices.Equal(initial.Channels, request.Channels) ||
			initial.ReleaseSHA256 != request.ReleaseSHA256 || time.Until(initial.ExpiresAt) < 29*time.Minute {
			t.Fatalf("invalid invitation: %s (%v)", invite, err)
		}
		if replay := fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner", request); !bytes.Equal(invite, replay) {
			t.Fatalf("owner replay changed the invite: %s", replay)
		}
		changed := request
		changed.Machine = "different-machine"
		assertResponseCode(t, fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner", changed), "forbidden")
		assertResponseCode(t, fixtureRequest(t, ctx, peer, "csl.vi.ctl.admin.worker-a", request), "forbidden")
		subject := "csl.vi.comms.join." + id
		inboxName := "csl-control.comms.join." + id
		relay := fixtureConnect(t, url, inboxName, fixtureCredentials(t, account, "fixture-join-relay",
			[]string{subject}, []string{"_INBOX.csl.vi." + inboxName + ".>"}))
		prepare := commsJoinRequest{Action: "prepare", Token: token}
		if reply := fixtureRequest(t, ctx, relay, subject, prepare); !bytes.Equal(invite, reply) {
			t.Fatalf("prepare changed the invite: %s", reply)
		}
		assertResponseCode(t, fixtureRequest(t, ctx, relay, subject,
			commsJoinRequest{Action: "prepare", Token: strings.Repeat("00", 32)}), "forbidden")
		assertResponseCode(t, fixtureRequest(t, ctx, relay, subject,
			map[string]any{"action": "prepare", "token": token, "channels": []string{"invite-peer"}}), "invalid")
		machineKey, err := nkeys.CreateUser()
		if err != nil {
			t.Fatal(err)
		}
		defer machineKey.Wipe()
		agentKey, err := nkeys.CreateUser()
		if err != nil {
			t.Fatal(err)
		}
		defer agentKey.Wipe()
		claim := func(inviteID, session string) commsJoinRequest {
			t.Helper()
			machine, _ := machineKey.PublicKey()
			agent, _ := agentKey.PublicKey()
			payload := []byte(strings.Join([]string{"csl-comms-join-v1", inviteID, session, machine, agent}, "\n"))
			ms, err := machineKey.Sign(payload)
			if err != nil {
				t.Fatal(err)
			}
			as, err := agentKey.Sign(payload)
			if err != nil {
				t.Fatal(err)
			}
			return commsJoinRequest{Action: "claim", Token: token,
				commsJoinBinding: commsJoinBinding{session, machine, agent},
				MachineProof:     base64.StdEncoding.EncodeToString(ms), AgentProof: base64.StdEncoding.EncodeToString(as)}
		}
		first := claim(id, randomID())
		bad := first
		bad.AgentProof = bad.MachineProof
		assertResponseCode(t, fixtureRequest(t, ctx, relay, subject, bad), "forbidden")
		claimed := fixtureRequest(t, ctx, relay, subject, first)
		var final commsInviteReply
		if err := json.Unmarshal(claimed, &final); err != nil || final.State != "claimed" || !final.ExpiresAt.Equal(initial.ExpiresAt) {
			t.Fatalf("claim response: %s (%v)", claimed, err)
		}
		if replay := fixtureRequest(t, ctx, relay, subject, first); !bytes.Equal(claimed, replay) {
			t.Fatalf("claim replay changed result: %s", replay)
		}
		assertResponseCode(t, fixtureRequest(t, ctx, relay, subject, claim(id, randomID())), "forbidden")
		service.mu.Lock()
		originalVerify := service.config.VerifyPairs
		service.config.VerifyPairs = func(context.Context, []PairReadback) error { return nil }
		service.config.EnableCommsEnrollment = true
		service.mu.Unlock()
		defer func() {
			service.mu.Lock()
			service.config.EnableCommsEnrollment = false
			service.config.VerifyPairs = originalVerify
			service.mu.Unlock()
			for _, key := range []string{"agent." + request.Name, "pair.invite-peer." + request.Name, "pair." + request.Name + ".invite-peer"} {
				if err := service.state.Delete(ctx, key); err != nil {
					t.Error(err)
				}
			}
		}()
		read := func(expected string) commsEnrollmentResult {
			t.Helper()
			raw := fixtureRequest(t, ctx, relay, subject, first)
			assertResponseCode(t, raw, "")
			var result commsEnrollmentResult
			if err := json.Unmarshal(raw, &result); err != nil || result.State != expected ||
				result.commsJoinBinding != first.commsJoinBinding || result.TestID == "" {
				t.Fatalf("invalid enrollment result state or binding, err=%v", err)
			}
			return result
		}
		issued := read("enrolling")
		machine, err := jwt.DecodeUserClaims(issued.MachineJWT)
		if err != nil || machine.Subject != first.MachineKey || len(machine.Pub.Allow) != 0 ||
			!slices.Equal(machine.Sub.Allow, []string{"csl.vi.adapter.fixture-new.provision"}) ||
			machine.Resp == nil || machine.Resp.MaxMsgs != 1 {
			t.Fatal("machine JWT did not have exact responder scope")
		}
		if replay := read("enrolling"); replay.AgentJWT != issued.AgentJWT || replay.MachineJWT != issued.MachineJWT ||
			replay.TestID != issued.TestID {
			t.Fatal("exact enrollment retry changed the credentials or witness")
		}
		seed, err := agentKey.Seed()
		if err != nil {
			t.Fatal(err)
		}
		defer clear(seed)
		joined := fixtureConnect(t, url, request.Name, credentials{JWT: issued.AgentJWT, Seed: string(seed)})
		receiptSubject := "csl.vi.ctl.receipt." + request.Name
		assertResponseCode(t, fixtureRequest(t, ctx, joined, receiptSubject,
			map[string]string{"id": issued.TestID, "state": "delivered"}), "")
		assertResponseCode(t, fixtureRequest(t, ctx, joined, receiptSubject,
			map[string]string{"id": issued.TestID, "state": "acked"}), "forbidden")
		signature, err := agentKey.Sign([]byte("csl-onboard:" + issued.TestID))
		if err != nil {
			t.Fatal(err)
		}
		assertResponseCode(t, fixtureRequest(t, ctx, joined, receiptSubject,
			map[string]string{"id": issued.TestID, "state": "acked", "proof": base64.StdEncoding.EncodeToString(signature)}), "")
		read("connected")
		read("connected")
		for _, endpoints := range [][2]string{{request.Name, "invite-peer"}, {"invite-peer", request.Name}, {request.Name, "sender"}} {
			allowed, _, _, err := service.pairAllowed(ctx, endpoints[0], endpoints[1])
			if err != nil || allowed != (endpoints[1] != "sender") {
				t.Fatalf("channel scope mismatch for %v: %t, %v", endpoints, allowed, err)
			}
		}
		create := func(inviteID, machine, name string) string {
			t.Helper()
			other := request
			other.ID, other.Machine, other.Name = inviteID, machine, name
			assertResponseCode(t, fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner", other), "")
			return "csl.vi.comms.join." + inviteID
		}
		relayFor := func(inviteID, target string) *nats.Conn {
			t.Helper()
			name := "csl-control.comms.join." + inviteID
			return fixtureConnect(t, url, name, fixtureCredentials(t, account, "fixture-retry-relay",
				[]string{target}, []string{"_INBOX.csl.vi." + name + ".>"}))
		}
		const recoveryMachine = "fixture-join-recovery"
		oldID := randomID()
		oldSubject := create(oldID, recoveryMachine, "invite-recovery-old")
		oldRelay := relayFor(oldID, oldSubject)
		assertResponseCode(t, fixtureRequest(t, ctx, oldRelay, oldSubject, claim(oldID, first.Session)), "forbidden")
		reservation, revision, err := readState[commsMachineReservation](ctx, service.state, "comms-machine."+recoveryMachine)
		if err != nil || reservation.Committed || reservation.InviteID != oldID {
			t.Fatalf("expected only an uncommitted reservation: %v", err)
		}
		if _, _, err := readState[Agent](ctx, service.state, "agent.invite-recovery-old"); !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatalf("refused claim left an agent registration: %v", err)
		}
		newID := randomID()
		newSubject := create(newID, recoveryMachine, "invite-recovery-new")
		newRelay := relayFor(newID, newSubject)
		newClaim := claim(newID, randomID())
		assertResponseCode(t, fixtureRequest(t, ctx, newRelay, newSubject, newClaim), "forbidden")
		service.mu.Lock()
		originalClock := service.clock
		service.clock = func() time.Time { return reservation.ExpiresAt }
		service.mu.Unlock()
		defer func() {
			service.mu.Lock()
			service.clock = originalClock
			service.mu.Unlock()
		}()
		assertResponseCode(t, fixtureRequest(t, ctx, relay, subject, first), "forbidden")
		assertResponseCode(t, fixtureRequest(t, ctx, oldRelay, oldSubject, claim(oldID, first.Session)), "forbidden")
		freshID := randomID()
		freshSubject := create(freshID, recoveryMachine, "invite-recovery-fresh")
		freshRelay := relayFor(freshID, freshSubject)
		assertResponseCode(t, fixtureRequest(t, ctx, freshRelay, freshSubject, claim(freshID, randomID())), "")
		recovered, currentRevision, err := readState[commsMachineReservation](ctx, service.state, "comms-machine."+recoveryMachine)
		if err != nil || !recovered.Committed || recovered.InviteID != freshID || currentRevision <= revision {
			t.Fatalf("fresh invite did not commit the exact replacement: %v", err)
		}
		conflictID := randomID()
		conflictSubject := create(conflictID, request.Machine, "invite-existing-machine")
		conflictRelay := relayFor(conflictID, conflictSubject)
		assertResponseCode(t, fixtureRequest(t, ctx, conflictRelay, conflictSubject, claim(conflictID, randomID())), "forbidden")
	})
	t.Run("CommsStatus", func(t *testing.T) {
		const name, machine = "status-expired-agent", "status-host"
		admin(map[string]any{"action": "register", "name": name, "role": "worker", "cli": "codex", "machine": machine})
		session := randomID()
		if err := writeState(ctx, service.state, "session."+session, name, 0); err != nil {
			t.Fatal(err)
		}
		request := map[string]string{"action": "comms-status", "machine": machine}
		assertResponseCode(t, fixtureRequest(t, ctx, peer, "csl.vi.ctl.admin.worker-a", request), "forbidden")
		read := func() commsStatusAgent {
			t.Helper()
			raw := fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner", request)
			var result struct{ Agents []commsStatusAgent }
			if err := json.Unmarshal(raw, &result); err != nil || len(result.Agents) != 1 {
				t.Fatalf("unexpected machine status: %s, %v", raw, err)
			}
			return result.Agents[0]
		}
		row := read()
		if row.Name != name || row.CredentialState != "current_issuance" || !row.ConsumerPresent ||
			!slices.Equal(row.Sessions, []string{session}) {
			t.Fatalf("unexpected status row: %+v", row)
		}
		if _, err := service.writeExpiring(ctx, "revoked."+name, revocation{Blocked: true}, 0, messageAge); err != nil {
			t.Fatal(err)
		}
		if row := read(); row.CredentialState != "revoked" {
			t.Fatalf("revoked agent missing from status: %+v", row)
		}
	})
	t.Run("NativeWindowReports", func(t *testing.T) {
		const name, coordinator = "window-receiver", "window-coordinator"
		if _, _, err := readState[Agent](ctx, service.state, "agent."+service.config.OwnerDelegate); errors.Is(err, jetstream.ErrKeyNotFound) {
			register(service.config.OwnerDelegate, "orchestrator")
		}
		worker := register(name, "worker")
		register(coordinator, "orchestrator")
		admin(map[string]any{"action": "set-coordinators", "name": name, "coordinators": []string{coordinator}})
		session := randomID()
		if err := writeState(ctx, service.state, "session."+session, name, 0); err != nil {
			t.Fatal(err)
		}
		request := func(conn *nats.Conn, who string, report nativeWindowReport, expected string) nativeWindowEvidence {
			t.Helper()
			raw := fixtureRequest(t, ctx, conn, "csl.vi.ctl.native_window."+who, report)
			assertResponseCode(t, raw, expected)
			var result nativeWindowEvidence
			if err := json.Unmarshal(raw, &result); err != nil {
				t.Fatal(err)
			}
			return result
		}
		hello := fixtureRequest(t, ctx, worker, "csl.vi.ctl.hello."+name, map[string]string{"client_version": "1.3.0+abc"})
		if !strings.Contains(string(hello), `"native_window_v1":true`) {
			t.Fatal("native window capability missing")
		}
		report := nativeWindowReport{Session: session, State: windowDuplicate, ClosePID: 200,
			Windows: []nativeWindowLocator{{PID: 200, TTY: "tmux:keeper"}, {PID: 100, TTY: "pts/2"}}}
		request(peer, "worker-a", report, "forbidden")
		invalidReport := report
		invalidReport.ClosePID = 999
		request(worker, name, invalidReport, "invalid")
		invalidReport = report
		invalidReport.Windows = []nativeWindowLocator{{PID: 100, TTY: "/home/private"}, {PID: 200}}
		request(worker, name, invalidReport, "invalid")
		readRecord := func(slot string) nativeWindowRecord {
			t.Helper()
			record, _, err := readState[nativeWindowRecord](ctx, service.state, "native-window."+name+"."+slot)
			if err != nil {
				t.Fatal(err)
			}
			return record
		}
		notice := func(record nativeWindowRecord, message string) uint64 {
			t.Helper()
			id := stableID("native-window." + record.Episode + "." + coordinator)
			row, _, err := readState[messageRecord](ctx, service.state, "message."+id)
			if err != nil || row.Sequence == 0 || row.Envelope.To != coordinator || row.Envelope.Urgency != "urgent" ||
				(!strings.Contains(row.Envelope.Body, message) || strings.Contains(row.Envelope.Body, "PID ")) {
				t.Fatalf("native window notice unavailable: %v", err)
			}
			return row.Sequence
		}
		observed := request(worker, name, report, "")
		if observed.State != windowDuplicate || observed.Windows[0].PID != 100 || observed.ClosePID != 200 {
			t.Fatalf("unexpected duplicate readback: %+v", observed)
		}
		duplicate := readRecord(session)
		if !slices.Equal(duplicate.Notified, []string{coordinator}) {
			t.Fatalf("unexpected recipients: %v", duplicate.Notified)
		}
		sequence := notice(duplicate, "Check current CSL comms status")
		report.Windows[0] = nativeWindowLocator{PID: 201, TTY: "tmux:other"}
		report.ClosePID = 201
		if updated := request(worker, name, report, ""); updated.ClosePID != 201 {
			t.Fatal("latest locator was not updated")
		}
		unchanged := readRecord(session)
		if unchanged.Episode != duplicate.Episode || notice(unchanged, "Check current CSL comms status") != sequence {
			t.Fatal("duplicate-state replay republished the notice")
		}
		request(worker, name, nativeWindowReport{Session: session, State: windowMissing}, "")
		missing := readRecord(session)
		if missing.Episode == duplicate.Episode {
			t.Fatal("zero-window transition did not start its own episode")
		}
		notice(missing, "No live window")
		request(worker, name, nativeWindowReport{Session: session, State: windowReady,
			Windows: []nativeWindowLocator{{PID: 100, TTY: "pts/2"}}}, "")
		if ready := readRecord(session); ready.State != windowReady || len(ready.Notified) != 0 {
			t.Fatal("ready report did not clear the episode")
		}
		legacy := randomID()
		legacyReport := nativeWindowReport{Session: legacy, State: windowMissing}
		if evidence := request(worker, name, legacyReport, ""); !evidence.Legacy {
			t.Fatal("legacy report is not marked as evidence")
		}
		if _, _, err := readState[string](ctx, service.state, "session."+legacy); !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Fatal("legacy report must never claim a session")
		}
		notice(readRecord("legacy"), "No live window")
		rows := func() commsStatusAgent {
			t.Helper()
			raw := fixtureRequest(t, ctx, owner, "csl.vi.ctl.admin.owner",
				map[string]string{"action": "comms-status", "machine": "fixture"})
			var result struct{ Agents []commsStatusAgent }
			if err := json.Unmarshal(raw, &result); err != nil {
				t.Fatal(err)
			}
			for _, row := range result.Agents {
				if row.Name == name {
					return row
				}
			}
			t.Fatal("status omitted the receiver")
			return commsStatusAgent{}
		}
		row := rows()
		if !slices.Equal(row.Sessions, []string{session}) || len(row.NativeWindows) != 1 ||
			row.NativeWindows[0].State != windowReady || row.LegacyNativeWindow == nil || row.LegacyNativeWindow.Session != legacy {
			t.Fatalf("status omitted exact native window evidence: %+v", row)
		}
		if err := writeState(ctx, service.state, "session."+legacy, "worker-a", 0); err != nil {
			t.Fatal(err)
		}
		request(worker, name, legacyReport, "forbidden")
		if row := rows(); len(row.NativeWindows) != 1 || row.NativeWindows[0].Session != session || row.LegacyNativeWindow != nil {
			t.Fatal("status exposed stale metadata for a foreign session")
		}
		admin(map[string]any{"action": "settings", "name": service.config.OwnerDelegate, "role": "orchestrator"})
		admin(map[string]any{"action": "set-coordinators", "name": name, "coordinators": []string{}})
		request(worker, name, report, "")
		fallback := readRecord(session)
		if !slices.Equal(fallback.Notified, []string{service.config.OwnerDelegate}) {
			t.Fatalf("uncoordinated receiver missed fallback: %v", fallback.Notified)
		}
		for range 4 {
			another := randomID()
			reported := request(worker, name, nativeWindowReport{Session: another, State: windowMissing}, "")
			suppressed := readRecord("legacy")
			if reported.Session != another || len(suppressed.Notified) != 0 {
				t.Fatal("budget must suppress notices without preventing legacy evidence updates")
			}
			id := stableID("native-window." + suppressed.Episode + "." + service.config.OwnerDelegate)
			if _, _, err := readState[messageRecord](ctx, service.state, "message."+id); !errors.Is(err, jetstream.ErrKeyNotFound) {
				t.Fatal("budget allowed a new urgent publication")
			}
		}
		budget, _, err := readState[[]nativeWindowNotice](ctx, service.state, "native-window-budget."+name)
		if err != nil || len(budget) != windowNoticeLimit {
			t.Fatalf("expected bounded budget across registered and legacy reports: %v", err)
		}
	})
}

type conversationReadGate struct {
	jetstream.KeyValue
	enabled atomic.Bool
	started chan struct{}
	release chan struct{}
	filters []string
}

func (kv *conversationReadGate) WatchFiltered(ctx context.Context, filters []string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	if kv.enabled.Load() && slices.Equal(filters, kv.filters) {
		select {
		case kv.started <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case <-kv.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return kv.KeyValue.WatchFiltered(ctx, filters, opts...)
}

type cancelSnapshotKV struct {
	jetstream.KeyValue
	cancel  context.CancelFunc
	updates <-chan jetstream.KeyValueEntry
}

func (kv *cancelSnapshotKV) WatchFiltered(ctx context.Context, filters []string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	watcher, err := kv.KeyValue.WatchFiltered(ctx, filters, opts...)
	if err != nil {
		return nil, err
	}
	kv.updates = watcher.Updates()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for len(kv.updates) < cap(kv.updates) {
		select {
		case <-ctx.Done():
			_ = watcher.Stop()
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
	kv.cancel()
	return watcher, nil
}

type fixtureBroker struct {
	url                       string
	operator, account, system nkeys.KeyPair
	claims                    *jwt.AccountClaims
}

func pushFixtureAccount(ctx context.Context, conn *nats.Conn, operator nkeys.KeyPair, claims *jwt.AccountClaims) error {
	token, err := claims.Encode(operator)
	if err != nil {
		return err
	}
	msg, err := conn.RequestWithContext(ctx, "$SYS.REQ.CLAIMS.UPDATE", []byte(token))
	if err != nil {
		return err
	}
	var response struct {
		Data struct {
			Account string `json:"account"`
		} `json:"data"`
		Error json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(msg.Data, &response); err != nil || len(response.Error) != 0 || response.Data.Account != claims.Subject {
		return fmt.Errorf("resolver rejected the signed fixture account")
	}
	return nil
}

func localBroker(t *testing.T) fixtureBroker {
	t.Helper()
	server := os.Getenv("CSL_TEST_NATS")
	if server == "" {
		t.Skip("set CSL_TEST_NATS to a local NATS server binary with JetStream TTL support")
	}
	operator, err := nkeys.CreateOperator()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(operator.Wipe)
	account, err := nkeys.CreateAccount()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(account.Wipe)
	operatorKey, _ := operator.PublicKey()
	accountKey, _ := account.PublicKey()
	claims := jwt.NewAccountClaims(accountKey)
	claims.Name = "vitral-internal"
	claims.Limits.DiskStorage = 128 * 1024 * 1024
	claims.Limits.Streams, claims.Limits.Consumer = -1, -1
	accountToken, err := claims.Encode(operator)
	if err != nil {
		t.Fatal(err)
	}
	system, err := nkeys.CreateAccount()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(system.Wipe)
	systemKey, _ := system.PublicKey()
	systemToken, err := jwt.NewAccountClaims(systemKey).Encode(operator)
	if err != nil {
		t.Fatal(err)
	}
	operatorClaims := jwt.NewOperatorClaims(operatorKey)
	operatorClaims.SystemAccount = systemKey
	operatorToken, err := operatorClaims.Encode(operator)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := startFixtureBroker(t, server, operatorToken, systemKey, systemToken, accountKey, accountToken)
	return fixtureBroker{endpoint, operator, account, system, claims}
}

func startFixtureBroker(t *testing.T, server, operatorToken, systemKey, systemToken, accountKey, accountToken string) string {
	t.Helper()
	dir := t.TempDir()
	cfg := fmt.Sprintf(
		"host: 127.0.0.1\nport: -1\nports_file_dir: %q\noperator: %q\nsystem_account: %s\nresolver: { type: full, dir: %q }\nresolver_preload: { %s: %q, %s: %q }\njetstream: {store_dir: %q, domain: fixture}\n",
		dir, operatorToken, systemKey, filepath.Join(dir, "resolver"), systemKey, systemToken, accountKey, accountToken, filepath.Join(dir, "data"))
	configPath := filepath.Join(dir, "server.conf")
	if err := os.WriteFile(configPath, []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(server, "-c", configPath)
	logPath := filepath.Join(dir, "server.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = logFile.Close() })
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		_ = cmd.Wait()
	})
	portsPath := filepath.Join(dir, fmt.Sprintf("%s_%d.ports", filepath.Base(server), cmd.Process.Pid))
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var ports struct {
			Nats []string `json:"nats"`
		}
		if raw, err := os.ReadFile(portsPath); err == nil && json.Unmarshal(raw, &ports) == nil && len(ports.Nats) == 1 {
			return ports.Nats[0]
		}
		time.Sleep(10 * time.Millisecond)
	}
	logs, _ := os.ReadFile(logPath)
	t.Fatalf("local broker did not become ready: %s", logs)
	return ""
}

func fixtureCredentials(t *testing.T, account nkeys.KeyPair, name string, pub, sub []string) credentials {
	t.Helper()
	user, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	defer user.Wipe()
	public, _ := user.PublicKey()
	seed, _ := user.Seed()
	claims := jwt.NewUserClaims(public)
	claims.Name, claims.Pub.Allow, claims.Sub.Allow = name, pub, sub
	token, err := claims.Encode(account)
	if err != nil {
		t.Fatal(err)
	}
	return credentials{JWT: token, Seed: string(seed)}
}

func fixtureConnect(t *testing.T, url, name string, cred credentials, opts ...nats.Option) *nats.Conn {
	t.Helper()
	opts = append(opts, nats.Name(name), nats.UserJWTAndSeed(cred.JWT, cred.Seed), nats.CustomInboxPrefix(agentInboxPrefix("vi", name)))
	conn, err := nats.Connect(url, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	return conn
}

func fixtureRequest(t *testing.T, ctx context.Context, conn *nats.Conn, subject string, request any) []byte {
	t.Helper()
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	timeout, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	result, err := conn.RequestWithContext(timeout, subject, body)
	if err != nil {
		t.Fatalf("%s: %v", subject, err)
	}
	return result.Data
}

func assertResponseCode(t *testing.T, response []byte, expected string) {
	t.Helper()
	var result apiError
	if err := json.Unmarshal(response, &result); err != nil || result.Code != expected {
		t.Fatalf("response code=%q message=%q, want code=%q", result.Code, result.Message, expected)
	}
}
