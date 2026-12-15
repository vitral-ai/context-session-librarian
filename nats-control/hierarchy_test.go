package control

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestHierarchyPagesRespectEncodedLimitAndUTF8(t *testing.T) {
	document := strings.Repeat("é<—😀\n", 19000)
	var joined strings.Builder
	for offset := 0; ; {
		page, err := hierarchyPage(document, 123, offset, maxHierarchy)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(page)
		if err != nil || len(raw) > maxHierarchy || !utf8.ValidString(page.Markdown) || page.Revision != 123 {
			t.Fatalf("invalid page of %d encoded bytes: %v", len(raw), err)
		}
		joined.WriteString(page.Markdown)
		if page.NextOffset == 0 {
			break
		}
		if page.NextOffset != offset+len(page.Markdown) || !utf8.RuneStart(document[page.NextOffset]) {
			t.Fatal("next offset is not an exact UTF-8 byte boundary")
		}
		offset = page.NextOffset
	}
	if joined.String() != document {
		t.Fatal("paged hierarchy is not the original document")
	}
	for _, offset := range []int{-1, 1, len(document)} {
		if _, err := hierarchyPage(document, 123, offset, maxHierarchy); err == nil {
			t.Fatalf("accepted invalid offset %d", offset)
		}
	}
}

type countedHierarchyKV struct {
	jetstream.KeyValue
	watches atomic.Int64
}

func (kv *countedHierarchyKV) WatchFiltered(ctx context.Context, filters []string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	kv.watches.Add(1)
	return kv.KeyValue.WatchFiltered(ctx, filters, opts...)
}

func TestHierarchyRevisionAtRetainedScale(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	broker := localBroker(t)
	conn := fixtureConnect(t, broker.url, "control", fixtureCredentials(t, broker.account, "control", nil, nil))
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: "CSL_STATE", History: 1, Storage: jetstream.FileStorage, LimitMarkerTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "CSL_MSG", Subjects: []string{"csl.vi.agent.*.inbox"}, Storage: jetstream.FileStorage,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: "CSL_FILES"}); err != nil {
		t.Fatal(err)
	}
	account, err := broker.account.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.CreateTemp(t.TempDir(), "control-*.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	service, err := Open(ctx, conn, Config{Tenant: "vi", Account: account, Signer: broker.account,
		Upgrade: "fixture", Logger: slog.New(slog.NewJSONHandler(log, nil)),
		RevokeUsers: func(context.Context, []string, time.Time) error { return nil },
	})
	if err != nil || !service.hierarchyCache {
		t.Fatalf("open control with canonical hierarchy fence: %v", err)
	}
	counts := &countedHierarchyKV{KeyValue: service.state}
	service.state = counts
	if _, err := service.Subscribe(); err != nil {
		t.Fatal(err)
	}
	const adminSubject = "csl.vi.ctl.admin.owner"
	owner := fixtureConnect(t, broker.url, "owner", fixtureCredentials(t, broker.account, "owner",
		[]string{adminSubject}, []string{"_INBOX.csl.vi.owner.>"}))
	admin := func(request map[string]any) []byte {
		t.Helper()
		result := fixtureRequest(t, ctx, owner, adminSubject, request)
		assertResponseCode(t, result, "")
		return result
	}
	admin(map[string]any{"action": "versions", "minimum": "1.0.0", "recommended": "1.3.0"})
	type receiver struct {
		name string
		conn *nats.Conn
	}
	receivers := make([]receiver, 8)
	for i := range receivers {
		name := fmt.Sprintf("receiver-%d", i)
		role := "worker"
		if i == 0 {
			role = "orchestrator"
		}
		body := admin(map[string]any{"action": "register", "name": name, "role": role, "cli": "codex", "machine": "fixture"})
		var creds credentials
		if err := json.Unmarshal(body, &creds); err != nil {
			t.Fatal(err)
		}
		receivers[i] = receiver{name, fixtureConnect(t, broker.url, name, creds)}
	}
	policy := hierarchyPolicy{Owner: "Owner", Orchestrators: map[string]delegationEntry{
		receivers[0].name: {Lane: "Original lane", Since: "2026-11-29"},
	}}
	admin(map[string]any{"action": "delegations-set", "delegations": policy})
	subject := func(r receiver) string { return "csl.vi.ctl.hierarchy." + r.name }
	read := func(r receiver, revision uint64) hierarchyDocument {
		t.Helper()
		body := fixtureRequest(t, ctx, r.conn, subject(r), hierarchyRequest{Revision: revision})
		assertResponseCode(t, body, "")
		var doc hierarchyDocument
		if err := json.Unmarshal(body, &doc); err != nil || doc.Revision == 0 {
			t.Fatalf("hierarchy response %s: %v", body, err)
		}
		return doc
	}
	current := read(receivers[0], 0)
	const retained = 80_000
	const record = `{"envelope":{"id":"retained-fixture"},"accepted_at":"2026-12-01T00:00:00Z"}`
	for i := range retained {
		if _, err := js.PublishAsync(fmt.Sprintf("$KV.CSL_STATE.message.fixture-%06d", i), []byte(record)); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-js.PublishAsyncComplete():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	status, err := kv.Status(ctx)
	if err != nil || status.Values() < retained {
		t.Fatalf("retained fixture incomplete: %v, %v", status, err)
	}

	before := counts.watches.Load()
	known, _ := json.Marshal(hierarchyRequest{Revision: current.Revision})
	started := time.Now()
	for range 8 {
		// Match the existing two-slot admission, using distinct identities.
		for pair := range 4 {
			var concurrent sync.WaitGroup
			for _, receiver := range receivers[2*pair : 2*pair+2] {
				concurrent.Go(func() {
					msg, err := receiver.conn.RequestWithContext(ctx, subject(receiver), known)
					if err != nil {
						t.Error(err)
						return
					}
					var doc hierarchyDocument
					if err := json.Unmarshal(msg.Data, &doc); err != nil || doc != (hierarchyDocument{Revision: current.Revision}) {
						t.Errorf("unchanged hierarchy response %s: %v", msg.Data, err)
					}
				})
			}
			concurrent.Wait()
		}
	}
	if watches := counts.watches.Load() - before; watches != 0 {
		t.Fatalf("64 unchanged requests opened %d state snapshots", watches)
	}
	t.Logf("64 unchanged requests across 8 receivers and %d retained records: %s, zero state snapshots", status.Values(), time.Since(started))

	// Routine runtime writes to agent.* also leave the rendered revision current.
	assertResponseCode(t, fixtureRequest(t, ctx, receivers[1].conn, "csl.vi.ctl.hello."+receivers[1].name,
		map[string]string{"client_version": "1.3.0+fixture"}), "")
	if doc := read(receivers[1], current.Revision); doc.Markdown != "" || counts.watches.Load() != before {
		t.Fatal("runtime metadata invalidated the hierarchy")
	}

	plan, err := service.prepareHierarchy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	admin(map[string]any{"action": "set-coordinators", "name": receivers[1].name, "coordinators": []string{receivers[0].name}})
	service.mu.Lock()
	markdown, revision, err := service.commitHierarchy(ctx, plan)
	service.mu.Unlock()
	if err != nil || revision <= current.Revision || !strings.Contains(markdown, "coordinators "+receivers[0].name) {
		t.Fatalf("stale prepared roster committed: revision %d, %v", revision, err)
	}
	changed := read(receivers[1], current.Revision)
	if changed.Revision <= current.Revision || !strings.Contains(changed.Markdown, "coordinators "+receivers[0].name) {
		t.Fatalf("roster change kept the old hierarchy: %+v", changed)
	}
	admin(map[string]any{"action": "revoke", "name": receivers[1].name})
	assertResponseCode(t, fixtureRequest(t, ctx, receivers[1].conn, subject(receivers[1]), hierarchyRequest{Revision: changed.Revision}), "forbidden")
	revoked := read(receivers[0], changed.Revision)
	if revoked.Revision <= changed.Revision || strings.Contains(revoked.Markdown, receivers[1].name+" (") {
		t.Fatalf("name revocation kept the old hierarchy: %+v", revoked)
	}
	policy.Owner = "Updated owner"
	admin(map[string]any{"action": "delegations-set", "delegations": policy})
	if doc := read(receivers[0], revoked.Revision); doc.Revision <= revoked.Revision || !strings.Contains(doc.Markdown, "Updated owner") {
		t.Fatalf("policy change kept the old hierarchy: %+v", doc)
	}

	// A failed, already expired RPC must carry its action even before dispatch.
	expired := nats.NewMsg(adminSubject)
	expired.Header.Set("CSL-Deadline", fmt.Sprint(time.Now().Add(-time.Minute).UnixMilli()))
	expired.Data = []byte(`{"action":"register"}`)
	reply, err := owner.RequestMsgWithContext(ctx, expired)
	if err != nil {
		t.Fatal(err)
	}
	assertResponseCode(t, reply.Data, "invalid")
	// Exercise error instrumentation without creating or changing a fixture entry.
	if _, err := service.writeExpiring(ctx, "msg.missing", messageState{}, 123, messageAge); err == nil {
		t.Fatal("expected failed receipt write")
	}
	service.respond(nats.NewMsg(subject(receivers[0])), controlRPC{
		caller: receivers[0].name, operation: "hierarchy", started: time.Now().Add(-2 * time.Second), conversationRead: true,
	}, hierarchyDocument{}, nil)
	output, err := os.ReadFile(log.Name())
	if err != nil {
		t.Fatal(err)
	}
	events := map[string]bool{}
	for _, line := range strings.Split(string(output), "\n") {
		var event struct{ Msg, Operation, Caller, Action, Cause, Key string }
		if json.Unmarshal([]byte(line), &event) != nil {
			continue
		}
		switch {
		case event.Msg == "control operation failed" && event.Caller == "owner" && event.Operation == "admin" && event.Action == "register":
			events["failed"] = true
		case event.Msg == "control operation rejected" && event.Caller == receivers[1].name && event.Action == "hierarchy":
			events["rejected"] = true
		case event.Msg == "slow conversation read" && event.Caller == receivers[0].name && event.Action == "hierarchy":
			events["slow"] = true
		case event.Msg == "control message index invalidated" && event.Cause == "write_failed" && event.Key == "msg.missing":
			events["invalidated"] = true
		}
	}
	if len(events) != 4 {
		t.Fatalf("missing correlated log events: %v", events)
	}
}
