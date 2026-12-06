package control

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type deliveryTestKV struct {
	jetstream.KeyValue
	pointReads atomic.Int64
	watches    atomic.Int64
}

func (kv *deliveryTestKV) Get(ctx context.Context, key string) (jetstream.KeyValueEntry, error) {
	if strings.HasPrefix(key, "message.") || strings.HasPrefix(key, "msg.") {
		kv.pointReads.Add(1)
	}
	return kv.KeyValue.Get(ctx, key)
}

func (kv *deliveryTestKV) WatchFiltered(ctx context.Context, keys []string, options ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	for _, key := range keys {
		if key == "message.*" || key == "msg.*" {
			kv.watches.Add(1)
			if len(options) == 0 {
				return nil, fmt.Errorf("unbounded retained-state watch on a warm tick: %v", keys)
			}
		}
	}
	return kv.KeyValue.WatchFiltered(ctx, keys, options...)
}

func TestIncrementalDeliveryTickLoad(t *testing.T) {
	if os.Getenv("CSL_TEST_MESSAGE_INDEX_LOAD") == "" {
		t.Skip("set CSL_TEST_MESSAGE_INDEX_LOAD to run the retained-history load test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	broker := localBroker(t)
	account, _ := broker.account.PublicKey()
	conn := fixtureConnect(t, broker.url, "control", fixtureCredentials(t, broker.account, "control", nil, nil))
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "CSL_MSG", Subjects: []string{"csl.vi.agent.*.inbox"}, MaxAge: messageAge,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: "CSL_STATE", History: 1, LimitMarkerTTL: 10 * time.Minute,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: "CSL_FILES"}); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	service, err := Open(ctx, conn, Config{
		Tenant: "vi", Account: account, Signer: broker.account, Upgrade: "csl self-upgrade",
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	for name, role := range map[string]string{"test-a": "orchestrator", "test-b": "worker"} {
		if err := writeState(ctx, service.state, "agent."+name, Agent{Role: role}, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := writeState(ctx, service.state, delegationsKey, hierarchyPolicy{Owner: "Fixture Owner"}, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Subscribe(); err != nil {
		t.Fatal(err)
	}
	caller := fixtureConnect(t, broker.url, "test-a", fixtureCredentials(t, broker.account, "test-a",
		[]string{"csl.vi.ctl.*.test-a"}, []string{"_INBOX.csl.vi.test-a.>"}))
	at := time.Now().UTC()
	seed := func(start, end int) {
		t.Helper()
		for i := start; i < end; i++ {
			id := fmt.Sprintf("%08x-0011-4111-8111-000000000000", i+1)
			record := messageRecord{Envelope: Envelope{ID: id, Kind: "message", From: "bulk-a", To: "bulk-b", CreatedAt: at},
				AcceptedAt: at.Add(time.Duration(i) * time.Microsecond), Sequence: 1}
			raw, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := js.PublishAsync("$KV.CSL_STATE.message."+id, raw); err != nil {
				t.Fatal(err)
			}
			if _, err := js.PublishAsync("$KV.CSL_STATE.msg."+id, []byte(`{"state":"acked"}`)); err != nil {
				t.Fatal(err)
			}
		}
		select {
		case <-js.PublishAsyncComplete():
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	brokerKV := service.state
	run := func(label string) {
		t.Helper()
		service.state = brokerKV
		service.messageIndex.invalidate()
		if err := service.BackfillMessageIndexes(ctx); err != nil {
			t.Fatal(err)
		}
		// Move the cursor beyond prior retained data before counting steady ticks.
		if err := service.deliveryTick(ctx); err != nil {
			t.Fatal(err)
		}
		counts := &deliveryTestKV{KeyValue: brokerKV}
		service.state = counts
		for trial := range 3 {
			id := randomID()
			now := service.clock().UTC()
			record := messageRecord{Envelope: serviceEnvelope(id, "test-b", "system", "fixture", now),
				AcceptedAt: now, ReadyAt: now}
			if _, err := service.writeExpiring(ctx, "message."+id, record, 0, messageAge); err != nil {
				t.Fatal(err)
			}
			planned, ready := service.messageIndex.snapshotDelivery(now, nil)
			if !ready || len(planned) != 1 || planned[id].record.Envelope.ID != id {
				t.Fatalf("%s: wrong projected work: ready=%t count=%d", label, ready, len(planned))
			}
			started := time.Now()
			tick := make(chan error, 1)
			go func() { tick <- service.deliveryTick(ctx) }()
			for _, probe := range []struct {
				verb string
				body map[string]string
			}{{"unread", map[string]string{"with": "test-b"}}, {"status", nil}, {"hierarchy", nil}} {
				body := probe.body
				if body == nil {
					body = map[string]string{}
				}
				probeStarted := time.Now()
				response := fixtureRequest(t, ctx, caller, "csl.vi.ctl."+probe.verb+".test-a", body)
				assertResponseCode(t, response, "")
				elapsed := time.Since(probeStarted)
				t.Logf("%s pass %d %s %s", label, trial+1, probe.verb, elapsed)
				if elapsed >= time.Second {
					t.Fatalf("%s: %s took %s while tick ran", label, probe.verb, elapsed)
				}
			}
			if err := <-tick; err != nil {
				t.Fatal(err)
			}
			t.Logf("%s pass %d tick %s", label, trial+1, time.Since(started))
			published, _, err := readState[messageRecord](ctx, brokerKV, "message."+id)
			if err != nil || published.Sequence == 0 {
				t.Fatalf("%s: due message not delivered: %+v %v", label, published, err)
			}
		}
		if gets := counts.pointReads.Load(); gets > 75 {
			t.Fatalf("%s: %d point reads for three one-item ticks", label, gets)
		}
		t.Logf("%s point-reads=%d delta-watch-filters=%d", label, counts.pointReads.Load(), counts.watches.Load())
	}
	seed(0, 100)
	run("100 retained pairs of records")
	seed(100, 80_100)
	run("80,100 retained pairs of records")
	var summaries int
	for row := range strings.SplitSeq(logs.String(), "\n") {
		var event struct {
			Message string `json:"msg"`
			Section string `json:"section"`
			Hold    int64  `json:"lock_hold"`
			Max     int64  `json:"max_lock_hold"`
		}
		if json.Unmarshal([]byte(row), &event) != nil {
			continue
		}
		if event.Message == "control delivery tick completed" {
			summaries++
			t.Logf("tick max hold %s", time.Duration(event.Max))
		}
		if strings.HasPrefix(event.Section, "delivery_") || event.Message == "control delivery tick completed" {
			if time.Duration(max(event.Hold, event.Max)) >= 500*time.Millisecond {
				t.Fatalf("delivery lock exceeded half of unread budget: %s", row)
			}
		}
	}
	if summaries != 8 {
		t.Fatalf("recorded %d tick summaries, want 8", summaries)
	}
}

func TestDeliveryProjectionMembership(t *testing.T) {
	index := newMessagePairIndex()
	index.ready = true
	now := time.Now().UTC()
	id := "11111111-0000-4000-8000-000000000001"
	digestID := "22222222-0000-4000-8000-000000000002"
	record := messageRecord{Envelope: Envelope{ID: id, From: "test-a", To: "test-b", Kind: "message"},
		AcceptedAt: now, ReadyAt: now.Add(time.Hour)}
	put := func(revision uint64) { index.observe("message."+id, record, revision) }
	ids := func(want ...string) {
		t.Helper()
		rows, ready := index.snapshotDelivery(now, nil)
		if !ready || len(rows) != len(want) {
			t.Fatalf("expected %v, got %v", want, rows)
		}
		for _, id := range want {
			if rows[id].record.Envelope.ID != id {
				t.Fatalf("missing candidate %s", id)
			}
		}
	}
	put(1)
	ids()
	record.HeldUntil = now.Add(time.Hour)
	put(2)
	ids(id)
	record.HeldUntil = time.Time{}
	record.SettleCreator = "test-a"
	put(3)
	ids()
	record.SettleCreator = ""
	put(4)
	ids()
	digest := messageRecord{Envelope: Envelope{ID: digestID, Kind: "digest", Items: []Envelope{record.Envelope}}, Sequence: 7}
	index.observe("message."+digestID, digest, 5)
	ids(id, digestID)
	record.Sequence = 7
	put(6)
	ids()
	index.observe("msg."+id, messageState{State: "queued"}, 7)
	if got := index.pendingDeliveryRows()[id]; got.revision != 6 {
		t.Fatalf("queued receipt lost: %+v", got)
	}
	index.observe("msg."+id, messageState{State: "acked"}, 9)
	index.observe("msg."+id, messageState{State: "queued"}, 8)
	if got := index.pendingDeliveryRows(); len(got) != 0 {
		t.Fatalf("stale queued receipt resurrected: %+v", got)
	}
	peer, _ := index.historyCandidates("test-b", "test-a", "")
	prefix, _ := index.historyCandidates("test-b", "", id[:8])
	foreign, _ := index.historyCandidates("test-c", "", id[:8])
	if len(peer) != 1 || !reflect.DeepEqual(peer, prefix) || len(foreign) != 0 {
		t.Fatalf("history scope: peer=%v prefix=%v foreign=%v", peer, prefix, foreign)
	}
	index.observe("message."+id, nil, 10)
	index.observe("message."+id, record, 9)
	peer, _ = index.historyCandidates("test-b", "test-a", "")
	if len(peer) != 0 {
		t.Fatalf("retained delete marker resurrected: %+v", peer)
	}
}
