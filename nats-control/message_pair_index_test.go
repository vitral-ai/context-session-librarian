package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type countedIndexKV struct {
	jetstream.KeyValue
	gets, watches int
}

func (kv *countedIndexKV) Get(ctx context.Context, key string) (jetstream.KeyValueEntry, error) {
	kv.gets++
	return kv.KeyValue.Get(ctx, key)
}

func (kv *countedIndexKV) WatchFiltered(ctx context.Context, keys []string, options ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	kv.watches++
	return kv.KeyValue.WatchFiltered(ctx, keys, options...)
}

func TestIndexMarkerHeadroom(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	broker := localBroker(t)
	conn := fixtureConnect(t, broker.url, "control", fixtureCredentials(t, broker.account, "control", nil, nil))
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: "CSL_STATE", History: 1, LimitMarkerTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	id := randomID()
	record := messageRecord{Envelope: Envelope{ID: id, From: "test-a", To: "test-b"}}
	key := "message." + id
	if err := writeState(ctx, kv, key, record, 0); err != nil {
		t.Fatal(err)
	}
	stream, err := js.Stream(ctx, "KV_CSL_STATE")
	if err != nil {
		t.Fatal(err)
	}
	original := stream.CachedInfo().Config
	expected := original
	expected.SubjectDeleteMarkerTTL = stateDeleteMarkerTTL
	updated, err := js.UpdateStream(ctx, expected)
	if err != nil {
		t.Fatal(err)
	}
	if got := updated.CachedInfo().Config; !reflect.DeepEqual(got, expected) {
		t.Fatalf("unexpected stream config after marker retention update: %+v", got)
	}

	// Construct a fresh generation as the service does after restart.
	index := newMessagePairIndex()
	service := &Service{state: kv, js: js, config: Config{Logger: slog.Default()}, messageIndex: index}
	if err := service.BackfillMessageIndexes(ctx); err != nil {
		t.Fatal(err)
	}
	if index.delivery.records[id].record.Envelope.ID != id {
		t.Fatal("stream update lost the existing message")
	}
	generation := index.generation
	// Model a completed snapshot that took as long as the slow live rebuild.
	index.reconciledAt = time.Now().Add(-104 * time.Second)
	if err := kv.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	if err := service.ReconcileMessageIndexes(ctx); err != nil {
		t.Fatal(err)
	}
	if !index.ready || index.generation != generation {
		t.Fatal("rebuild within marker retention discarded a complete generation")
	}
	if _, exists := index.delivery.records[id]; exists {
		t.Fatal("incremental reconciliation missed the deletion")
	}

	// The larger window must still fail closed when a gap really occurs.
	index.reconciledAt = time.Now().Add(-stateDeleteMarkerTTL)
	if err := service.ReconcileMessageIndexes(ctx); err != nil {
		t.Fatal(err)
	}
	if !index.ready || index.generation == generation {
		t.Fatal("reconciliation reused a generation after marker retention elapsed")
	}
}

func TestMessagePairIndexBroker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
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
	counts := &countedIndexKV{KeyValue: kv}
	service := &Service{state: counts, js: js, conn: conn, clock: time.Now,
		config:       Config{Tenant: "vi", Logger: slog.Default(), VerifyPairs: func(context.Context, []PairReadback) error { return nil }},
		messageIndex: newMessagePairIndex()}
	now := time.Now().UTC()
	const from, to = "test-a", "test-b"
	body := []byte(`{"with":"test-a"}`)
	add := func(id, source string, at time.Time, state string, held bool) messageRecord {
		t.Helper()
		record := messageRecord{Envelope: Envelope{ID: id, From: source, To: to, Kind: "message", CreatedAt: at}, AcceptedAt: at}
		if held {
			record.HeldUntil = at.Add(pairHold)
		}
		// Direct KV writes stand in for the previous binary.
		if err := writeState(ctx, kv, "message."+id, record, 0); err != nil {
			t.Fatal(err)
		}
		if err := writeState(ctx, kv, "msg."+id, messageState{State: state, At: at}, 0); err != nil {
			t.Fatal(err)
		}
		return record
	}
	first := add(randomID(), from, now, "queued", false)
	second := add(randomID(), from, now.Add(-time.Second), "woken", false)
	add(randomID(), "test-c", now, "queued", false)
	held := add(randomID(), from, now, "pending_pair", true)
	check := func(wants ...string) {
		t.Helper()
		got, err := service.unread(ctx, to, body)
		want := unreadResult{IDs: append([]string{}, wants...), Count: len(wants)}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("unread: got %+v, want %+v: %v", got, want, err)
		}
	}
	check(second.Envelope.ID, first.Envelope.ID)
	legacyHistory, err := service.historyRecords(ctx, to, from, "")
	if err != nil {
		t.Fatal(err)
	}

	// Feed a bounded first page, then resume using the saved revision.
	stopPage := errors.New("end first page")
	err = service.visitStateSnapshot(ctx, []string{"message.*", "msg.*"}, func(entry jetstream.KeyValueEntry) error {
		if err := service.messageIndex.snapshotEntry(entry, 0); err != nil {
			return err
		}
		if service.messageIndex.cursor >= 2 {
			return stopPage
		}
		return nil
	})
	if !errors.Is(err, stopPage) {
		t.Fatalf("expected incomplete backfill: %v", err)
	}
	check(second.Envelope.ID, first.Envelope.ID)
	if err := service.BackfillMessageIndexes(ctx); err != nil {
		t.Fatal(err)
	}
	check(second.Envelope.ID, first.Envelope.ID)
	indexedHistory, err := service.historyRecords(ctx, to, from, "")
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(legacyHistory, compareHistoryRecords)
	slices.SortFunc(indexedHistory, compareHistoryRecords)
	if !reflect.DeepEqual(legacyHistory, indexedHistory) {
		t.Fatalf("history differs after resume: legacy=%+v indexed=%+v", legacyHistory, indexedHistory)
	}
	indexedPrefix, err := service.historyRecords(ctx, to, "", first.Envelope.ID[:8])
	if err != nil || len(indexedPrefix) != 1 || indexedPrefix[0].ID != first.Envelope.ID {
		t.Fatalf("indexed prefix scope: %+v %v", indexedPrefix, err)
	}

	writeReceipt := func(id string, state string) {
		t.Helper()
		entry, err := kv.Get(ctx, "msg."+id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := service.writeExpiring(ctx, entry.Key(), messageState{State: state, At: now}, entry.Revision(), messageAge); err != nil {
			t.Fatal(err)
		}
	}
	update := func(record messageRecord) {
		t.Helper()
		entry, err := kv.Get(ctx, "message."+record.Envelope.ID)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := service.writeExpiring(ctx, entry.Key(), record, entry.Revision(), messageAge); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := service.recordMessageProgress(ctx, first, "acked", now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	check(second.Envelope.ID)
	second.SettleCreator = from
	update(second)
	check()
	second.Sequence = 7
	update(second)
	check(second.Envelope.ID)
	state, revision, err := readState[messageState](ctx, kv, "msg."+second.Envelope.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.expireDelivery(ctx, second, state, revision, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	check()
	entries, err := service.heldMessages(ctx, from, to)
	if err != nil || len(entries) != 1 || entries[0].record.Envelope.ID != held.Envelope.ID {
		t.Fatalf("held index: %v, %v", entries, err)
	}
	writeReceipt(held.Envelope.ID, "queued")
	held.HeldUntil = time.Time{}
	update(held)
	check(held.Envelope.ID)
	entries, err = service.heldMessages(ctx, from, to)
	if err != nil || len(entries) != 0 {
		t.Fatalf("released row stayed indexed: %v, %v", entries, err)
	}

	// Stored hashes and receipts are never rewritten during index construction.
	if err := service.BackfillMessageIndexes(ctx); err != nil {
		t.Fatal(err)
	}
	indexed := func(label, target string) {
		t.Helper()
		deltaGets, deltaWatches := counts.gets, counts.watches
		start := time.Now()
		check(held.Envelope.ID)
		unreadElapsed := time.Since(start)
		start = time.Now()
		_, err := service.channels(ctx, "owner", "", []byte(fmt.Sprintf(`{"action":"comms-channels","channel_action":"create","a":"test-a","b":%q}`, target)))
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s unread=%s owner-open=%s gets=%d watches=%d", label, unreadElapsed, time.Since(start), counts.gets-deltaGets, counts.watches-deltaWatches)
		if counts.watches != deltaWatches || counts.gets-deltaGets > 20 {
			t.Fatal("indexed hot path scanned retained history")
		}
	}
	for _, name := range []string{from, to, "test-d"} {
		if err := writeState(ctx, kv, "agent."+name, Agent{Role: "worker"}, 0); err != nil {
			t.Fatal(err)
		}
	}
	indexed("small bucket", to)
	if os.Getenv("CSL_TEST_MESSAGE_INDEX_LOAD") == "" {
		return
	}
	// Seed retained history as batched broker writes, then rebuild against it.
	for i := range 80_000 {
		id := fmt.Sprintf("bulk-%06d", i)
		record := messageRecord{Envelope: Envelope{ID: id, From: "load-a", To: "load-b"}, AcceptedAt: now}
		encoded, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := js.PublishAsync("$KV.CSL_STATE.message."+id, encoded); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-js.PublishAsyncComplete():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	kvStatus, err := kv.Status(ctx)
	if err != nil || kvStatus.Values() < 80_000 {
		t.Fatalf("bulk seed incomplete: %v, %v", kvStatus, err)
	}
	service.messageIndex.invalidate()
	if err := service.BackfillMessageIndexes(ctx); err != nil {
		t.Fatal(err)
	}
	indexed("80,000+ retained messages", "test-d")
}

func TestControlRequestDeadline(t *testing.T) {
	message := nats.NewMsg("csl.vi.ctl.unread.test-a")
	message.Header.Set("CSL-Deadline", fmt.Sprint(time.Now().Add(-time.Second).UnixMilli()))
	ctx, cancel := controlRequestContext(message, time.Second)
	defer cancel()
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("expired caller deadline was ignored: %v", ctx.Err())
	}
	message.Header.Set("CSL-Deadline", fmt.Sprint(time.Now().Add(time.Hour).UnixMilli()))
	ctx, cancel = controlRequestContext(message, time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	if time.Until(deadline) > time.Second {
		t.Fatalf("caller extended server budget: %s", deadline)
	}
}
