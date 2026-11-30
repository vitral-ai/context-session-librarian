package control

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func TestMachineAges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	broker := localBroker(t)
	conn := fixtureConnect(t, broker.url, "control", fixtureCredentials(t, broker.account, "control", nil, nil))
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "CSL_MSG", Subjects: []string{"csl.vi.agent.*.inbox"}})
	if err != nil {
		t.Fatal(err)
	}
	state, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "CSL_STATE"})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	elapsed := time.Hour
	boot := "fixture-boot"
	service := &Service{
		state: state, stream: stream,
		config:     Config{Tenant: "vi", Logger: slog.Default(), TelemetryPlacement: map[string]string{"moved": "threadripper"}},
		clock:      func() time.Time { return now },
		leaseClock: func() (leaseStamp, error) { return leaseStamp{boot, elapsed}, nil },
	}
	advance := func(duration time.Duration) {
		now = now.Add(duration)
		elapsed += duration
	}
	for _, name := range []string{"moved", "revoked"} {
		if err := writeState(ctx, state, "agent."+name, Agent{Machine: "laptop", LastSeen: now.Add(time.Hour)}, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := writeState(ctx, state, "revoked.revoked", revocation{Blocked: true}, 0); err != nil {
		t.Fatal(err)
	}
	pull := func(name string) jetstream.MessageBatch {
		t.Helper()
		consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
			Durable: "agent-" + name, FilterSubject: "csl.vi.agent." + name + ".inbox",
		})
		if err != nil {
			t.Fatal(err)
		}
		batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		for {
			info, err := consumer.Info(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if info.NumWaiting == 1 {
				return batch
			}
		}
	}
	check := func(s *Service, want ...MachineAge) {
		t.Helper()
		got, err := s.SampleMachineTelemetry(ctx, now)
		if err != nil || !reflect.DeepEqual(got.Machines, want) {
			t.Fatalf("machine ages: got %#v, want %#v, err %v", got, want, err)
		}
	}
	check(service, MachineAge{"laptop", 0}, MachineAge{"threadripper", 0})
	advance(2 * time.Minute)
	moved, revoked := pull("moved"), pull("revoked")
	check(service, MachineAge{"laptop", 2}, MachineAge{"threadripper", 0})
	lease, err := service.drainLease(ctx, adminRequest{
		Machine: "threadripper", Mode: "acquire", ID: randomID(), Until: now.Add(time.Minute),
	}, "owner")
	if err != nil || lease.State != "active" {
		t.Fatalf("drain acquire: %#v, %v", lease, err)
	}
	check(service, MachineAge{"laptop", 2})
	for _, batch := range []jetstream.MessageBatch{moved, revoked} {
		for range batch.Messages() {
		}
	}
	advance(5 * time.Minute)
	restarted := &Service{state: state, stream: stream, config: service.config,
		clock: service.clock, leaseClock: service.leaseClock}
	check(restarted, MachineAge{"laptop", 7}, MachineAge{"threadripper", 5})
	now = now.Add(-8 * time.Minute)
	elapsed += time.Minute
	afterRollback := &Service{state: state, stream: stream, config: service.config,
		clock: service.clock, leaseClock: service.leaseClock}
	check(afterRollback, MachineAge{"laptop", 8}, MachineAge{"threadripper", 6})
	recovery := pull("moved")
	check(afterRollback, MachineAge{"laptop", 8}, MachineAge{"threadripper", 0})
	for range recovery.Messages() {
	}
	lease, err = afterRollback.drainLease(ctx, adminRequest{Machine: "threadripper", Mode: "status"}, "owner")
	if err != nil || lease.State != "expired" {
		t.Fatalf("drain status: %#v, %v", lease, err)
	}
	boot, elapsed = "new-boot", 0
	check(afterRollback, MachineAge{"laptop", 8}, MachineAge{"threadripper", 0})
	elapsed = time.Minute
	check(afterRollback, MachineAge{"laptop", 9}, MachineAge{"threadripper", 1})

	// Latch state is separate from the ages so a telemetry-only rollback
	// can continue to store receiver activity without erasing an outage.
	afterRollback.config.EnableOutageLatch = true
	if err := writeState(ctx, state, "agent.local", Agent{Machine: "laptop"}, 0); err != nil {
		t.Fatal(err)
	}
	sample := func(s *Service, latched int, expectError bool) OutageEvent {
		t.Helper()
		got, err := s.SampleMachineTelemetry(ctx, now)
		if (err != nil) != expectError || len(got.Outages) != 2 || got.Outages[0] != (MachineOutage{"laptop", latched}) {
			t.Fatalf("unexpected outage sample: %#v, %v", got, err)
		}
		if expectError && len(got.Machines) != 0 {
			t.Fatal("failed collection returned age data")
		}
		for _, event := range got.OutageEvents {
			if event.Machine == "laptop" {
				return event
			}
		}
		return OutageEvent{}
	}
	offline := sample(afterRollback, 1, false)
	if !messageID.MatchString(offline.ID) || offline.Generation != 1 || offline.State != "offline" {
		t.Fatalf("unexpected first offline event: %#v", offline)
	}
	swapped := &Service{state: state, stream: stream, config: afterRollback.config,
		clock: service.clock, leaseClock: service.leaseClock}
	drain, err := swapped.drainLease(ctx, adminRequest{Machine: "laptop", Mode: "status"}, "owner")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := swapped.drainLease(ctx, adminRequest{Machine: "laptop", Mode: "acquire",
		ID: randomID(), Until: drain.Now.Add(time.Minute)}, "owner"); err != nil {
		t.Fatal(err)
	}
	leasedPull := pull("local")
	if got := sample(swapped, 1, false); got != offline {
		t.Fatal("lease or restart changed the offline event")
	}
	for range leasedPull.Messages() {
	}
	swapped.leaseClock = func() (leaseStamp, error) { return leaseStamp{}, errors.New("fixture clock unavailable") }
	if got := sample(swapped, 1, true); got != offline {
		t.Fatal("failed collection changed the outage")
	}
	swapped.leaseClock = service.leaseClock
	advance(time.Minute + time.Second)
	if got := sample(swapped, 1, false); got != offline {
		t.Fatal("lease expiry or historical activity resolved the outage")
	}
	freshPull := pull("local")
	if got := sample(swapped, 0, false); got != offline {
		t.Fatal("recovery replaced the unacknowledged offline event")
	}
	if err := swapped.AcknowledgeOutageEvents(ctx, []OutageEvent{offline}); err != nil {
		t.Fatal(err)
	}
	recovered := sample(swapped, 0, false)
	if !messageID.MatchString(recovered.ID) || recovered.ID == offline.ID ||
		recovered.Generation != offline.Generation || recovered.State != "recovered" {
		t.Fatalf("unexpected recovery event: %#v", recovered)
	}
	if err := swapped.AcknowledgeOutageEvents(ctx, []OutageEvent{offline}); err != nil {
		t.Fatal(err)
	}
	if got := sample(swapped, 0, false); got != recovered {
		t.Fatal("stale publish acknowledgement consumed recovery")
	}
	for range freshPull.Messages() {
	}
	if err := swapped.AcknowledgeOutageEvents(ctx, []OutageEvent{recovered}); err != nil {
		t.Fatal(err)
	}
	if got := sample(swapped, 0, false); got.ID != "" {
		t.Fatal("repeated sample emitted a second recovery event")
	}
	// A healthy but leased machine never opens an outage from absence.
	drain, err = swapped.drainLease(ctx, adminRequest{Machine: "laptop", Mode: "status"}, "owner")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := swapped.drainLease(ctx, adminRequest{Machine: "laptop", Mode: "acquire",
		ID: randomID(), Until: drain.Now.Add(6 * time.Minute)}, "owner"); err != nil {
		t.Fatal(err)
	}
	advance(5 * time.Minute)
	if got := sample(swapped, 0, false); got.ID != "" {
		t.Fatal("active lease created an offline event")
	}
	advance(time.Minute)
	if got := sample(swapped, 1, false); got.ID == offline.ID || got.Generation != 2 || got.State != "offline" {
		t.Fatalf("unleased subsequent outage did not advance its generation: %#v", got)
	}
}
