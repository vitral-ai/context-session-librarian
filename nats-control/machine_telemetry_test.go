package control

import (
	"context"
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
		got, err := s.MachineAges(ctx, now)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("MachineAges: got %#v, want %#v, err %v", got, want, err)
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
}
