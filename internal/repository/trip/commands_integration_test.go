//go:build integration

package trip_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/saifullinartem/saifullin_golang/internal/consumer/tripcommands"
	domain "github.com/saifullinartem/saifullin_golang/internal/domain/trip"
	"github.com/saifullinartem/saifullin_golang/internal/infra/kafka"
	"github.com/saifullinartem/saifullin_golang/internal/infra/retry"
	"github.com/saifullinartem/saifullin_golang/internal/infra/telemetry"
	"github.com/saifullinartem/saifullin_golang/internal/model"
	"github.com/saifullinartem/saifullin_golang/internal/usecase/trip/create"
)

func TestCommandInboxTransaction(t *testing.T) {
	ctx, pool, repo, history, tx := setup(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	events, err := telemetry.NewEvents(noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	commands := create.NewCommand(create.New(repo, history, tx, telemetry.Clock{}, events, logger), repo)
	id, next := uuid.New(), uuid.New()
	input := model.CreateInput{UserID: uuid.New(), DriverID: uuid.New(), Price: 100}
	type outcome struct {
		dup bool
		err error
	}
	outcomes := make(chan outcome, 2)
	var group sync.WaitGroup
	for range 2 {
		group.Go(func() {
			duplicate, err := commands.CreateFromCommand(ctx, id, input)
			outcomes <- outcome{duplicate, err}
		})
	}
	group.Wait()
	a, b := <-outcomes, <-outcomes
	if a.err != nil || b.err != nil || a.dup == b.dup {
		t.Fatalf("concurrent delivery results: %+v %+v", a, b)
	}
	if _, err := commands.CreateFromCommand(ctx, next, input); !errors.Is(err, domain.ErrDriverBusy) {
		t.Fatalf("new command from busy driver: %v", err)
	}
	var tripID uuid.UUID
	if err := pool.QueryRow(ctx, "SELECT trip_id FROM processed_commands WHERE command_id=$1", id).Scan(&tripID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Finish(ctx, tripID, time.Now()); err != nil {
		t.Fatal(err)
	}
	if duplicate, err := commands.CreateFromCommand(ctx, next, input); duplicate || err != nil {
		t.Fatalf("failed command reservation did not roll back: duplicate=%v err=%v", duplicate, err)
	}
	if duplicate, err := commands.CreateFromCommand(ctx, id, input); !duplicate || err != nil {
		t.Fatalf("redelivery after finish: duplicate=%v err=%v", duplicate, err)
	}
	assertRowCounts(ctx, t, pool, 2)
}

func assertRowCounts(ctx context.Context, t *testing.T, pool *pgxpool.Pool, want int) {
	t.Helper()
	var trips, history, inbox int
	err := pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM trips), (SELECT count(*) FROM trip_status_history), (SELECT count(*) FROM processed_commands)").Scan(&trips, &history, &inbox)
	if err != nil || trips != want || history != want || inbox != want {
		t.Fatalf("trips=%d history=%d commands=%d, want all %d, err=%v", trips, history, inbox, want, err)
	}
}

func createTestTopics(ctx context.Context, t *testing.T, admin *kadm.Client, topics ...string) {
	t.Helper()
	for _, topic := range topics {
		response, err := admin.CreateTopic(ctx, 3, 1, nil, topic)
		if err != nil || response.Err != nil {
			t.Fatalf("create test topic %s: %v %v", topic, err, response.Err)
		}
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.DeleteTopics(ctx, topics...); err != nil {
			t.Error(err)
		}
	})
}

func TestKafkaCommands(t *testing.T) {
	brokers := strings.Split(os.Getenv("BROKER_BROKERS"), ",")
	if len(brokers) == 1 && brokers[0] == "" {
		t.Fatal("BROKER_BROKERS is required for the Kafka integration test")
	}
	ctx, pool, repo, history, tx := setup(t)
	topic := "trip.commands.integration." + uuid.NewString()
	dlq, group := topic+".dlq", topic+".group"
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	admin := kadm.NewClient(client)
	createTestTopics(ctx, t, admin, topic, dlq)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.DeleteGroups(ctx, group); err != nil {
			t.Error(err)
		}
	})

	meter := noop.NewMeterProvider().Meter("test")
	tracer := tracenoop.NewTracerProvider().Tracer("test")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	events, err := telemetry.NewEvents(meter)
	if err != nil {
		t.Fatal(err)
	}
	publisher, err := kafka.NewPublisher(brokers, tracer, meter, retry.Policy{Attempts: 1}, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(publisher.Close)
	handler, err := tripcommands.New(create.NewCommand(create.New(repo, history, tx, telemetry.Clock{}, events, logger), repo), publisher, dlq, meter, tracer, logger)
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := kafka.NewConsumer(brokers, topic, group, handler, meter, logger)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); consumer.Run(runCtx) }()
	t.Cleanup(func() { stop(); <-done })

	id, driver := uuid.New(), uuid.New()
	body := fmt.Appendf(nil, `{"command_id":%q,"user_id":%q,"driver_id":%q,"price":1450,"start_point":{"latitude":59.9398,"longitude":30.3146},"end_point":{"latitude":59.929,"longitude":30.3626},"issued_at":"2026-08-24T12:00:00Z"}`, id, uuid.New(), driver)
	broken := []byte("{bad json")
	var last *kgo.Record
	for _, value := range [][]byte{broken, body, body} {
		last = &kgo.Record{Topic: topic, Key: []byte(driver.String()), Value: value}
		if err := client.ProduceSync(ctx, last).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	waitForCommit(ctx, t, admin, group, last)
	assertRowCounts(ctx, t, pool, 1)
	var savedDriver uuid.UUID
	err = pool.QueryRow(ctx, "SELECT driver_id FROM trips JOIN processed_commands ON trips.id=processed_commands.trip_id WHERE command_id=$1", id).Scan(&savedDriver)
	if err != nil || savedDriver != driver {
		t.Fatalf("driver=%v err=%v", savedDriver, err)
	}

	dlqReader, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(dlq))
	if err != nil {
		t.Fatal(err)
	}
	defer dlqReader.Close()
	record := dlqReader.PollRecords(ctx, 1).Records()
	if len(record) != 1 || !bytes.Equal(record[0].Value, broken) || !bytes.Equal(record[0].Key, last.Key) {
		t.Fatalf("unexpected DLQ records: %v", record)
	}
	ends, err := admin.ListEndOffsets(ctx, dlq)
	if err != nil {
		t.Fatal(err)
	}
	var messages int64
	for _, p := range ends[dlq] {
		messages += p.Offset
	}
	if messages != 1 {
		t.Fatalf("DLQ contains %d records, want exactly one malformed command", messages)
	}
}

func waitForCommit(ctx context.Context, t *testing.T, admin *kadm.Client, group string, last *kgo.Record) {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		offsets, err := admin.FetchOffsets(ctx, group)
		if offset, ok := offsets.Lookup(last.Topic, last.Partition); err == nil && ok && offset.At == last.Offset+1 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Kafka offset did not reach %d: %v", last.Offset+1, ctx.Err())
		case <-ticker.C:
		}
	}
}

type partitionHandler func(context.Context, *kgo.Record) error

func (h partitionHandler) Handle(ctx context.Context, record *kgo.Record) error {
	return h(ctx, record)
}

func TestKafkaReadsNextBatchOnFastPartition(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	brokers := strings.Split(os.Getenv("BROKER_BROKERS"), ",")
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	admin := kadm.NewClient(client)
	topic := "trip.commands.integration." + uuid.NewString()
	group := topic + ".group"
	createTestTopics(ctx, t, admin, topic)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := admin.DeleteGroups(cleanup, group); err != nil {
			t.Error(err)
		}
	})
	slowStarted, unblock := make(chan struct{}), make(chan struct{})
	handler := partitionHandler(func(_ context.Context, record *kgo.Record) error {
		if record.Partition == 0 {
			close(slowStarted)
			<-unblock
		}
		return nil
	})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	consumer, err := kafka.NewConsumer(brokers, topic, group, handler, noop.NewMeterProvider().Meter("test"), logger)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); consumer.Run(ctx) }()
	defer func() {
		close(unblock)
		cancel()
		<-done
	}()
	slow := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("slow")}
	if err := client.ProduceSync(ctx, slow).FirstErr(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-slowStarted:
	case <-ctx.Done():
		t.Fatal("slow partition never started")
	}
	for _, value := range []string{"first", "next"} {
		record := &kgo.Record{Topic: topic, Partition: 1, Value: []byte(value)}
		if err := client.ProduceSync(ctx, record).FirstErr(); err != nil {
			t.Fatal(err)
		}
		waitForCommit(ctx, t, admin, group, record)
	}
	offsets, err := admin.FetchOffsets(ctx, group)
	offset, exists := offsets.Lookup(topic, slow.Partition)
	if err != nil || exists && offset.At > slow.Offset {
		t.Fatalf("slow record offset advanced while still processing: offset=%v err=%v", offset, err)
	}
}
