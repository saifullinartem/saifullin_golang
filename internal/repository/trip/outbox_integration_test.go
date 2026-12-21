//go:build integration

package trip_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"go.opentelemetry.io/otel/metric/noop"

	"github.com/saifullinartem/saifullin_golang/internal/config"
	"github.com/saifullinartem/saifullin_golang/internal/infra/retry"
	"github.com/saifullinartem/saifullin_golang/internal/infra/telemetry"
	"github.com/saifullinartem/saifullin_golang/internal/model"
	"github.com/saifullinartem/saifullin_golang/internal/usecase/trip/finish"
	"github.com/saifullinartem/saifullin_golang/internal/worker/outbox"
)

type sendEvent func(context.Context, model.TripCompletedEvent) error

func (f sendEvent) Publish(ctx context.Context, e model.TripCompletedEvent) error { return f(ctx, e) }

func TestTransactionalOutbox(t *testing.T) {
	ctx, pool, repo, history, tx := setup(t)
	meter := noop.NewMeterProvider().Meter("test")
	events, err := telemetry.NewEvents(meter)
	if err != nil {
		t.Fatal(err)
	}
	uc := finish.New(repo, history, tx, telemetry.Clock{}, events, slog.Default())
	v := newTrip()
	if err := repo.Create(ctx, v); err != nil {
		t.Fatal(err)
	}
	rollback := errors.New("rollback")
	err = tx.Do(ctx, func(ctx context.Context) error {
		if _, err := uc.Finish(ctx, v.ID); err != nil {
			return err
		}
		batch, err := repo.LockBatch(ctx, 1)
		if err != nil || len(batch) != 1 || batch[0].Payload.TripID != v.ID {
			return errors.New("event missing inside transaction")
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	if n, _, err := repo.Pending(ctx); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if _, err := uc.Finish(ctx, v.ID); err != nil {
		t.Fatal(err)
	}

	worker := func(send sendEvent) *outbox.Worker {
		t.Helper()
		cfg := config.Resilience{Batch: 10, Retry: retry.Policy{Initial: time.Hour, Max: time.Hour, Multiplier: 2}}
		w, err := outbox.New(repo, tx, send, cfg, meter, slog.Default())
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	var first model.TripCompletedEvent
	down := worker(func(_ context.Context, e model.TripCompletedEvent) error { first = e; return errors.New("offline") })
	if err := down.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	var pending bool
	if err := pool.QueryRow(ctx, `SELECT published_at IS NULL AND attempts=1 AND last_error='offline' AND next_attempt_at>now() FROM outbox_events WHERE id=$1`, first.EventID).Scan(&pending); err != nil || !pending {
		t.Fatal(pending, err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO outbox_events(id,aggregate_type,aggregate_id,event_type,payload) SELECT gen_random_uuid(),'trip',aggregate_id,event_type,payload FROM outbox_events`); err != nil {
		t.Fatal(err)
	}
	if batch, err := repo.LockBatch(ctx, 2); err != nil || len(batch) != 0 {
		t.Fatal("overtook failed event", err)
	}
	if _, err := pool.Exec(ctx, "UPDATE outbox_events SET next_attempt_at=now()"); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	up := worker(func(ctx context.Context, e model.TripCompletedEvent) error {
		if e != first {
			return errors.New("event changed")
		}
		close(started)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	go func() { done <- up.Poll(ctx) }()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("publisher exited early: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	other := worker(func(context.Context, model.TripCompletedEvent) error {
		t.Error("duplicate or out of order")
		return nil
	})
	err = other.Poll(ctx)
	close(release)
	if firstErr := <-done; firstErr != nil || err != nil {
		t.Fatal(firstErr, err)
	}
	var sent bool
	if err := pool.QueryRow(ctx, "SELECT published_at IS NOT NULL AND last_error IS NULL FROM outbox_events WHERE id=$1", first.EventID).Scan(&sent); err != nil || !sent {
		t.Fatal(sent, err)
	}
}
