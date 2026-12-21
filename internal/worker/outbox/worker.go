package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/saifullinartem/saifullin_golang/internal/config"
	"github.com/saifullinartem/saifullin_golang/internal/model"
)

type repository interface {
	Pending(context.Context) (int64, float64, error)
	LockBatch(context.Context, int) ([]model.PendingEvent, error)
	Mark(context.Context, uuid.UUID, error, time.Duration) error
}
type manager interface {
	Do(context.Context, func(context.Context) error) error
}
type publisher interface {
	Publish(context.Context, model.TripCompletedEvent) error
}
type Worker struct {
	repo      repository
	tx        manager
	sender    publisher
	cfg       config.Resilience
	logger    *slog.Logger
	pending   metric.Int64Gauge
	age       metric.Float64Histogram
	published metric.Int64Counter
}

func New(r repository, tx manager, s publisher, c config.Resilience, m metric.Meter, l *slog.Logger) (*Worker, error) {
	w := &Worker{repo: r, tx: tx, sender: s, cfg: c, logger: l}
	var err error
	if w.pending, err = m.Int64Gauge("tripgo.outbox.pending"); err != nil {
		return nil, err
	}
	if w.age, err = m.Float64Histogram("tripgo.outbox.age", metric.WithUnit("s")); err != nil {
		return nil, err
	}
	if w.published, err = m.Int64Counter("tripgo.outbox.published"); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *Worker) Run(ctx context.Context) {
	ticker := time.NewTicker(w.cfg.Poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.Poll(ctx); err != nil && ctx.Err() == nil {
				w.logger.ErrorContext(ctx, "outbox poll failed", "error", err)
			}
		}
	}
}

func (w *Worker) Poll(ctx context.Context) error {
	n, age, err := w.repo.Pending(ctx)
	if err != nil {
		return fmt.Errorf("outbox statistics: %w", err)
	}
	w.pending.Record(ctx, n)
	w.age.Record(ctx, age)
	if n == 0 {
		return nil
	}
	return w.tx.Do(ctx, func(ctx context.Context) error {
		batch, err := w.repo.LockBatch(ctx, w.cfg.Batch)
		if err != nil {
			return fmt.Errorf("load outbox: %w", err)
		}
		for _, e := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			failure := w.sender.Publish(ctx, e.Payload)
			result := "ok"
			var delay time.Duration
			if failure != nil {
				result = "error"
				delay = w.cfg.Retry.Delay(e.Attempts)
			}
			w.published.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
			if err := w.repo.Mark(ctx, e.ID, failure, delay); err != nil {
				return err
			}
		}
		return nil
	})
}
