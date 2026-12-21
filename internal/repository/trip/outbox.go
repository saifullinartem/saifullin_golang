package trip

import (
	"context"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/saifullinartem/saifullin_golang/internal/infra/postgres/transaction"
	"github.com/saifullinartem/saifullin_golang/internal/model"
)

const outboxTable = "outbox_events"

func (r *Repository) EnqueueCompleted(ctx context.Context, t model.Trip) error {
	event := model.Completion(t)
	query, args, err := sq.Insert(outboxTable).
		Columns("id", "aggregate_type", "aggregate_id", "event_type", "payload").
		Values(event.EventID, "trip", t.ID, event.EventType, event).
		PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return fmt.Errorf("build outbox insert: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	if _, err := transaction.ExecutorFromContext(ctx, r.pool).Exec(ctx, query, args...); err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}

func (r *Repository) Pending(ctx context.Context) (int64, float64, error) {
	query, args, err := sq.Select("count(*)", "coalesce(extract(epoch from clock_timestamp()-min(created_at)),0)").
		From(outboxTable).Where(sq.Eq{"published_at": nil}).PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return 0, 0, fmt.Errorf("build outbox statistics: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	var count int64
	var age float64
	err = r.pool.QueryRow(ctx, query, args...).Scan(&count, &age)
	return count, age, err
}

func (r *Repository) LockBatch(ctx context.Context, size int) ([]model.PendingEvent, error) {
	query, args, err := sq.Select("e.id", "e.payload", "e.attempts").
		From(outboxTable+" e").
		Where("e.published_at IS NULL AND e.next_attempt_at <= now()").
		Where(`NOT EXISTS (
    SELECT 1 FROM outbox_events older
    WHERE older.aggregate_id = e.aggregate_id
      AND older.aggregate_type = e.aggregate_type
      AND older.published_at IS NULL
      AND (older.created_at, older.id) < (e.created_at, e.id)
 )`).
		OrderBy("e.next_attempt_at", "e.created_at", "e.id").
		Suffix("LIMIT ? FOR UPDATE OF e SKIP LOCKED", size).
		PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return nil, fmt.Errorf("build outbox batch: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	rows, err := transaction.ExecutorFromContext(ctx, r.pool).Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("lock pending events: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[model.PendingEvent])
}

func (r *Repository) Mark(ctx context.Context, id uuid.UUID, failure error, delay time.Duration) error {
	update := sq.Update(outboxTable).Where(sq.Eq{"id": id})
	if failure == nil {
		update = update.Set("published_at", sq.Expr("clock_timestamp()")).Set("last_error", nil)
	} else {
		update = update.Set("attempts", sq.Expr("attempts+1")).
			Set("last_error", failure.Error()).
			Set("next_attempt_at", sq.Expr("clock_timestamp() + ? * interval '1 microsecond'", delay.Microseconds()))
	}
	query, args, err := update.PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return fmt.Errorf("build outbox update: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	if _, err := transaction.ExecutorFromContext(ctx, r.pool).Exec(ctx, query, args...); err != nil {
		return fmt.Errorf("update event %s: %w", id, err)
	}
	return nil
}
