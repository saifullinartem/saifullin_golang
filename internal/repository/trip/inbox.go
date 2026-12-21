package trip

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/saifullinartem/saifullin_golang/internal/infra/postgres/transaction"
)

func (r *Repository) Reserve(ctx context.Context, commandID, tripID uuid.UUID) (bool, error) {
	db := transaction.ExecutorFromContext(ctx, r.pool)
	tag, err := db.Exec(ctx, `
		INSERT INTO processed_commands (command_id, trip_id) VALUES ($1, $2)
		ON CONFLICT (command_id) DO NOTHING`, commandID, tripID)
	if err != nil {
		return false, fmt.Errorf("insert processed command: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
