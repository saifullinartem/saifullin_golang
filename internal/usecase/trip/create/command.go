package create

import (
	"context"

	"github.com/google/uuid"

	"github.com/saifullinartem/saifullin_golang/internal/domain/trip"
	"github.com/saifullinartem/saifullin_golang/internal/model"
)

type Command struct {
	creator *Usecase
	inbox   inbox
}

func NewCommand(creator *Usecase, inbox inbox) *Command {
	return &Command{creator: creator, inbox: inbox}
}

func (c *Command) CreateFromCommand(ctx context.Context, id uuid.UUID, input model.CreateInput) (duplicate bool, err error) {
	if id == uuid.Nil {
		return false, &trip.ValidationError{Field: "command_id", Reason: "must be a non-zero UUID"}
	}
	_, duplicate, err = c.creator.create(ctx, input, func(ctx context.Context, tripID uuid.UUID) (bool, error) {
		return c.inbox.Reserve(ctx, id, tripID)
	})
	return duplicate, err
}
