package listpositions

import (
	"context"

	"github.com/google/uuid"

	"github.com/saifullinartem/saifullin_golang/internal/domain/trip"
	tripv1 "github.com/saifullinartem/saifullin_golang/internal/generated/trip/v1"
	"github.com/saifullinartem/saifullin_golang/internal/grpc/trip/convert"
	"github.com/saifullinartem/saifullin_golang/internal/model"
)

type Usecase interface {
	List(context.Context, uuid.UUID) ([]model.Position, error)
}

type Handler struct{ usecase Usecase }

func New(usecase Usecase) Handler { return Handler{usecase: usecase} }

func (h Handler) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	id, err := convert.ID("trip_id", req.GetTripId())
	if err != nil {
		return nil, convert.Error(err)
	}
	from, err := convert.Time("from", req.GetFrom())
	if err != nil {
		return nil, convert.Error(err)
	}
	to, err := convert.Time("to", req.GetTo())
	if err != nil {
		return nil, convert.Error(err)
	}
	if !to.IsZero() && from.After(to) {
		return nil, convert.Error(&trip.ValidationError{Field: "from", Reason: "must be at or before to"})
	}
	limit := int(req.GetLimit())
	if limit < 0 {
		return nil, convert.Error(&trip.ValidationError{Field: "limit", Reason: "must be non-negative"})
	}
	values, err := h.usecase.List(ctx, id)
	if err != nil {
		return nil, convert.Error(err)
	}
	capacity := len(values)
	if limit > 0 {
		capacity = min(capacity, limit)
	}
	positions := make([]*tripv1.Position, 0, capacity)
	for _, p := range values {
		if p.RecordedAt.Before(from) || (!to.IsZero() && p.RecordedAt.After(to)) {
			continue
		}
		positions = append(positions, convert.Position(p))
		if len(positions) == limit {
			break
		}
	}
	return &tripv1.ListPositionsResponse{Positions: positions}, nil
}
