package get

import (
	"context"

	"github.com/google/uuid"

	tripv1 "github.com/saifullinartem/saifullin_golang/internal/generated/trip/v1"
	"github.com/saifullinartem/saifullin_golang/internal/grpc/trip/convert"
	"github.com/saifullinartem/saifullin_golang/internal/model"
)

type Usecase interface {
	Get(context.Context, uuid.UUID) (model.Trip, error)
}

type Handler struct{ usecase Usecase }

func New(usecase Usecase) Handler { return Handler{usecase: usecase} }

func (h Handler) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	id, err := convert.ID("trip_id", req.GetTripId())
	if err != nil {
		return nil, convert.Error(err)
	}
	value, err := h.usecase.Get(ctx, id)
	if err != nil {
		return nil, convert.Error(err)
	}
	return convert.Trip(value), nil
}
