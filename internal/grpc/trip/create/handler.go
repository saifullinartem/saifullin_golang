package create

import (
	"context"

	tripv1 "github.com/saifullinartem/saifullin_golang/internal/generated/trip/v1"
	"github.com/saifullinartem/saifullin_golang/internal/grpc/trip/convert"
	"github.com/saifullinartem/saifullin_golang/internal/model"
)

type Usecase interface {
	Create(context.Context, model.CreateInput) (model.Trip, error)
}

type Handler struct{ usecase Usecase }

func New(usecase Usecase) Handler { return Handler{usecase: usecase} }

func (h Handler) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	input, err := convert.CreateInput(req)
	if err != nil {
		return nil, convert.Error(err)
	}
	value, err := h.usecase.Create(ctx, input)
	if err != nil {
		return nil, convert.Error(err)
	}
	return convert.Trip(value), nil
}
