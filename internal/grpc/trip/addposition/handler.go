package addposition

import (
	"context"

	tripv1 "github.com/saifullinartem/saifullin_golang/internal/generated/trip/v1"
	"github.com/saifullinartem/saifullin_golang/internal/grpc/trip/convert"
	"github.com/saifullinartem/saifullin_golang/internal/model"
)

type Usecase interface {
	Save(context.Context, model.PositionInput) (model.Position, error)
}

type Handler struct{ usecase Usecase }

func New(usecase Usecase) Handler { return Handler{usecase: usecase} }

func (h Handler) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	input, err := convert.PositionInput(req)
	if err != nil {
		return nil, convert.Error(err)
	}
	value, err := h.usecase.Save(ctx, input)
	if err != nil {
		return nil, convert.Error(err)
	}
	return convert.Position(value), nil
}
