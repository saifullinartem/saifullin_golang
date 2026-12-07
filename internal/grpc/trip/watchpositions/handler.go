package watchpositions

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/saifullinartem/saifullin_golang/internal/domain/trip"
	tripv1 "github.com/saifullinartem/saifullin_golang/internal/generated/trip/v1"
	"github.com/saifullinartem/saifullin_golang/internal/grpc/trip/convert"
	"github.com/saifullinartem/saifullin_golang/internal/model"
	"github.com/saifullinartem/saifullin_golang/internal/positionsub"
)

type Usecase interface {
	Get(context.Context, uuid.UUID) (model.Trip, error)
}

type Handler struct {
	usecase Usecase
	hub     *positionsub.Hub
}

const drainTimeout = 2 * time.Second

func New(usecase Usecase, hub *positionsub.Hub) Handler {
	return Handler{usecase: usecase, hub: hub}
}

func (h Handler) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	id, err := convert.ID("trip_id", req.GetTripId())
	if err != nil {
		return convert.Error(err)
	}
	ctx := stream.Context()
	sub, unsubscribe := h.hub.Subscribe(ctx, id)
	defer unsubscribe()
	value, err := h.usecase.Get(stream.Context(), id)
	if err != nil {
		return convert.Error(err)
	}
	if value.Status == trip.Completed {
		return convert.Error(trip.ErrTripCompleted)
	}
	if err := stream.SendHeader(nil); err != nil {
		return err
	}
	sent := make(chan error, 1)
	go func() { sent <- forward(stream, sub) }()
	completed := sub.Completed()
	var deadline <-chan time.Time
	for {
		select {
		case <-completed:
			timer := time.NewTimer(drainTimeout)
			defer timer.Stop()
			deadline = timer.C
			completed = nil
		case <-deadline:
			return status.Error(codes.ResourceExhausted, "client did not receive buffered positions")
		case <-h.hub.Closed():
			return nil
		case <-sub.Done():
			return closeStatus(ctx, sub)
		case err := <-sent:
			if sub.Cause() != nil {
				return closeStatus(ctx, sub)
			}
			return err
		}
	}
}

func closeStatus(ctx context.Context, sub *positionsub.Subscription) error {
	if errors.Is(sub.Cause(), positionsub.ErrSlowSubscriber) {
		return status.Error(codes.ResourceExhausted, positionsub.ErrSlowSubscriber.Error())
	}
	return status.FromContextError(ctx.Err()).Err()
}

func forward(stream grpc.ServerStreamingServer[tripv1.Position], sub *positionsub.Subscription) error {
	for {
		select {
		case <-sub.Done():
			return nil
		case p, ok := <-sub.Positions():
			if !ok {
				return nil
			}
			if err := stream.Send(convert.Position(p)); err != nil {
				return err
			}
		}
	}
}
