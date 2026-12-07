package container

import (
	"context"
	"sync"

	"github.com/google/uuid"

	"github.com/saifullinartem/saifullin_golang/internal/infra/kafka"
	"github.com/saifullinartem/saifullin_golang/internal/model"
	"github.com/saifullinartem/saifullin_golang/internal/positionsub"
	"github.com/saifullinartem/saifullin_golang/internal/usecase/trip/finish"
	"github.com/saifullinartem/saifullin_golang/internal/usecase/trip/position"
	"github.com/saifullinartem/saifullin_golang/internal/worker/positions"
)

type tripUpdates struct {
	*position.Usecase
	finish     *finish.Usecase
	hub        *positionsub.Hub
	pool       *positions.Pool
	tripEvents *kafka.TripEvents

	mu    sync.Mutex
	locks map[uuid.UUID]*tripLock
}

type tripLock struct {
	slot chan struct{}
	refs int
}

func (s *tripUpdates) lockTrip(ctx context.Context, id uuid.UUID) (func(), error) {
	s.mu.Lock()
	if s.locks == nil {
		s.locks = make(map[uuid.UUID]*tripLock)
	}
	lock := s.locks[id]
	if lock == nil {
		lock = &tripLock{slot: make(chan struct{}, 1)}
		s.locks[id] = lock
	}
	lock.refs++
	s.mu.Unlock()

	select {
	case lock.slot <- struct{}{}:
		return func() {
			<-lock.slot
			s.releaseTrip(id, lock)
		}, nil
	case <-ctx.Done():
		s.releaseTrip(id, lock)
		return nil, ctx.Err()
	}
}

func (s *tripUpdates) releaseTrip(id uuid.UUID, lock *tripLock) {
	s.mu.Lock()
	defer s.mu.Unlock()
	lock.refs--
	if lock.refs == 0 {
		delete(s.locks, id)
	}
}

func (s *tripUpdates) Save(ctx context.Context, input model.PositionInput) (model.Position, error) {
	unlock, err := s.lockTrip(ctx, input.TripID)
	if err != nil {
		return model.Position{}, err
	}
	defer unlock()
	value, err := s.Usecase.Save(ctx, input)
	if err != nil {
		return model.Position{}, err
	}
	s.pool.Cancel(value.TripID)
	s.hub.Publish(value)
	return value, nil
}

func (s *tripUpdates) Finish(ctx context.Context, id uuid.UUID) (model.Trip, error) {
	trip, err := s.finishTrip(ctx, id)
	if err != nil {
		return model.Trip{}, err
	}
	s.tripEvents.TripCompleted(ctx, trip)
	return trip, nil
}

func (s *tripUpdates) finishTrip(ctx context.Context, id uuid.UUID) (model.Trip, error) {
	unlock, err := s.lockTrip(ctx, id)
	if err != nil {
		return model.Trip{}, err
	}
	defer unlock()
	trip, err := s.finish.Finish(ctx, id)
	if err != nil {
		return model.Trip{}, err
	}
	s.hub.Complete(id)
	return trip, nil
}
