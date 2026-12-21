package positionsub

import (
	"context"
	"errors"
	"sync"

	"github.com/google/uuid"

	"github.com/saifullinartem/saifullin_golang/internal/model"
)

var ErrSlowSubscriber = errors.New("position stream buffer is full")

type Subscription struct {
	positions chan model.Position
	completed chan struct{}
	ctx       context.Context
	stop      context.CancelCauseFunc
}

func (s *Subscription) Positions() <-chan model.Position { return s.positions }
func (s *Subscription) Completed() <-chan struct{}       { return s.completed }
func (s *Subscription) Done() <-chan struct{}            { return s.ctx.Done() }
func (s *Subscription) Cause() error                     { return context.Cause(s.ctx) }

type Hub struct {
	mu     sync.Mutex
	closed chan struct{}
	size   int
	byTrip map[uuid.UUID]map[*Subscription]struct{}
}

func New(size int) *Hub {
	return &Hub{size: size, closed: make(chan struct{}), byTrip: make(map[uuid.UUID]map[*Subscription]struct{})}
}

func (h *Hub) Closed() <-chan struct{} { return h.closed }

func (h *Hub) Subscribe(ctx context.Context, id uuid.UUID) (*Subscription, func()) {
	ctx, stop := context.WithCancelCause(ctx)
	sub := &Subscription{positions: make(chan model.Position, h.size), completed: make(chan struct{}), ctx: ctx, stop: stop}
	h.mu.Lock()
	defer h.mu.Unlock()
	select {
	case <-h.closed:
		stop(nil)
		return sub, func() {}
	default:
	}
	if h.byTrip[id] == nil {
		h.byTrip[id] = make(map[*Subscription]struct{})
	}
	h.byTrip[id][sub] = struct{}{}
	return sub, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.remove(id, sub)
		sub.stop(nil)
	}
}

func (h *Hub) remove(id uuid.UUID, sub *Subscription) {
	delete(h.byTrip[id], sub)
	if len(h.byTrip[id]) == 0 {
		delete(h.byTrip, id)
	}
}

func (h *Hub) Publish(p model.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.byTrip[p.TripID] {
		select {
		case sub.positions <- p:
		default:
			h.remove(p.TripID, sub)
			sub.stop(ErrSlowSubscriber)
		}
	}
}

func (h *Hub) Complete(id uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.byTrip[id] {
		close(sub.positions)
		close(sub.completed)
	}
	delete(h.byTrip, id)
}

func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	select {
	case <-h.closed:
		return
	default:
		close(h.closed)
	}
	for _, subscribers := range h.byTrip {
		for sub := range subscribers {
			sub.stop(nil)
		}
	}
	clear(h.byTrip)
}
