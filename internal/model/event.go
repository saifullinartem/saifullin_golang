package model

import (
	"time"

	"github.com/google/uuid"
)

const completedType = "trip.completed"

type TripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

func Completion(value Trip) TripCompletedEvent {
	return TripCompletedEvent{
		EventID: uuid.New(), EventType: completedType, TripID: value.ID, UserID: value.UserID, DriverID: value.DriverID,
		Price: value.Price, StartedAt: value.StartedAt.UTC(), FinishedAt: value.FinishedAt.UTC(), OccurredAt: value.FinishedAt.UTC(),
	}
}

type PendingEvent struct {
	ID       uuid.UUID
	Payload  TripCompletedEvent
	Attempts int
}
