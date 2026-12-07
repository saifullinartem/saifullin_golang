package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/saifullinartem/saifullin_golang/internal/model"
)

//go:generate go tool mockgen -source trip_events.go -destination publisher_mocks_test.go -package kafka
type recordPublisher interface {
	Publish(context.Context, *kgo.Record) error
}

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

type TripEvents struct {
	publisher recordPublisher
	topic     string
	published metric.Int64Counter
	logger    *slog.Logger
}

func NewTripEvents(publisher recordPublisher, topic string, meter metric.Meter, logger *slog.Logger) (*TripEvents, error) {
	counter, err := meter.Int64Counter("tripgo.events.published")
	if err != nil {
		return nil, fmt.Errorf("published events counter: %w", err)
	}
	return &TripEvents{publisher: publisher, topic: topic, published: counter, logger: logger}, nil
}

func (p *TripEvents) TripCompleted(ctx context.Context, value model.Trip) {
	ctx = context.WithoutCancel(ctx)
	event := TripCompletedEvent{
		EventID: uuid.New(), EventType: completedType, TripID: value.ID, UserID: value.UserID, DriverID: value.DriverID,
		Price: value.Price, StartedAt: value.StartedAt.UTC(), FinishedAt: value.FinishedAt.UTC(), OccurredAt: time.Now().UTC(),
	}
	body, err := json.Marshal(event)
	if err == nil {
		err = p.publisher.Publish(ctx, &kgo.Record{
			Topic: p.topic,
			Key:   []byte(value.ID.String()),
			Value: body,
			Headers: []kgo.RecordHeader{
				{Key: "event_type", Value: []byte(completedType)},
				{Key: "event_id", Value: []byte(event.EventID.String())},
				{Key: "content-type", Value: []byte("application/json")},
			},
		})
	}
	result := "ok"
	if err != nil {
		result = "error"
		p.logger.ErrorContext(ctx, "trip completion event publish failed", "event_type", completedType, "event_id", event.EventID, "trip_id", value.ID, "error", err)
	}
	p.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", completedType), attribute.String("result", result)))
}
