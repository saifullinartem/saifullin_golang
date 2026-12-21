package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/saifullinartem/saifullin_golang/internal/model"
)

//go:generate go tool mockgen -source trip_events.go -destination publisher_mocks_test.go -package kafka
type recordPublisher interface {
	Publish(context.Context, *kgo.Record) error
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

func (p *TripEvents) Publish(ctx context.Context, event model.TripCompletedEvent) error {
	body, err := json.Marshal(event)
	if err == nil {
		err = p.publisher.Publish(ctx, &kgo.Record{
			Topic: p.topic,
			Key:   []byte(event.TripID.String()),
			Value: body,
			Headers: []kgo.RecordHeader{
				{Key: "event_type", Value: []byte(event.EventType)},
				{Key: "event_id", Value: []byte(event.EventID.String())},
				{Key: "content-type", Value: []byte("application/json")},
			},
		})
	}
	result := "ok"
	if err != nil {
		result = "error"
		p.logger.WarnContext(ctx, "trip completion event publish failed", "event_type", event.EventType, "event_id", event.EventID, "trip_id", event.TripID, "error", err)
	}
	p.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", event.EventType), attribute.String("result", result)))
	return err
}
