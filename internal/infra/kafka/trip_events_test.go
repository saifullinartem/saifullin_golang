package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"

	"github.com/saifullinartem/saifullin_golang/internal/model"
)

func TestTripCompletedEvent(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	publisher := NewMockrecordPublisher(gomock.NewController(t))
	var logs bytes.Buffer
	events, err := NewTripEvents(publisher, "trip.events.v1", mp.Meter("test"), slog.New(slog.NewJSONHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	finished := time.Now().In(time.FixedZone("MSK", 3*60*60))
	value := model.Trip{ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 1450, StartedAt: finished.Add(-time.Hour), FinishedAt: &finished}
	var eventID uuid.UUID
	publisher.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, record *kgo.Record) error {
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		h := headers{record}
		if record.Topic != "trip.events.v1" || string(record.Key) != value.ID.String() || h.Get("content-type") != "application/json" || h.Get("event_type") != "trip.completed" {
			t.Fatalf("unexpected Kafka record: %+v", record)
		}
		var event model.TripCompletedEvent
		if err := json.Unmarshal(record.Value, &event); err != nil {
			t.Fatal(err)
		}
		if event.EventID == uuid.Nil || h.Get("event_id") != event.EventID.String() || event.EventType != "trip.completed" ||
			event.TripID != value.ID || event.UserID != value.UserID || event.DriverID != value.DriverID || event.Price != value.Price ||
			!event.StartedAt.Equal(value.StartedAt) || !event.FinishedAt.Equal(finished) || event.OccurredAt.IsZero() || event.FinishedAt.Location() != time.UTC {
			t.Fatalf("unexpected event: %+v", event)
		}
		eventID = event.EventID
		return nil
	})
	if err := events.Publish(t.Context(), model.Completion(value)); err != nil {
		t.Fatal(err)
	}
	publisher.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, record *kgo.Record) error {
		if (headers{record}).Get("event_id") == eventID.String() {
			t.Fatal("event_id reused for a different event")
		}
		return errors.New("broker unavailable")
	})
	if err := events.Publish(t.Context(), model.Completion(value)); err == nil {
		t.Fatal("missing failure")
	}
	if !strings.Contains(logs.String(), `"level":"WARN"`) || !strings.Contains(logs.String(), "broker unavailable") {
		t.Fatalf("publish error not logged: %s", &logs)
	}

	checkPublished(t, reader)
}

func checkPublished(t *testing.T, reader *sdkmetric.ManualReader) {
	t.Helper()
	var out metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &out); err != nil {
		t.Fatal(err)
	}
	got := make(map[string]int64)
	for _, scope := range out.ScopeMetrics {
		for _, data := range scope.Metrics {
			if data.Name != "tripgo.events.published" {
				continue
			}
			for _, point := range data.Data.(metricdata.Sum[int64]).DataPoints {
				label, _ := point.Attributes.Value("result")
				got[label.AsString()] = point.Value
			}
		}
	}
	if got["ok"] != 1 || got["error"] != 1 {
		t.Fatalf("published=%v", got)
	}
}
