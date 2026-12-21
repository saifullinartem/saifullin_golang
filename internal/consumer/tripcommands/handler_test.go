package tripcommands

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"

	"github.com/saifullinartem/saifullin_golang/internal/domain/trip"
	"github.com/saifullinartem/saifullin_golang/internal/model"
)

func commandBody(id, user, driver uuid.UUID) []byte {
	return fmt.Appendf(nil, `{"command_id":%q,"user_id":%q,"driver_id":%q,"price":0,"start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":1,"longitude":-1},"issued_at":"2026-08-24T12:00:00Z","future_field":true}`, id, user, driver)
}

func setup(t *testing.T, tracer trace.Tracer) (*Handler, *Mockcreator, *Mockpublisher) {
	t.Helper()
	ctrl := gomock.NewController(t)
	creator, publisher := NewMockcreator(ctrl), NewMockpublisher(ctrl)
	handler, err := New(creator, publisher, "trip.commands.v1.dlq", noop.NewMeterProvider().Meter("test"), tracer, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return handler, creator, publisher
}

func TestCommandAndDuplicate(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	handler, creator, _ := setup(t, tp.Tracer("test"))
	id, user, driver := uuid.New(), uuid.New(), uuid.New()
	input := model.CreateInput{UserID: user, DriverID: driver, EndPoint: model.Coordinates{Latitude: 1, Longitude: -1}}
	record := &kgo.Record{Topic: "trip.commands.v1", Value: commandBody(id, user, driver), Headers: []kgo.RecordHeader{
		{Key: "traceparent", Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")},
	}}
	gomock.InOrder(
		creator.EXPECT().CreateFromCommand(gomock.Any(), id, input).Return(false, nil),
		creator.EXPECT().CreateFromCommand(gomock.Any(), id, input).Return(true, nil),
	)
	for range 2 {
		if err := handler.Handle(t.Context(), record); err != nil {
			t.Fatal(err)
		}
	}
	got := spans.Ended()
	if len(got) != 2 || got[0].Name() != "consume" ||
		got[0].SpanContext().TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" || got[0].Parent().SpanID().String() != "00f067aa0ba902b7" {
		t.Fatalf("unexpected consumer spans: %v", got)
	}
}

func TestDLQ(t *testing.T) {
	id, user, driver := uuid.New(), uuid.New(), uuid.New()
	good := commandBody(id, user, driver)
	for _, test := range []struct {
		name, reason string
		value        []byte
		createErr    error
		publishErr   error
	}{
		{name: "invalid_json", reason: reasonInvalidJSON, value: []byte("not json")},
		{name: "invalid_command", reason: reasonInvalidCommand, value: []byte(`{"price":0}`)},
		{name: "missing_coordinate", reason: reasonInvalidCommand, value: bytes.Replace(good, []byte(`"latitude":0,`), nil, 1)},
		{name: "missing_price", reason: reasonInvalidCommand, value: bytes.Replace(good, []byte(`"price":0,`), nil, 1)},
		{name: "new_command_busy_driver", reason: "driver_busy", value: good, createErr: trip.ErrDriverBusy},
		{name: "database_unavailable", reason: "processing_error", value: good, createErr: errors.New("database unavailable")},
		{name: "DLQ_unavailable", reason: reasonInvalidJSON, value: []byte("{"), publishErr: errors.New("broker unavailable")},
	} {
		t.Run(test.name, func(t *testing.T) {
			handler, creator, publisher := setup(t, tracenoop.NewTracerProvider().Tracer("test"))
			record := &kgo.Record{Topic: "trip.commands.v1", Key: []byte(driver.String()), Value: test.value, Partition: 2, Offset: 18, Headers: []kgo.RecordHeader{
				{Key: "content-type", Value: []byte("application/json")},
			}}
			if test.createErr != nil {
				creator.EXPECT().CreateFromCommand(gomock.Any(), id, gomock.Any()).Return(false, test.createErr)
			}
			publisher.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, got *kgo.Record) error {
				if got.Topic != "trip.commands.v1.dlq" || !bytes.Equal(got.Value, record.Value) || !bytes.Equal(got.Key, record.Key) || !reflect.DeepEqual(got.Headers[:1], record.Headers) {
					t.Fatalf("DLQ did not preserve the original: %+v", got)
				}
				headers := make(map[string]string)
				for _, header := range got.Headers {
					headers[header.Key] = string(header.Value)
				}
				if headers["dlq.original_topic"] != record.Topic || headers["dlq.original_partition"] != "2" || headers["dlq.original_offset"] != "18" || headers["dlq.reason"] != test.reason || headers["dlq.error"] == "" {
					t.Fatalf("unexpected DLQ headers: %v", headers)
				}
				if _, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"]); err != nil {
					t.Fatal(err)
				}
				return test.publishErr
			})
			if err := handler.Handle(t.Context(), record); !errors.Is(err, test.publishErr) {
				t.Fatalf("want %v, got %v", test.publishErr, err)
			}
		})
	}
}
