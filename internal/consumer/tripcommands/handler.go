package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/saifullinartem/saifullin_golang/internal/domain/trip"
	"github.com/saifullinartem/saifullin_golang/internal/infra/kafka"
	"github.com/saifullinartem/saifullin_golang/internal/model"
)

const resultDLQ = "dlq"

//go:generate go tool mockgen -source handler.go -destination mocks_test.go -package tripcommands
type creator interface {
	CreateFromCommand(context.Context, uuid.UUID, model.CreateInput) (bool, error)
}

type publisher interface {
	Publish(context.Context, *kgo.Record) error
}

type Handler struct {
	creator   creator
	publisher publisher
	topic     string
	logger    *slog.Logger
	tracer    trace.Tracer
	consumed  metric.Int64Counter
}

func New(creator creator, publisher publisher, topic string, meter metric.Meter, tracer trace.Tracer, logger *slog.Logger) (*Handler, error) {
	consumed, err := meter.Int64Counter("tripgo.commands.consumed")
	if err != nil {
		return nil, fmt.Errorf("consumed commands counter: %w", err)
	}
	return &Handler{creator: creator, publisher: publisher, topic: topic, logger: logger, tracer: tracer, consumed: consumed}, nil
}

func (h *Handler) Handle(ctx context.Context, record *kgo.Record) error {
	ctx = kafka.ExtractTrace(ctx, record)
	ctx, span := h.tracer.Start(ctx, "consume", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attribute.String("messaging.destination.name", record.Topic)))
	defer span.End()

	result, reason, err := h.process(ctx, record)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, reason)
		if publishErr := h.deadLetter(ctx, record, reason, err); publishErr != nil {
			return fmt.Errorf("forward command to DLQ: %w", publishErr)
		}
		result = resultDLQ
	}
	h.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	return nil
}

func (h *Handler) process(ctx context.Context, record *kgo.Record) (result, reason string, err error) {
	id, input, reason, err := decode(record.Value)
	if err != nil {
		return "", reason, err
	}
	duplicate, err := h.creator.CreateFromCommand(ctx, id, input)
	if err != nil {
		return "", failureReason(err), err
	}
	if duplicate {
		return "duplicate", "", nil
	}
	return "ok", "", nil
}

func failureReason(err error) string {
	var validation *trip.ValidationError
	switch {
	case errors.As(err, &validation):
		return reasonInvalidCommand
	case errors.Is(err, trip.ErrDriverBusy):
		return "driver_busy"
	default:
		return "processing_error"
	}
}

func (h *Handler) deadLetter(ctx context.Context, original *kgo.Record, reason string, err error) error {
	details := err.Error()
	if reason == "processing_error" {
		details = "could not process command"
	}
	record := &kgo.Record{
		Topic: h.topic,
		Key:   original.Key,
		Value: original.Value,
		Headers: append(slices.Clone(original.Headers),
			kgo.RecordHeader{Key: "dlq.reason", Value: []byte(reason)},
			kgo.RecordHeader{Key: "dlq.error", Value: []byte(details)},
			kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(original.Topic)},
			kgo.RecordHeader{Key: "dlq.original_partition", Value: []byte(strconv.FormatInt(int64(original.Partition), 10))},
			kgo.RecordHeader{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(original.Offset, 10))},
			kgo.RecordHeader{Key: "dlq.occurred_at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
		),
	}
	if err := h.publisher.Publish(ctx, record); err != nil {
		return err
	}
	h.logger.ErrorContext(ctx, "command sent to DLQ", "topic", original.Topic, "partition", original.Partition, "offset", original.Offset, "reason", reason, "error", err)
	return nil
}
