package kafka

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/saifullinartem/saifullin_golang/internal/infra/retry"
)

const brokerTimeout = 2 * time.Second

type headers struct{ record *kgo.Record }

func (h headers) Get(key string) string {
	for _, header := range h.record.Headers {
		if header.Key == key {
			return string(header.Value)
		}
	}
	return ""
}

func (h headers) Set(key, value string) {
	h.record.Headers = slices.DeleteFunc(h.record.Headers, func(header kgo.RecordHeader) bool { return header.Key == key })
	h.record.Headers = append(h.record.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func (h headers) Keys() []string {
	keys := make([]string, 0, len(h.record.Headers))
	for _, header := range h.record.Headers {
		keys = append(keys, header.Key)
	}
	return keys
}

func ExtractTrace(ctx context.Context, record *kgo.Record) context.Context {
	return propagation.TraceContext{}.Extract(ctx, headers{record})
}

type Publisher struct {
	policy   retry.Policy
	timeout  time.Duration
	client   *kgo.Client
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

func NewPublisher(brokers []string, tracer trace.Tracer, meter metric.Meter, policy retry.Policy, timeout time.Duration) (*Publisher, error) {
	if err := policy.Instrument(meter, "kafka.publish"); err != nil {
		return nil, fmt.Errorf("retry counter: %w", err)
	}
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("publish duration histogram: %w", err)
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordDeliveryTimeout(timeout), kgo.RecordRetries(0))
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Publisher{timeout: timeout, policy: policy, client: client, tracer: tracer, duration: duration}, nil
}

func (p *Publisher) Publish(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	dest := attribute.String("messaging.destination.name", record.Topic)
	ctx, span := p.tracer.Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(dest))
	defer span.End()
	started := time.Now()

	if (headers{record}).Get("traceparent") == "" {
		propagation.TraceContext{}.Inject(ctx, headers{record})
	}
	err := p.policy.Do(ctx, func(ctx context.Context) (retry.Decision, error) {
		attempt := &kgo.Record{Topic: record.Topic, Key: record.Key, Value: record.Value, Headers: record.Headers}
		err := p.client.ProduceSync(ctx, attempt).FirstErr()
		var network net.Error
		temporary := kerr.IsRetriable(err) || errors.As(err, &network) || errors.Is(err, kgo.ErrRecordTimeout) || errors.Is(err, kgo.ErrRecordRetries)
		return retry.Decision{Retry: temporary}, err
	})
	p.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(dest))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish failed")
		return fmt.Errorf("produce to %s: %w", record.Topic, err)
	}
	return nil
}

func (p *Publisher) Close() { p.client.Close() }
