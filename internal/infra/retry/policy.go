package retry

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"math"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type Policy struct {
	counter            metric.Int64Counter
	operation          string
	Attempts           int
	Initial, Max       time.Duration
	Multiplier, Jitter float64
}

func (p *Policy) Instrument(m metric.Meter, operation string) error {
	counter, err := m.Int64Counter("tripgo.retry.attempts")
	if err != nil {
		return err
	}
	p.counter = counter
	p.operation = operation
	return nil
}

func (p Policy) count(ctx context.Context, outcome string) {
	if p.counter != nil {
		p.counter.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", p.operation), attribute.String("outcome", outcome)))
	}
}

func (p Policy) Delay(attempt int) time.Duration {
	base := math.Min(float64(p.Max), float64(p.Initial)*math.Pow(p.Multiplier, float64(attempt)))
	var buf [8]byte
	_, _ = rand.Read(buf[:])
	sample := float64(binary.LittleEndian.Uint64(buf[:])>>11) / (1 << 53)
	delay := base * (1 + p.Jitter*(2*sample-1))
	if delay >= float64(p.Max) {
		return p.Max
	}
	return time.Duration(delay)
}

type Decision struct {
	Retry bool
	After *time.Duration
}

func (p Policy) Do(ctx context.Context, call func(context.Context) (Decision, error)) error {
	for i := 0; ; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		d, err := call(ctx)
		if err == nil {
			p.count(ctx, "success")
			return nil
		}
		if !d.Retry {
			return err
		}
		if i+1 >= p.Attempts || ctx.Err() != nil {
			p.count(ctx, "exhausted")
			return err
		}
		delay := p.Delay(i)
		if d.After != nil {
			delay = *d.After
		}
		select {
		case <-ctx.Done():
			p.count(ctx, "exhausted")
			return ctx.Err()
		case <-time.After(delay):
			p.count(ctx, "retry")
		}
	}
}
