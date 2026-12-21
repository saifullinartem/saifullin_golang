package push

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/saifullinartem/saifullin_golang/internal/config"
)

const (
	pushOperation = "push.send"
	closed        = "closed"
	open          = "open"
	half          = "half-open"
)

var (
	errOpen    = errors.New("push circuit open")
	errLimited = errors.New("push rate limit exceeded")
)

type bucket struct {
	credit int64
	last   time.Time
}

func (b *bucket) take(now time.Time, rps, burst int) bool {
	capacity := int64(burst) * int64(time.Second)
	elapsed := now.Sub(b.last).Nanoseconds()
	if elapsed > (capacity-b.credit)/int64(rps) {
		b.credit = capacity
	} else {
		b.credit += elapsed * int64(rps)
	}
	b.last = now
	if b.credit < int64(time.Second) {
		return false
	}
	b.credit -= int64(time.Second)
	return true
}

type guard struct {
	mu                              sync.Mutex
	cfg                             config.Resilience
	bucket                          bucket
	state                           string
	until                           time.Time
	generation, failures, successes int
	probing                         bool
	decisions, transitions          metric.Int64Counter
}

func newGuard(cfg config.Resilience, m metric.Meter) (*guard, error) {
	if err := cfg.Retry.Instrument(m, pushOperation); err != nil {
		return nil, err
	}
	d, err := m.Int64Counter("tripgo.ratelimit.decisions")
	if err != nil {
		return nil, err
	}
	tr, err := m.Int64Counter("tripgo.breaker.transitions")
	if err != nil {
		return nil, err
	}
	return &guard{cfg: cfg, bucket: bucket{int64(cfg.Burst) * int64(time.Second), time.Now()}, state: closed, decisions: d, transitions: tr}, nil
}

func (g *guard) transition(ctx context.Context, to string) {
	g.transitions.Add(ctx, 1, metric.WithAttributes(attribute.String("from", g.state), attribute.String("to", to)))
	g.generation++
	g.state = to
	g.failures, g.successes = 0, 0
	if to == open {
		g.until = time.Now().Add(g.cfg.Cooldown)
	}
}

func (g *guard) allow(ctx context.Context) (int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	if g.state == open && !now.Before(g.until) {
		g.transition(ctx, half)
	}
	if g.state == open || g.probing {
		return 0, errOpen
	}
	if !g.bucket.take(now, g.cfg.RPS, g.cfg.Burst) {
		g.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", pushOperation), attribute.String("result", "throttled")))
		return 0, errLimited
	}
	g.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", pushOperation), attribute.String("result", "allowed")))
	g.probing = g.state == half
	return g.generation, nil
}

func (g *guard) done(ctx context.Context, gen int, failed, success bool) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.generation != gen {
		return false
	}
	g.probing = false
	if errors.Is(ctx.Err(), context.Canceled) {
		return false
	}
	if failed || (g.state == half && !success) {
		g.failures++
		if g.state == half || g.failures >= g.cfg.Failures {
			g.transition(ctx, open)
			return false
		}
	} else {
		g.failures = 0
		if g.state == half {
			g.successes++
			if g.successes >= g.cfg.Successes {
				g.transition(ctx, closed)
			}
		}
	}
	return true
}
