package push

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"

	"github.com/saifullinartem/saifullin_golang/internal/config"
	"github.com/saifullinartem/saifullin_golang/internal/infra/retry"
)

func testGuard(t *testing.T) *guard {
	t.Helper()
	g, err := newGuard(config.Resilience{RPS: 10, Burst: 4, Failures: 2, Successes: 2, Cooldown: time.Second}, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := testGuard(t)
		var n atomic.Int32
		var wg sync.WaitGroup
		for range 100 {
			wg.Go(func() {
				if _, err := g.allow(t.Context()); err == nil {
					n.Add(1)
				}
			})
		}
		wg.Wait()
		if n.Load() != 4 {
			t.Fatal(n.Load())
		}
		count := 0
		for range 100 {
			<-time.After(10 * time.Millisecond)
			if _, err := g.allow(t.Context()); err == nil {
				count++
			}
		}
		if count != 10 {
			t.Fatal(count)
		}
	})
}

func TestBreaker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := testGuard(t)
		ctx := t.Context()
		call := func(failed bool, want string) {
			t.Helper()
			gen, err := g.allow(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if g.state == half {
				if _, err := g.allow(ctx); !errors.Is(err, errOpen) {
					t.Fatal("parallel probe")
				}
			}
			g.done(ctx, gen, failed, !failed)
			if g.state != want {
				t.Fatalf("state=%s want %s", g.state, want)
			}
		}
		call(true, closed)
		call(true, open)
		if _, err := g.allow(ctx); !errors.Is(err, errOpen) {
			t.Fatal(err)
		}
		<-time.After(time.Second)
		call(true, open)
		<-time.After(time.Second)
		call(false, half)
		call(false, closed)
	})
}

func TestRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if classify(codes.InvalidArgument, nil).Retry {
			t.Fatal("invalid argument retried")
		}
		p := retry.Policy{Attempts: 2, Initial: time.Millisecond, Max: time.Second}
		start := time.Now()
		calls := 0
		err := p.Do(t.Context(), func(context.Context) (retry.Decision, error) {
			calls++
			if calls == 1 {
				return classify(codes.ResourceExhausted, metadata.Pairs("retry-after", "3")), errors.New("limited")
			}
			return retry.Decision{}, nil
		})
		if err != nil || time.Since(start) != 3*time.Second {
			t.Fatal(err, time.Since(start))
		}
	})
}
