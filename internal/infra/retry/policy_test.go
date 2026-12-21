package retry

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestBackoff(t *testing.T) {
	p := Policy{Initial: 100 * time.Millisecond, Multiplier: 2, Max: 500 * time.Millisecond}
	for i, ms := range []int{100, 200, 400, 500, 500} {
		want := time.Duration(ms) * time.Millisecond
		p.Jitter = 0
		if got := p.Delay(i); got != want {
			t.Fatalf("delay %d: %s", i, got)
		}
		p.Jitter = .2
		for range 100 {
			if d := p.Delay(i); d < want*8/10 || d > min(p.Max, want*12/10) {
				t.Fatalf("jitter: %s", d)
			}
		}
	}
}

func TestBudget(t *testing.T) {
	for _, tc := range []struct {
		name            string
		retry           bool
		budget, elapsed time.Duration
		calls           int
	}{
		{"permanent", false, time.Minute, 0, 1},
		{"exhausted", true, time.Minute, 3 * time.Second, 3},
		{"deadline", true, time.Second / 2, time.Second / 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := Policy{Attempts: 3, Initial: time.Second, Multiplier: 2, Max: time.Minute}
				ctx, cancel := context.WithTimeout(t.Context(), tc.budget)
				defer cancel()
				start := time.Now()
				calls := 0
				err := p.Do(ctx, func(context.Context) (Decision, error) {
					calls++
					return Decision{Retry: tc.retry}, errors.New("failure")
				})
				if err == nil || calls != tc.calls || time.Since(start) != tc.elapsed {
					t.Fatalf("calls=%d elapsed=%s err=%v", calls, time.Since(start), err)
				}
			})
		})
	}
}

func TestCancelWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := Policy{Attempts: 3, Initial: time.Second, Multiplier: 2, Max: time.Minute}
		done := make(chan error, 1)
		go func() {
			done <- p.Do(ctx, func(context.Context) (Decision, error) { return Decision{Retry: true}, errors.New("timeout") })
		}()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}
