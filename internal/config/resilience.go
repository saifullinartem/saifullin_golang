package config

import (
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/saifullinartem/saifullin_golang/internal/infra/retry"
)

type Resilience struct {
	Retry                                  retry.Policy
	RPS, Burst, Failures, Successes, Batch int
	Cooldown, Poll, PublishTimeout         time.Duration
}

func (c *Resilience) load() error {
	for name, target := range map[string]*int{
		"PUSH_RETRY_MAX_ATTEMPTS": &c.Retry.Attempts,
		"PUSH_RATE_LIMIT_RPS":     &c.RPS,
		"PUSH_RATE_LIMIT_BURST":   &c.Burst,
		"PUSH_BREAKER_FAILURES":   &c.Failures,
		"PUSH_BREAKER_SUCCESSES":  &c.Successes,
		"OUTBOX_BATCH_SIZE":       &c.Batch,
	} {
		n, err := int32Value(name)
		if err != nil || n < 1 {
			return fmt.Errorf("%s must be positive", name)
		}
		*target = int(n)
	}
	for name, target := range map[string]*time.Duration{
		"PUSH_BACKOFF_INITIAL":  &c.Retry.Initial,
		"PUSH_BACKOFF_MAX":      &c.Retry.Max,
		"PUSH_BREAKER_COOLDOWN": &c.Cooldown,
		"OUTBOX_POLL_INTERVAL":  &c.Poll,
		"KAFKA_PUBLISH_TIMEOUT": &c.PublishTimeout,
	} {
		d, err := duration(name)
		if err != nil {
			return err
		}
		*target = d
	}
	for name, target := range map[string]*float64{
		"PUSH_BACKOFF_MULTIPLIER": &c.Retry.Multiplier,
		"PUSH_BACKOFF_JITTER":     &c.Retry.Jitter,
	} {
		s, err := required(name)
		if err != nil {
			return err
		}
		v, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return fmt.Errorf("invalid %s", name)
		}
		*target = v
	}
	if c.Retry.Max < c.Retry.Initial || c.Retry.Multiplier <= 1 || c.Retry.Jitter <= 0 || c.Retry.Jitter > 1 {
		return fmt.Errorf("PUSH_BACKOFF requires max >= initial, multiplier > 1 and jitter in (0,1]")
	}
	return nil
}
