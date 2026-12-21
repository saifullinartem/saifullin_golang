package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric"
)

const (
	batchSize        = 16
	partitionWorkers = 4
)

type Handler interface {
	Handle(context.Context, *kgo.Record) error
}

type Consumer struct {
	brokers []string
	topic   string
	group   string
	handler Handler
	logger  *slog.Logger
	lag     metric.Int64Gauge
}

func NewConsumer(brokers []string, topic, group string, handler Handler, meter metric.Meter, logger *slog.Logger) (*Consumer, error) {
	lag, err := meter.Int64Gauge("tripgo.consumer.lag")
	if err != nil {
		return nil, fmt.Errorf("consumer lag gauge: %w", err)
	}
	return &Consumer{brokers: brokers, topic: topic, group: group, handler: handler, logger: logger, lag: lag}, nil
}

func (c *Consumer) Run(ctx context.Context) {
	c.logger.InfoContext(ctx, "command consumer started", "topic", c.topic, "group", c.group)
	defer c.logger.InfoContext(ctx, "command consumer stopped", "topic", c.topic, "group", c.group)
	var wg sync.WaitGroup
	wg.Go(func() { c.observeLag(ctx) })
	defer wg.Wait()

	for ctx.Err() == nil {
		err := c.consume(ctx)
		if ctx.Err() != nil {
			return
		}
		c.logger.ErrorContext(ctx, "Kafka consumer session interrupted", "error", err)
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (c *Consumer) consume(ctx context.Context) error {
	session, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	batches := newPartitionBatches(c.topic, c.handler, stop)
	client, err := kgo.NewClient(
		kgo.SeedBrokers(c.brokers...),
		kgo.ConsumerGroup(c.group),
		kgo.ConsumeTopics(c.topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsRevoked(batches.revoked),
		kgo.OnPartitionsLost(batches.lost),
	)
	if err != nil {
		return fmt.Errorf("create Kafka consumer: %w", err)
	}
	defer c.closeClient(ctx, client)
	defer batches.workers.Wait()
	for session.Err() == nil {
		fetches := client.PollRecords(session, batchSize)
		fetches.EachError(func(topic string, partition int32, err error) {
			if session.Err() == nil {
				c.logger.WarnContext(session, "Kafka fetch failed", "topic", topic, "partition", partition, "error", err)
			}
		})
		if session.Err() == nil {
			batches.dispatch(session, client, fetches)
		}
		client.AllowRebalance()
	}
	return context.Cause(session)
}

func (c *Consumer) closeClient(ctx context.Context, client *kgo.Client) {
	client.AllowRebalance()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), brokerTimeout)
	defer cancel()
	if err := client.LeaveGroupContext(ctx); err != nil {
		c.logger.WarnContext(ctx, "Kafka group leave failed", "group", c.group, "error", err)
	}
	client.Close()
}

func (c *Consumer) observeLag(ctx context.Context) {
	client, err := kgo.NewClient(kgo.SeedBrokers(c.brokers...))
	if err != nil {
		c.logger.ErrorContext(ctx, "create Kafka lag client", "error", err)
		return
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.measureLag(ctx, admin)
		}
	}
}

func (c *Consumer) measureLag(ctx context.Context, admin *kadm.Client) {
	queryCtx, cancel := context.WithTimeout(ctx, brokerTimeout)
	defer cancel()
	lags, err := admin.Lag(queryCtx, c.group)
	if err != nil {
		return
	}
	group := lags[c.group]
	partitions := group.Lag[c.topic]
	if group.Error() != nil || len(partitions) == 0 {
		return
	}
	var total int64
	for _, partition := range partitions {
		if partition.Err != nil {
			return
		}
		total += max(partition.Lag, 0)
	}
	c.lag.Record(ctx, total)
}
