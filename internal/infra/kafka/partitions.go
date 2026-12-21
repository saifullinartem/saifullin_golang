package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
)

var errPartitionLost = errors.New("partition ownership lost")

type partitionClient interface {
	CommitRecords(context.Context, ...*kgo.Record) error
	PauseFetchPartitions(map[string][]int32) map[string][]int32
	ResumeFetchPartitions(map[string][]int32)
}

type partitionBatch struct {
	stop context.CancelCauseFunc
	done chan struct{}
}

type partitionBatches struct {
	topic   string
	handler Handler
	fail    context.CancelCauseFunc
	slots   chan struct{}
	workers sync.WaitGroup

	mu     sync.Mutex
	active map[int32]*partitionBatch
}

func newPartitionBatches(topic string, handler Handler, fail context.CancelCauseFunc) *partitionBatches {
	return &partitionBatches{
		topic: topic, handler: handler, fail: fail,
		slots: make(chan struct{}, partitionWorkers), active: make(map[int32]*partitionBatch),
	}
}

func (b *partitionBatches) dispatch(ctx context.Context, client partitionClient, fetches kgo.Fetches) {
	records := make(map[int32][]*kgo.Record)
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) > 0 {
			records[p.Partition] = append(records[p.Partition], p.Records...)
		}
	})
	for partition, batch := range records {
		b.start(ctx, client, partition, batch)
	}
}

func (b *partitionBatches) start(ctx context.Context, client partitionClient, partition int32, records []*kgo.Record) {
	b.mu.Lock()
	defer b.mu.Unlock()
	batchCtx, stop := context.WithCancelCause(ctx)
	batch := &partitionBatch{stop: stop, done: make(chan struct{})}
	b.active[partition] = batch
	assignment := map[string][]int32{b.topic: {partition}}
	client.PauseFetchPartitions(assignment)
	b.workers.Go(func() {
		defer close(batch.done)
		defer stop(nil)
		if err := b.process(batchCtx, client, records); err != nil {
			b.fail(err)
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		delete(b.active, partition)
		client.ResumeFetchPartitions(assignment)
	})
}

func (b *partitionBatches) process(ctx context.Context, client partitionClient, records []*kgo.Record) error {
	select {
	case b.slots <- struct{}{}:
		defer func() { <-b.slots }()
	case <-ctx.Done():
		return nil
	}

	var offset *kgo.Record
	var processingErr error
	for _, record := range records {
		if ctx.Err() != nil {
			break
		}
		if err := b.handler.Handle(context.WithoutCancel(ctx), record); err != nil {
			processingErr = fmt.Errorf("process command at partition %d offset %d: %w", record.Partition, record.Offset, err)
			break
		}
		offset = record
	}
	if offset == nil || errors.Is(context.Cause(ctx), errPartitionLost) {
		return processingErr
	}
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), brokerTimeout)
	defer cancel()
	if err := client.CommitRecords(commitCtx, offset); err != nil {
		return errors.Join(processingErr, fmt.Errorf("commit command offset for partition %d: %w", offset.Partition, err))
	}
	return processingErr
}

func (b *partitionBatches) revoked(_ context.Context, _ *kgo.Client, assignment map[string][]int32) {
	b.stopPartitions(assignment[b.topic], nil)
}

func (b *partitionBatches) lost(_ context.Context, _ *kgo.Client, assignment map[string][]int32) {
	b.stopPartitions(assignment[b.topic], errPartitionLost)
}

func (b *partitionBatches) stopPartitions(partitions []int32, cause error) {
	b.mu.Lock()
	stopped := make([]<-chan struct{}, 0, len(partitions))
	for _, partition := range partitions {
		if batch := b.active[partition]; batch != nil {
			batch.stop(cause)
			stopped = append(stopped, batch.done)
		}
	}
	b.mu.Unlock()
	for _, done := range stopped {
		<-done
	}
}
