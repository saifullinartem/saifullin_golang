package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type handlerFunc func(context.Context, *kgo.Record) error

func (f handlerFunc) Handle(ctx context.Context, r *kgo.Record) error { return f(ctx, r) }

type testPartitionClient struct {
	commit  func(context.Context, ...*kgo.Record) error
	resumed chan int32
}

func (c testPartitionClient) CommitRecords(ctx context.Context, records ...*kgo.Record) error {
	return c.commit(ctx, records...)
}

func (testPartitionClient) PauseFetchPartitions(map[string][]int32) map[string][]int32 {
	return nil
}

func (c testPartitionClient) ResumeFetchPartitions(partitions map[string][]int32) {
	c.resumed <- partitions["commands"][0]
}

func fetches(partitions ...[]*kgo.Record) kgo.Fetches {
	p := make([]kgo.FetchPartition, 0, len(partitions))
	for _, records := range partitions {
		p = append(p, kgo.FetchPartition{Partition: records[0].Partition, Records: records})
	}
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "commands", Partitions: p}}}}
}

func TestConsumerCommitsOnlyHandledOffsets(t *testing.T) {
	dlqErr := errors.New("DLQ write not acknowledged")
	p := []*kgo.Record{{Partition: 0, Offset: 9}, {Partition: 0, Offset: 10}, {Partition: 0, Offset: 11}}
	batches := newPartitionBatches("commands", handlerFunc(func(_ context.Context, r *kgo.Record) error {
		switch r {
		case p[1]:
			return dlqErr
		case p[2]:
			t.Error("processed a later offset after the failed DLQ write")
		}
		return nil
	}), nil)
	var committed bool
	client := testPartitionClient{commit: func(_ context.Context, records ...*kgo.Record) error {
		committed = len(records) == 1 && records[0] == p[0]
		return nil
	}}
	if err := batches.process(t.Context(), client, p); !errors.Is(err, dlqErr) || !committed {
		t.Fatalf("committed=%v err=%v", committed, err)
	}
}

func TestConsumerDrainsCurrentRecordOnShutdown(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	p := []*kgo.Record{{Partition: 0, Offset: 8}, {Partition: 0, Offset: 9}}
	batches := newPartitionBatches("commands", handlerFunc(func(recordCtx context.Context, record *kgo.Record) error {
		if record != p[0] {
			t.Error("started another command during shutdown")
		}
		stop()
		return recordCtx.Err()
	}), nil)
	var committed bool
	client := testPartitionClient{commit: func(ctx context.Context, records ...*kgo.Record) error {
		committed = len(records) == 1 && records[0] == p[0]
		return ctx.Err()
	}}
	if err := batches.process(ctx, client, p); err != nil || !committed {
		t.Fatalf("in-flight record was not committed: committed=%v err=%v", committed, err)
	}
}

func TestFastPartitionResumesWhileSlowPartitionIsBusy(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ctx, fail := context.WithCancelCause(ctx)
	defer fail(nil)
	slow := &kgo.Record{Partition: 0, Offset: 9}
	first := &kgo.Record{Partition: 1, Offset: 24}
	next := &kgo.Record{Partition: 1, Offset: 25}
	slowStarted, unblock := make(chan struct{}), make(chan struct{})
	batches := newPartitionBatches("commands", handlerFunc(func(_ context.Context, record *kgo.Record) error {
		if record == slow {
			close(slowStarted)
			<-unblock
		}
		return nil
	}), fail)
	defer func() {
		close(unblock)
		batches.workers.Wait()
	}()
	committed := make(chan *kgo.Record, 3)
	client := testPartitionClient{resumed: make(chan int32, 3), commit: func(_ context.Context, records ...*kgo.Record) error {
		committed <- records[0]
		return nil
	}}
	batches.dispatch(ctx, client, fetches([]*kgo.Record{slow}, []*kgo.Record{first}))
	select {
	case <-slowStarted:
	case <-ctx.Done():
		t.Fatal(context.Cause(ctx))
	}
	for i, want := range []*kgo.Record{first, next} {
		if i == 1 {
			batches.dispatch(ctx, client, fetches([]*kgo.Record{next}))
		}
		select {
		case got := <-committed:
			if got != want {
				t.Fatalf("committed offset %d, want %d", got.Offset, want.Offset)
			}
		case <-ctx.Done():
			t.Fatal("fast partition could not commit while slow partition was blocked")
		}
		select {
		case partition := <-client.resumed:
			if partition != want.Partition {
				t.Fatalf("resumed partition %d, want %d", partition, want.Partition)
			}
		case <-ctx.Done():
			t.Fatal("fast partition did not resume")
		}
	}
}

func TestConsumerDoesNotCommitAfterLosingPartition(t *testing.T) {
	ctx, stop := context.WithCancelCause(t.Context())
	defer stop(nil)
	batches := newPartitionBatches("commands", handlerFunc(func(context.Context, *kgo.Record) error {
		stop(errPartitionLost)
		return nil
	}), nil)
	client := testPartitionClient{commit: func(context.Context, ...*kgo.Record) error {
		t.Error("committed an offset after losing the partition")
		return nil
	}}
	if err := batches.process(ctx, client, []*kgo.Record{{Partition: 0, Offset: 8}}); err != nil {
		t.Fatal(err)
	}
}
