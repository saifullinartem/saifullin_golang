package positionsub

import (
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/saifullinartem/saifullin_golang/internal/model"
)

func TestSlowSubscriberDoesNotBlockOthers(t *testing.T) {
	hub := New(1)
	id := uuid.New()
	fast, unsubscribeFast := hub.Subscribe(t.Context(), id)
	defer unsubscribeFast()
	slow, unsubscribeSlow := hub.Subscribe(t.Context(), id)
	defer unsubscribeSlow()
	for n := int64(1); n <= 2; n++ {
		hub.Publish(model.Position{TripID: id, ID: n})
		select {
		case p := <-fast.Positions():
			if p.ID != n {
				t.Fatalf("received point %d, want %d", p.ID, n)
			}
		default:
			t.Fatal("fast subscriber did not receive a point")
		}
	}
	select {
	case <-slow.Done():
		if !errors.Is(slow.Cause(), ErrSlowSubscriber) {
			t.Fatal(slow.Cause())
		}
	default:
		t.Fatal("slow subscriber was not closed")
	}
	hub.Complete(id)
	select {
	case <-fast.Completed():
	default:
		t.Fatal("finish did not close the fast subscriber")
	}
	hub.Close()
	late, unsubscribe := hub.Subscribe(t.Context(), uuid.New())
	defer unsubscribe()
	select {
	case <-late.Done():
	default:
		t.Fatal("shutdown accepted a new subscriber")
	}
}
