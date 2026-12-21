package convert

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/saifullinartem/saifullin_golang/internal/domain/trip"
	tripv1 "github.com/saifullinartem/saifullin_golang/internal/generated/trip/v1"
	"github.com/saifullinartem/saifullin_golang/internal/model"
)

func TestConvertCreate(t *testing.T) {
	userID, driverID := uuid.New(), uuid.New()
	start := &tripv1.Coordinates{Latitude: -90, Longitude: -180}
	end := &tripv1.Coordinates{Latitude: 90, Longitude: 180}
	input, err := CreateInput(&tripv1.CreateTripRequest{UserId: userID.String(), DriverId: driverID.String(), StartPoint: start, EndPoint: end, Price: 1 << 40})
	if err != nil || input.UserID != userID || input.DriverID != driverID || input.StartPoint.Latitude != -90 || input.EndPoint.Longitude != 180 || input.Price != 1<<40 {
		t.Fatalf("input=%+v err=%v", input, err)
	}
	if _, err := CreateInput(nil); err == nil {
		t.Fatal("accepted nil create request")
	}
	if _, err := CreateInput(&tripv1.CreateTripRequest{UserId: userID.String(), DriverId: driverID.String()}); err == nil {
		t.Fatal("accepted missing coordinates")
	}
}

func TestConvertTripAndPositionTimes(t *testing.T) {
	var zero time.Time
	when := time.Now().UTC()
	id := uuid.New()
	got := Trip(model.Trip{ID: id, Status: trip.Completed, StartedAt: when, FinishedAt: &when, LastPositionAt: &zero})
	if got.GetId() != id.String() || got.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED || !got.GetStartedAt().AsTime().Equal(when) || !got.GetFinishedAt().AsTime().Equal(when) || got.GetLastPositionAt() != nil {
		t.Fatalf("unexpected trip: %v", got)
	}
	empty := Trip(model.Trip{})
	if empty.GetStartedAt() != nil || empty.GetFinishedAt() != nil || empty.GetStatus() != tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED {
		t.Fatalf("unexpected zero trip: %v", empty)
	}
	original := model.Position{TripID: id, Coordinates: model.Coordinates{Latitude: 20, Longitude: 10}, RecordedAt: when}
	pos := Position(original)
	req := &tripv1.AddPositionRequest{TripId: pos.GetTripId(), Coordinates: pos.GetCoordinates(), RecordedAt: pos.GetRecordedAt()}
	input, err := PositionInput(req)
	if err != nil || input.TripID != original.TripID || input.Coordinates != original.Coordinates || !input.RecordedAt.Equal(when) {
		t.Fatalf("input=%+v err=%v", input, err)
	}
	req.RecordedAt = nil
	if got, err := PositionInput(req); err != nil || !got.RecordedAt.IsZero() {
		t.Fatalf("nil timestamp: input=%+v err=%v", got, err)
	}
	req.RecordedAt = &timestamppb.Timestamp{Nanos: -1}
	if _, err := PositionInput(req); err == nil {
		t.Fatal("accepted malformed timestamp")
	}
	if Position(model.Position{}).GetRecordedAt() != nil {
		t.Fatal("zero timestamp encoded as present")
	}
}
