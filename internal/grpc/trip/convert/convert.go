package convert

import (
	"errors"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/saifullinartem/saifullin_golang/internal/domain/trip"
	tripv1 "github.com/saifullinartem/saifullin_golang/internal/generated/trip/v1"
	"github.com/saifullinartem/saifullin_golang/internal/model"
)

func Error(err error) error {
	var validation *trip.ValidationError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &validation):
		return status.Error(codes.InvalidArgument, validation.Error())
	case errors.Is(err, trip.ErrTripNotFound):
		return status.Error(codes.NotFound, trip.ErrTripNotFound.Error())
	case errors.Is(err, trip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, trip.ErrTripCompleted.Error())
	case errors.Is(err, trip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, trip.ErrDriverBusy.Error())
	default:
		return internalError{cause: err}
	}
}

type internalError struct{ cause error }

func (e internalError) Error() string { return "internal error" }
func (e internalError) Unwrap() error { return e.cause }
func (e internalError) GRPCStatus() *status.Status {
	return status.New(codes.Internal, e.Error())
}

func ID(field, value string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, &trip.ValidationError{Field: field, Reason: "must be a non-zero UUID", Cause: err}
	}
	return id, nil
}

func Coordinates(field string, p *tripv1.Coordinates) (model.Coordinates, error) {
	if p == nil {
		return model.Coordinates{}, &trip.ValidationError{Field: field, Reason: "is required"}
	}
	return model.Coordinates{Latitude: p.GetLatitude(), Longitude: p.GetLongitude()}, nil
}

func Time(field string, t *timestamppb.Timestamp) (time.Time, error) {
	if t == nil {
		return time.Time{}, nil
	}
	if err := t.CheckValid(); err != nil {
		return time.Time{}, &trip.ValidationError{Field: field, Reason: "must be a valid timestamp", Cause: err}
	}
	return t.AsTime(), nil
}

func timestamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func optionalTimestamp(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamp(*t)
}

func point(p model.Coordinates) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: p.Latitude, Longitude: p.Longitude}
}

func tripStatus(value string) tripv1.TripStatus {
	switch value {
	case trip.Active:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case trip.Completed:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}
}

func Trip(value model.Trip) *tripv1.Trip {
	return &tripv1.Trip{
		Id: value.ID.String(), UserId: value.UserID.String(), DriverId: value.DriverID.String(),
		StartPoint: point(value.StartPoint), EndPoint: point(value.EndPoint),
		Price: value.Price, Status: tripStatus(value.Status), StartedAt: timestamp(value.StartedAt),
		FinishedAt: optionalTimestamp(value.FinishedAt), LastPositionAt: optionalTimestamp(value.LastPositionAt),
	}
}

func Position(value model.Position) *tripv1.Position {
	return &tripv1.Position{
		Id: value.ID, TripId: value.TripID.String(), Coordinates: point(value.Coordinates),
		RecordedAt: timestamp(value.RecordedAt),
	}
}

func CreateInput(req *tripv1.CreateTripRequest) (model.CreateInput, error) {
	userID, err := ID("user_id", req.GetUserId())
	if err != nil {
		return model.CreateInput{}, err
	}
	driverID, err := ID("driver_id", req.GetDriverId())
	if err != nil {
		return model.CreateInput{}, err
	}
	start, err := Coordinates("start_point", req.GetStartPoint())
	if err != nil {
		return model.CreateInput{}, err
	}
	end, err := Coordinates("end_point", req.GetEndPoint())
	if err != nil {
		return model.CreateInput{}, err
	}
	return model.CreateInput{UserID: userID, DriverID: driverID, StartPoint: start, EndPoint: end, Price: req.GetPrice()}, nil
}

func PositionInput(req *tripv1.AddPositionRequest) (model.PositionInput, error) {
	id, err := ID("trip_id", req.GetTripId())
	if err != nil {
		return model.PositionInput{}, err
	}
	p, err := Coordinates("coordinates", req.GetCoordinates())
	if err != nil {
		return model.PositionInput{}, err
	}
	at, err := Time("recorded_at", req.GetRecordedAt())
	if err != nil {
		return model.PositionInput{}, err
	}
	return model.PositionInput{TripID: id, Coordinates: p, RecordedAt: at}, nil
}
