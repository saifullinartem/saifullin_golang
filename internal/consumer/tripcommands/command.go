package tripcommands

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"

	"github.com/saifullinartem/saifullin_golang/internal/domain/trip"
	"github.com/saifullinartem/saifullin_golang/internal/model"
)

const (
	reasonInvalidJSON    = "invalid_json"
	reasonInvalidCommand = "invalid_command"
)

type point struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

func (p point) coordinates(field string) (model.Coordinates, error) {
	if p.Latitude == nil || p.Longitude == nil {
		return model.Coordinates{}, &trip.ValidationError{Field: field, Reason: "latitude and longitude are required"}
	}
	return model.Coordinates{Latitude: *p.Latitude, Longitude: *p.Longitude}, nil
}

type createTripCommand struct {
	ID       uuid.UUID `json:"command_id"`
	UserID   uuid.UUID `json:"user_id"`
	DriverID uuid.UUID `json:"driver_id"`
	Start    point     `json:"start_point"`
	End      point     `json:"end_point"`
	Price    *int64    `json:"price"`
	IssuedAt time.Time `json:"issued_at"`
}

func (c createTripCommand) input() (model.CreateInput, error) {
	if c.ID == uuid.Nil {
		return model.CreateInput{}, &trip.ValidationError{Field: "command_id", Reason: "must be a non-zero UUID"}
	}
	if _, zoneOffset := c.IssuedAt.Zone(); c.IssuedAt.IsZero() || zoneOffset != 0 {
		return model.CreateInput{}, &trip.ValidationError{Field: "issued_at", Reason: "must be an RFC3339 timestamp in UTC"}
	}
	if c.Price == nil {
		return model.CreateInput{}, &trip.ValidationError{Field: "price", Reason: "is required"}
	}
	start, err := c.Start.coordinates("start_point")
	if err != nil {
		return model.CreateInput{}, err
	}
	end, err := c.End.coordinates("end_point")
	if err != nil {
		return model.CreateInput{}, err
	}
	return model.CreateInput{UserID: c.UserID, DriverID: c.DriverID, StartPoint: start, EndPoint: end, Price: *c.Price}, nil
}

func decode(value []byte) (uuid.UUID, model.CreateInput, string, error) {
	var command createTripCommand
	if err := json.Unmarshal(value, &command); err != nil {
		return uuid.Nil, model.CreateInput{}, reasonInvalidJSON, err
	}
	input, err := command.input()
	return command.ID, input, reasonInvalidCommand, err
}
