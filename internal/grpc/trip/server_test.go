package trip_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/saifullinartem/saifullin_golang/internal/domain/trip"
	tripv1 "github.com/saifullinartem/saifullin_golang/internal/generated/trip/v1"
	"github.com/saifullinartem/saifullin_golang/internal/grpc/interceptor"
	grpctrip "github.com/saifullinartem/saifullin_golang/internal/grpc/trip"
	"github.com/saifullinartem/saifullin_golang/internal/model"
	"github.com/saifullinartem/saifullin_golang/internal/positionsub"
)

//go:generate go tool mockgen -source server_test.go -destination mocks_test.go -package trip_test
type operations interface {
	Create(context.Context, model.CreateInput) (model.Trip, error)
	Get(context.Context, uuid.UUID) (model.Trip, error)
	Finish(context.Context, uuid.UUID) (model.Trip, error)
	Save(context.Context, model.PositionInput) (model.Position, error)
	List(context.Context, uuid.UUID) ([]model.Position, error)
}

var _ operations = (*Mockoperations)(nil)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func connect(t *testing.T) (tripv1.TripServiceClient, healthv1.HealthClient, *Mockoperations, *positionsub.Hub) {
	t.Helper()
	return connectWithLog(t, io.Discard)
}

func connectWithLog(t *testing.T, output io.Writer) (tripv1.TripServiceClient, healthv1.HealthClient, *Mockoperations, *positionsub.Hub) {
	t.Helper()
	rec, err := interceptor.New(noop.NewMeterProvider().Meter("test"), tracenoop.NewTracerProvider().Tracer("test"), slog.New(slog.NewTextHandler(output, nil)), "rpc.server.duration")
	if err != nil {
		t.Fatal(err)
	}
	usecase := NewMockoperations(gomock.NewController(t))
	hub := positionsub.New(1)
	server, _ := grpctrip.New(rec, usecase, usecase, usecase, usecase, hub)
	listener := bufconn.Listen(1 << 20)
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	t.Cleanup(func() { hub.Close(); server.Stop(); <-done })
	conn, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return tripv1.NewTripServiceClient(conn), healthv1.NewHealthClient(conn), usecase, hub
}

func TestUnaryMethods(t *testing.T) {
	client, health, usecase, _ := connect(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	id, user, driver := uuid.New(), uuid.New(), uuid.New()
	at := time.Now().UTC()
	point := model.Coordinates{Latitude: 1.5, Longitude: 2.5}
	pbPoint := &tripv1.Coordinates{Latitude: point.Latitude, Longitude: point.Longitude}
	input := model.CreateInput{UserID: user, DriverID: driver, StartPoint: point, EndPoint: point, Price: 100}
	posInput := model.PositionInput{TripID: id, Coordinates: point, RecordedAt: at}
	active := model.Trip{ID: id, UserID: user, DriverID: driver, StartPoint: point, EndPoint: point, Price: 100, Status: trip.Active, StartedAt: at}
	finished := active
	finished.Status, finished.FinishedAt = trip.Completed, &at
	position := model.Position{ID: 1, TripID: id, Coordinates: point, RecordedAt: at}

	methods := []struct {
		name   string
		expect func(error)
		invoke func(*testing.T, bool) error
	}{
		{"CreateTrip", func(err error) { usecase.EXPECT().Create(gomock.Any(), input).Return(active, err) }, func(t *testing.T, success bool) error {
			resp, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{UserId: user.String(), DriverId: driver.String(), StartPoint: pbPoint, EndPoint: pbPoint, Price: 100})
			if success && (resp.GetId() != id.String() || resp.GetPrice() != 100 || resp.GetStatus() != tripv1.TripStatus_TRIP_STATUS_ACTIVE) {
				t.Fatalf("unexpected trip: %v", resp)
			}
			return err
		}},
		{"GetTrip", func(err error) { usecase.EXPECT().Get(gomock.Any(), id).Return(active, err) }, func(t *testing.T, success bool) error {
			resp, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id.String()})
			if success && (resp.GetId() != id.String() || !resp.GetStartedAt().AsTime().Equal(at) || resp.GetFinishedAt() != nil) {
				t.Fatalf("unexpected trip: %v", resp)
			}
			return err
		}},
		{"FinishTrip", func(err error) { usecase.EXPECT().Finish(gomock.Any(), id).Return(finished, err) }, func(t *testing.T, success bool) error {
			resp, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id.String()})
			if success && (resp.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED || !resp.GetFinishedAt().AsTime().Equal(at)) {
				t.Fatalf("unexpected trip: %v", resp)
			}
			return err
		}},
		{"AddPosition", func(err error) { usecase.EXPECT().Save(gomock.Any(), posInput).Return(position, err) }, func(t *testing.T, success bool) error {
			resp, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: id.String(), Coordinates: pbPoint, RecordedAt: timestamppb.New(at)})
			if success && (resp.GetId() != position.ID || !resp.GetRecordedAt().AsTime().Equal(at)) {
				t.Fatalf("unexpected position: %v", resp)
			}
			return err
		}},
		{"ListPositions", func(err error) { usecase.EXPECT().List(gomock.Any(), id).Return([]model.Position{position}, err) }, func(t *testing.T, success bool) error {
			resp, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id.String(), From: timestamppb.New(at), To: timestamppb.New(at), Limit: 1})
			if success && (len(resp.GetPositions()) != 1 || resp.GetPositions()[0].GetTripId() != id.String()) {
				t.Fatalf("unexpected positions: %v", resp)
			}
			return err
		}},
	}
	failures := []struct {
		code codes.Code
		err  error
	}{
		{codes.OK, nil},
		{codes.InvalidArgument, &trip.ValidationError{Field: "test", Reason: "invalid"}},
		{codes.NotFound, trip.ErrTripNotFound},
		{codes.FailedPrecondition, trip.ErrTripCompleted},
		{codes.AlreadyExists, trip.ErrDriverBusy},
		{codes.Internal, errors.New("private database error")},
	}
	for _, method := range methods {
		for _, failure := range failures {
			t.Run(method.name+"/"+failure.code.String(), func(t *testing.T) {
				expected := failure.err
				if expected != nil {
					expected = fmt.Errorf("usecase: %w", expected)
				}
				method.expect(expected)
				err := method.invoke(t, expected == nil)
				if status.Code(err) != failure.code {
					t.Fatalf("expected %s, got %v", failure.code, err)
				}
				if failure.code == codes.Internal && status.Convert(err).Message() != "internal error" {
					t.Fatal(err)
				}
			})
		}
	}
	resp, err := health.Check(ctx, &healthv1.HealthCheckRequest{Service: tripv1.TripService_ServiceDesc.ServiceName})
	if err != nil || resp.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		t.Fatalf("health=%v err=%v", resp, err)
	}
}

func TestWatchPositions(t *testing.T) {
	client, _, usecase, hub := connect(t)
	id := uuid.New()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	usecase.EXPECT().Get(gomock.Any(), id).Return(model.Trip{ID: id, Status: trip.Active}, nil).Times(2)
	watch := func(ctx context.Context) grpc.ServerStreamingClient[tripv1.Position] {
		t.Helper()
		stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Header(); err != nil {
			t.Fatal(err)
		}
		return stream
	}
	watchCtx, disconnect := context.WithCancel(ctx)
	a, b := watch(watchCtx), watch(ctx)
	hub.Publish(model.Position{ID: 42, TripID: id})
	for _, stream := range []grpc.ServerStreamingClient[tripv1.Position]{a, b} {
		if pos, err := stream.Recv(); err != nil || pos.GetId() != 42 {
			t.Fatalf("position=%v err=%v", pos, err)
		}
	}
	disconnect()
	if _, err := a.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("disconnected stream: %v", err)
	}
	hub.Complete(id)
	if _, err := b.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("completed stream: %v", err)
	}
}

func TestPanicRecovery(t *testing.T) {
	client, _, usecase, _ := connect(t)
	id := uuid.New()
	usecase.EXPECT().Get(gomock.Any(), id).Do(func(context.Context, uuid.UUID) { panic("test") })
	_, err := client.GetTrip(t.Context(), &tripv1.GetTripRequest{TripId: id.String()})
	if status.Code(err) != codes.Internal {
		t.Fatalf("want Internal, got %v", err)
	}
}

func TestWatchPositionsDrainsBeforeFinish(t *testing.T) {
	client, _, usecase, hub := connect(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const attempts = 64
	usecase.EXPECT().Get(gomock.Any(), gomock.Any()).Return(model.Trip{Status: trip.Active}, nil).Times(attempts)
	for range attempts {
		id := uuid.New()
		stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Header(); err != nil {
			t.Fatal(err)
		}
		hub.Publish(model.Position{TripID: id, ID: 1})
		hub.Complete(id)
		position, err := stream.Recv()
		if err != nil || position.GetId() != 1 {
			t.Fatalf("saved position was not delivered before finish: position=%v err=%v", position, err)
		}
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("want EOF, got %v", err)
		}
	}
}

func TestInternalErrorCauseGoesToServerLog(t *testing.T) {
	var log bytes.Buffer
	client, _, usecase, _ := connectWithLog(t, &log)
	id := uuid.New()
	cause := errors.New("database connection lost")
	usecase.EXPECT().Get(gomock.Any(), id).Return(model.Trip{}, fmt.Errorf("load trip: %w", cause))
	_, err := client.GetTrip(t.Context(), &tripv1.GetTripRequest{TripId: id.String()})
	if status.Code(err) != codes.Internal || status.Convert(err).Message() != "internal error" {
		t.Fatalf("unexpected client error: %v", err)
	}
	if !strings.Contains(log.String(), cause.Error()) {
		t.Fatalf("original error missing from server log: %s", log.String())
	}
}
