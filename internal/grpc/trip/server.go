package trip

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/saifullinartem/saifullin_golang/internal/generated/trip/v1"
	"github.com/saifullinartem/saifullin_golang/internal/grpc/interceptor"
	"github.com/saifullinartem/saifullin_golang/internal/grpc/trip/addposition"
	"github.com/saifullinartem/saifullin_golang/internal/grpc/trip/create"
	"github.com/saifullinartem/saifullin_golang/internal/grpc/trip/finish"
	"github.com/saifullinartem/saifullin_golang/internal/grpc/trip/get"
	"github.com/saifullinartem/saifullin_golang/internal/grpc/trip/listpositions"
	"github.com/saifullinartem/saifullin_golang/internal/grpc/trip/watchpositions"
	"github.com/saifullinartem/saifullin_golang/internal/positionsub"
)

type PositionUsecase interface {
	addposition.Usecase
	listpositions.Usecase
}

type service struct {
	tripv1.UnimplementedTripServiceServer
	create create.Handler
	get    get.Handler
	finish finish.Handler
	add    addposition.Handler
	list   listpositions.Handler
	watch  watchpositions.Handler
}

func (s service) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.create.CreateTrip(ctx, req)
}

func (s service) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.get.GetTrip(ctx, req)
}

func (s service) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.finish.FinishTrip(ctx, req)
}

func (s service) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.add.AddPosition(ctx, req)
}

func (s service) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return s.list.ListPositions(ctx, req)
}

func (s service) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	return s.watch.WatchTripPositions(req, stream)
}

func New(rec *interceptor.Recorder, creator create.Usecase, getter get.Usecase, finisher finish.Usecase, positions PositionUsecase, hub *positionsub.Hub) (*grpc.Server, *health.Server) {
	server := grpc.NewServer(grpc.UnaryInterceptor(rec.ServerUnary), grpc.StreamInterceptor(rec.ServerStream))
	tripv1.RegisterTripServiceServer(server, service{
		create: create.New(creator), get: get.New(getter), finish: finish.New(finisher),
		add: addposition.New(positions), list: listpositions.New(positions),
		watch: watchpositions.New(getter, hub),
	})
	check := health.NewServer()
	check.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthv1.HealthCheckResponse_SERVING)
	healthv1.RegisterHealthServer(server, check)
	reflection.Register(server)
	return server, check
}
