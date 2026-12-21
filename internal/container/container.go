package container

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"

	"github.com/saifullinartem/saifullin_golang/internal/config"
	"github.com/saifullinartem/saifullin_golang/internal/gateway/push"
	"github.com/saifullinartem/saifullin_golang/internal/grpc/interceptor"
	grpctrip "github.com/saifullinartem/saifullin_golang/internal/grpc/trip"
	transport "github.com/saifullinartem/saifullin_golang/internal/http"
	"github.com/saifullinartem/saifullin_golang/internal/http/middleware"
	httpcreate "github.com/saifullinartem/saifullin_golang/internal/http/trip/create"
	httpfinish "github.com/saifullinartem/saifullin_golang/internal/http/trip/finish"
	httpget "github.com/saifullinartem/saifullin_golang/internal/http/trip/get"
	httpposition "github.com/saifullinartem/saifullin_golang/internal/http/trip/position"
	"github.com/saifullinartem/saifullin_golang/internal/infra/kafka"
	"github.com/saifullinartem/saifullin_golang/internal/infra/postgres"
	"github.com/saifullinartem/saifullin_golang/internal/infra/postgres/transaction"
	"github.com/saifullinartem/saifullin_golang/internal/infra/telemetry"
	"github.com/saifullinartem/saifullin_golang/internal/positionsub"
	repository "github.com/saifullinartem/saifullin_golang/internal/repository/trip"
	"github.com/saifullinartem/saifullin_golang/internal/usecase/trip/create"
	"github.com/saifullinartem/saifullin_golang/internal/usecase/trip/finish"
	"github.com/saifullinartem/saifullin_golang/internal/usecase/trip/get"
	positionusecase "github.com/saifullinartem/saifullin_golang/internal/usecase/trip/position"
	"github.com/saifullinartem/saifullin_golang/internal/worker/outbox"
	"github.com/saifullinartem/saifullin_golang/internal/worker/positions"
)

type Container struct {
	Server         *http.Server
	GRPCServer     *grpc.Server
	Logger         *slog.Logger
	grpcHealth     *health.Server
	pool           *pgxpool.Pool
	telemetry      *telemetry.Providers
	stopBackground context.CancelFunc
	outboxDone     chan struct{}
	scannerDone    chan struct{}
	consumerDone   chan struct{}
	poolWorker     *positions.Pool
	pushGateway    *push.Gateway
	publisher      *kafka.Publisher
	positionHub    *positionsub.Hub
}

func New(ctx context.Context, cfg config.Config) (result *Container, err error) {
	logger := telemetry.Logger(os.Stdout, cfg.LogLevel, cfg.OTelServiceName)
	tel, err := telemetry.New(ctx, cfg)
	if err != nil {
		return nil, err
	}
	c := &Container{Logger: logger, telemetry: tel}
	appCtx := context.WithoutCancel(ctx)
	defer func() {
		if err != nil {
			c.Close(ctx)
		}
	}()
	pc, err := postgres.Config(cfg)
	if err != nil {
		return nil, err
	}
	tracer, err := postgres.NewTracer(tel.Traces, tel.Metrics)
	if err != nil {
		return nil, err
	}
	pc.ConnConfig.Tracer = tracer
	connectCtx, cancel := context.WithTimeout(ctx, cfg.DatabaseConnectTimeout)
	defer cancel()
	c.pool, err = pgxpool.NewWithConfig(connectCtx, pc)
	if err != nil {
		return nil, fmt.Errorf("open pool: %w", err)
	}
	if err = c.pool.Ping(connectCtx); err != nil {
		return nil, fmt.Errorf("ping database: %w", err)
	}
	repo := repository.NewRepository(c.pool, cfg.DatabaseQueryTimeout)
	history := repository.NewHistoryRepository(c.pool, cfg.DatabaseQueryTimeout)
	tx := transaction.NewTxManager(c.pool, cfg.DatabaseQueryTimeout)
	meter := tel.Metrics.Meter("tripgo/business")
	events, err := telemetry.NewEvents(meter)
	if err != nil {
		return nil, err
	}
	positionMetrics, err := telemetry.NewPositionMetrics(appCtx, meter)
	if err != nil {
		return nil, err
	}
	_, err = meter.Int64ObservableGauge("tripgo.trips.active", metric.WithInt64Callback(func(ctx context.Context, o metric.Int64Observer) error {
		queryCtx, cancelQuery := context.WithTimeout(ctx, cfg.DatabaseQueryTimeout)
		defer cancelQuery()
		count, queryErr := repo.CountActive(queryCtx)
		if queryErr != nil {
			return fmt.Errorf("count active trips: %w", queryErr)
		}
		o.Observe(count)
		return nil
	}))
	if err != nil {
		return nil, fmt.Errorf("active trips gauge: %w", err)
	}
	clock := telemetry.Clock{}
	rpcMeter := tel.Metrics.Meter("tripgo/grpc")
	rpcTracer := tel.Traces.Tracer("tripgo/grpc")
	clientRPC, err := interceptor.New(rpcMeter, rpcTracer, logger, "rpc.client.duration")
	if err != nil {
		return nil, err
	}
	serverRPC, err := interceptor.New(rpcMeter, rpcTracer, logger, "rpc.server.duration")
	if err != nil {
		return nil, err
	}
	pushGateway, err := push.New(cfg.PushGRPCAddr, cfg.PushRequestTimeout, clientRPC.ClientUnary, cfg.Resilience, rpcMeter)
	if err != nil {
		return nil, err
	}
	c.pushGateway = pushGateway
	createUC := create.New(repo, history, tx, clock, events, logger)
	tripEvents, consumer, err := c.messaging(cfg, create.NewCommand(createUC, repo))
	if err != nil {
		return nil, err
	}
	batchTimeout := cfg.DatabaseQueryTimeout + time.Duration(cfg.Batch)*(cfg.PublishTimeout+cfg.DatabaseQueryTimeout)
	relay, err := outbox.New(repo, transaction.NewTxManager(c.pool, batchTimeout), tripEvents, cfg.Resilience, meter, logger)
	if err != nil {
		return nil, fmt.Errorf("configure outbox: %w", err)
	}
	getUC := get.New(repo)
	c.positionHub = positionsub.New(16)
	workerPool := positions.New(cfg.PositionWorkers, cfg.PositionQueueSize, cfg.PushRequestTimeout, pushGateway, logger, positionMetrics)
	workerPool.SetTracer(tel.Traces.Tracer("tripgo/positions"))
	updates := &tripUpdates{
		Usecase: positionusecase.New(repo, tx, positionMetrics),
		finish:  finish.New(repo, history, tx, clock, events, logger),
		hub:     c.positionHub, pool: workerPool,
	}
	handler := transport.New(httpcreate.New(createUC), httpget.New(getUC), httpfinish.New(updates), c.pool, cfg.DatabaseQueryTimeout, httpposition.New(updates))
	router := transport.NewRouter(handler)
	mw, err := middleware.New(logger, tel.Traces, tel.Metrics, router)
	if err != nil {
		return nil, err
	}
	c.Server = &http.Server{Addr: cfg.HTTPAddr, Handler: mw.Wrap(router), ReadTimeout: cfg.HTTPReadTimeout, ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout, WriteTimeout: cfg.HTTPWriteTimeout, IdleTimeout: cfg.HTTPIdleTimeout}
	c.GRPCServer, c.grpcHealth = grpctrip.New(serverRPC, createUC, getUC, updates, updates, c.positionHub)
	c.startBackground(appCtx, positions.NewScanner(repo, workerPool, cfg.PositionCheckInterval, cfg.PositionStaleAfter, logger, cfg.PositionScanBatchSize), workerPool, consumer, relay)
	return c, nil
}

func (c *Container) startBackground(appCtx context.Context, scanner *positions.Scanner, pool *positions.Pool, consumer *kafka.Consumer, relay *outbox.Worker) {
	ctx, stop := context.WithCancel(appCtx)
	c.stopBackground, c.poolWorker = stop, pool
	pool.Start(appCtx)
	scanner.SetTracer(c.telemetry.Traces.Tracer("tripgo/positions"))
	c.scannerDone, c.consumerDone = make(chan struct{}), make(chan struct{})
	go func() {
		defer close(c.scannerDone)
		scanner.Run(ctx)
	}()
	c.outboxDone = make(chan struct{})
	go func() { defer close(c.outboxDone); relay.Run(ctx) }()
	go c.runConsumer(ctx, consumer)
}

func (c *Container) DrainTransports() {
	if c.positionHub != nil {
		c.positionHub.Close()
	}
	if c.grpcHealth != nil {
		c.grpcHealth.Shutdown()
	}
}

func (c *Container) Close(ctx context.Context) {
	if c.stopBackground != nil {
		c.stopBackground()
	}
	if c.scannerDone != nil {
		<-c.scannerDone
		<-c.consumerDone
		<-c.outboxDone
	}
	if c.poolWorker != nil {
		if err := c.poolWorker.Stop(ctx); err != nil {
			c.Logger.WarnContext(ctx, "position workers shutdown incomplete", "error", err)
		}
	}
	if c.pushGateway != nil {
		if err := c.pushGateway.Close(); err != nil {
			c.Logger.WarnContext(ctx, "close Push Service connection", "error", err)
		}
	}
	if c.publisher != nil {
		c.publisher.Close()
	}
	if err := c.telemetry.Shutdown(ctx); err != nil {
		c.Logger.WarnContext(ctx, "telemetry shutdown incomplete", "error", err)
	}
	if c.pool != nil {
		c.pool.Close()
	}
}

func LogError(ctx context.Context, err error) {
	telemetry.Logger(os.Stdout, "error", "trip-service").ErrorContext(ctx, "trip service stopped", "error", err)
}
