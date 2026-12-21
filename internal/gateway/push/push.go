package push

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/saifullinartem/saifullin_golang/internal/config"
	pushv1 "github.com/saifullinartem/saifullin_golang/internal/generated/push/v1"
	"github.com/saifullinartem/saifullin_golang/internal/infra/retry"
)

type Gateway struct {
	guard   *guard
	conn    *grpc.ClientConn
	client  pushv1.PushServiceClient
	timeout time.Duration
}

func New(address string, timeout time.Duration, intercept grpc.UnaryClientInterceptor, cfg config.Resilience, m metric.Meter) (*Gateway, error) {
	g, err := newGuard(cfg, m)
	if err != nil {
		return nil, fmt.Errorf("push metrics: %w", err)
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(intercept))
	if err != nil {
		return nil, fmt.Errorf("connect Push Service: %w", err)
	}
	return &Gateway{guard: g, conn: conn, client: pushv1.NewPushServiceClient(conn), timeout: timeout}, nil
}

func (g *Gateway) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	req := &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	}
	err := g.guard.cfg.Retry.Do(ctx, func(ctx context.Context) (retry.Decision, error) {
		gen, err := g.guard.allow(ctx)
		if err != nil {
			return retry.Decision{}, err
		}
		var header, trailer metadata.MD
		_, err = g.client.SendPush(ctx, req, grpc.Header(&header), grpc.Trailer(&trailer))
		d := classify(status.Code(err), metadata.Join(header, trailer))
		if !g.guard.done(ctx, gen, d.Retry, err == nil) {
			d.Retry = false
		}
		return d, err
	})
	if err != nil {
		return fmt.Errorf("request position push: %w", err)
	}
	return nil
}

func (g *Gateway) Close() error { return g.conn.Close() }

func classify(code codes.Code, md metadata.MD) retry.Decision {
	switch code {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Internal:
		return retry.Decision{Retry: true}
	case codes.ResourceExhausted:
		d := retry.Decision{Retry: true}
		for _, v := range md.Get("retry-after") {
			if n, err := strconv.ParseUint(v, 10, 32); err == nil {
				delay := time.Duration(n) * time.Second
				d.After = &delay
				break
			}
			if at, err := http.ParseTime(v); err == nil {
				delay := max(time.Duration(0), time.Until(at))
				d.After = &delay
				break
			}
		}
		return d
	default:
		return retry.Decision{}
	}
}
