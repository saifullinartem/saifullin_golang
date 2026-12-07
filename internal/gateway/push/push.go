package push

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pushv1 "github.com/saifullinartem/saifullin_golang/internal/generated/push/v1"
)

type Gateway struct {
	conn    *grpc.ClientConn
	client  pushv1.PushServiceClient
	timeout time.Duration
}

func New(address string, timeout time.Duration, intercept grpc.UnaryClientInterceptor) (*Gateway, error) {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(intercept))
	if err != nil {
		return nil, fmt.Errorf("connect Push Service: %w", err)
	}
	return &Gateway{conn: conn, client: pushv1.NewPushServiceClient(conn), timeout: timeout}, nil
}

func (g *Gateway) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	_, err := g.client.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	})
	if err != nil {
		return fmt.Errorf("request position push: %w", err)
	}
	return nil
}

func (g *Gateway) Close() error { return g.conn.Close() }
