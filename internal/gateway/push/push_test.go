package push

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/saifullinartem/saifullin_golang/internal/config"
	pushv1 "github.com/saifullinartem/saifullin_golang/internal/generated/push/v1"
	"github.com/saifullinartem/saifullin_golang/internal/grpc/interceptor"
)

type pushServer struct {
	pushv1.UnimplementedPushServiceServer
	send func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
}

func (s pushServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return s.send(ctx, req)
}

func gatewayFor(t *testing.T, timeout time.Duration, send pushServer) (*Gateway, *sdktrace.TracerProvider) {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pushv1.RegisterPushServiceServer(server, send)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() { server.Stop(); <-done })
	tp := sdktrace.NewTracerProvider()
	rec, err := interceptor.New(noop.NewMeterProvider().Meter("test"), tp.Tracer("test"), slog.New(slog.NewTextHandler(io.Discard, nil)), "rpc.client.duration")
	if err != nil {
		t.Fatal(err)
	}
	gateway, err := New(listener.Addr().String(), timeout, rec.ClientUnary, config.Resilience{RPS: 10, Burst: 4, Failures: 5}, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := gateway.Close(); err != nil {
			t.Error(err)
		}
	})
	return gateway, tp
}

func TestGatewayRequestPosition(t *testing.T) {
	type request struct {
		body        *pushv1.SendPushRequest
		traceparent []string
	}
	received := make(chan request, 2)
	gateway, tp := gatewayFor(t, time.Second, pushServer{send: func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		received <- request{req, md.Get("traceparent")}
		return &pushv1.SendPushResponse{MessageId: uuid.NewString()}, nil
	}})
	driverID, tripID := uuid.New(), uuid.New()
	ctx, span := tp.Tracer("test").Start(t.Context(), "worker")
	defer span.End()
	for range 2 {
		if err := gateway.RequestPosition(ctx, driverID, tripID); err != nil {
			t.Fatal(err)
		}
		r := <-received
		if _, err := uuid.Parse(r.body.GetRequestId()); err != nil {
			t.Fatal(err)
		}
		if r.body.GetRecipientId() != driverID.String() || r.body.GetKind() != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION || r.body.GetData()["trip_id"] != tripID.String() {
			t.Fatalf("unexpected Push request: %v", r.body)
		}
		if len(r.traceparent) != 1 || len(r.traceparent[0]) != 55 || r.traceparent[0][3:35] != span.SpanContext().TraceID().String() {
			t.Fatalf("unexpected traceparent: %v", r.traceparent)
		}
	}
}

func TestGatewayDistinguishesRPCFailures(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			gateway, _ := gatewayFor(t, time.Second, pushServer{send: func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				return nil, status.Error(code, "Push Service unavailable for test")
			}})
			if err := gateway.RequestPosition(t.Context(), uuid.New(), uuid.New()); status.Code(err) != code {
				t.Fatalf("want %s, got %v", code, err)
			}
		})
	}
}

func TestGatewayDeadline(t *testing.T) {
	gateway, _ := gatewayFor(t, 50*time.Millisecond, pushServer{send: func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}})
	if err := gateway.RequestPosition(t.Context(), uuid.New(), uuid.New()); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("want DeadlineExceeded, got %v", err)
	}
}
