package interceptor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type carrier metadata.MD

func (c carrier) Get(key string) string {
	for _, value := range metadata.MD(c).Get(key) {
		return value
	}
	return ""
}

func (c carrier) Set(key, value string) { metadata.MD(c).Set(key, value) }

func (c carrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for key := range c {
		keys = append(keys, key)
	}
	return keys
}

type Recorder struct {
	tracer   trace.Tracer
	duration metric.Float64Histogram
	logger   *slog.Logger
}

func New(meter metric.Meter, tracer trace.Tracer, logger *slog.Logger, name string) (*Recorder, error) {
	duration, err := meter.Float64Histogram(name, metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create %s histogram: %w", name, err)
	}
	return &Recorder{tracer: tracer, duration: duration, logger: logger}, nil
}

func (r *Recorder) ServerUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (_ any, err error) {
	ctx, finish := r.serverCall(ctx, info.FullMethod)
	defer finish(&err)
	return handler(ctx, req)
}

type streamContext struct {
	grpc.ServerStream
	ctx context.Context
}

func (s streamContext) Context() context.Context { return s.ctx }

func (r *Recorder) ServerStream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
	ctx, finish := r.serverCall(stream.Context(), info.FullMethod)
	defer finish(&err)
	return handler(srv, streamContext{ServerStream: stream, ctx: ctx})
}

func (r *Recorder) serverCall(ctx context.Context, method string) (context.Context, func(*error)) {
	md, _ := metadata.FromIncomingContext(ctx)
	ctx = propagation.TraceContext{}.Extract(ctx, carrier(md))
	ctx, span := r.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindServer))
	start := time.Now()
	return ctx, func(err *error) {
		var details []slog.Attr
		if failure := recover(); failure != nil {
			details = append(details, slog.Any("panic", failure), slog.String("stack", string(debug.Stack())))
			*err = status.Error(codes.Internal, "internal error")
		}
		r.record(ctx, span, method, start, *err)
		code := status.Code(*err)
		level := slog.LevelInfo
		if code == codes.Internal {
			level = slog.LevelError
			if cause := errors.Unwrap(*err); cause != nil {
				details = append(details, slog.Any("error", cause))
			}
		}
		details = append(details, slog.String("method", method), slog.String("grpc_code", code.String()), slog.Int64("duration_ms", time.Since(start).Milliseconds()))
		r.logger.LogAttrs(ctx, level, "gRPC request", details...)
	}
}

func (r *Recorder) ClientUnary(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	ctx, span := r.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindClient))
	start := time.Now()
	md, _ := metadata.FromOutgoingContext(ctx)
	if md == nil {
		md = metadata.MD{}
	}
	propagation.TraceContext{}.Inject(ctx, carrier(md))
	err := invoke(metadata.NewOutgoingContext(ctx, md), method, req, reply, conn, opts...)
	r.record(ctx, span, method, start, err)
	return err
}

func (r *Recorder) record(ctx context.Context, span trace.Span, method string, start time.Time, err error) {
	defer span.End()
	code := status.Code(err)
	attrs := []attribute.KeyValue{
		attribute.String("rpc.method", method),
		attribute.Int("rpc.grpc.status_code", int(code)),
	}
	span.SetAttributes(attrs...)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, code.String())
	}
	r.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attrs...))
}
