package main

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
)

func stopGRPC(ctx context.Context, server *grpc.Server) error {
	done := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		server.Stop()
		return fmt.Errorf("gRPC graceful shutdown exceeded shutdown budget: %w", ctx.Err())
	}
}

func closeWithinContext(ctx context.Context, app closer) error {
	done := make(chan struct{})
	go func() {
		app.Close(ctx)
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("service cleanup exceeded shutdown budget: %w", ctx.Err())
	}
}
