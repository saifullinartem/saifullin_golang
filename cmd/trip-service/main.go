package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	"github.com/saifullinartem/saifullin_golang/internal/config"
	"github.com/saifullinartem/saifullin_golang/internal/container"
)

func main() {
	if err := run(); err != nil {
		container.LogError(context.Background(), err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	listener, err := (&net.ListenConfig{}).Listen(signals, "tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}
	defer listener.Close()
	app, err := container.New(signals, cfg)
	if err != nil {
		return err
	}
	server := app.Server
	serverErrors := make(chan error, 2)
	go func() {
		app.Logger.Info("HTTP server listening", "address", cfg.HTTPAddr)
		serverErrors <- server.ListenAndServe()
	}()
	go func() {
		app.Logger.Info("gRPC server listening", "address", cfg.GRPCAddr)
		serverErrors <- app.GRPCServer.Serve(listener)
	}()

	var serveErr error
	select {
	case serveErr = <-serverErrors:
		if errors.Is(serveErr, http.ErrServerClosed) || errors.Is(serveErr, grpc.ErrServerStopped) {
			serveErr = nil
		}
	case <-signals.Done():
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	app.DrainTransports()
	grpcErrors := make(chan error, 1)
	go func() { grpcErrors <- stopGRPC(ctx, app.GRPCServer) }()
	shutdownErr := server.Shutdown(ctx)
	if shutdownErr != nil {
		shutdownErr = errors.Join(fmt.Errorf("HTTP shutdown did not complete within SHUTDOWN_TIMEOUT: %w", shutdownErr), server.Close())
	}
	grpcErr := <-grpcErrors
	closeErr := closeWithinContext(ctx, app)
	if err := errors.Join(serveErr, shutdownErr, grpcErr, closeErr); err != nil {
		return err
	}
	app.Logger.Info("service stopped")
	return nil
}
