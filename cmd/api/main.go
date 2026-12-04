// Command api runs the Unified Service Scheduler HTTP server.
//
// Startup order: config, logger, tracing, database (wait, then migrate),
// HTTP. SIGINT/SIGTERM stop accepting connections, drain in-flight requests
// for up to SHUTDOWN_TIMEOUT, then flush traces and close the pool.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	// The distroless runtime image has no zoneinfo; embed it so
	// time.LoadLocation works for every dealership timezone.
	_ "time/tzdata"

	"scheduler/internal/config"
	"scheduler/internal/httpapi"
	"scheduler/internal/observability"
	"scheduler/internal/scheduling"
	"scheduler/internal/store"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return err
	}
	log := observability.NewLogger(os.Stdout, cfg.LogLevel)
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := observability.SetupTracing(ctx, cfg.OTLPEndpoint, cfg.ServiceName)
	if err != nil {
		return fmt.Errorf("tracing: %w", err)
	}

	pool, err := store.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("database: %w", err)
	}
	defer pool.Close()
	// Compose starts the API once PostgreSQL is healthy, but other
	// orchestrators may not; wait rather than crash-loop.
	if err := store.WaitReady(ctx, pool, 30*time.Second); err != nil {
		return fmt.Errorf("database not ready: %w", err)
	}
	if err := store.Migrate(ctx, pool); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	metrics := observability.NewMetrics()
	metrics.RegisterPool(pool)
	svc := scheduling.NewService(store.New(pool), time.Now, metrics)

	srv := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: httpapi.NewHandler(httpapi.Deps{
			Service: svc, DB: pool, Logger: log, Metrics: metrics, RequestTimeout: 5 * time.Second,
		}),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() {
		log.Info("listening", "addr", cfg.HTTPAddr)
		serveErr <- srv.ListenAndServe()
	}()

	select {
	case err := <-serveErr:
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
	}

	log.Info("shutting down", "timeout", cfg.ShutdownTimeout.String())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	err = srv.Shutdown(shutdownCtx)
	if tErr := shutdownTracing(shutdownCtx); tErr != nil {
		log.Warn("trace flush failed", "error", tErr)
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("shutdown: %w", err)
	}
	return nil
}
