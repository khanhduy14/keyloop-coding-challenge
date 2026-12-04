// Package testdb provides a migrated PostgreSQL for integration tests: a
// testcontainers PostgreSQL 16 by default, or TEST_DATABASE_URL when set. It
// is imported only from _test.go files.
package testdb

import (
	"context"
	"flag"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"scheduler/internal/store"
)

// Main is a TestMain body for packages with integration tests:
//
//	func TestMain(m *testing.M) { testdb.Main(m, &pool) }
//
// With -short the database is not started and *pool stays nil; integration
// tests call RequireDB, which skips them. Unit tests in the package still run.
func Main(m *testing.M, pool **pgxpool.Pool) {
	flag.Parse()
	if testing.Short() {
		os.Exit(m.Run())
	}
	ctx := context.Background()
	p, cleanup, err := start(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "testdb: %v\n(start Docker, set TEST_DATABASE_URL, or run with -short to skip integration tests)\n", err)
		os.Exit(1)
	}
	*pool = p
	code := m.Run()
	cleanup()
	os.Exit(code)
}

// RequireDB skips the calling test when running with -short.
func RequireDB(t testing.TB, pool *pgxpool.Pool) {
	t.Helper()
	if pool == nil {
		t.Skip("integration test skipped in -short mode")
	}
}

func start(ctx context.Context) (*pgxpool.Pool, func(), error) {
	url := os.Getenv("TEST_DATABASE_URL")
	terminate := func() {}
	if url == "" {
		ctr, err := postgres.Run(ctx, "postgres:16-alpine",
			postgres.WithDatabase("scheduler_test"),
			postgres.WithUsername("postgres"),
			postgres.WithPassword("postgres"),
			postgres.BasicWaitStrategies(),
		)
		if err != nil {
			return nil, nil, fmt.Errorf("start postgres container: %w", err)
		}
		terminate = func() { _ = testcontainers.TerminateContainer(ctr) }
		if url, err = ctr.ConnectionString(ctx, "sslmode=disable"); err != nil {
			terminate()
			return nil, nil, err
		}
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		terminate()
		return nil, nil, err
	}
	// Concurrency tests open many simultaneous transactions.
	cfg.MaxConns = 60
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		terminate()
		return nil, nil, err
	}
	if err := store.WaitReady(ctx, pool, 30*time.Second); err != nil {
		pool.Close()
		terminate()
		return nil, nil, err
	}
	if err := store.Migrate(ctx, pool); err != nil {
		pool.Close()
		terminate()
		return nil, nil, err
	}
	return pool, func() { pool.Close(); terminate() }, nil
}

// Reset empties every table. Integration tests in one package share a
// database, so they call Reset first and do not use t.Parallel.
func Reset(t testing.TB, pool *pgxpool.Pool) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `
		TRUNCATE appointments, technician_time_off, technician_shifts, technician_certifications,
		         technicians, service_bays, service_types, bay_types, dealership_hours,
		         vehicles, customers, dealerships CASCADE`)
	if err != nil {
		t.Fatalf("reset database: %v", err)
	}
}
