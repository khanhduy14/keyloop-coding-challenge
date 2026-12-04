// Package store implements scheduling.Store on PostgreSQL with pgx. It owns
// SQL, transactions, savepoints, migrations, and the translation of database
// errors into scheduling's typed conflicts and sentinel errors.
package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"scheduler/internal/scheduling"
	"scheduler/migrations"
)

// Store is the PostgreSQL implementation of scheduling.Store.
type Store struct {
	pool *pgxpool.Pool
	locs sync.Map // timezone name -> *time.Location
}

var _ scheduling.Store = (*Store)(nil)

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Connect builds a pool with OpenTelemetry query tracing. It does not wait for
// the database; call WaitReady for that.
func Connect(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	cfg.ConnConfig.Tracer = otelpgx.NewTracer()
	return pgxpool.NewWithConfig(ctx, cfg)
}

// WaitReady pings until the database answers or timeout elapses, so the API
// survives starting slightly before PostgreSQL.
func WaitReady(ctx context.Context, pool *pgxpool.Pool, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		err := pool.Ping(ctx)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("database not ready after %s: %w", timeout, err)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// Migrate applies embedded migrations. Goose's Postgres session lock makes
// concurrent replicas wait instead of applying the same migration twice.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	db := stdlib.OpenDBFromPool(pool)
	defer func() { _ = db.Close() }() // releases the wrapper only; the pool stays open
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return err
	}
	p, err := goose.NewProvider(goose.DialectPostgres, db, migrations.FS, goose.WithSessionLocker(locker))
	if err != nil {
		return err
	}
	if _, err := p.Up(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	return nil
}

func (s *Store) location(name string) (*time.Location, error) {
	if v, ok := s.locs.Load(name); ok {
		return v.(*time.Location), nil
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		return nil, fmt.Errorf("dealership timezone %q: %w", name, err)
	}
	s.locs.Store(name, loc)
	return loc, nil
}

// SQLSTATE codes this package interprets.
const (
	sqlstateExclusionViolation = "23P01"
	sqlstateUniqueViolation    = "23505"
	sqlstateQueryCanceled      = "57014" // raised by statement_timeout
	sqlstateDeadlockDetected   = "40P01" // should not happen given resourceLocks; retryable if it does
)

// classify maps driver errors to scheduling's sentinels: a missing row to
// ErrNotFound, and failures a client may retry to ErrUnavailable.
func classify(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return scheduling.ErrNotFound
	}
	var pgErr *pgconn.PgError
	var connErr *pgconn.ConnectError
	switch {
	case errors.As(err, &pgErr) && (pgErr.Code == sqlstateQueryCanceled || pgErr.Code == sqlstateDeadlockDetected),
		errors.As(err, &connErr),
		errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%w: %w", scheduling.ErrUnavailable, err)
	}
	return err
}

// conflictOf names the constraint behind a lost insert race.
func conflictOf(err error) (scheduling.Conflict, bool) {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return scheduling.NoConflict, false
	}
	switch {
	case pgErr.Code == sqlstateExclusionViolation && pgErr.ConstraintName == "appointments_technician_overlap":
		return scheduling.ConflictTechnician, true
	case pgErr.Code == sqlstateExclusionViolation && pgErr.ConstraintName == "appointments_bay_overlap":
		return scheduling.ConflictBay, true
	case pgErr.Code == sqlstateExclusionViolation && pgErr.ConstraintName == "appointments_vehicle_overlap":
		return scheduling.ConflictVehicle, true
	case pgErr.Code == sqlstateUniqueViolation && pgErr.ConstraintName == "appointments_idempotency_key_uniq":
		return scheduling.ConflictIdempotencyKey, true
	}
	return scheduling.NoConflict, false
}
