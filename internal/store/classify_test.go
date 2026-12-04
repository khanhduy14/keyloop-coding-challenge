package store

import (
	"context"
	"errors"
	"testing"
	"unsafe"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"scheduler/internal/scheduling"
)

// connectError is a *pgconn.ConnectError whose Error method can run.
// classify formats the error with %w, and ConnectError.Error dereferences the
// unexported cause. A zero value panics there. The field is not settable from
// this package, so the test writes it through the matching layout.
func connectError() error {
	ce := &pgconn.ConnectError{Config: &pgconn.Config{User: "postgres", Database: "scheduler"}}
	type layout struct {
		Config *pgconn.Config
		err    error
	}
	(*layout)(unsafe.Pointer(ce)).err = errors.New("connection refused")
	return ce
}

func TestClassify(t *testing.T) {
	plain := errors.New("boom")
	exclusion := &pgconn.PgError{Code: "23P01", ConstraintName: "appointments_other"}
	cases := []struct {
		name    string
		err     error
		want    error
		samePtr bool
	}{
		{"query canceled", &pgconn.PgError{Code: "57014"}, scheduling.ErrUnavailable, false},
		{"deadlock", &pgconn.PgError{Code: "40P01"}, scheduling.ErrUnavailable, false},
		{"connect", connectError(), scheduling.ErrUnavailable, false},
		{"deadline", context.DeadlineExceeded, scheduling.ErrUnavailable, false},
		{"no rows", pgx.ErrNoRows, scheduling.ErrNotFound, false},
		{"plain", plain, plain, true},
		{"other exclusion", exclusion, exclusion, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := classify(c.err)
			if c.samePtr {
				// Mutual errors.Is: a wrap satisfies the first call and fails the second.
				if !errors.Is(got, c.err) || !errors.Is(c.err, got) {
					t.Fatalf("classify() = %v, want the same error", got)
				}
				if errors.Is(got, scheduling.ErrUnavailable) {
					t.Fatal("error must pass through, not ErrUnavailable")
				}
				return
			}
			if !errors.Is(got, c.want) {
				t.Fatalf("classify() = %v, want errors.Is %v", got, c.want)
			}
		})
	}
}
