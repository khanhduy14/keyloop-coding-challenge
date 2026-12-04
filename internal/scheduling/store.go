package scheduling

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// Store is the persistence the scheduling service needs. Lookups return
// ErrNotFound for a missing row and wrap retryable infrastructure failures in
// ErrUnavailable.
type Store interface {
	FindByIdempotencyKey(ctx context.Context, key string) (Appointment, []byte, error)
	GetDealership(ctx context.Context, id uuid.UUID) (Dealership, error)
	GetServiceType(ctx context.Context, id uuid.UUID) (ServiceType, error)
	GetCustomer(ctx context.Context, id uuid.UUID) (Customer, error)
	GetVehicle(ctx context.Context, id uuid.UUID) (Vehicle, error)
	GetTechnician(ctx context.Context, id uuid.UUID) (Technician, error)
	IsCertified(ctx context.Context, technicianID, serviceTypeID uuid.UUID) (bool, error)
	VehicleHasOverlap(ctx context.Context, vehicleID uuid.UUID, w Interval) (bool, error)
	// LoadDay reads the snapshot for one date from a single consistent
	// database snapshot.
	LoadDay(ctx context.Context, d Dealership, st ServiceType, date Date) (DaySnapshot, error)
	// InTx runs fn in one READ COMMITTED transaction. fn returning nil commits;
	// an error rolls back and is returned unchanged.
	InTx(ctx context.Context, fn func(Tx) error) error
	GetAppointment(ctx context.Context, id uuid.UUID) (Appointment, error)
	ListAppointments(ctx context.Context, dealershipID uuid.UUID, day Interval, status *Status, limit int) ([]Appointment, error)
	// CancelAppointment is idempotent: an already-cancelled appointment is
	// returned unchanged.
	CancelAppointment(ctx context.Context, id uuid.UUID, at time.Time) (Appointment, error)
}

// Tx is the write side available inside InTx.
type Tx interface {
	// TryInsert writes one row inside a savepoint. A lost race is reported as
	// a Conflict with a nil error, and the savepoint is already rolled back.
	TryInsert(ctx context.Context, a NewAppointment) (uuid.UUID, Conflict, error)
}

// Conflict names the constraint that rejected an insert.
type Conflict int

const (
	NoConflict Conflict = iota
	ConflictTechnician
	ConflictBay
	ConflictVehicle
	ConflictIdempotencyKey
)

func (c Conflict) String() string {
	switch c {
	case ConflictTechnician:
		return "technician"
	case ConflictBay:
		return "bay"
	case ConflictVehicle:
		return "vehicle"
	case ConflictIdempotencyKey:
		return "idempotency_key"
	}
	return "none"
}

// Recorder receives business metrics. The observability package implements
// it; scheduling stays free of any metrics library.
type Recorder interface {
	BookingOutcome(code string)
	ConstraintConflict(kind string)
	BookingAttempts(n int)
	AvailabilityDuration(d time.Duration)
}

// NopRecorder discards metrics.
type NopRecorder struct{}

func (NopRecorder) BookingOutcome(string)              {}
func (NopRecorder) ConstraintConflict(string)          {}
func (NopRecorder) BookingAttempts(int)                {}
func (NopRecorder) AvailabilityDuration(time.Duration) {}
