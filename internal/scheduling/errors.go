package scheduling

import (
	"errors"
	"fmt"
	"time"
)

// Code is a stable, client-facing reason for a rejected request.
type Code string

const (
	CodeNotFound               Code = "NOT_FOUND"
	CodeStartInPast            Code = "START_IN_PAST"
	CodeOutsideOpeningHours    Code = "OUTSIDE_OPENING_HOURS"
	CodeVehicleNotOwned        Code = "VEHICLE_NOT_OWNED_BY_CUSTOMER"
	CodeIdempotencyKeyReused   Code = "IDEMPOTENCY_KEY_REUSED"
	CodeNoQualifiedTechnician  Code = "NO_QUALIFIED_TECHNICIAN"
	CodeTechnicianNotQualified Code = "TECHNICIAN_NOT_QUALIFIED"
	CodeNoCompatibleBay        Code = "NO_COMPATIBLE_BAY"
	CodeTechnicianUnavailable  Code = "TECHNICIAN_UNAVAILABLE"
	CodeBayUnavailable         Code = "BAY_UNAVAILABLE"
	CodeVehicleAlreadyBooked   Code = "VEHICLE_ALREADY_BOOKED"
	CodeConflictRetryExhausted Code = "CONFLICT_RETRY_EXHAUSTED"
)

// IsConflict reports whether the code means "valid request, but the slot is
// taken right now" (HTTP 409), as opposed to a request that can never succeed.
func (c Code) IsConflict() bool {
	switch c {
	case CodeTechnicianUnavailable, CodeBayUnavailable, CodeVehicleAlreadyBooked, CodeConflictRetryExhausted:
		return true
	}
	return false
}

// Error is a business-rule rejection. Suggestions and Location are set only on
// slot conflicts, so the client can offer nearby times in local time.
type Error struct {
	Code        Code
	Detail      string
	Suggestions []Slot
	Location    *time.Location
}

func (e *Error) Error() string { return string(e.Code) + ": " + e.Detail }

func newError(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Detail: fmt.Sprintf(format, args...)}
}

// CodeOf returns the business code carried by err, or "" for infrastructure errors.
func CodeOf(err error) Code {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

// ErrNotFound is returned by Store lookups for a missing row.
var ErrNotFound = errors.New("not found")

// ErrUnavailable wraps infrastructure failures a client may retry: the
// database is unreachable, or a statement timed out.
var ErrUnavailable = errors.New("dependency unavailable")
