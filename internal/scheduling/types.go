// Package scheduling holds the booking rules: time windows, opening hours,
// shifts, candidate ranking, availability, and the insert retry loop. It has no
// SQL and no HTTP; persistence is reached only through the Store interface.
package scheduling

import (
	"time"

	"github.com/google/uuid"
)

// Status is the lifecycle state of an appointment.
type Status string

const (
	StatusConfirmed Status = "confirmed"
	StatusCancelled Status = "cancelled"
)

// ClockTime is a local wall-clock time expressed as minutes after midnight.
// 1440 is allowed and means midnight at the end of the day.
type ClockTime int

// Interval is a half-open time range [Start, End). Two intervals that only
// touch (one ends when the other starts) do not overlap.
type Interval struct {
	Start time.Time
	End   time.Time
}

// Overlaps reports whether the half-open intervals share any instant.
func (i Interval) Overlaps(o Interval) bool {
	return i.Start.Before(o.End) && o.Start.Before(i.End)
}

// Contains reports whether o lies entirely inside i.
func (i Interval) Contains(o Interval) bool {
	return !o.Start.Before(i.Start) && !o.End.After(i.End)
}

// Dealership carries the fields booking needs. Location is the dealership's
// IANA timezone, already loaded.
type Dealership struct {
	ID               uuid.UUID
	Name             string
	Location         *time.Location
	BayBufferMinutes int
}

// OpeningHours for one weekday. A day without OpeningHours is closed.
type OpeningHours struct {
	Open  ClockTime
	Close ClockTime
}

type ServiceType struct {
	ID                uuid.UUID
	Code              string
	Name              string
	DurationMinutes   int
	RequiredBayTypeID uuid.UUID
}

type Customer struct {
	ID uuid.UUID
}

type Vehicle struct {
	ID         uuid.UUID
	CustomerID uuid.UUID
}

type Technician struct {
	ID           uuid.UUID
	DealershipID uuid.UUID
	Name         string
	Active       bool
}

// Shift is one recurring working block on a weekday, in local wall-clock time.
type Shift struct {
	Start ClockTime
	End   ClockTime
}

// Booking is a confirmed appointment as seen by a resource. A technician is
// busy for [Start, End); a bay is busy for [Start, BlockedUntil), which adds
// the cleanup buffer.
type Booking struct {
	Start        time.Time
	End          time.Time
	BlockedUntil time.Time
}

// TechnicianDay is one active technician, certified for the requested service
// type, with everything needed to decide whether they are free on a date.
type TechnicianDay struct {
	ID       uuid.UUID
	Shifts   []Shift
	TimeOff  []Interval
	Bookings []Booking
}

// BayDay is one active bay of the required type with its confirmed bookings.
type BayDay struct {
	ID       uuid.UUID
	Bookings []Booking
}

// DaySnapshot is everything needed to evaluate any start time on one local
// date for one dealership and service type. Booking and availability both
// evaluate against it, so they cannot disagree about a slot.
type DaySnapshot struct {
	Dealership  Dealership
	ServiceType ServiceType
	Date        Date
	Hours       *OpeningHours
	Technicians []TechnicianDay
	Bays        []BayDay
}

// NamedRef is an id plus a display name, used in appointment responses.
type NamedRef struct {
	ID   uuid.UUID
	Name string
}

type ServiceTypeRef struct {
	ID   uuid.UUID
	Code string
}

// Appointment is the read model returned to clients.
type Appointment struct {
	ID           uuid.UUID
	Status       Status
	DealershipID uuid.UUID
	CustomerID   uuid.UUID
	VehicleID    uuid.UUID
	ServiceType  ServiceTypeRef
	Technician   NamedRef
	ServiceBay   NamedRef
	StartAt      time.Time
	EndAt        time.Time
	// Location renders StartAt and EndAt in the dealership's offset.
	Location    *time.Location
	Notes       *string
	CreatedAt   time.Time
	CancelledAt *time.Time
}

// DurationMinutes is the booked duration, derived from the stored window so it
// stays correct if the service type's duration is edited later.
func (a Appointment) DurationMinutes() int {
	return int(a.EndAt.Sub(a.StartAt) / time.Minute)
}

// NewAppointment is the row the insert loop writes.
type NewAppointment struct {
	DealershipID   uuid.UUID
	CustomerID     uuid.UUID
	VehicleID      uuid.UUID
	ServiceTypeID  uuid.UUID
	TechnicianID   uuid.UUID
	ServiceBayID   uuid.UUID
	StartAt        time.Time
	EndAt          time.Time
	BayReleasedAt  time.Time
	IdempotencyKey *string
	RequestHash    []byte
	Notes          *string
}

// BookingRequest is a validated booking command from the HTTP layer.
type BookingRequest struct {
	DealershipID          uuid.UUID
	CustomerID            uuid.UUID
	VehicleID             uuid.UUID
	ServiceTypeID         uuid.UUID
	StartAt               time.Time
	PreferredTechnicianID *uuid.UUID
	Notes                 *string
	IdempotencyKey        *string
}

// BookingResult is a booked or replayed appointment.
type BookingResult struct {
	Appointment Appointment
	Replayed    bool
}

// AppointmentList is one dealership-local day of appointments.
type AppointmentList struct {
	Appointments []Appointment
	Truncated    bool
}

// Slot is a start time at which at least one technician and one bay are free.
type Slot struct {
	Start                time.Time
	End                  time.Time
	AvailableTechnicians int
	AvailableBays        int
}

// Availability is the advisory slot list for one date.
type Availability struct {
	Location    *time.Location
	SlotMinutes int
	Slots       []Slot
}
