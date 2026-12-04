package scheduling

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// MaxInsertAttempts bounds the insert loop when both candidate lists are long
// and concurrent bookings keep taking candidates.
const MaxInsertAttempts = 10

// listLimit is the most appointments a day listing returns; one extra row is
// read to detect truncation.
const listLimit = 1000

var tracer = otel.Tracer("scheduler/scheduling")

// Service implements booking, listing, cancellation, and availability.
type Service struct {
	store Store
	now   func() time.Time
	rec   Recorder
	// beforeInsert runs after candidates are chosen and before the insert
	// transaction. It is nil in production; tests set it through
	// export_test.go to force a race deterministically.
	beforeInsert func(ctx context.Context)
}

// NewService wires a Service. now is time.Now in production.
func NewService(store Store, now func() time.Time, rec Recorder) *Service {
	if rec == nil {
		rec = NopRecorder{}
	}
	return &Service{store: store, now: now, rec: rec}
}

// Book runs the booking steps from the design spec, section 6. The step order
// is the error precedence order.
func (s *Service) Book(ctx context.Context, req BookingRequest) (BookingResult, error) {
	ctx, span := tracer.Start(ctx, "scheduling.Book")
	defer span.End()

	res, err := s.book(ctx, req)
	outcome := "BOOKED"
	switch {
	case res.Replayed:
		outcome = "REPLAYED"
	case err != nil:
		outcome = string(CodeOf(err))
		if outcome == "" {
			outcome = "ERROR"
		}
	}
	s.rec.BookingOutcome(outcome)
	span.SetAttributes(attribute.String("booking.outcome", outcome))
	return res, err
}

func (s *Service) book(ctx context.Context, req BookingRequest) (BookingResult, error) {
	hash := RequestHash(req)

	// Step 0: a replay must win before any rule runs. Otherwise it would hit
	// START_IN_PAST once the time passes, or collide with its own appointment.
	if req.IdempotencyKey != nil {
		if res, found, err := s.replay(ctx, *req.IdempotencyKey, hash); found || err != nil {
			return res, err
		}
	}

	res, err := s.bookFresh(ctx, req, hash)

	// Step 9: a request that lost a race may have lost it to a concurrent
	// request carrying the same key. READ COMMITTED lets this fresh lookup see
	// a row committed after step 0.
	if req.IdempotencyKey != nil && CodeOf(err).IsConflict() {
		if replayed, found, rerr := s.replay(ctx, *req.IdempotencyKey, hash); rerr != nil {
			return BookingResult{}, rerr
		} else if found {
			return replayed, nil
		}
	}
	return res, err
}

// replay returns found=true when key exists: either the replayed appointment
// or IDEMPOTENCY_KEY_REUSED when the stored hash differs.
func (s *Service) replay(ctx context.Context, key string, hash []byte) (BookingResult, bool, error) {
	appt, stored, err := s.store.FindByIdempotencyKey(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return BookingResult{}, false, nil
	}
	if err != nil {
		return BookingResult{}, false, err
	}
	if !bytes.Equal(stored, hash) {
		return BookingResult{}, true, newError(CodeIdempotencyKeyReused,
			"Idempotency-Key was already used with a different request body")
	}
	return BookingResult{Appointment: appt, Replayed: true}, true, nil
}

func (s *Service) bookFresh(ctx context.Context, req BookingRequest, hash []byte) (BookingResult, error) {
	// Step 1: resolve references.
	dealer, err := s.store.GetDealership(ctx, req.DealershipID)
	if err != nil {
		return BookingResult{}, notFound(err, "dealership", req.DealershipID)
	}
	st, err := s.store.GetServiceType(ctx, req.ServiceTypeID)
	if err != nil {
		return BookingResult{}, notFound(err, "service type", req.ServiceTypeID)
	}
	if _, err := s.store.GetCustomer(ctx, req.CustomerID); err != nil {
		return BookingResult{}, notFound(err, "customer", req.CustomerID)
	}
	vehicle, err := s.store.GetVehicle(ctx, req.VehicleID)
	if err != nil {
		return BookingResult{}, notFound(err, "vehicle", req.VehicleID)
	}
	var preferred *Technician
	if req.PreferredTechnicianID != nil {
		t, err := s.store.GetTechnician(ctx, *req.PreferredTechnicianID)
		if err != nil {
			return BookingResult{}, notFound(err, "technician", *req.PreferredTechnicianID)
		}
		preferred = &t
	}
	if vehicle.CustomerID != req.CustomerID {
		return BookingResult{}, newError(CodeVehicleNotOwned, "vehicle %s does not belong to customer %s", req.VehicleID, req.CustomerID)
	}

	// Step 2: the window comes from the service type; the client never sends an end.
	w := Interval{Start: req.StartAt, End: req.StartAt.Add(time.Duration(st.DurationMinutes) * time.Minute)}
	bayReleasedAt := w.End.Add(time.Duration(dealer.BayBufferMinutes) * time.Minute)
	if !w.Start.After(s.now()) {
		return BookingResult{}, newError(CodeStartInPast, "start_at must be in the future")
	}

	// Step 3: opening hours, evaluated on the local date of start_at.
	date := DateOf(w.Start, dealer.Location)
	day, err := s.store.LoadDay(ctx, dealer, st, date)
	if err != nil {
		return BookingResult{}, err
	}
	if !withinOpeningHours(day, w) {
		return BookingResult{}, newError(CodeOutsideOpeningHours,
			"the appointment must start and end within opening hours on %s", date)
	}

	// Step 4: structural checks come before occupancy so a request that can
	// never succeed is never told to retry.
	if preferred != nil {
		certified, err := s.store.IsCertified(ctx, preferred.ID, st.ID)
		if err != nil {
			return BookingResult{}, err
		}
		if !preferred.Active || preferred.DealershipID != dealer.ID || !certified {
			return BookingResult{}, newError(CodeTechnicianNotQualified,
				"technician %s cannot perform %s at this dealership", preferred.ID, st.Code)
		}
	} else if len(day.Technicians) == 0 {
		return BookingResult{}, newError(CodeNoQualifiedTechnician, "no active technician at this dealership is certified for %s", st.Code)
	}
	if len(day.Bays) == 0 {
		return BookingResult{}, newError(CodeNoCompatibleBay, "this dealership has no active bay suitable for %s", st.Code)
	}

	// Step 5: one vehicle cannot be in two places at once.
	busy, err := s.store.VehicleHasOverlap(ctx, vehicle.ID, w)
	if err != nil {
		return BookingResult{}, err
	}
	if busy {
		return BookingResult{}, newError(CodeVehicleAlreadyBooked, "vehicle %s already has an appointment overlapping this time", vehicle.ID)
	}

	// Steps 6 and 7: ranked candidates from the snapshot.
	techs := freeTechnicians(day, w, req.PreferredTechnicianID)
	if len(techs) == 0 {
		return BookingResult{}, s.withSuggestions(ctx, day, req.StartAt,
			newError(CodeTechnicianUnavailable, "no qualified technician is free for the whole appointment"))
	}
	bays := freeBays(day, w, bayReleasedAt)
	if len(bays) == 0 {
		return BookingResult{}, s.withSuggestions(ctx, day, req.StartAt,
			newError(CodeBayUnavailable, "no suitable bay is free for the whole appointment"))
	}

	if s.beforeInsert != nil {
		s.beforeInsert(ctx)
	}

	// Step 8: the exclusion constraints decide; the loop only picks the next pair.
	id, err := s.insert(ctx, techs, bays, NewAppointment{
		DealershipID:   dealer.ID,
		CustomerID:     req.CustomerID,
		VehicleID:      vehicle.ID,
		ServiceTypeID:  st.ID,
		StartAt:        w.Start,
		EndAt:          w.End,
		BayReleasedAt:  bayReleasedAt,
		IdempotencyKey: req.IdempotencyKey,
		RequestHash:    hash,
		Notes:          req.Notes,
	})
	if err != nil {
		var be *Error
		if errors.As(err, &be) && be.Code == CodeConflictRetryExhausted {
			return BookingResult{}, s.withSuggestions(ctx, day, req.StartAt, be)
		}
		return BookingResult{}, err
	}
	appt, err := s.store.GetAppointment(ctx, id)
	if err != nil {
		return BookingResult{}, err
	}
	return BookingResult{Appointment: appt}, nil
}

// insert walks two ranked lists with one pointer each. A conflicting resource
// is skipped for good, because its conflict does not depend on its partner.
func (s *Service) insert(ctx context.Context, techs, bays []uuid.UUID, base NewAppointment) (uuid.UUID, error) {
	var id uuid.UUID
	err := s.store.InTx(ctx, func(tx Tx) error {
		i, j, attempts := 0, 0, 0
		for i < len(techs) && j < len(bays) && attempts < MaxInsertAttempts {
			attempts++
			row := base
			row.TechnicianID, row.ServiceBayID = techs[i], bays[j]
			newID, conflict, err := s.tryInsert(ctx, tx, row, attempts)
			if err != nil {
				return err
			}
			switch conflict {
			case NoConflict:
				s.rec.BookingAttempts(attempts)
				id = newID
				return nil
			case ConflictTechnician:
				i++
			case ConflictBay:
				j++
			case ConflictVehicle:
				s.rec.BookingAttempts(attempts)
				return newError(CodeVehicleAlreadyBooked, "vehicle was booked by a concurrent request")
			case ConflictIdempotencyKey:
				s.rec.BookingAttempts(attempts)
				return newError(CodeConflictRetryExhausted, "Idempotency-Key was claimed by a concurrent request")
			}
		}
		s.rec.BookingAttempts(attempts)
		return newError(CodeConflictRetryExhausted, "every candidate was taken by concurrent bookings; retry the request")
	})
	return id, err
}

// tryInsert is one savepoint-guarded insert. Each attempt is its own span,
// and a lost race is an event on it naming the constraint, so a trace shows
// which candidates a booking burned through and why.
func (s *Service) tryInsert(ctx context.Context, tx Tx, row NewAppointment, attempt int) (uuid.UUID, Conflict, error) {
	ctx, span := tracer.Start(ctx, "scheduling.insert_attempt", trace.WithAttributes(
		attribute.Int("attempt", attempt),
		attribute.String("technician_id", row.TechnicianID.String()),
		attribute.String("service_bay_id", row.ServiceBayID.String()),
	))
	defer span.End()
	id, conflict, err := tx.TryInsert(ctx, row)
	switch {
	case err != nil:
		span.RecordError(err)
		span.SetStatus(codes.Error, "insert failed")
	case conflict != NoConflict:
		s.rec.ConstraintConflict(conflict.String())
		span.AddEvent("insert_conflict", trace.WithAttributes(attribute.String("constraint", conflict.String())))
	}
	return id, conflict, err
}

// withSuggestions attaches up to three nearby open slots from a fresh
// snapshot. Failure to compute them never hides the original conflict.
func (s *Service) withSuggestions(ctx context.Context, stale DaySnapshot, target time.Time, e *Error) *Error {
	e.Location = stale.Dealership.Location
	day, err := s.store.LoadDay(ctx, stale.Dealership, stale.ServiceType, stale.Date)
	if err != nil {
		return e
	}
	e.Suggestions = nearestSlots(computeSlots(day, s.now()), target, 3)
	return e
}

// Get returns one appointment.
func (s *Service) Get(ctx context.Context, id uuid.UUID) (Appointment, error) {
	a, err := s.store.GetAppointment(ctx, id)
	if err != nil {
		return Appointment{}, notFound(err, "appointment", id)
	}
	return a, nil
}

// Cancel releases the appointment's technician, bay, and vehicle.
func (s *Service) Cancel(ctx context.Context, id uuid.UUID) (Appointment, error) {
	a, err := s.store.CancelAppointment(ctx, id, s.now())
	if err != nil {
		return Appointment{}, notFound(err, "appointment", id)
	}
	return a, nil
}

// List returns appointments starting on the dealership-local date.
func (s *Service) List(ctx context.Context, dealershipID uuid.UUID, date Date, status *Status) (AppointmentList, error) {
	dealer, err := s.store.GetDealership(ctx, dealershipID)
	if err != nil {
		return AppointmentList{}, notFound(err, "dealership", dealershipID)
	}
	appts, err := s.store.ListAppointments(ctx, dealer.ID, date.Bounds(dealer.Location), status, listLimit+1)
	if err != nil {
		return AppointmentList{}, err
	}
	out := AppointmentList{Appointments: appts}
	if len(appts) > listLimit {
		out.Appointments, out.Truncated = appts[:listLimit], true
	}
	return out, nil
}

// Availability lists open slots for one date. It reserves nothing.
func (s *Service) Availability(ctx context.Context, dealershipID, serviceTypeID uuid.UUID, date Date) (Availability, error) {
	ctx, span := tracer.Start(ctx, "scheduling.Availability")
	defer span.End()
	started := time.Now()
	defer func() { s.rec.AvailabilityDuration(time.Since(started)) }()

	dealer, err := s.store.GetDealership(ctx, dealershipID)
	if err != nil {
		return Availability{}, notFound(err, "dealership", dealershipID)
	}
	st, err := s.store.GetServiceType(ctx, serviceTypeID)
	if err != nil {
		return Availability{}, notFound(err, "service type", serviceTypeID)
	}
	day, err := s.store.LoadDay(ctx, dealer, st, date)
	if err != nil {
		return Availability{}, err
	}
	return Availability{
		Location:    dealer.Location,
		SlotMinutes: int(SlotStep / time.Minute),
		Slots:       computeSlots(day, s.now()),
	}, nil
}

// notFound converts a Store ErrNotFound into a NOT_FOUND business error and
// passes every other error through unchanged.
func notFound(err error, what string, id uuid.UUID) error {
	if errors.Is(err, ErrNotFound) {
		return newError(CodeNotFound, "%s %s not found", what, id)
	}
	return fmt.Errorf("load %s: %w", what, err)
}
