package store

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"scheduler/internal/scheduling"
)

// appointmentSelect joins the names a response needs. Callers append WHERE
// and ORDER BY.
const appointmentSelect = `
	SELECT a.id, a.status, a.dealership_id, a.customer_id, a.vehicle_id,
	       st.id, st.code, t.id, t.name, b.id, b.name,
	       a.start_at, a.end_at, a.notes, a.created_at, a.cancelled_at,
	       d.timezone, a.request_hash
	FROM appointments a
	JOIN service_types st ON st.id = a.service_type_id
	JOIN technicians t ON t.id = a.technician_id
	JOIN service_bays b ON b.id = a.service_bay_id
	JOIN dealerships d ON d.id = a.dealership_id`

// scanAppointment scans one appointmentSelect row and returns the stored
// request hash alongside it.
func (s *Store) scanAppointment(row pgx.Row) (scheduling.Appointment, []byte, error) {
	var a scheduling.Appointment
	var status, tz string
	var hash []byte
	err := row.Scan(&a.ID, &status, &a.DealershipID, &a.CustomerID, &a.VehicleID,
		&a.ServiceType.ID, &a.ServiceType.Code, &a.Technician.ID, &a.Technician.Name,
		&a.ServiceBay.ID, &a.ServiceBay.Name,
		&a.StartAt, &a.EndAt, &a.Notes, &a.CreatedAt, &a.CancelledAt, &tz, &hash)
	if err != nil {
		return scheduling.Appointment{}, nil, classify(err)
	}
	a.Status = scheduling.Status(status)
	if a.Location, err = s.location(tz); err != nil {
		return scheduling.Appointment{}, nil, err
	}
	return a, hash, nil
}

func (s *Store) GetAppointment(ctx context.Context, id uuid.UUID) (scheduling.Appointment, error) {
	a, _, err := s.scanAppointment(s.pool.QueryRow(ctx, appointmentSelect+` WHERE a.id = $1`, id))
	return a, err
}

func (s *Store) FindByIdempotencyKey(ctx context.Context, key string) (scheduling.Appointment, []byte, error) {
	return s.scanAppointment(s.pool.QueryRow(ctx, appointmentSelect+` WHERE a.idempotency_key = $1`, key))
}

func (s *Store) ListAppointments(ctx context.Context, dealershipID uuid.UUID, day scheduling.Interval, status *scheduling.Status, limit int) ([]scheduling.Appointment, error) {
	var statusFilter *string
	if status != nil {
		v := string(*status)
		statusFilter = &v
	}
	rows, err := s.pool.Query(ctx, appointmentSelect+`
		WHERE a.dealership_id = $1 AND a.start_at >= $2 AND a.start_at < $3
		  AND ($4::text IS NULL OR a.status = $4)
		ORDER BY a.start_at, a.id
		LIMIT $5`, dealershipID, day.Start, day.End, statusFilter, limit)
	if err != nil {
		return nil, classify(err)
	}
	defer rows.Close()
	var out []scheduling.Appointment
	for rows.Next() {
		a, _, err := s.scanAppointment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, classify(rows.Err())
}

// CancelAppointment only transitions confirmed rows, so a second cancel keeps
// the original cancelled_at.
func (s *Store) CancelAppointment(ctx context.Context, id uuid.UUID, at time.Time) (scheduling.Appointment, error) {
	if _, err := s.pool.Exec(ctx, `
		UPDATE appointments SET status = 'cancelled', cancelled_at = $2
		WHERE id = $1 AND status = 'confirmed'`, id, at); err != nil {
		return scheduling.Appointment{}, classify(err)
	}
	return s.GetAppointment(ctx, id)
}

// InTx runs fn in a READ COMMITTED transaction with a statement timeout below
// the 5s request deadline, so a slow query surfaces as ErrUnavailable rather
// than a hung request. fn's error is returned unchanged.
func (s *Store) InTx(ctx context.Context, fn func(scheduling.Tx) error) error {
	var fnErr error
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '4s'`); err != nil {
			return err
		}
		fnErr = fn(&txStore{tx: tx})
		return fnErr
	})
	if fnErr != nil {
		return fnErr
	}
	return classify(err)
}

type txStore struct{ tx pgx.Tx }

// resourceLocks serialise contenders for the same vehicle, technician, or bay
// before they insert. Without them, concurrent inserts of conflicting rows
// deadlock inside the exclusion-constraint check: PostgreSQL writes the new
// index entry first and then waits for any in-progress conflicting entry, so
// two inserters wait for each other until the deadlock detector (1s
// deadlock_timeout) kills one. Measured on 50 concurrent bookings for 3
// technicians and 3 bays: 1 success, 5 deadlocks, 44 statement timeouts.
//
// The order (vehicle, technician, bay) is fixed for every request, and the
// locks live inside the attempt's savepoint, so a request holds at most one
// attempt's locks at a time and no lock cycle can form. FOR NO KEY UPDATE does
// not block the FOR KEY SHARE locks taken by foreign-key checks. The
// exclusion constraints remain the correctness guarantee; these locks only
// keep the system live under contention.
var resourceLocks = []string{
	`SELECT 1 FROM vehicles WHERE id = $1 FOR NO KEY UPDATE`,
	`SELECT 1 FROM technicians WHERE id = $1 FOR NO KEY UPDATE`,
	`SELECT 1 FROM service_bays WHERE id = $1 FOR NO KEY UPDATE`,
}

// TryInsert wraps the locks and insert in a savepoint (pgx's nested
// transaction). On a constraint conflict it rolls back to the savepoint, which
// releases the locks and keeps the outer transaction usable for the next pair.
func (t *txStore) TryInsert(ctx context.Context, a scheduling.NewAppointment) (uuid.UUID, scheduling.Conflict, error) {
	sp, err := t.tx.Begin(ctx)
	if err != nil {
		return uuid.Nil, scheduling.NoConflict, classify(err)
	}
	for i, id := range []uuid.UUID{a.VehicleID, a.TechnicianID, a.ServiceBayID} {
		if _, err := sp.Exec(ctx, resourceLocks[i], id); err != nil {
			_ = sp.Rollback(ctx)
			return uuid.Nil, scheduling.NoConflict, classify(err)
		}
	}
	var id uuid.UUID
	err = sp.QueryRow(ctx, `
		INSERT INTO appointments (dealership_id, customer_id, vehicle_id, service_type_id, technician_id,
		                          service_bay_id, start_at, end_at, bay_released_at, idempotency_key,
		                          request_hash, notes)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		RETURNING id`,
		a.DealershipID, a.CustomerID, a.VehicleID, a.ServiceTypeID, a.TechnicianID,
		a.ServiceBayID, a.StartAt, a.EndAt, a.BayReleasedAt, a.IdempotencyKey,
		a.RequestHash, a.Notes,
	).Scan(&id)
	if err != nil {
		if rbErr := sp.Rollback(ctx); rbErr != nil {
			return uuid.Nil, scheduling.NoConflict, classify(rbErr)
		}
		if c, ok := conflictOf(err); ok {
			return uuid.Nil, c, nil
		}
		return uuid.Nil, scheduling.NoConflict, classify(err)
	}
	if err := sp.Commit(ctx); err != nil {
		return uuid.Nil, scheduling.NoConflict, classify(err)
	}
	return id, scheduling.NoConflict, nil
}
