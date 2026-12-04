package store

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"scheduler/internal/scheduling"
)

// LoadDay reads everything booking and availability need for one local date.
// All queries run in one REPEATABLE READ READ ONLY transaction, so they see
// the same snapshot: a technician cannot appear free in one query and busy in
// the next.
func (s *Store) LoadDay(ctx context.Context, d scheduling.Dealership, st scheduling.ServiceType, date scheduling.Date) (scheduling.DaySnapshot, error) {
	day := scheduling.DaySnapshot{Dealership: d, ServiceType: st, Date: date}
	bounds := date.Bounds(d.Location)
	// Appointments are read up to close-of-day plus the buffer; a candidate's
	// bay window can extend that far. Using bay_released_at in the filter also
	// picks up an earlier booking whose buffer spills into this day.
	readUntil := bounds.End.Add(time.Duration(d.BayBufferMinutes) * time.Minute)
	weekday := int(date.Weekday())

	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var open, closeAt int
		err := tx.QueryRow(ctx, `
			SELECT (EXTRACT(EPOCH FROM open_time) / 60)::int, (EXTRACT(EPOCH FROM close_time) / 60)::int
			FROM dealership_hours WHERE dealership_id = $1 AND weekday = $2`, d.ID, weekday,
		).Scan(&open, &closeAt)
		switch {
		case err == nil:
			day.Hours = &scheduling.OpeningHours{Open: scheduling.ClockTime(open), Close: scheduling.ClockTime(closeAt)}
		case !errors.Is(err, pgx.ErrNoRows):
			return err
		}

		techIdx := map[uuid.UUID]int{}
		rows, err := tx.Query(ctx, `
			SELECT t.id FROM technicians t
			JOIN technician_certifications c ON c.technician_id = t.id AND c.service_type_id = $2
			WHERE t.dealership_id = $1 AND t.active
			ORDER BY t.id`, d.ID, st.ID)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
		if err != nil {
			return err
		}
		for _, id := range ids {
			techIdx[id] = len(day.Technicians)
			day.Technicians = append(day.Technicians, scheduling.TechnicianDay{ID: id})
		}

		rows, err = tx.Query(ctx, `
			SELECT s.technician_id, (EXTRACT(EPOCH FROM s.start_time) / 60)::int, (EXTRACT(EPOCH FROM s.end_time) / 60)::int
			FROM technician_shifts s JOIN technicians t ON t.id = s.technician_id
			WHERE t.dealership_id = $1 AND s.weekday = $2`, d.ID, weekday)
		if err != nil {
			return err
		}
		var techID uuid.UUID
		var startMin, endMin int
		if _, err := pgx.ForEachRow(rows, []any{&techID, &startMin, &endMin}, func() error {
			if i, ok := techIdx[techID]; ok {
				day.Technicians[i].Shifts = append(day.Technicians[i].Shifts,
					scheduling.Shift{Start: scheduling.ClockTime(startMin), End: scheduling.ClockTime(endMin)})
			}
			return nil
		}); err != nil {
			return err
		}

		rows, err = tx.Query(ctx, `
			SELECT o.technician_id, lower(o.during), upper(o.during)
			FROM technician_time_off o JOIN technicians t ON t.id = o.technician_id
			WHERE t.dealership_id = $1 AND o.during && tstzrange($2::timestamptz, $3::timestamptz, '[)')`,
			d.ID, bounds.Start, bounds.End)
		if err != nil {
			return err
		}
		var from, to time.Time
		if _, err := pgx.ForEachRow(rows, []any{&techID, &from, &to}, func() error {
			if i, ok := techIdx[techID]; ok {
				day.Technicians[i].TimeOff = append(day.Technicians[i].TimeOff, scheduling.Interval{Start: from, End: to})
			}
			return nil
		}); err != nil {
			return err
		}

		bayIdx := map[uuid.UUID]int{}
		rows, err = tx.Query(ctx, `
			SELECT id FROM service_bays
			WHERE dealership_id = $1 AND active AND bay_type_id = $2
			ORDER BY id`, d.ID, st.RequiredBayTypeID)
		if err != nil {
			return err
		}
		ids, err = pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
		if err != nil {
			return err
		}
		for _, id := range ids {
			bayIdx[id] = len(day.Bays)
			day.Bays = append(day.Bays, scheduling.BayDay{ID: id})
		}

		rows, err = tx.Query(ctx, `
			SELECT technician_id, service_bay_id, start_at, end_at, bay_released_at
			FROM appointments
			WHERE dealership_id = $1 AND status = 'confirmed'
			  AND tstzrange(start_at, bay_released_at, '[)') && tstzrange($2::timestamptz, $3::timestamptz, '[)')`,
			d.ID, bounds.Start, readUntil)
		if err != nil {
			return err
		}
		var bayID uuid.UUID
		var b scheduling.Booking
		_, err = pgx.ForEachRow(rows, []any{&techID, &bayID, &b.Start, &b.End, &b.BlockedUntil}, func() error {
			if i, ok := techIdx[techID]; ok {
				day.Technicians[i].Bookings = append(day.Technicians[i].Bookings, b)
			}
			if i, ok := bayIdx[bayID]; ok {
				day.Bays[i].Bookings = append(day.Bays[i].Bookings, b)
			}
			return nil
		})
		return err
	})
	if err != nil {
		return scheduling.DaySnapshot{}, classify(err)
	}
	return day, nil
}
