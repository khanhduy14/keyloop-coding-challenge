package testdb

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Fixture inserts rows for one test. Every helper fails the test on error so
// test bodies stay focused on behaviour.
type Fixture struct {
	t    testing.TB
	pool *pgxpool.Pool
	seq  int
}

func NewFixture(t testing.TB, pool *pgxpool.Pool) *Fixture {
	return &Fixture{t: t, pool: pool}
}

func (f *Fixture) exec(sql string, args ...any) {
	f.t.Helper()
	if _, err := f.pool.Exec(context.Background(), sql, args...); err != nil {
		f.t.Fatalf("fixture: %v\n%s", err, sql)
	}
}

func (f *Fixture) insertID(sql string, args ...any) uuid.UUID {
	f.t.Helper()
	var id uuid.UUID
	if err := f.pool.QueryRow(context.Background(), sql, args...).Scan(&id); err != nil {
		f.t.Fatalf("fixture: %v\n%s", err, sql)
	}
	return id
}

func (f *Fixture) next() int { f.seq++; return f.seq }

// Dealership is open open-close (e.g. "08:00", "18:00") every day of the week.
func (f *Fixture) Dealership(tz string, bufferMinutes int, open, close string) uuid.UUID {
	f.t.Helper()
	id := f.insertID(`INSERT INTO dealerships (name, timezone, bay_buffer_minutes) VALUES ($1, $2, $3) RETURNING id`,
		fmt.Sprintf("Dealer %d", f.next()), tz, bufferMinutes)
	f.exec(`INSERT INTO dealership_hours (dealership_id, weekday, open_time, close_time)
	        SELECT $1, d, $2::time, $3::time FROM generate_series(0, 6) d`, id, open, close)
	return id
}

func (f *Fixture) BayType(code string) uuid.UUID {
	f.t.Helper()
	return f.insertID(`INSERT INTO bay_types (code) VALUES ($1) RETURNING id`, code)
}

func (f *Fixture) ServiceType(code string, minutes int, bayType uuid.UUID) uuid.UUID {
	f.t.Helper()
	return f.insertID(`INSERT INTO service_types (code, name, duration_minutes, required_bay_type_id)
	                   VALUES ($1, $1, $2, $3) RETURNING id`, code, minutes, bayType)
}

func (f *Fixture) Bay(dealer, bayType uuid.UUID) uuid.UUID {
	f.t.Helper()
	return f.insertID(`INSERT INTO service_bays (dealership_id, bay_type_id, name) VALUES ($1, $2, $3) RETURNING id`,
		dealer, bayType, fmt.Sprintf("Bay %d", f.next()))
}

// Technician is certified for certs and works start-end every day.
func (f *Fixture) Technician(dealer uuid.UUID, start, end string, certs ...uuid.UUID) uuid.UUID {
	f.t.Helper()
	id := f.insertID(`INSERT INTO technicians (dealership_id, name) VALUES ($1, $2) RETURNING id`,
		dealer, fmt.Sprintf("Tech %d", f.next()))
	for _, st := range certs {
		f.exec(`INSERT INTO technician_certifications (technician_id, service_type_id) VALUES ($1, $2)`, id, st)
	}
	f.exec(`INSERT INTO technician_shifts (technician_id, weekday, start_time, end_time)
	        SELECT $1, d, $2::time, $3::time FROM generate_series(0, 6) d`, id, start, end)
	return id
}

func (f *Fixture) TimeOff(tech uuid.UUID, from, to time.Time) {
	f.t.Helper()
	f.exec(`INSERT INTO technician_time_off (technician_id, during) VALUES ($1, tstzrange($2::timestamptz, $3::timestamptz, '[)'))`,
		tech, from, to)
}

// CustomerWithVehicle returns a new customer and a vehicle they own.
func (f *Fixture) CustomerWithVehicle() (customer, vehicle uuid.UUID) {
	f.t.Helper()
	n := f.next()
	customer = f.insertID(`INSERT INTO customers (name) VALUES ($1) RETURNING id`, fmt.Sprintf("Customer %d", n))
	vehicle = f.insertID(`INSERT INTO vehicles (customer_id, vin, make, model, year)
	                      VALUES ($1, $2, 'Toyota', 'Corolla', 2022) RETURNING id`, customer, fmt.Sprintf("VIN%014d", n))
	return customer, vehicle
}

// Shop is a ready-made dealership: techs technicians and bays general bays,
// all working 08:00-18:00 every day, one 60-minute OIL_CHANGE service type,
// and a 15-minute bay buffer, in Asia/Bangkok.
type Shop struct {
	Dealer      uuid.UUID
	ServiceType uuid.UUID
	BayType     uuid.UUID
	Techs       []uuid.UUID
	Bays        []uuid.UUID
	Location    *time.Location
}

func (f *Fixture) Shop(techs, bays int) Shop {
	f.t.Helper()
	loc, err := time.LoadLocation("Asia/Bangkok")
	if err != nil {
		f.t.Fatal(err)
	}
	s := Shop{Location: loc}
	s.Dealer = f.Dealership("Asia/Bangkok", 15, "08:00", "18:00")
	s.BayType = f.BayType(fmt.Sprintf("GENERAL_%d", f.next()))
	s.ServiceType = f.ServiceType(fmt.Sprintf("OIL_%d", f.next()), 60, s.BayType)
	for range techs {
		s.Techs = append(s.Techs, f.Technician(s.Dealer, "08:00", "18:00", s.ServiceType))
	}
	for range bays {
		s.Bays = append(s.Bays, f.Bay(s.Dealer, s.BayType))
	}
	return s
}

// Tomorrow returns hh:mm tomorrow in the shop's timezone relative to now.
func (s Shop) Tomorrow(now time.Time, h, m int) time.Time {
	y, mo, d := now.In(s.Location).AddDate(0, 0, 1).Date()
	return time.Date(y, mo, d, h, m, 0, 0, s.Location)
}
