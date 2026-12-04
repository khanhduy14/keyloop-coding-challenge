package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"scheduler/internal/scheduling"
	"scheduler/internal/store"
	"scheduler/internal/testdb"
)

// External test package: testdb imports store, so package store's own tests
// importing testdb would be an import cycle.

var pool *pgxpool.Pool

func TestMain(m *testing.M) { testdb.Main(m, &pool) }

type env struct {
	st   *store.Store
	f    *testdb.Fixture
	shop testdb.Shop
	cust uuid.UUID
	veh  uuid.UUID
	at   time.Time // tomorrow 10:00 local
}

func setup(t *testing.T, techs, bays int) env {
	t.Helper()
	testdb.RequireDB(t, pool)
	testdb.Reset(t, pool)
	f := testdb.NewFixture(t, pool)
	shop := f.Shop(techs, bays)
	cust, veh := f.CustomerWithVehicle()
	return env{st: store.New(pool), f: f, shop: shop, cust: cust, veh: veh, at: shop.Tomorrow(time.Now(), 10, 0)}
}

// row builds an appointment of `minutes` starting at start, with a 15-minute buffer.
func (e env) row(tech, bay, cust, veh uuid.UUID, start time.Time, minutes int) scheduling.NewAppointment {
	end := start.Add(time.Duration(minutes) * time.Minute)
	return scheduling.NewAppointment{
		DealershipID: e.shop.Dealer, CustomerID: cust, VehicleID: veh, ServiceTypeID: e.shop.ServiceType,
		TechnicianID: tech, ServiceBayID: bay, StartAt: start, EndAt: end, BayReleasedAt: end.Add(15 * time.Minute),
		RequestHash: []byte{1},
	}
}

func (e env) insert(t *testing.T, a scheduling.NewAppointment) (uuid.UUID, scheduling.Conflict) {
	t.Helper()
	var id uuid.UUID
	var conflict scheduling.Conflict
	err := e.st.InTx(context.Background(), func(tx scheduling.Tx) error {
		var err error
		id, conflict, err = tx.TryInsert(context.Background(), a)
		return err
	})
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	return id, conflict
}

func TestExclusionConstraints(t *testing.T) {
	e := setup(t, 2, 2)
	t1, t2 := e.shop.Techs[0], e.shop.Techs[1]
	b1, b2 := e.shop.Bays[0], e.shop.Bays[1]

	// Existing: t1 in b1, 10:00-11:00, bay blocked until 11:15.
	if _, c := e.insert(t, e.row(t1, b1, e.cust, e.veh, e.at, 60)); c != scheduling.NoConflict {
		t.Fatalf("first insert conflicted: %v", c)
	}
	// Each case uses a fresh vehicle unless it tests the vehicle constraint,
	// and every non-conflicting case is rolled back by using a distinct
	// resource set, so exactly one constraint can fire per case.
	cases := []struct {
		name  string
		build func(c, v uuid.UUID) scheduling.NewAppointment
		want  scheduling.Conflict
	}{
		{"same technician overlapping", func(c, v uuid.UUID) scheduling.NewAppointment {
			return e.row(t1, b2, c, v, e.at.Add(30*time.Minute), 60)
		}, scheduling.ConflictTechnician},
		{"same bay inside the buffer", func(c, v uuid.UUID) scheduling.NewAppointment {
			return e.row(t2, b1, c, v, e.at.Add(70*time.Minute), 30)
		}, scheduling.ConflictBay},
		{"same vehicle overlapping", func(uuid.UUID, uuid.UUID) scheduling.NewAppointment {
			return e.row(t2, b2, e.cust, e.veh, e.at.Add(-30*time.Minute), 60)
		}, scheduling.ConflictVehicle},
		{"same technician back-to-back", func(c, v uuid.UUID) scheduling.NewAppointment {
			return e.row(t1, b2, c, v, e.at.Add(60*time.Minute), 60)
		}, scheduling.NoConflict},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cust, veh := e.f.CustomerWithVehicle()
			if _, got := e.insert(t, c.build(cust, veh)); got != c.want {
				t.Fatalf("conflict = %v, want %v", got, c.want)
			}
		})
	}
}

func TestBayFreeAfterBuffer(t *testing.T) {
	e := setup(t, 2, 1)
	c2, v2 := e.f.CustomerWithVehicle()
	e.insert(t, e.row(e.shop.Techs[0], e.shop.Bays[0], e.cust, e.veh, e.at, 60))
	if _, c := e.insert(t, e.row(e.shop.Techs[1], e.shop.Bays[0], c2, v2, e.at.Add(75*time.Minute), 60)); c != scheduling.NoConflict {
		t.Fatalf("bay still blocked after the buffer: %v", c)
	}
}

func TestCancelReleasesEverything(t *testing.T) {
	e := setup(t, 1, 1)
	id, _ := e.insert(t, e.row(e.shop.Techs[0], e.shop.Bays[0], e.cust, e.veh, e.at, 60))

	cancelledAt := time.Now().UTC().Truncate(time.Microsecond)
	a, err := e.st.CancelAppointment(context.Background(), id, cancelledAt)
	if err != nil || a.Status != scheduling.StatusCancelled || a.CancelledAt == nil || !a.CancelledAt.Equal(cancelledAt) {
		t.Fatalf("cancel: %+v, %v", a, err)
	}
	again, err := e.st.CancelAppointment(context.Background(), id, cancelledAt.Add(time.Hour))
	if err != nil || !again.CancelledAt.Equal(cancelledAt) {
		t.Fatalf("second cancel changed cancelled_at: %+v, %v", again, err)
	}
	// Same technician, bay, and vehicle at the same time is now allowed.
	if _, c := e.insert(t, e.row(e.shop.Techs[0], e.shop.Bays[0], e.cust, e.veh, e.at, 60)); c != scheduling.NoConflict {
		t.Fatalf("resources not released: %v", c)
	}
	if _, err := e.st.CancelAppointment(context.Background(), uuid.New(), cancelledAt); !errors.Is(err, scheduling.ErrNotFound) {
		t.Fatalf("unknown id: %v", err)
	}
}

func TestIdempotencyKeyIsUnique(t *testing.T) {
	e := setup(t, 2, 2)
	c2, v2 := e.f.CustomerWithVehicle()
	key := "same-key"
	first := e.row(e.shop.Techs[0], e.shop.Bays[0], e.cust, e.veh, e.at, 60)
	first.IdempotencyKey = &key
	id, _ := e.insert(t, first)

	second := e.row(e.shop.Techs[1], e.shop.Bays[1], c2, v2, e.at, 60)
	second.IdempotencyKey = &key
	if _, c := e.insert(t, second); c != scheduling.ConflictIdempotencyKey {
		t.Fatalf("conflict = %v, want idempotency_key", c)
	}
	got, hash, err := e.st.FindByIdempotencyKey(context.Background(), key)
	if err != nil || got.ID != id || len(hash) != 1 {
		t.Fatalf("lookup: %+v %v %v", got, hash, err)
	}
	if _, _, err := e.st.FindByIdempotencyKey(context.Background(), "missing"); !errors.Is(err, scheduling.ErrNotFound) {
		t.Fatalf("missing key: %v", err)
	}
}

func TestLoadDay(t *testing.T) {
	e := setup(t, 2, 1)
	ctx := context.Background()
	inactive := e.f.Bay(e.shop.Dealer, e.shop.BayType)
	if _, err := pool.Exec(ctx, `UPDATE service_bays SET active = false WHERE id = $1`, inactive); err != nil {
		t.Fatal(err)
	}
	uncertified := e.f.Technician(e.shop.Dealer, "08:00", "18:00")
	e.f.TimeOff(e.shop.Techs[1], e.at.Add(4*time.Hour), e.at.Add(5*time.Hour))
	e.insert(t, e.row(e.shop.Techs[0], e.shop.Bays[0], e.cust, e.veh, e.at, 60))

	dealer, err := e.st.GetDealership(ctx, e.shop.Dealer)
	if err != nil {
		t.Fatal(err)
	}
	st, err := e.st.GetServiceType(ctx, e.shop.ServiceType)
	if err != nil {
		t.Fatal(err)
	}
	day, err := e.st.LoadDay(ctx, dealer, st, scheduling.DateOf(e.at, dealer.Location))
	if err != nil {
		t.Fatalf("LoadDay: %v", err)
	}
	if day.Hours == nil || day.Hours.Open != 8*60 || day.Hours.Close != 18*60 {
		t.Fatalf("hours = %+v", day.Hours)
	}
	if len(day.Technicians) != 2 || len(day.Bays) != 1 {
		t.Fatalf("techs = %d, bays = %d (uncertified %s and inactive bay must be excluded)", len(day.Technicians), len(day.Bays), uncertified)
	}
	for _, td := range day.Technicians {
		if len(td.Shifts) != 1 {
			t.Fatalf("tech %s shifts = %v", td.ID, td.Shifts)
		}
		switch td.ID {
		case e.shop.Techs[0]:
			if len(td.Bookings) != 1 {
				t.Fatalf("tech 0 bookings = %v", td.Bookings)
			}
		case e.shop.Techs[1]:
			if len(td.TimeOff) != 1 {
				t.Fatalf("tech 1 time off = %v", td.TimeOff)
			}
		}
	}
	if len(day.Bays[0].Bookings) != 1 || !day.Bays[0].Bookings[0].BlockedUntil.Equal(e.at.Add(75*time.Minute)) {
		t.Fatalf("bay bookings = %+v", day.Bays[0].Bookings)
	}
}

func TestListAppointments(t *testing.T) {
	e := setup(t, 2, 2)
	ctx := context.Background()
	c2, v2 := e.f.CustomerWithVehicle()
	first, _ := e.insert(t, e.row(e.shop.Techs[0], e.shop.Bays[0], e.cust, e.veh, e.at, 60))
	second, _ := e.insert(t, e.row(e.shop.Techs[1], e.shop.Bays[1], c2, v2, e.at.Add(-time.Hour), 60))
	if _, err := e.st.CancelAppointment(ctx, first, time.Now()); err != nil {
		t.Fatal(err)
	}
	day := scheduling.DateOf(e.at, e.shop.Location).Bounds(e.shop.Location)

	all, err := e.st.ListAppointments(ctx, e.shop.Dealer, day, nil, 10)
	if err != nil || len(all) != 2 || all[0].ID != second || all[1].ID != first {
		t.Fatalf("all = %+v, %v", all, err)
	}
	if all[0].Location.String() != "Asia/Bangkok" || all[0].Technician.Name == "" || all[0].ServiceBay.Name == "" {
		t.Fatalf("joined fields missing: %+v", all[0])
	}
	confirmed := scheduling.StatusConfirmed
	only, err := e.st.ListAppointments(ctx, e.shop.Dealer, day, &confirmed, 10)
	if err != nil || len(only) != 1 || only[0].ID != second {
		t.Fatalf("confirmed = %+v, %v", only, err)
	}
	limited, err := e.st.ListAppointments(ctx, e.shop.Dealer, day, nil, 1)
	if err != nil || len(limited) != 1 {
		t.Fatalf("limit not applied: %d, %v", len(limited), err)
	}
}

func TestLookupsReturnNotFound(t *testing.T) {
	e := setup(t, 1, 1)
	ctx := context.Background()
	missing := uuid.New()
	checks := map[string]error{}
	_, checks["dealership"] = e.st.GetDealership(ctx, missing)
	_, checks["service type"] = e.st.GetServiceType(ctx, missing)
	_, checks["customer"] = e.st.GetCustomer(ctx, missing)
	_, checks["vehicle"] = e.st.GetVehicle(ctx, missing)
	_, checks["technician"] = e.st.GetTechnician(ctx, missing)
	_, checks["appointment"] = e.st.GetAppointment(ctx, missing)
	for what, err := range checks {
		if !errors.Is(err, scheduling.ErrNotFound) {
			t.Errorf("%s: %v, want ErrNotFound", what, err)
		}
	}
}

func (e env) load(t *testing.T, date scheduling.Date) scheduling.DaySnapshot {
	t.Helper()
	ctx := context.Background()
	dealer, err := e.st.GetDealership(ctx, e.shop.Dealer)
	if err != nil {
		t.Fatal(err)
	}
	serviceType, err := e.st.GetServiceType(ctx, e.shop.ServiceType)
	if err != nil {
		t.Fatal(err)
	}
	day, err := e.st.LoadDay(ctx, dealer, serviceType, date)
	if err != nil {
		t.Fatalf("LoadDay: %v", err)
	}
	return day
}

func TestInTxSetsIsolationAndStatementTimeout(t *testing.T) {
	e := setup(t, 1, 1)
	isolation, timeout, err := store.TxSettings(context.Background(), e.st)
	if err != nil {
		t.Fatal(err)
	}
	if isolation != "read committed" || timeout != "4s" {
		t.Fatalf("transaction_isolation = %q, statement_timeout = %q", isolation, timeout)
	}
}

func TestWeekdayZeroIsSunday(t *testing.T) {
	// 2026-12-06 is a Sunday. The schema stores Go's time.Weekday, where
	// Sunday is 0. Hours and the shift exist only on weekday 0, so a store
	// that treats Monday as 0 loads them on the 7th and misses the 6th.
	e := setup(t, 1, 1)
	ctx := context.Background()
	sunday := scheduling.Date{Year: 2026, Month: time.December, Day: 6}
	monday := scheduling.Date{Year: 2026, Month: time.December, Day: 7}
	if sunday.Weekday() != time.Sunday || monday.Weekday() != time.Monday {
		t.Fatalf("calendar: %s is %s, %s is %s", sunday, sunday.Weekday(), monday, monday.Weekday())
	}
	if _, err := pool.Exec(ctx, `DELETE FROM dealership_hours WHERE dealership_id = $1 AND weekday <> 0`, e.shop.Dealer); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM technician_shifts WHERE technician_id = $1 AND weekday <> 0`, e.shop.Techs[0]); err != nil {
		t.Fatal(err)
	}

	sun := e.load(t, sunday)
	if sun.Hours == nil || sun.Hours.Open != 8*60 || sun.Hours.Close != 18*60 {
		t.Fatalf("sunday hours = %+v", sun.Hours)
	}
	if len(sun.Technicians) != 1 || sun.Technicians[0].ID != e.shop.Techs[0] || len(sun.Technicians[0].Shifts) != 1 {
		t.Fatalf("sunday technicians = %+v", sun.Technicians)
	}
	if sun.Technicians[0].Shifts[0].Start != 8*60 || sun.Technicians[0].Shifts[0].End != 18*60 {
		t.Fatalf("sunday shift = %+v", sun.Technicians[0].Shifts)
	}

	mon := e.load(t, monday)
	if mon.Hours != nil {
		t.Fatalf("monday hours = %+v, want closed", mon.Hours)
	}
	if len(mon.Technicians) != 1 || len(mon.Technicians[0].Shifts) != 0 {
		t.Fatalf("monday technicians = %+v, want the technician with no shift", mon.Technicians)
	}
}

func TestClosedDayIsNotAnError(t *testing.T) {
	// No dealership_hours row means the day is closed. LoadDay must return a
	// snapshot with nil Hours, not ErrNotFound from the missing row.
	e := setup(t, 1, 1)
	if _, err := pool.Exec(context.Background(), `DELETE FROM dealership_hours WHERE dealership_id = $1`, e.shop.Dealer); err != nil {
		t.Fatal(err)
	}
	day := e.load(t, scheduling.DateOf(e.at, e.shop.Location))
	if day.Hours != nil {
		t.Fatalf("hours = %+v, want nil", day.Hours)
	}
}

func TestIsCertified(t *testing.T) {
	e := setup(t, 1, 1)
	ctx := context.Background()
	ok, err := e.st.IsCertified(ctx, e.shop.Techs[0], e.shop.ServiceType)
	if err != nil || !ok {
		t.Fatalf("certified technician = %v, %v", ok, err)
	}
	uncertified := e.f.Technician(e.shop.Dealer, "08:00", "18:00")
	ok, err = e.st.IsCertified(ctx, uncertified, e.shop.ServiceType)
	if err != nil || ok {
		t.Fatalf("technician without a certification row = %v, %v", ok, err)
	}
}

func TestVehicleHasOverlap(t *testing.T) {
	e := setup(t, 1, 1)
	ctx := context.Background()
	window := scheduling.Interval{Start: e.at, End: e.at.Add(time.Hour)}
	ok, err := e.st.VehicleHasOverlap(ctx, e.veh, window)
	if err != nil || ok {
		t.Fatalf("no appointment = %v, %v", ok, err)
	}
	if _, c := e.insert(t, e.row(e.shop.Techs[0], e.shop.Bays[0], e.cust, e.veh, e.at, 60)); c != scheduling.NoConflict {
		t.Fatalf("insert conflicted: %v", c)
	}
	ok, err = e.st.VehicleHasOverlap(ctx, e.veh, window)
	if err != nil || !ok {
		t.Fatalf("confirmed overlap = %v, %v", ok, err)
	}
}

func TestInactiveTechnicianExcludedFromLoadDay(t *testing.T) {
	e := setup(t, 2, 1)
	ctx := context.Background()
	inactive := e.shop.Techs[0]
	if _, err := pool.Exec(ctx, `UPDATE technicians SET active = false WHERE id = $1`, inactive); err != nil {
		t.Fatal(err)
	}
	day := e.load(t, scheduling.DateOf(e.at, e.shop.Location))
	if len(day.Technicians) != 1 || day.Technicians[0].ID != e.shop.Techs[1] {
		t.Fatalf("techs = %+v, want only %s", day.Technicians, e.shop.Techs[1])
	}
}
