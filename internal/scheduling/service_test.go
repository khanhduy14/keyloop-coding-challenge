package scheduling

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

// fakeStore is an in-memory Store. It proves the service's control flow only;
// overlap prevention is proven against PostgreSQL in the integration tests.
type fakeStore struct {
	dealer     Dealership
	st         ServiceType
	customers  map[uuid.UUID]bool
	vehicles   map[uuid.UUID]Vehicle
	techs      map[uuid.UUID]Technician
	certified  map[uuid.UUID]bool
	day        DaySnapshot
	vehBusy    bool
	byKey      map[string]keyed
	conflicts  []Conflict // scripted TryInsert results, consumed in order
	inserted   []NewAppointment
	attempted  []NewAppointment
	afterFirst func() // runs after the first FindByIdempotencyKey miss
	lookups    int
	appts      map[uuid.UUID]Appointment // Get and Cancel; Book still uses the insert path
	cancelled  []cancelCall
	listRows   []Appointment
	listed     listCall
}

type keyed struct {
	appt Appointment
	hash []byte
}

type cancelCall struct {
	id uuid.UUID
	at time.Time
}

type listCall struct {
	dealershipID uuid.UUID
	day          Interval
	status       *Status
	limit        int
}

func (f *fakeStore) FindByIdempotencyKey(_ context.Context, key string) (Appointment, []byte, error) {
	f.lookups++
	k, ok := f.byKey[key]
	if !ok {
		if f.lookups == 1 && f.afterFirst != nil {
			f.afterFirst()
		}
		return Appointment{}, nil, ErrNotFound
	}
	return k.appt, k.hash, nil
}
func (f *fakeStore) GetDealership(_ context.Context, id uuid.UUID) (Dealership, error) {
	if id != f.dealer.ID {
		return Dealership{}, ErrNotFound
	}
	return f.dealer, nil
}
func (f *fakeStore) GetServiceType(_ context.Context, id uuid.UUID) (ServiceType, error) {
	if id != f.st.ID {
		return ServiceType{}, ErrNotFound
	}
	return f.st, nil
}
func (f *fakeStore) GetCustomer(_ context.Context, id uuid.UUID) (Customer, error) {
	if !f.customers[id] {
		return Customer{}, ErrNotFound
	}
	return Customer{ID: id}, nil
}
func (f *fakeStore) GetVehicle(_ context.Context, id uuid.UUID) (Vehicle, error) {
	v, ok := f.vehicles[id]
	if !ok {
		return Vehicle{}, ErrNotFound
	}
	return v, nil
}
func (f *fakeStore) GetTechnician(_ context.Context, id uuid.UUID) (Technician, error) {
	t, ok := f.techs[id]
	if !ok {
		return Technician{}, ErrNotFound
	}
	return t, nil
}
func (f *fakeStore) IsCertified(_ context.Context, techID, _ uuid.UUID) (bool, error) {
	return f.certified[techID], nil
}
func (f *fakeStore) VehicleHasOverlap(context.Context, uuid.UUID, Interval) (bool, error) {
	return f.vehBusy, nil
}
func (f *fakeStore) LoadDay(_ context.Context, _ Dealership, _ ServiceType, date Date) (DaySnapshot, error) {
	d := f.day
	d.Date = date
	return d, nil
}
func (f *fakeStore) InTx(ctx context.Context, fn func(Tx) error) error { return fn(f) }
func (f *fakeStore) TryInsert(_ context.Context, a NewAppointment) (uuid.UUID, Conflict, error) {
	f.attempted = append(f.attempted, a)
	if len(f.conflicts) > 0 {
		c := f.conflicts[0]
		f.conflicts = f.conflicts[1:]
		if c != NoConflict {
			return uuid.Nil, c, nil
		}
	}
	f.inserted = append(f.inserted, a)
	return idN(250), NoConflict, nil
}
func (f *fakeStore) GetAppointment(_ context.Context, id uuid.UUID) (Appointment, error) {
	if a, ok := f.appts[id]; ok {
		return a, nil
	}
	if id != idN(250) || len(f.inserted) == 0 {
		return Appointment{}, ErrNotFound
	}
	a := f.inserted[len(f.inserted)-1]
	return Appointment{ID: id, Status: StatusConfirmed, Technician: NamedRef{ID: a.TechnicianID}, ServiceBay: NamedRef{ID: a.ServiceBayID}, StartAt: a.StartAt, EndAt: a.EndAt}, nil
}
func (f *fakeStore) ListAppointments(_ context.Context, id uuid.UUID, day Interval, status *Status, limit int) ([]Appointment, error) {
	f.listed = listCall{dealershipID: id, day: day, status: status, limit: limit}
	n := len(f.listRows)
	if limit < n {
		n = limit
	}
	out := make([]Appointment, n)
	copy(out, f.listRows)
	return out, nil
}
func (f *fakeStore) CancelAppointment(_ context.Context, id uuid.UUID, at time.Time) (Appointment, error) {
	f.cancelled = append(f.cancelled, cancelCall{id: id, at: at})
	a, ok := f.appts[id]
	if !ok {
		return Appointment{}, ErrNotFound
	}
	a.Status = StatusCancelled
	return a, nil
}

var (
	customerID = idN(100)
	vehicleID  = idN(101)
	otherCust  = idN(102)
)

// newFixture: two technicians (1, 2) and two bays (11, 12), all free all day.
// "now" is 2026-11-30 12:00 Bangkok, the day before the snapshot date.
func newFixture(t *testing.T) (*fakeStore, *Service, BookingRequest) {
	t.Helper()
	day := baseDay(t)
	day.Technicians = []TechnicianDay{{ID: idN(1), Shifts: fullShift()}, {ID: idN(2), Shifts: fullShift()}}
	day.Bays = []BayDay{{ID: idN(11)}, {ID: idN(12)}}
	f := &fakeStore{
		dealer:    day.Dealership,
		st:        day.ServiceType,
		customers: map[uuid.UUID]bool{customerID: true, otherCust: true},
		vehicles:  map[uuid.UUID]Vehicle{vehicleID: {ID: vehicleID, CustomerID: customerID}},
		techs: map[uuid.UUID]Technician{
			idN(1): {ID: idN(1), DealershipID: day.Dealership.ID, Active: true},
			idN(2): {ID: idN(2), DealershipID: day.Dealership.ID, Active: true},
			idN(3): {ID: idN(3), DealershipID: day.Dealership.ID, Active: false},
		},
		certified: map[uuid.UUID]bool{idN(1): true, idN(2): true, idN(3): true},
		day:       day,
		byKey:     map[string]keyed{},
	}
	loc := day.Dealership.Location
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, loc)
	svc := NewService(f, func() time.Time { return now }, nil)
	req := BookingRequest{
		DealershipID:  day.Dealership.ID,
		CustomerID:    customerID,
		VehicleID:     vehicleID,
		ServiceTypeID: day.ServiceType.ID,
		StartAt:       time.Date(2026, 12, 1, 10, 0, 0, 0, loc),
	}
	return f, svc, req
}

func wantCode(t *testing.T, err error, code Code) {
	t.Helper()
	if got := CodeOf(err); got != code {
		t.Fatalf("code = %q (err %v), want %q", got, err, code)
	}
}

func TestBookHappyPathPicksBestPair(t *testing.T) {
	f, svc, req := newFixture(t)
	res, err := svc.Book(context.Background(), req)
	if err != nil {
		t.Fatalf("Book: %v", err)
	}
	if res.Replayed || res.Appointment.Technician.ID != idN(1) || res.Appointment.ServiceBay.ID != idN(11) {
		t.Fatalf("unexpected result %+v", res)
	}
	got := f.inserted[0]
	if !got.EndAt.Equal(req.StartAt.Add(60*time.Minute)) || !got.BayReleasedAt.Equal(got.EndAt.Add(15*time.Minute)) {
		t.Fatalf("window not derived from service type and buffer: %+v", got)
	}
}

func TestBookPrecedence(t *testing.T) {
	// Each case breaks one step and also breaks every later step where it can,
	// so passing proves the step order is the precedence order.
	cases := []struct {
		name  string
		setup func(f *fakeStore, req *BookingRequest)
		want  Code
	}{
		{"unknown dealership", func(f *fakeStore, r *BookingRequest) {
			r.DealershipID = idN(99)
			r.StartAt = r.StartAt.Add(-72 * time.Hour)
		}, CodeNotFound},
		{"unknown preferred technician", func(f *fakeStore, r *BookingRequest) {
			p := idN(98)
			r.PreferredTechnicianID = &p
			r.CustomerID = otherCust
		}, CodeNotFound},
		{"vehicle owned by someone else", func(f *fakeStore, r *BookingRequest) {
			r.CustomerID = otherCust
			r.StartAt = r.StartAt.Add(-72 * time.Hour)
		}, CodeVehicleNotOwned},
		{"start in the past", func(f *fakeStore, r *BookingRequest) {
			r.StartAt = r.StartAt.Add(-72 * time.Hour)
			f.day.Hours = nil
		}, CodeStartInPast},
		{"outside opening hours", func(f *fakeStore, r *BookingRequest) {
			r.StartAt = r.StartAt.Add(9 * time.Hour)
			f.day.Technicians, f.day.Bays = nil, nil
		}, CodeOutsideOpeningHours},
		{"preferred technician inactive", func(f *fakeStore, r *BookingRequest) {
			p := idN(3)
			r.PreferredTechnicianID = &p
			f.day.Bays = nil
		}, CodeTechnicianNotQualified},
		{"preferred technician not certified", func(f *fakeStore, r *BookingRequest) {
			p := idN(2)
			r.PreferredTechnicianID = &p
			f.certified[idN(2)] = false
		}, CodeTechnicianNotQualified},
		{"nobody qualified", func(f *fakeStore, r *BookingRequest) {
			f.day.Technicians = nil
			f.day.Bays = nil
		}, CodeNoQualifiedTechnician},
		{"no compatible bay", func(f *fakeStore, r *BookingRequest) {
			f.day.Bays = nil
			f.vehBusy = true
		}, CodeNoCompatibleBay},
		{"vehicle already booked", func(f *fakeStore, r *BookingRequest) {
			f.vehBusy = true
			for i := range f.day.Technicians {
				f.day.Technicians[i].Shifts = nil
			}
		}, CodeVehicleAlreadyBooked},
		{"technicians all busy", func(f *fakeStore, r *BookingRequest) {
			for i := range f.day.Technicians {
				f.day.Technicians[i].Shifts = nil
			}
			f.day.Bays = []BayDay{{ID: idN(11), Bookings: []Booking{{Start: r.StartAt, End: r.StartAt.Add(time.Hour), BlockedUntil: r.StartAt.Add(2 * time.Hour)}}}}
		}, CodeTechnicianUnavailable},
		{"bays all busy", func(f *fakeStore, r *BookingRequest) {
			f.day.Bays = []BayDay{{ID: idN(11), Bookings: []Booking{{Start: r.StartAt, End: r.StartAt.Add(time.Hour), BlockedUntil: r.StartAt.Add(2 * time.Hour)}}}}
		}, CodeBayUnavailable},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f, svc, req := newFixture(t)
			c.setup(f, &req)
			_, err := svc.Book(context.Background(), req)
			wantCode(t, err, c.want)
			if len(f.attempted) != 0 {
				t.Fatalf("insert attempted despite %s", c.want)
			}
		})
	}
}

func TestBookConflictsCarrySuggestions(t *testing.T) {
	f, svc, req := newFixture(t)
	f.day.Bays = []BayDay{{ID: idN(11), Bookings: []Booking{{Start: req.StartAt, End: req.StartAt.Add(time.Hour), BlockedUntil: req.StartAt.Add(75 * time.Minute)}}}}
	_, err := svc.Book(context.Background(), req)
	var be *Error
	if !errors.As(err, &be) || be.Code != CodeBayUnavailable {
		t.Fatalf("err = %v", err)
	}
	if len(be.Suggestions) != 3 || be.Location == nil {
		t.Fatalf("suggestions = %v, location = %v", be.Suggestions, be.Location)
	}
	// The closest free starts to 10:00 are 08:45 (ends 09:45, buffer to 10:00) and 11:15.
	first := be.Suggestions[0].Start.In(be.Location).Format("15:04")
	if first != "08:45" && first != "11:15" {
		t.Fatalf("nearest suggestion = %s", first)
	}
}

func TestInsertLoop(t *testing.T) {
	cases := []struct {
		name      string
		conflicts []Conflict
		wantPairs [][2]byte // (tech, bay) attempted, in order
		wantCode  Code
	}{
		{"technician conflict advances technician only", []Conflict{ConflictTechnician}, [][2]byte{{1, 11}, {2, 11}}, ""},
		{"bay conflict advances bay only", []Conflict{ConflictBay}, [][2]byte{{1, 11}, {1, 12}}, ""},
		{"vehicle conflict stops", []Conflict{ConflictVehicle}, [][2]byte{{1, 11}}, CodeVehicleAlreadyBooked},
		{"both lists exhausted", []Conflict{ConflictTechnician, ConflictTechnician}, [][2]byte{{1, 11}, {2, 11}}, CodeConflictRetryExhausted},
		{"key race reported as conflict", []Conflict{ConflictIdempotencyKey}, [][2]byte{{1, 11}}, CodeConflictRetryExhausted},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f, svc, req := newFixture(t)
			f.conflicts = c.conflicts
			_, err := svc.Book(context.Background(), req)
			if c.wantCode == "" && err != nil {
				t.Fatalf("Book: %v", err)
			}
			if c.wantCode != "" {
				wantCode(t, err, c.wantCode)
			}
			if len(f.attempted) != len(c.wantPairs) {
				t.Fatalf("attempts = %d, want %d", len(f.attempted), len(c.wantPairs))
			}
			for i, p := range c.wantPairs {
				if f.attempted[i].TechnicianID != idN(p[0]) || f.attempted[i].ServiceBayID != idN(p[1]) {
					t.Fatalf("attempt %d = (%v, %v), want (%d, %d)", i, f.attempted[i].TechnicianID, f.attempted[i].ServiceBayID, p[0], p[1])
				}
			}
		})
	}
}

func TestInsertLoopStopsAtCap(t *testing.T) {
	f, svc, req := newFixture(t)
	f.day.Technicians, f.day.Bays = nil, nil
	for i := byte(1); i <= 20; i++ {
		f.day.Technicians = append(f.day.Technicians, TechnicianDay{ID: idN(i), Shifts: fullShift()})
		f.day.Bays = append(f.day.Bays, BayDay{ID: idN(100 + i)})
	}
	for range 30 {
		f.conflicts = append(f.conflicts, ConflictTechnician)
	}
	_, err := svc.Book(context.Background(), req)
	wantCode(t, err, CodeConflictRetryExhausted)
	if len(f.attempted) != MaxInsertAttempts {
		t.Fatalf("attempts = %d, want %d", len(f.attempted), MaxInsertAttempts)
	}
}

func TestIdempotency(t *testing.T) {
	key := "k-1"

	t.Run("replay returns stored appointment before any rule runs", func(t *testing.T) {
		f, svc, req := newFixture(t)
		req.IdempotencyKey = &key
		stored := Appointment{ID: idN(77), Status: StatusCancelled}
		f.byKey[key] = keyed{appt: stored, hash: RequestHash(req)}
		f.day.Hours = nil // would fail step 3 if rules ran
		res, err := svc.Book(context.Background(), req)
		if err != nil || !res.Replayed || res.Appointment.ID != idN(77) {
			t.Fatalf("res = %+v, err = %v", res, err)
		}
	})

	t.Run("same key, different body", func(t *testing.T) {
		f, svc, req := newFixture(t)
		req.IdempotencyKey = &key
		other := req
		other.StartAt = req.StartAt.Add(time.Hour)
		f.byKey[key] = keyed{appt: Appointment{ID: idN(77)}, hash: RequestHash(other)}
		_, err := svc.Book(context.Background(), req)
		wantCode(t, err, CodeIdempotencyKeyReused)
	})

	t.Run("loser of a same-key race gets the winner's appointment", func(t *testing.T) {
		f, svc, req := newFixture(t)
		req.IdempotencyKey = &key
		winner := Appointment{ID: idN(78), Status: StatusConfirmed}
		// The winner commits after our step 0 lookup; we then trip the
		// vehicle constraint, and step 9 must find the winner.
		f.afterFirst = func() { f.byKey[key] = keyed{appt: winner, hash: RequestHash(req)} }
		f.conflicts = []Conflict{ConflictVehicle}
		res, err := svc.Book(context.Background(), req)
		if err != nil || !res.Replayed || res.Appointment.ID != idN(78) {
			t.Fatalf("res = %+v, err = %v", res, err)
		}
	})

	t.Run("a conflict without a matching key stays a conflict", func(t *testing.T) {
		f, svc, req := newFixture(t)
		req.IdempotencyKey = &key
		f.conflicts = []Conflict{ConflictVehicle}
		_, err := svc.Book(context.Background(), req)
		wantCode(t, err, CodeVehicleAlreadyBooked)
		if f.lookups != 2 {
			t.Fatalf("lookups = %d, want 2 (step 0 and step 9)", f.lookups)
		}
	})
}

func TestGet(t *testing.T) {
	f, svc, _ := newFixture(t)
	id := idN(40)
	stored := Appointment{
		ID:      id,
		Status:  StatusConfirmed,
		StartAt: time.Date(2026, 12, 1, 9, 0, 0, 0, f.dealer.Location),
	}
	f.appts = map[uuid.UUID]Appointment{id: stored}

	got, err := svc.Get(context.Background(), id)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got != stored {
		t.Fatalf("Get = %+v, want %+v", got, stored)
	}
	_, err = svc.Get(context.Background(), idN(41))
	wantCode(t, err, CodeNotFound)
}

func TestCancel(t *testing.T) {
	f, svc, _ := newFixture(t)
	id := idN(42)
	f.appts = map[uuid.UUID]Appointment{id: {ID: id, Status: StatusConfirmed}}
	// newFixture's clock is the day before the slot. Cancel must pass that
	// clock through; time.Now would be a different instant.
	wantAt := time.Date(2026, 11, 30, 12, 0, 0, 0, f.dealer.Location)

	got, err := svc.Cancel(context.Background(), id)
	if err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if got.ID != id || got.Status != StatusCancelled {
		t.Fatalf("Cancel = %+v, want %v cancelled", got, id)
	}
	if len(f.cancelled) != 1 || f.cancelled[0].id != id || !f.cancelled[0].at.Equal(wantAt) {
		t.Fatalf("cancel call = %+v, want %v at %s", f.cancelled, id, wantAt)
	}

	_, err = svc.Cancel(context.Background(), idN(43))
	wantCode(t, err, CodeNotFound)
	if len(f.cancelled) != 2 || f.cancelled[1].id != idN(43) {
		t.Fatalf("unknown cancel call = %+v", f.cancelled)
	}
}

func TestListTruncation(t *testing.T) {
	// Not the fixture snapshot date, so bounds have to come from this argument.
	date := Date{Year: 2026, Month: time.December, Day: 3}
	status := StatusConfirmed

	assertQuery := func(t *testing.T, f *fakeStore) {
		t.Helper()
		want := date.Bounds(f.dealer.Location)
		if f.listed.dealershipID != f.dealer.ID || f.listed.status != &status || f.listed.limit != 1001 ||
			!f.listed.day.Start.Equal(want.Start) || !f.listed.day.End.Equal(want.End) {
			t.Fatalf("query id=%v status=%p limit=%d day=[%s,%s), want id=%v status=%p limit=1001 day=[%s,%s)",
				f.listed.dealershipID, f.listed.status, f.listed.limit, f.listed.day.Start, f.listed.day.End,
				f.dealer.ID, &status, want.Start, want.End)
		}
	}

	t.Run("one past the limit", func(t *testing.T) {
		f, svc, _ := newFixture(t)
		rows := make([]Appointment, 1001)
		for i := range rows {
			rows[i].ID[14] = byte(i >> 8)
			rows[i].ID[15] = byte(i)
		}
		f.listRows = rows
		got, err := svc.List(context.Background(), f.dealer.ID, date, &status)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if !got.Truncated || len(got.Appointments) != 1000 {
			t.Fatalf("truncated=%v len=%d, want true and 1000", got.Truncated, len(got.Appointments))
		}
		if got.Appointments[0].ID != rows[0].ID || got.Appointments[999].ID != rows[999].ID {
			t.Fatalf("kept the wrong end of the page")
		}
		assertQuery(t, f)
	})

	t.Run("under the limit", func(t *testing.T) {
		f, svc, _ := newFixture(t)
		f.listRows = []Appointment{{ID: idN(1)}, {ID: idN(2)}}
		got, err := svc.List(context.Background(), f.dealer.ID, date, &status)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if got.Truncated || len(got.Appointments) != 2 || got.Appointments[0].ID != idN(1) || got.Appointments[1].ID != idN(2) {
			t.Fatalf("list = truncated %v %+v, want both rows", got.Truncated, got.Appointments)
		}
		assertQuery(t, f)
	})
}

func TestAvailabilityUsesInjectedClock(t *testing.T) {
	f, _, _ := newFixture(t)
	loc := f.dealer.Location
	// 10:00 on the open day. Wall time for this project is the next day, so a
	// computeSlots(time.Now()) drops every slot and the later-slot check fails.
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, loc)
	svc := NewService(f, func() time.Time { return now }, nil)
	date := Date{Year: 2026, Month: time.December, Day: 1}

	got, err := svc.Availability(context.Background(), f.dealer.ID, f.st.ID, date)
	if err != nil {
		t.Fatalf("Availability: %v", err)
	}
	if got.SlotMinutes != 15 || got.Location != loc {
		t.Fatalf("SlotMinutes=%d location=%v, want 15 and the dealership location", got.SlotMinutes, got.Location)
	}
	var later bool
	for _, slot := range got.Slots {
		if !slot.Start.After(now) {
			t.Fatalf("slot %s is not after 10:00", slot.Start.In(loc).Format("15:04"))
		}
		if slot.Start.Equal(now.Add(15*time.Minute)) || slot.Start.Equal(now.Add(time.Hour)) {
			later = true
		}
	}
	if !later {
		t.Fatal("neither 10:15 nor 11:00 was returned")
	}
}
