package scheduling_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"scheduler/internal/scheduling"
	"scheduler/internal/store"
	"scheduler/internal/testdb"
)

// These tests run the real service against the real store. They live in the
// external test package because package scheduling importing store would be
// an import cycle; export_test.go exposes SetBeforeInsert to them.

var pool *pgxpool.Pool

func TestMain(m *testing.M) { testdb.Main(m, &pool) }

// conflictCounter records constraint conflicts so a test can prove the
// race-retry path ran instead of passing for another reason.
type conflictCounter struct {
	scheduling.NopRecorder
	mu    sync.Mutex
	kinds []string
}

func (c *conflictCounter) ConstraintConflict(kind string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.kinds = append(c.kinds, kind)
}

type harness struct {
	svc       *scheduling.Service
	f         *testdb.Fixture
	shop      testdb.Shop
	now       *time.Time
	conflicts *conflictCounter
}

func newHarness(t *testing.T, techs, bays int) harness {
	t.Helper()
	testdb.RequireDB(t, pool)
	testdb.Reset(t, pool)
	f := testdb.NewFixture(t, pool)
	now := time.Now()
	h := harness{f: f, shop: f.Shop(techs, bays), now: &now, conflicts: &conflictCounter{}}
	h.svc = scheduling.NewService(store.New(pool), func() time.Time { return *h.now }, h.conflicts)
	return h
}

func (h harness) request(at time.Time) scheduling.BookingRequest {
	cust, veh := h.f.CustomerWithVehicle()
	return scheduling.BookingRequest{
		DealershipID: h.shop.Dealer, CustomerID: cust, VehicleID: veh,
		ServiceTypeID: h.shop.ServiceType, StartAt: at,
	}
}

// bookConcurrently runs every Book only after all goroutines are waiting on
// start. Closing start as soon as they are created lets whichever ones the
// scheduler has already run finish entering Book before the rest exist.
func (h harness) bookConcurrently(reqs []scheduling.BookingRequest) ([]scheduling.BookingResult, []error) {
	results := make([]scheduling.BookingResult, len(reqs))
	errs := make([]error, len(reqs))
	start := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(len(reqs))
	done.Add(len(reqs))
	for i, r := range reqs {
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			results[i], errs[i] = h.svc.Book(context.Background(), r)
		}()
	}
	ready.Wait()
	close(start)
	done.Wait()
	return results, errs
}

func TestConcurrentBookingsNeverDoubleBook(t *testing.T) {
	// k=1 cannot deadlock: one technician and one bay are one resource, and a
	// wait cycle needs two. The lock proof is the k=3 statement-timeout failure.
	for _, k := range []int{1, 3} {
		t.Run(fmt.Sprintf("k=%d", k), func(t *testing.T) {
			h := newHarness(t, k, k)
			at := h.shop.Tomorrow(time.Now(), 10, 0)
			reqs := make([]scheduling.BookingRequest, 50)
			for i := range reqs {
				reqs[i] = h.request(at) // 50 distinct customers and vehicles
			}
			results, errs := h.bookConcurrently(reqs)

			booked := 0
			techs, bays := map[uuid.UUID]bool{}, map[uuid.UUID]bool{}
			for i, err := range errs {
				switch {
				case err == nil:
					booked++
					techs[results[i].Appointment.Technician.ID] = true
					bays[results[i].Appointment.ServiceBay.ID] = true
				case scheduling.CodeOf(err).IsConflict():
				default:
					t.Fatalf("request %d: unexpected error %v", i, err)
				}
			}
			if booked != k || len(techs) != k || len(bays) != k {
				t.Fatalf("booked = %d with %d technicians and %d bays, want exactly %d of each", booked, len(techs), len(bays), k)
			}
		})
	}
}

func TestConcurrentSameKeyProducesOneAppointment(t *testing.T) {
	h := newHarness(t, 3, 3)
	req := h.request(h.shop.Tomorrow(time.Now(), 10, 0))
	key := "same-key-" + uuid.NewString()
	req.IdempotencyKey = &key
	reqs := make([]scheduling.BookingRequest, 10)
	for i := range reqs {
		reqs[i] = req
	}
	results, errs := h.bookConcurrently(reqs)

	created, replayed := 0, 0
	var id uuid.UUID
	for i, err := range errs {
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		if id == uuid.Nil {
			id = results[i].Appointment.ID
		}
		if results[i].Appointment.ID != id {
			t.Fatalf("two appointments for one key: %s and %s", id, results[i].Appointment.ID)
		}
		if results[i].Replayed {
			replayed++
		} else {
			created++
		}
	}
	if created != 1 || replayed != 9 {
		t.Fatalf("created = %d, replayed = %d, want 1 and 9", created, replayed)
	}
}

func TestReplayAfterStartTimePasses(t *testing.T) {
	h := newHarness(t, 1, 1)
	req := h.request(h.shop.Tomorrow(time.Now(), 10, 0))
	key := "late-replay"
	req.IdempotencyKey = &key
	first, err := h.svc.Book(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	*h.now = req.StartAt.Add(2 * time.Hour) // the appointment is now in the past
	again, err := h.svc.Book(context.Background(), req)
	if err != nil || !again.Replayed || again.Appointment.ID != first.Appointment.ID {
		t.Fatalf("replay after start: %+v, %v", again, err)
	}
}

func TestRaceBetweenCandidateSelectionAndInsert(t *testing.T) {
	h := newHarness(t, 2, 2)
	at := h.shop.Tomorrow(time.Now(), 10, 0)
	req := h.request(at)
	rival := h.request(at)

	// After our candidates are chosen (both technicians look free), a rival
	// commits on the best-ranked technician. Our first insert must hit the
	// technician constraint and fall through to the second technician.
	var rivalResult scheduling.BookingResult
	fired := false
	scheduling.SetBeforeInsert(h.svc, func(ctx context.Context) {
		if fired {
			return
		}
		fired = true
		var err error
		rivalResult, err = h.svc.Book(ctx, rival)
		if err != nil {
			t.Errorf("rival booking: %v", err)
		}
	})
	res, err := h.svc.Book(context.Background(), req)
	if err != nil {
		t.Fatalf("Book: %v", err)
	}
	if res.Appointment.Technician.ID == rivalResult.Appointment.Technician.ID ||
		res.Appointment.ServiceBay.ID == rivalResult.Appointment.ServiceBay.ID {
		t.Fatalf("shared a resource with the rival: %+v vs %+v", res.Appointment, rivalResult.Appointment)
	}
	if len(h.conflicts.kinds) == 0 {
		t.Fatal("no constraint conflict recorded: the race-retry path did not run")
	}
}

func TestAvailabilityAgreesWithBooking(t *testing.T) {
	h := newHarness(t, 1, 1)
	ctx := context.Background()
	at := h.shop.Tomorrow(time.Now(), 10, 0)
	if _, err := h.svc.Book(ctx, h.request(at)); err != nil {
		t.Fatal(err)
	}
	date := scheduling.DateOf(at, h.shop.Location)
	avail, err := h.svc.Availability(ctx, h.shop.Dealer, h.shop.ServiceType, date)
	if err != nil {
		t.Fatal(err)
	}
	// Keyed by Unix seconds: time.Time values from different LoadLocation
	// calls carry different *Location pointers and are never == equal.
	listed := map[int64]bool{}
	for _, s := range avail.Slots {
		listed[s.Start.Unix()] = true
	}

	// Walk every grid start of the day. Each booking runs inside its own
	// test-scoped check: book, and if it succeeds, cancel so the next start
	// sees the same state.
	open := h.shop.Tomorrow(time.Now(), 8, 0)
	for start := open; !start.Add(time.Hour).After(h.shop.Tomorrow(time.Now(), 18, 0)); start = start.Add(scheduling.SlotStep) {
		res, err := h.svc.Book(ctx, h.request(start))
		if listed[start.Unix()] != (err == nil) {
			t.Fatalf("start %s: listed = %v, booking error = %v", start.In(h.shop.Location).Format("15:04"), listed[start.Unix()], err)
		}
		if err == nil {
			if _, err := h.svc.Cancel(ctx, res.Appointment.ID); err != nil {
				t.Fatal(err)
			}
		}
	}
}
