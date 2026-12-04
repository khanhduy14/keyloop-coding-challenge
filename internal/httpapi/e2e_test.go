package httpapi_test

import (
	"fmt"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"scheduler/internal/httpapi"
	"scheduler/internal/observability"
	"scheduler/internal/scheduling"
	"scheduler/internal/store"
	"scheduler/internal/testdb"
)

var pool *pgxpool.Pool

func TestMain(m *testing.M) { testdb.Main(m, &pool) }

// TestEndToEnd drives the real handler, service and PostgreSQL through the
// full booking lifecycle, validating every response against the spec.
func TestEndToEnd(t *testing.T) {
	testdb.RequireDB(t, pool)
	testdb.Reset(t, pool)
	f := testdb.NewFixture(t, pool)
	shop := f.Shop(1, 1)
	cust, veh := f.CustomerWithVehicle()
	cust2, veh2 := f.CustomerWithVehicle()
	now := time.Now()
	at := shop.Tomorrow(now, 10, 0)

	metrics := observability.NewMetrics()
	ts := &testServer{c: loadContract(t)}
	ts.h = httpapi.NewHandler(httpapi.Deps{
		Service: scheduling.NewService(store.New(pool), time.Now, metrics),
		DB:      pool, Logger: slog.New(slog.DiscardHandler), Metrics: metrics,
	})
	body := func(c, v fmt.Stringer, start time.Time) string {
		return fmt.Sprintf(`{"dealership_id":%q,"customer_id":%q,"vehicle_id":%q,"service_type_id":%q,"start_at":%q}`,
			shop.Dealer, c, v, shop.ServiceType, start.Format(time.RFC3339))
	}
	key := map[string]string{"Idempotency-Key": "e2e-1"}

	created := ts.do(t, "POST", "/v1/appointments", body(cust, veh, at), key)
	if created.Code != http.StatusCreated {
		t.Fatalf("book = %d %s", created.Code, created.Body)
	}
	appt := decode[map[string]any](t, created)
	if appt["start_at"] != at.Format(time.RFC3339) {
		t.Fatalf("start_at = %v, want %s", appt["start_at"], at.Format(time.RFC3339))
	}

	if replay := ts.do(t, "POST", "/v1/appointments", body(cust, veh, at), key); replay.Code != http.StatusOK ||
		decode[map[string]any](t, replay)["id"] != appt["id"] {
		t.Fatalf("replay = %d %s", replay.Code, replay.Body)
	}

	// One technician and one bay: the same slot for another vehicle conflicts
	// and the problem offers the next free slots.
	conflict := ts.do(t, "POST", "/v1/appointments", body(cust2, veh2, at), nil)
	p := decode[problemBody](t, conflict)
	if conflict.Code != http.StatusConflict || len(p.Suggestions) == 0 {
		t.Fatalf("conflict = %d %+v", conflict.Code, p)
	}

	id := appt["id"].(string)
	if rec := ts.do(t, "POST", "/v1/appointments/"+id+"/cancel", "", nil); rec.Code != http.StatusOK ||
		decode[map[string]any](t, rec)["status"] != "cancelled" {
		t.Fatalf("cancel = %d %s", rec.Code, rec.Body)
	}
	if rec := ts.do(t, "POST", "/v1/appointments", body(cust2, veh2, at), nil); rec.Code != http.StatusCreated {
		t.Fatalf("rebook after cancel = %d %s", rec.Code, rec.Body)
	}

	date := at.Format(time.DateOnly)
	list := ts.do(t, "GET", fmt.Sprintf("/v1/appointments?dealership_id=%s&date=%s", shop.Dealer, date), "", nil)
	if n := len(decode[struct{ Appointments []any }](t, list).Appointments); n != 2 {
		t.Fatalf("listed %d appointments, want 2", n)
	}
	avail := ts.do(t, "GET", fmt.Sprintf("/v1/availability?dealership_id=%s&service_type_id=%s&date=%s", shop.Dealer, shop.ServiceType, date), "", nil)
	if avail.Code != http.StatusOK {
		t.Fatalf("availability = %d", avail.Code)
	}
	if rec := ts.do(t, "GET", "/readyz", "", nil); rec.Code != http.StatusOK {
		t.Fatalf("readyz = %d", rec.Code)
	}
}
