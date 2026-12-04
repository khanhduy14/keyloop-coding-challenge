package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"scheduler/internal/httpapi"
	"scheduler/internal/observability"
	"scheduler/internal/scheduling"
)

// The global tracer provider ignores every SetTracerProvider after the first.
// go test -count=N reuses this process, so a second recorder would stay empty.
// One provider is installed for the package; each run clears the recorder.
var (
	spanOnce sync.Once
	spanRec  *tracetest.SpanRecorder
)

// stubService returns whatever the test configures. It lets every error code
// be produced without a database.
type stubService struct {
	bookRes   scheduling.BookingResult
	err       error
	lastBook  scheduling.BookingRequest
	appt      scheduling.Appointment
	list      scheduling.AppointmentList
	avail     scheduling.Availability
	panicking bool
}

func (s *stubService) Book(_ context.Context, r scheduling.BookingRequest) (scheduling.BookingResult, error) {
	if s.panicking {
		panic("boom")
	}
	s.lastBook = r
	return s.bookRes, s.err
}
func (s *stubService) Get(context.Context, uuid.UUID) (scheduling.Appointment, error) {
	return s.appt, s.err
}
func (s *stubService) List(context.Context, uuid.UUID, scheduling.Date, *scheduling.Status) (scheduling.AppointmentList, error) {
	return s.list, s.err
}
func (s *stubService) Cancel(context.Context, uuid.UUID) (scheduling.Appointment, error) {
	return s.appt, s.err
}
func (s *stubService) Availability(context.Context, uuid.UUID, uuid.UUID, scheduling.Date) (scheduling.Availability, error) {
	return s.avail, s.err
}

type pinger struct{ err error }

func (p pinger) Ping(context.Context) error { return p.err }

var bkk, _ = time.LoadLocation("Asia/Bangkok")

func sampleAppointment() scheduling.Appointment {
	start := time.Date(2026, 12, 1, 9, 0, 0, 0, bkk)
	return scheduling.Appointment{
		ID: uuid.New(), Status: scheduling.StatusConfirmed,
		DealershipID: uuid.New(), CustomerID: uuid.New(), VehicleID: uuid.New(),
		ServiceType: scheduling.ServiceTypeRef{ID: uuid.New(), Code: "OIL_CHANGE"},
		Technician:  scheduling.NamedRef{ID: uuid.New(), Name: "Ari"},
		ServiceBay:  scheduling.NamedRef{ID: uuid.New(), Name: "Bay 1"},
		StartAt:     start, EndAt: start.Add(time.Hour), Location: bkk,
		CreatedAt: time.Date(2026, 11, 29, 16, 0, 0, 0, time.UTC),
	}
}

type testServer struct {
	h       http.Handler
	svc     *stubService
	db      *pinger
	logs    *bytes.Buffer
	c       contract
	metrics *observability.Metrics
}

func newTestServer(t *testing.T) *testServer {
	t.Helper()
	ts := &testServer{svc: &stubService{}, db: &pinger{}, logs: &bytes.Buffer{}, c: loadContract(t), metrics: observability.NewMetrics()}
	ts.h = httpapi.NewHandler(httpapi.Deps{
		Service: ts.svc, DB: ts.db, Logger: observability.NewLogger(ts.logs, slog.LevelInfo), Metrics: ts.metrics,
	})
	return ts
}

// do sends a request, validates the response against the spec, and returns it.
func (ts *testServer) do(t *testing.T, method, target, body string, header map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	for k, v := range header {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	ts.h.ServeHTTP(rec, req)
	ts.c.check(t, httptest.NewRequest(method, target, nil), rec)
	return rec
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("decode %q: %v", rec.Body.String(), err)
	}
	return v
}

type problemBody struct {
	Code        string                   `json:"code"`
	Status      int                      `json:"status"`
	RequestID   string                   `json:"request_id"`
	Detail      string                   `json:"detail"`
	Errors      []struct{ Field string } `json:"errors"`
	Suggestions []struct {
		StartAt string `json:"start_at"`
	} `json:"suggestions"`
}

func validBody() string {
	return `{"dealership_id":"` + uuid.NewString() + `","customer_id":"` + uuid.NewString() +
		`","vehicle_id":"` + uuid.NewString() + `","service_type_id":"` + uuid.NewString() +
		`","start_at":"2026-12-01T09:00:00+07:00"}`
}

func TestBookCreated(t *testing.T) {
	ts := newTestServer(t)
	appt := sampleAppointment()
	ts.svc.bookRes = scheduling.BookingResult{Appointment: appt}
	rec := ts.do(t, "POST", "/v1/appointments", validBody(), map[string]string{"Idempotency-Key": "k1"})
	if rec.Code != http.StatusCreated || rec.Header().Get("Location") != "/v1/appointments/"+appt.ID.String() {
		t.Fatalf("status %d, location %q", rec.Code, rec.Header().Get("Location"))
	}
	got := decode[map[string]any](t, rec)
	if got["start_at"] != "2026-12-01T09:00:00+07:00" || got["created_at"] != "2026-11-29T16:00:00Z" {
		t.Fatalf("times not rendered in dealership offset / UTC: %v", got)
	}
	if ts.svc.lastBook.IdempotencyKey == nil || *ts.svc.lastBook.IdempotencyKey != "k1" {
		t.Fatal("Idempotency-Key not passed to the service")
	}
}

func TestBookStartWithFractionalSecond(t *testing.T) {
	ts := newTestServer(t)
	ts.svc.bookRes = scheduling.BookingResult{Appointment: sampleAppointment()}
	const start = "2026-12-01T09:00:00.5+07:00"
	body := strings.Replace(validBody(), "2026-12-01T09:00:00+07:00", start, 1)
	rec := ts.do(t, "POST", "/v1/appointments", body, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status %d %s", rec.Code, rec.Body)
	}
	want, err := time.Parse(time.RFC3339Nano, start)
	if err != nil {
		t.Fatal(err)
	}
	if !ts.svc.lastBook.StartAt.Equal(want) {
		t.Fatalf("StartAt = %s, want %s", ts.svc.lastBook.StartAt.Format(time.RFC3339Nano), want.Format(time.RFC3339Nano))
	}
}

func TestBookReplay(t *testing.T) {
	ts := newTestServer(t)
	ts.svc.bookRes = scheduling.BookingResult{Appointment: sampleAppointment(), Replayed: true}
	rec := ts.do(t, "POST", "/v1/appointments", validBody(), nil)
	if rec.Code != http.StatusOK || rec.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("status %d, header %q", rec.Code, rec.Header().Get("Idempotent-Replayed"))
	}
}

func TestBookValidation(t *testing.T) {
	cases := []struct {
		name, body, field string
		header            map[string]string
	}{
		{"malformed JSON", `{`, "body", nil},
		{"unknown field", strings.Replace(validBody(), `{`, `{"end_at":"x",`, 1), "body", nil},
		{"two JSON objects", validBody() + validBody(), "body", nil},
		{"missing start", `{"dealership_id":"` + uuid.NewString() + `"}`, "start_at", nil},
		{"bad uuid", strings.Replace(validBody(), `"customer_id":"`, `"customer_id":"x`, 1), "customer_id", nil},
		{"start without offset", strings.Replace(validBody(), "+07:00", "", 1), "start_at", nil},
		{"notes too long", strings.Replace(validBody(), `}`, `,"notes":"`+strings.Repeat("é", 1001)+`"}`, 1), "notes", nil},
		{"key too long", validBody(), "Idempotency-Key", map[string]string{"Idempotency-Key": strings.Repeat("k", 256)}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ts := newTestServer(t)
			rec := ts.do(t, "POST", "/v1/appointments", c.body, c.header)
			p := decode[problemBody](t, rec)
			if rec.Code != http.StatusBadRequest || p.Code != "INVALID_REQUEST" {
				t.Fatalf("status %d code %s", rec.Code, p.Code)
			}
			found := false
			for _, e := range p.Errors {
				found = found || e.Field == c.field
			}
			if !found {
				t.Fatalf("errors %v do not mention %s", p.Errors, c.field)
			}
		})
	}
}

func TestErrorMapping(t *testing.T) {
	cases := []struct {
		err    error
		status int
		code   string
	}{
		{&scheduling.Error{Code: scheduling.CodeNotFound}, 404, "NOT_FOUND"},
		{&scheduling.Error{Code: scheduling.CodeStartInPast}, 422, "START_IN_PAST"},
		{&scheduling.Error{Code: scheduling.CodeOutsideOpeningHours}, 422, "OUTSIDE_OPENING_HOURS"},
		{&scheduling.Error{Code: scheduling.CodeVehicleNotOwned}, 422, "VEHICLE_NOT_OWNED_BY_CUSTOMER"},
		{&scheduling.Error{Code: scheduling.CodeIdempotencyKeyReused}, 422, "IDEMPOTENCY_KEY_REUSED"},
		{&scheduling.Error{Code: scheduling.CodeNoQualifiedTechnician}, 422, "NO_QUALIFIED_TECHNICIAN"},
		{&scheduling.Error{Code: scheduling.CodeTechnicianNotQualified}, 422, "TECHNICIAN_NOT_QUALIFIED"},
		{&scheduling.Error{Code: scheduling.CodeNoCompatibleBay}, 422, "NO_COMPATIBLE_BAY"},
		{&scheduling.Error{Code: scheduling.CodeTechnicianUnavailable}, 409, "TECHNICIAN_UNAVAILABLE"},
		{&scheduling.Error{Code: scheduling.CodeBayUnavailable}, 409, "BAY_UNAVAILABLE"},
		{&scheduling.Error{Code: scheduling.CodeVehicleAlreadyBooked}, 409, "VEHICLE_ALREADY_BOOKED"},
		{&scheduling.Error{Code: scheduling.CodeConflictRetryExhausted}, 409, "CONFLICT_RETRY_EXHAUSTED"},
		{errors.Join(scheduling.ErrUnavailable, errors.New("conn refused")), 503, "UNAVAILABLE"},
		{context.DeadlineExceeded, 503, "UNAVAILABLE"},
		{errors.New("pq: secret table detail"), 500, "INTERNAL"},
	}
	for _, c := range cases {
		t.Run(c.code, func(t *testing.T) {
			ts := newTestServer(t)
			ts.svc.err = c.err
			rec := ts.do(t, "POST", "/v1/appointments", validBody(), map[string]string{"X-Request-ID": "req-123"})
			p := decode[problemBody](t, rec)
			if rec.Code != c.status || p.Code != c.code || p.Status != c.status || p.RequestID != "req-123" {
				t.Fatalf("got %d %+v", rec.Code, p)
			}
			if rec.Header().Get("Content-Type") != "application/problem+json" {
				t.Fatalf("content type %q", rec.Header().Get("Content-Type"))
			}
			if strings.Contains(rec.Body.String(), "secret") {
				t.Fatal("internal error detail leaked to the client")
			}
		})
	}
}

func TestConflictSuggestionsRenderedInDealershipTime(t *testing.T) {
	ts := newTestServer(t)
	start := time.Date(2026, 12, 1, 11, 15, 0, 0, time.UTC)
	ts.svc.err = &scheduling.Error{Code: scheduling.CodeBayUnavailable, Location: bkk,
		Suggestions: []scheduling.Slot{{Start: start, End: start.Add(time.Hour)}}}
	rec := ts.do(t, "POST", "/v1/appointments", validBody(), nil)
	p := decode[problemBody](t, rec)
	if len(p.Suggestions) != 1 || p.Suggestions[0].StartAt != "2026-12-01T18:15:00+07:00" {
		t.Fatalf("suggestions = %+v", p.Suggestions)
	}
}

func TestReadEndpoints(t *testing.T) {
	ts := newTestServer(t)
	appt := sampleAppointment()
	ts.svc.appt = appt
	ts.svc.list = scheduling.AppointmentList{Appointments: []scheduling.Appointment{appt}}
	ts.svc.avail = scheduling.Availability{Location: bkk, SlotMinutes: 15, Slots: []scheduling.Slot{{Start: appt.StartAt, End: appt.EndAt, AvailableTechnicians: 1, AvailableBays: 2}}}
	d := uuid.NewString()

	for _, target := range []string{
		"/v1/appointments/" + appt.ID.String(),
		"/v1/appointments?dealership_id=" + d + "&date=2026-12-01&status=confirmed",
		"/v1/availability?dealership_id=" + d + "&service_type_id=" + uuid.NewString() + "&date=2026-12-01",
		"/healthz",
		"/readyz",
	} {
		if rec := ts.do(t, "GET", target, "", nil); rec.Code != http.StatusOK {
			t.Fatalf("GET %s = %d %s", target, rec.Code, rec.Body)
		}
	}
	if rec := ts.do(t, "POST", "/v1/appointments/"+appt.ID.String()+"/cancel", "", nil); rec.Code != http.StatusOK {
		t.Fatalf("cancel = %d", rec.Code)
	}
}

func TestQueryValidation(t *testing.T) {
	ts := newTestServer(t)
	for _, target := range []string{
		"/v1/appointments?date=2026-12-01",
		"/v1/appointments?dealership_id=" + uuid.NewString() + "&date=2026-13-01",
		"/v1/appointments?dealership_id=" + uuid.NewString() + "&date=2026-12-01&status=pending",
		"/v1/availability?dealership_id=" + uuid.NewString() + "&date=2026-12-01",
		"/v1/appointments/not-a-uuid",
	} {
		if rec := ts.do(t, "GET", target, "", nil); rec.Code != http.StatusBadRequest {
			t.Fatalf("GET %s = %d, want 400", target, rec.Code)
		}
	}
}

func TestReadyzReportsDatabaseDown(t *testing.T) {
	ts := newTestServer(t)
	ts.db.err = errors.New("connection refused")
	if rec := ts.do(t, "GET", "/readyz", "", nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz = %d", rec.Code)
	}
}

func TestPanicBecomes500AndIsLogged(t *testing.T) {
	ts := newTestServer(t)
	ts.svc.panicking = true
	rec := ts.do(t, "POST", "/v1/appointments", validBody(), nil)
	if rec.Code != http.StatusInternalServerError || !strings.Contains(ts.logs.String(), `"msg":"panic"`) {
		t.Fatalf("status %d, logs %s", rec.Code, ts.logs)
	}
}

func TestAccessLogAndMetrics(t *testing.T) {
	ts := newTestServer(t)
	ts.svc.err = &scheduling.Error{Code: scheduling.CodeBayUnavailable}
	ts.do(t, "POST", "/v1/appointments", validBody(), map[string]string{"X-Request-ID": "bad\nid"})

	var line map[string]any
	for _, l := range strings.Split(strings.TrimSpace(ts.logs.String()), "\n") {
		if strings.Contains(l, `"http_request"`) {
			_ = json.Unmarshal([]byte(l), &line)
		}
	}
	if line["route"] != "POST /v1/appointments" || line["code"] != "BAY_UNAVAILABLE" || line["status"] != float64(409) {
		t.Fatalf("access log = %v", line)
	}
	if id, _ := line["request_id"].(string); id == "" || strings.Contains(id, "\n") {
		t.Fatalf("unsafe request id accepted: %q", id)
	}

	rec := httptest.NewRecorder()
	ts.h.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body, _ := io.ReadAll(rec.Body)
	if !strings.Contains(string(body), `http_requests_total{method="POST",route="POST /v1/appointments",status="409"} 1`) {
		t.Fatalf("metric missing:\n%s", body)
	}
}

func TestSpanNames(t *testing.T) {
	spanOnce.Do(func() {
		spanRec = tracetest.NewSpanRecorder()
		otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRec)))
	})
	spanRec.Reset()
	ts := newTestServer(t)

	assertSpan := func(target, want string, forbidden ...string) {
		t.Helper()
		spanRec.Reset()
		rec := httptest.NewRecorder()
		ts.h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
		var names []string
		for _, s := range spanRec.Ended() {
			names = append(names, s.Name())
		}
		ok := false
		for _, name := range names {
			if name == want {
				ok = true
			}
			for _, bad := range forbidden {
				if name == bad {
					t.Fatalf("GET %s produced span %q; spans %v", target, name, names)
				}
			}
		}
		if !ok {
			t.Fatalf("GET %s spans %v, want %q", target, names, want)
		}
	}
	assertSpan("/healthz", "GET /healthz")
	assertSpan("/nope", "unmatched", "GET /", "/nope", "GET /nope")
}

func TestUnknownRouteIsProblem(t *testing.T) {
	ts := newTestServer(t)
	rec := httptest.NewRecorder()
	ts.h.ServeHTTP(rec, httptest.NewRequest("GET", "/nope", nil))
	if rec.Code != http.StatusNotFound || rec.Header().Get("Content-Type") != "application/problem+json" {
		t.Fatalf("status %d type %q", rec.Code, rec.Header().Get("Content-Type"))
	}
}
