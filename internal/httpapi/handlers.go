// Package httpapi exposes the scheduling service over REST. It maps HTTP to
// domain calls and domain errors to RFC 9457 problems; it holds no booking
// rules.
package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"scheduler/api"
	"scheduler/internal/observability"
	"scheduler/internal/scheduling"
)

// Service is what the handlers need from scheduling. Handler tests use a stub
// to produce every error code without a database.
type Service interface {
	Book(ctx context.Context, req scheduling.BookingRequest) (scheduling.BookingResult, error)
	Get(ctx context.Context, id uuid.UUID) (scheduling.Appointment, error)
	List(ctx context.Context, dealershipID uuid.UUID, date scheduling.Date, status *scheduling.Status) (scheduling.AppointmentList, error)
	Cancel(ctx context.Context, id uuid.UUID) (scheduling.Appointment, error)
	Availability(ctx context.Context, dealershipID, serviceTypeID uuid.UUID, date scheduling.Date) (scheduling.Availability, error)
}

// Pinger reports database readiness; *pgxpool.Pool satisfies it.
type Pinger interface {
	Ping(ctx context.Context) error
}

type Deps struct {
	Service        Service
	DB             Pinger
	Logger         *slog.Logger
	Metrics        *observability.Metrics
	RequestTimeout time.Duration
}

type server struct {
	svc            Service
	db             Pinger
	log            *slog.Logger
	metrics        *observability.Metrics
	requestTimeout time.Duration
}

// NewHandler builds the full HTTP handler: tracing, then request
// observation, then routing.
func NewHandler(d Deps) http.Handler {
	a := &server{svc: d.Service, db: d.DB, log: d.Logger, metrics: d.Metrics, requestTimeout: d.RequestTimeout}
	if a.requestTimeout == 0 {
		a.requestTimeout = 5 * time.Second
	}
	mux := http.NewServeMux()
	route := func(pattern string, h http.HandlerFunc) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			infoFrom(r.Context()).route = pattern
			// otelhttp starts the span before routing, when only the method
			// is known; name it by route pattern once the mux has matched.
			span := trace.SpanFromContext(r.Context())
			span.SetName(pattern)
			span.SetAttributes(attribute.String("http.route", pattern))
			h(w, r)
		})
	}
	route("POST /v1/appointments", a.book)
	route("GET /v1/appointments", a.list)
	route("GET /v1/appointments/{id}", a.get)
	route("POST /v1/appointments/{id}/cancel", a.cancel)
	route("GET /v1/availability", a.availability)
	route("GET /healthz", a.healthz)
	route("GET /readyz", a.readyz)
	route("GET /metrics", a.metrics.Handler().ServeHTTP)
	route("GET /openapi.yaml", serveSpec)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// Raw paths would give scanners unbounded span names; match the
		// "unmatched" label the metrics and access log already use.
		trace.SpanFromContext(r.Context()).SetName("unmatched")
		writeProblem(w, r, newProblem(r, string(scheduling.CodeNotFound), "no such route"))
	})
	// exportedSpanName runs after the handler returns. otelhttp calls it
	// again then, and that result is the name that is actually exported,
	// overwriting any SetName done inside the route. The catch-all is
	// registered as "/", so without this a request to /nope is exported
	// as "GET /".
	return otelhttp.NewHandler(a.observe(mux), "http.server", otelhttp.WithSpanNameFormatter(exportedSpanName))
}

// exportedSpanName chooses the exported span name from the matched pattern.
// A matched pattern already includes the method ("GET /healthz"). An empty
// pattern or the catch-all "/" is not a real route.
func exportedSpanName(_ string, r *http.Request) string {
	if r.Pattern == "" || r.Pattern == "/" {
		return "unmatched"
	}
	return r.Pattern
}

func (a *server) book(w http.ResponseWriter, r *http.Request) {
	req, errs := decodeBooking(w, r)
	if len(errs) > 0 {
		writeInvalid(w, r, errs)
		return
	}
	res, err := a.svc.Book(r.Context(), req)
	if err != nil {
		a.writeError(w, r, err)
		return
	}
	if res.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
		writeJSON(w, http.StatusOK, toAppointmentDTO(res.Appointment))
		return
	}
	w.Header().Set("Location", "/v1/appointments/"+res.Appointment.ID.String())
	writeJSON(w, http.StatusCreated, toAppointmentDTO(res.Appointment))
}

func (a *server) pathID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeInvalid(w, r, []fieldError{{"id", "must be a UUID"}})
		return uuid.Nil, false
	}
	return id, true
}

func (a *server) get(w http.ResponseWriter, r *http.Request) {
	id, ok := a.pathID(w, r)
	if !ok {
		return
	}
	appt, err := a.svc.Get(r.Context(), id)
	if err != nil {
		a.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toAppointmentDTO(appt))
}

func (a *server) cancel(w http.ResponseWriter, r *http.Request) {
	id, ok := a.pathID(w, r)
	if !ok {
		return
	}
	appt, err := a.svc.Cancel(r.Context(), id)
	if err != nil {
		a.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toAppointmentDTO(appt))
}

func (a *server) list(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var errs []fieldError
	dealer := queryUUID(q, "dealership_id", &errs)
	date := queryDate(q, &errs)
	status := queryStatus(q, &errs)
	if len(errs) > 0 {
		writeInvalid(w, r, errs)
		return
	}
	list, err := a.svc.List(r.Context(), dealer, date, status)
	if err != nil {
		a.writeError(w, r, err)
		return
	}
	out := appointmentListDTO{Appointments: []appointmentDTO{}, Truncated: list.Truncated}
	for _, appt := range list.Appointments {
		out.Appointments = append(out.Appointments, toAppointmentDTO(appt))
	}
	writeJSON(w, http.StatusOK, out)
}

func (a *server) availability(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var errs []fieldError
	dealer := queryUUID(q, "dealership_id", &errs)
	st := queryUUID(q, "service_type_id", &errs)
	date := queryDate(q, &errs)
	if len(errs) > 0 {
		writeInvalid(w, r, errs)
		return
	}
	avail, err := a.svc.Availability(r.Context(), dealer, st, date)
	if err != nil {
		a.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toAvailabilityDTO(avail))
}

func (a *server) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, statusDTO{Status: "ok"})
}

func (a *server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := a.db.Ping(ctx); err != nil {
		a.log.WarnContext(r.Context(), "readiness check failed", "error", err)
		writeProblem(w, r, newProblem(r, codeUnavailable, "database is not reachable"))
		return
	}
	writeJSON(w, http.StatusOK, statusDTO{Status: "ready"})
}

func serveSpec(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml")
	_, _ = w.Write(api.Spec)
}
