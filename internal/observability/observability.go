// Package observability builds the logger, the Prometheus registry and
// business metrics, and the OpenTelemetry tracer provider.
package observability

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// NewLogger returns a JSON slog logger.
func NewLogger(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level}))
}

// Metrics owns a private registry, so tests can build one per case without
// duplicate-registration panics. None of the labels is per-dealership:
// series count stays constant as dealerships are added.
type Metrics struct {
	Registry             *prometheus.Registry
	httpRequests         *prometheus.CounterVec
	httpDuration         *prometheus.HistogramVec
	bookingOutcomes      *prometheus.CounterVec
	constraintConflicts  *prometheus.CounterVec
	bookingAttempts      prometheus.Histogram
	availabilityDuration prometheus.Histogram
}

func NewMetrics() *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		httpRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "http_requests_total", Help: "HTTP requests by route pattern, method, and status.",
		}, []string{"route", "method", "status"}),
		httpDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "http_request_duration_seconds", Help: "HTTP request latency by route pattern.",
			Buckets: prometheus.DefBuckets,
		}, []string{"route"}),
		bookingOutcomes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "booking_outcomes_total", Help: "Booking results: BOOKED, REPLAYED, or a rejection code.",
		}, []string{"code"}),
		constraintConflicts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "booking_constraint_conflicts_total", Help: "Inserts rejected by an exclusion or unique constraint; a rising rate means requests are racing.",
		}, []string{"constraint"}),
		bookingAttempts: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "booking_attempts", Help: "Candidate pairs tried per booking.",
			Buckets: []float64{1, 2, 3, 5, 10},
		}),
		availabilityDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "availability_duration_seconds", Help: "Time to compute an availability response.",
			Buckets: prometheus.DefBuckets,
		}),
	}
	m.Registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.httpRequests, m.httpDuration, m.bookingOutcomes, m.constraintConflicts,
		m.bookingAttempts, m.availabilityDuration,
	)
	return m
}

func (m *Metrics) ObserveHTTP(route, method string, status int, d time.Duration) {
	m.httpRequests.WithLabelValues(route, method, strconv.Itoa(status)).Inc()
	m.httpDuration.WithLabelValues(route).Observe(d.Seconds())
}

// The four methods below implement scheduling.Recorder.

func (m *Metrics) BookingOutcome(code string)     { m.bookingOutcomes.WithLabelValues(code).Inc() }
func (m *Metrics) ConstraintConflict(kind string) { m.constraintConflicts.WithLabelValues(kind).Inc() }
func (m *Metrics) BookingAttempts(n int)          { m.bookingAttempts.Observe(float64(n)) }
func (m *Metrics) AvailabilityDuration(d time.Duration) {
	m.availabilityDuration.Observe(d.Seconds())
}

// Handler serves the registry in Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

// RegisterPool exports connection-pool statistics.
func (m *Metrics) RegisterPool(pool *pgxpool.Pool) {
	m.Registry.MustRegister(poolCollector{pool: pool})
}

var (
	poolAcquired = prometheus.NewDesc("pgxpool_acquired_conns", "Connections currently in use.", nil, nil)
	poolIdle     = prometheus.NewDesc("pgxpool_idle_conns", "Idle connections.", nil, nil)
	poolMax      = prometheus.NewDesc("pgxpool_max_conns", "Maximum pool size.", nil, nil)
	poolWaits    = prometheus.NewDesc("pgxpool_empty_acquire_total", "Acquires that had to wait for a connection.", nil, nil)
	poolWaitTime = prometheus.NewDesc("pgxpool_acquire_duration_seconds_total", "Total time spent acquiring connections.", nil, nil)
)

type poolCollector struct{ pool *pgxpool.Pool }

func (c poolCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{poolAcquired, poolIdle, poolMax, poolWaits, poolWaitTime} {
		ch <- d
	}
}

func (c poolCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.pool.Stat()
	ch <- prometheus.MustNewConstMetric(poolAcquired, prometheus.GaugeValue, float64(s.AcquiredConns()))
	ch <- prometheus.MustNewConstMetric(poolIdle, prometheus.GaugeValue, float64(s.IdleConns()))
	ch <- prometheus.MustNewConstMetric(poolMax, prometheus.GaugeValue, float64(s.MaxConns()))
	ch <- prometheus.MustNewConstMetric(poolWaits, prometheus.CounterValue, float64(s.EmptyAcquireCount()))
	ch <- prometheus.MustNewConstMetric(poolWaitTime, prometheus.CounterValue, s.AcquireDuration().Seconds())
}

// SetupTracing installs W3C trace-context propagation and, when endpoint is
// set, an OTLP/HTTP exporter. otlptracehttp reads OTEL_EXPORTER_OTLP_ENDPOINT
// itself; endpoint only switches tracing on. Without it the global provider
// stays a no-op. The returned function flushes spans on shutdown.
func SetupTracing(ctx context.Context, endpoint, serviceName string) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	if endpoint == "" {
		return func(context.Context) error { return nil }, nil
	}
	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", serviceName))),
	)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}
