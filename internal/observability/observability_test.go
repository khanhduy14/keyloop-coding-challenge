package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
)

func TestLoggerWritesJSON(t *testing.T) {
	var buf bytes.Buffer
	NewLogger(&buf, slog.LevelInfo).Info("hello", "request_id", "r1")
	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatalf("not JSON: %q", buf.String())
	}
	if line["msg"] != "hello" || line["request_id"] != "r1" {
		t.Fatalf("line = %v", line)
	}
}

func TestMetricsExposition(t *testing.T) {
	m := NewMetrics()
	m.ObserveHTTP("POST /v1/appointments", "POST", 201, 20*time.Millisecond)
	m.BookingOutcome("BOOKED")
	m.ConstraintConflict("technician")
	m.BookingAttempts(2)
	m.AvailabilityDuration(5 * time.Millisecond)

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body, _ := io.ReadAll(rec.Body)
	for _, want := range []string{
		`http_requests_total{method="POST",route="POST /v1/appointments",status="201"} 1`,
		// HistogramVec emits this name only after Observe. Removing that call, or renaming the metric, drops the substring.
		`http_request_duration_seconds`,
		`booking_outcomes_total{code="BOOKED"} 1`,
		`booking_constraint_conflicts_total{constraint="technician"} 1`,
		`booking_attempts_count 1`,
		`availability_duration_seconds_count 1`,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("metrics missing %q", want)
		}
	}
}

func TestTracingDisabledWithoutEndpoint(t *testing.T) {
	prevProp := otel.GetTextMapPropagator()
	defer otel.SetTextMapPropagator(prevProp)

	shutdown, err := SetupTracing(context.Background(), "", "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// Describe only publishes descriptors. The zero poolCollector keeps the pool nil so a Collect call would panic.
func TestPoolCollectorDescribe(t *testing.T) {
	ch := make(chan *prometheus.Desc)
	go func() {
		defer close(ch)
		poolCollector{}.Describe(ch)
	}()

	got := map[string]int{}
	for d := range ch {
		got[descFQName(d)]++
	}
	want := []string{
		"pgxpool_acquired_conns",
		"pgxpool_idle_conns",
		"pgxpool_max_conns",
		"pgxpool_empty_acquire_total",
		"pgxpool_acquire_duration_seconds_total",
	}
	for _, name := range want {
		if got[name] != 1 {
			t.Errorf("Describe %s count = %d, want 1; got %v", name, got[name], got)
		}
	}
	if len(got) != len(want) {
		t.Errorf("Describe produced %d names, want %d: %v", len(got), len(want), got)
	}
}

// descFQName reads the metric name from prometheus.Desc. The type does not export it; String does.
func descFQName(d *prometheus.Desc) string {
	const prefix = `fqName: "`
	s := d.String()
	i := strings.Index(s, prefix)
	if i < 0 {
		return s
	}
	s = s[i+len(prefix):]
	j := strings.IndexByte(s, '"')
	if j < 0 {
		return s
	}
	return s[:j]
}

// A nil shutdown error does not prove the global provider was left alone. SetupTracing always replaces the propagator, so the previous one is restored.
func TestSetupTracingEmptyEndpointKeepsTracerProvider(t *testing.T) {
	prevProp := otel.GetTextMapPropagator()
	defer otel.SetTextMapPropagator(prevProp)

	before := otel.GetTracerProvider()
	shutdown, err := SetupTracing(context.Background(), "", "scheduler")
	if err != nil {
		t.Fatal(err)
	}
	if shutdown == nil {
		t.Fatal("shutdown func is nil")
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if after := otel.GetTracerProvider(); after != before {
		t.Fatalf("GetTracerProvider() = %v, want the provider captured before SetupTracing (%v)", after, before)
	}
}
