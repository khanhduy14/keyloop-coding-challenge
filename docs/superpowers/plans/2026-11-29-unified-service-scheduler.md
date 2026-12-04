# Unified Service Scheduler Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the Keyloop Scenario A backend: a Go REST API over PostgreSQL that books a service appointment only when a compatible bay and a qualified technician are both free for the whole duration, and persists it, with no double-booking under concurrency.

**Architecture:** `httpapi` (stdlib `ServeMux`, problem+json) → `scheduling` (pure booking rules, defines a `Store` interface, no SQL) ← `store` (pgx, transactions, savepoints, ordered row locks). PostgreSQL exclusion constraints are the double-booking guarantee; the application ranks candidates and walks two pointers on conflict. Observability via slog JSON, Prometheus, and OpenTelemetry.

**Tech Stack:** Go 1.27.4, PostgreSQL 16 (`btree_gist`), pgx v5.13.0, goose v3.30.2, otelpgx v0.13.0, prometheus/client_golang v1.25.0, OpenTelemetry v1.47.0 (otelhttp v0.72.0), kin-openapi v0.153.0, testcontainers-go v0.45.0, google/uuid v1.6.0, Docker Compose, distroless.

**Spec:** `docs/superpowers/specs/2026-11-29-unified-service-scheduler-design.md`. Section numbers below ("spec §6") refer to it.

**Status:** Executed. This is the plan as written before implementation. Per-task code reviews changed some code and tests afterwards (for example, HTTP span naming for unmatched routes and additional tests), so where this document and the source tree differ, the source tree is authoritative.

**Provenance:** Every file in this plan was compiled, linted (golangci-lint v2, 0 issues), and tested (`go test -race ./...`, all passing against PostgreSQL 16) in a prototype before the plan was written. The demo script was run against `docker compose`, and traces/metrics were confirmed in Jaeger and Prometheus. Copy the code exactly; deviations need a reason.

## Global Constraints

- Module path: `scheduler`. `go.mod` has `go 1.27.4` (an older local Go downloads 1.27.4 automatically).
- Dependencies: each task's `go get module@version` pins the version; then run `go mod tidy -e` after writing files and before any `go vet`/`go test` (without it, transitive `go.sum` entries are missing). `-e` lets tidy run while a package under test does not exist yet. The final `go.mod` must list exactly the versions in Tech Stack.
- No git operations. The user asked to ignore git; each task ends with a **Checkpoint** step instead of a commit.
- PostgreSQL 16; extension `btree_gist`; all instants `timestamptz`; half-open ranges `[)`.
- Exclusion constraint names are exact: `appointments_technician_overlap`, `appointments_bay_overlap`, `appointments_vehicle_overlap`; unique index `appointments_idempotency_key_uniq`.
- Insert transactions run at `READ COMMITTED` with `SET LOCAL statement_timeout = '4s'`; request deadline 5s; `MaxInsertAttempts = 10`.
- Row locks per attempt, inside the savepoint, in this order: vehicle, technician, bay, `FOR NO KEY UPDATE`.
- `LoadDay` runs in one `REPEATABLE READ READ ONLY` transaction.
- Slot grid 15 minutes (`SlotStep`), counted in elapsed time from opening.
- Errors: RFC 9457 `application/problem+json`; codes and statuses exactly as spec §9. 500 bodies never contain driver errors.
- SQLSTATE `23P01`/`23505` → typed conflicts; `57014`, `40P01`, connect errors, deadline exceeded → `ErrUnavailable` → `503 UNAVAILABLE`.
- `cmd/api/main.go` imports `time/tzdata` (distroless has no zoneinfo).
- HTTP server timeouts: read header 5s, read 10s, write 10s, idle 60s. Body limit 1 MB.
- Weekdays follow Go's `time.Weekday` (0 = Sunday).
- Backend code is commented to explain *why* (workspace rule); comments must not narrate the next line.
- Integration tests need a running Docker daemon (testcontainers) or `TEST_DATABASE_URL`. `go test -short` skips them.

## File Structure

| Path | Responsibility | Task |
|---|---|---|
| `go.mod`, `go.sum` | module `scheduler`, pinned deps | 1 (grown by later tasks) |
| `internal/config/config.go` (+ test) | env config, all errors at once | 1 |
| `internal/scheduling/types.go` | domain types | 2 |
| `internal/scheduling/errors.go` | business error codes, sentinels | 2 |
| `internal/scheduling/date.go` | local calendar date ↔ instants | 2 |
| `internal/scheduling/rules.go` | hours, shifts, free resources, ranking, slots | 2 |
| `internal/scheduling/hash.go` | idempotency request hash | 2 |
| `internal/scheduling/fixtures_test.go`, `rules_test.go` | unit tests for the above | 2 |
| `internal/scheduling/store.go` | `Store`, `Tx`, `Conflict`, `Recorder` interfaces | 3 |
| `internal/scheduling/service.go` | booking steps 0–9, list, cancel, availability | 3 |
| `internal/scheduling/service_test.go`, `tracing_test.go` | service unit tests with a fake store | 3 |
| `migrations/00001_schema.sql`, `migrations/embed.go` | schema incl. exclusion constraints | 4 |
| `internal/store/store.go` | pool, migrate, error classification | 4 |
| `internal/store/reference.go` | reference lookups | 4 |
| `internal/store/day.go` | `LoadDay` snapshot | 4 |
| `internal/store/appointments.go` | appointment queries, `InTx`, `TryInsert` with locks | 4 |
| `internal/testdb/testdb.go`, `fixtures.go` | test-only DB harness and fixtures | 4 |
| `internal/store/store_test.go` | constraint and query tests | 4 |
| `internal/scheduling/export_test.go`, `booking_integration_test.go` | concurrency proofs on real PostgreSQL | 5 |
| `internal/observability/observability.go` (+ test) | logger, metrics, tracing | 6 |
| `api/openapi.yaml`, `api/embed.go` | the HTTP contract | 7 |
| `internal/httpapi/*.go` | handlers, decoding, problems, middleware | 7 |
| `internal/httpapi/*_test.go` | contract-validated handler tests, e2e | 7 |
| `cmd/api/main.go` | entry point | 8 |
| `Dockerfile`, `.dockerignore`, `compose.yaml`, `deploy/prometheus.yml`, `Makefile` | runtime stack | 8 |
| `seed/seed.sql`, `scripts/demo.sh`, `requests.http` | demo data and client stubs | 9 |
| `.golangci.yml`, `.github/workflows/ci.yml` | lint and CI | 10 |
| `README.md`, `docs/system-design.md` | assessment deliverables | 11 |

---

### Task 1: Module scaffold and configuration

**Files:**
- Create: `go.mod`
- Create: `internal/config/config.go`
- Test: `internal/config/config_test.go`

**Interfaces:**
- Consumes: nothing.
- Produces: `config.Load(getenv func(string) string) (config.Config, error)`; `Config{DatabaseURL string; HTTPAddr string; LogLevel slog.Level; ShutdownTimeout time.Duration; OTLPEndpoint string; ServiceName string}`.

- [ ] **Step 1: Create the module**

Run from the repository root:

```bash
go mod init scheduler
go mod edit -go=1.27.4
```

Expected: `go.mod` contains `module scheduler` and `go 1.27.4`.

- [ ] **Step 2: Write the failing test**

`internal/config/config_test.go`:

```go
package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load(env(map[string]string{"DATABASE_URL": "postgres://x"}))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.HTTPAddr != ":8080" || cfg.LogLevel != slog.LevelInfo ||
		cfg.ShutdownTimeout != 10*time.Second || cfg.ServiceName != "scheduler" || cfg.OTLPEndpoint != "" {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

func TestLoadOverrides(t *testing.T) {
	cfg, err := Load(env(map[string]string{
		"DATABASE_URL":                "postgres://x",
		"HTTP_ADDR":                   ":9000",
		"LOG_LEVEL":                   "debug",
		"SHUTDOWN_TIMEOUT":            "3s",
		"OTEL_EXPORTER_OTLP_ENDPOINT": "http://jaeger:4318",
		"OTEL_SERVICE_NAME":           "sched-test",
	}))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.HTTPAddr != ":9000" || cfg.LogLevel != slog.LevelDebug || cfg.ShutdownTimeout != 3*time.Second ||
		cfg.OTLPEndpoint != "http://jaeger:4318" || cfg.ServiceName != "sched-test" {
		t.Fatalf("overrides not applied: %+v", cfg)
	}
}

func TestLoadReportsEveryProblem(t *testing.T) {
	_, err := Load(env(map[string]string{"LOG_LEVEL": "loud", "SHUTDOWN_TIMEOUT": "-1s"}))
	if err == nil {
		t.Fatal("expected error")
	}
	for _, want := range []string{"DATABASE_URL", "LOG_LEVEL", "SHUTDOWN_TIMEOUT"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
}
```

- [ ] **Step 3: Run it to verify it fails**

Run: `go mod tidy -e && go test ./internal/config/`
Expected: FAIL, build error `undefined: Load`.

- [ ] **Step 4: Implement**

`internal/config/config.go`:

```go
// Package config loads service configuration from environment variables.
// Startup fails fast on a missing or malformed value instead of running with a
// silently wrong default.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

// Config is the fully validated runtime configuration.
type Config struct {
	DatabaseURL     string
	HTTPAddr        string
	LogLevel        slog.Level
	ShutdownTimeout time.Duration
	// OTLPEndpoint only switches tracing on. The OTLP exporter reads
	// OTEL_EXPORTER_OTLP_ENDPOINT itself, so the value is not passed further.
	OTLPEndpoint string
	ServiceName  string
}

// Load reads configuration through getenv (os.Getenv in production, a map in
// tests) and returns every problem at once so an operator can fix them in one pass.
func Load(getenv func(string) string) (Config, error) {
	cfg := Config{
		DatabaseURL:     getenv("DATABASE_URL"),
		HTTPAddr:        withDefault(getenv("HTTP_ADDR"), ":8080"),
		LogLevel:        slog.LevelInfo,
		ShutdownTimeout: 10 * time.Second,
		OTLPEndpoint:    getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
		ServiceName:     withDefault(getenv("OTEL_SERVICE_NAME"), "scheduler"),
	}

	var errs []error
	if cfg.DatabaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL is required"))
	}
	if raw := getenv("LOG_LEVEL"); raw != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(strings.ToUpper(raw))); err != nil {
			errs = append(errs, fmt.Errorf("LOG_LEVEL %q: must be debug, info, warn, or error", raw))
		}
	}
	if raw := getenv("SHUTDOWN_TIMEOUT"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("SHUTDOWN_TIMEOUT %q: must be a positive Go duration such as 10s", raw))
		} else {
			cfg.ShutdownTimeout = d
		}
	}
	if err := errors.Join(errs...); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func withDefault(v, def string) string {
	if v == "" {
		return def
	}
	return v
}
```

- [ ] **Step 5: Run the tests**

Run: `go mod tidy -e && go vet ./... && go test ./internal/config/`
Expected: `ok  	scheduler/internal/config`

- [ ] **Step 6: Checkpoint**

`go test ./...` passes. No git (user instruction).

---

### Task 2: Domain types and pure booking rules

Pure functions only: no database, no I/O. These are the functions both booking and availability use, which is why the two cannot disagree (spec §8).

**Files:**
- Create: `internal/scheduling/types.go`, `errors.go`, `date.go`, `rules.go`, `hash.go`
- Test: `internal/scheduling/fixtures_test.go`, `internal/scheduling/rules_test.go`

**Interfaces:**
- Consumes: nothing from earlier tasks.
- Produces (used by every later task):
  - Types: `Status` (`StatusConfirmed`, `StatusCancelled`), `ClockTime` (minutes since local midnight), `Interval{Start, End time.Time}` with `Overlaps`, `Contains`; `Dealership{ID, Name, Location *time.Location, BayBufferMinutes}`; `OpeningHours`; `ServiceType`; `Customer`; `Vehicle`; `Technician`; `Shift`; `Booking{Start, End, BlockedUntil}`; `TechnicianDay`; `BayDay`; `DaySnapshot{Dealership, ServiceType, Date, Hours *OpeningHours, Technicians, Bays}`; `NamedRef`; `ServiceTypeRef`; `Appointment` (+ `DurationMinutes()`); `NewAppointment`; `BookingRequest`; `BookingResult{Appointment, Replayed}`; `AppointmentList{Appointments, Truncated}`; `Slot{Start, End, AvailableTechnicians, AvailableBays}`; `Availability{Location, SlotMinutes, Slots}`.
  - Errors: `type Code string` with the 12 `Code*` constants of spec §9, `Code.IsConflict()`, `type Error struct{Code; Detail; Suggestions []Slot; Location *time.Location}`, `CodeOf(error) Code`, sentinels `ErrNotFound`, `ErrUnavailable`.
  - Dates: `Date{Year, Month, Day}`, `ParseDate(string) (Date, error)`, `DateOf(time.Time, *time.Location) Date`, `Date.String()`, `Date.Weekday()`, `Date.At(loc, ClockTime) time.Time`, `Date.Bounds(loc) Interval`.
  - Rules (unexported, same package): `withinOpeningHours`, `freeTechnicians(day, w, only *uuid.UUID) []uuid.UUID`, `freeBays(day, w, blockedUntil time.Time) []uuid.UUID`, `computeSlots(day, now) []Slot`, `nearestSlots(slots, target, n) []Slot`; exported `SlotStep = 15 * time.Minute`.
  - `RequestHash(BookingRequest) []byte`.

- [ ] **Step 1: Add the dependency**

Run: `go get github.com/google/uuid@v1.6.0`

- [ ] **Step 2: Write the test fixtures**

`internal/scheduling/fixtures_test.go`:

```go
package scheduling

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

// Shared builders for the unit tests in this package.

func mustLoc(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Fatalf("load %s: %v", name, err)
	}
	return loc
}

func hm(h, m int) ClockTime { return ClockTime(h*60 + m) }

// at builds an instant from a local wall clock on d.
func at(d Date, loc *time.Location, h, m int) time.Time {
	return time.Date(d.Year, d.Month, d.Day, h, m, 0, 0, loc)
}

func idN(n byte) uuid.UUID {
	var u uuid.UUID
	u[15] = n
	return u
}

// baseDay is a Bangkok dealership open 08:00-18:00 with a 15-minute buffer and
// a 60-minute service. Tests add technicians and bays as needed.
func baseDay(t *testing.T) DaySnapshot {
	loc := mustLoc(t, "Asia/Bangkok")
	return DaySnapshot{
		Dealership:  Dealership{ID: idN(200), Name: "Test", Location: loc, BayBufferMinutes: 15},
		ServiceType: ServiceType{ID: idN(201), Code: "OIL_CHANGE", DurationMinutes: 60, RequiredBayTypeID: idN(202)},
		Date:        Date{Year: 2026, Month: time.December, Day: 1},
		Hours:       &OpeningHours{Open: hm(8, 0), Close: hm(18, 0)},
	}
}

func fullShift() []Shift { return []Shift{{Start: hm(8, 0), End: hm(18, 0)}} }

func window(d Date, loc *time.Location, h, m, minutes int) Interval {
	s := at(d, loc, h, m)
	return Interval{Start: s, End: s.Add(time.Duration(minutes) * time.Minute)}
}
```

- [ ] **Step 3: Write the failing tests**

`internal/scheduling/rules_test.go` (DST days, touching shifts, half-open time off, ranking ties, buffer, slot grid, request hash):

```go
package scheduling

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestParseDate(t *testing.T) {
	d, err := ParseDate("2026-12-01")
	if err != nil || d != (Date{2026, time.December, 1}) {
		t.Fatalf("got %v, %v", d, err)
	}
	for _, bad := range []string{"2026-02-30", "01/12/2026", ""} {
		if _, err := ParseDate(bad); err == nil {
			t.Errorf("ParseDate(%q) accepted an invalid date", bad)
		}
	}
}

func TestDateBoundsOnDSTDay(t *testing.T) {
	ny := mustLoc(t, "America/New_York")
	// 2026-03-08 is the US spring-forward day: 23 hours long.
	b := Date{2026, time.March, 8}.Bounds(ny)
	if got := b.End.Sub(b.Start); got != 23*time.Hour {
		t.Fatalf("spring-forward day length = %v, want 23h", got)
	}
}

func TestWithinOpeningHours(t *testing.T) {
	day := baseDay(t)
	loc := day.Dealership.Location
	d := day.Date
	closed := day
	closed.Hours = nil
	midnight := day
	midnight.Hours = &OpeningHours{Open: hm(20, 0), Close: hm(24, 0)}

	cases := []struct {
		name string
		day  DaySnapshot
		w    Interval
		want bool
	}{
		{"fits", day, window(d, loc, 9, 0, 60), true},
		{"starts at open", day, window(d, loc, 8, 0, 60), true},
		{"ends exactly at close", day, window(d, loc, 17, 0, 60), true},
		{"ends after close", day, window(d, loc, 17, 30, 60), false},
		{"starts before open", day, window(d, loc, 7, 30, 60), false},
		{"closed day", closed, window(d, loc, 9, 0, 60), false},
		{"ends exactly at a 24:00 close", midnight, window(d, loc, 23, 0, 60), true},
		{"crosses into the next local day", midnight, window(d, loc, 23, 30, 60), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := withinOpeningHours(c.day, c.w); got != c.want {
				t.Fatalf("got %v, want %v", got, c.want)
			}
		})
	}
}

func TestWithinOpeningHoursAcrossDST(t *testing.T) {
	ny := mustLoc(t, "America/New_York")
	day := baseDay(t)
	day.Dealership.Location = ny
	day.Hours = &OpeningHours{Open: hm(0, 0), Close: hm(6, 0)}

	// Spring forward 2026-03-08: 02:00 EST jumps to 03:00 EDT. A 120-minute
	// job from 01:30 EST ends at 04:30 EDT on the wall clock (3h of wall time
	// for 2h of real time) and must still fit before 06:00.
	day.Date = Date{2026, time.March, 8}
	start := time.Date(2026, 3, 8, 1, 30, 0, 0, ny)
	w := Interval{Start: start, End: start.Add(120 * time.Minute)}
	if got := w.End.In(ny).Format("15:04"); got != "04:30" {
		t.Fatalf("test setup: wall end = %s, want 04:30", got)
	}
	if !withinOpeningHours(day, w) {
		t.Fatal("window crossing the spring-forward gap rejected")
	}

	// Fall back 2026-11-01: 01:00-02:00 happens twice. The client's offset
	// picks the occurrence; the second 01:30 is EST (-05:00).
	day.Date = Date{2026, time.November, 1}
	second := time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC) // 01:30 EST
	if got := second.In(ny).Format("15:04 MST"); got != "01:30 EST" {
		t.Fatalf("test setup: got %s", got)
	}
	w = Interval{Start: second, End: second.Add(60 * time.Minute)}
	if !withinOpeningHours(day, w) {
		t.Fatal("window in the repeated fall-back hour rejected")
	}
}

func TestShiftCoverage(t *testing.T) {
	day := baseDay(t)
	loc, d := day.Dealership.Location, day.Date
	split := []Shift{{Start: hm(8, 0), End: hm(12, 0)}, {Start: hm(13, 0), End: hm(18, 0)}}
	touching := []Shift{{Start: hm(12, 0), End: hm(16, 0)}, {Start: hm(8, 0), End: hm(12, 0)}}

	cases := []struct {
		name   string
		shifts []Shift
		w      Interval
		want   bool
	}{
		{"inside one shift", split, window(d, loc, 9, 0, 60), true},
		{"falls in the lunch gap", split, window(d, loc, 11, 30, 60), false},
		{"covered only by two touching shifts", touching, window(d, loc, 11, 30, 60), true},
		{"no shift that day", nil, window(d, loc, 9, 0, 60), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := coveredByShifts(d, loc, c.shifts, c.w); got != c.want {
				t.Fatalf("got %v, want %v", got, c.want)
			}
		})
	}
}

func TestFreeTechnicians(t *testing.T) {
	day := baseDay(t)
	loc, d := day.Dealership.Location, day.Date
	w := window(d, loc, 10, 0, 60)

	onLeave := TechnicianDay{ID: idN(1), Shifts: fullShift(), TimeOff: []Interval{window(d, loc, 10, 30, 30)}}
	leaveEndsAtStart := TechnicianDay{ID: idN(2), Shifts: fullShift(), TimeOff: []Interval{window(d, loc, 9, 0, 60)}}
	booked := TechnicianDay{ID: idN(3), Shifts: fullShift(), Bookings: []Booking{{Start: at(d, loc, 10, 30), End: at(d, loc, 11, 30), BlockedUntil: at(d, loc, 11, 45)}}}
	idle := TechnicianDay{ID: idN(4), Shifts: fullShift()}
	day.Technicians = []TechnicianDay{onLeave, leaveEndsAtStart, booked, idle}

	got := freeTechnicians(day, w, nil)
	want := []uuid.UUID{idN(2), idN(4)}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("got %v, want %v", got, want)
	}

	only := idN(4)
	if got := freeTechnicians(day, w, &only); len(got) != 1 || got[0] != only {
		t.Fatalf("preferred filter: got %v", got)
	}
	busyOnly := idN(3)
	if got := freeTechnicians(day, w, &busyOnly); len(got) != 0 {
		t.Fatalf("busy preferred technician returned: %v", got)
	}
}

func TestRankingPrefersLeastBookedThenID(t *testing.T) {
	day := baseDay(t)
	loc, d := day.Dealership.Location, day.Date
	w := window(d, loc, 15, 0, 60)
	twoHours := []Booking{{Start: at(d, loc, 8, 0), End: at(d, loc, 10, 0), BlockedUntil: at(d, loc, 10, 15)}}
	// Only 1h of this booking falls on d; the rest is the previous day.
	spillover := []Booking{{Start: at(d, loc, -1, 0), End: at(d, loc, 1, 0), BlockedUntil: at(d, loc, 1, 15)}}
	day.Technicians = []TechnicianDay{
		{ID: idN(9), Shifts: fullShift(), Bookings: twoHours},
		{ID: idN(7), Shifts: fullShift()},
		{ID: idN(5), Shifts: fullShift()},
		{ID: idN(3), Shifts: fullShift(), Bookings: spillover},
	}
	got := freeTechnicians(day, w, nil)
	want := []uuid.UUID{idN(5), idN(7), idN(3), idN(9)}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("rank = %v, want %v", got, want)
		}
	}
}

func TestFreeBaysIncludeBuffer(t *testing.T) {
	day := baseDay(t)
	loc, d := day.Dealership.Location, day.Date
	// Previous job ends 10:00 but the bay is blocked until 10:15.
	prev := Booking{Start: at(d, loc, 9, 0), End: at(d, loc, 10, 0), BlockedUntil: at(d, loc, 10, 15)}
	day.Bays = []BayDay{{ID: idN(1), Bookings: []Booking{prev}}}

	w := window(d, loc, 10, 0, 60)
	if got := freeBays(day, w, w.End.Add(15*time.Minute)); len(got) != 0 {
		t.Fatalf("bay offered during cleanup buffer: %v", got)
	}
	w = window(d, loc, 10, 15, 60)
	if got := freeBays(day, w, w.End.Add(15*time.Minute)); len(got) != 1 {
		t.Fatalf("bay not offered once buffer ends: %v", got)
	}
	// Our own buffer must not run into the next booking.
	next := Booking{Start: at(d, loc, 12, 0), End: at(d, loc, 13, 0), BlockedUntil: at(d, loc, 13, 15)}
	day.Bays = []BayDay{{ID: idN(1), Bookings: []Booking{next}}}
	w = window(d, loc, 10, 50, 60)
	if got := freeBays(day, w, w.End.Add(15*time.Minute)); len(got) != 0 {
		t.Fatalf("bay offered although our buffer overlaps the next job: %v", got)
	}
}

func TestComputeSlots(t *testing.T) {
	day := baseDay(t)
	loc, d := day.Dealership.Location, day.Date
	day.Hours = &OpeningHours{Open: hm(8, 0), Close: hm(10, 0)}
	day.Technicians = []TechnicianDay{{ID: idN(1), Shifts: fullShift()}}
	// An earlier job's buffer runs to 08:20, blocking the 08:00 and 08:15 starts.
	day.Bays = []BayDay{{ID: idN(2), Bookings: []Booking{{Start: at(d, loc, 7, 0), End: at(d, loc, 8, 5), BlockedUntil: at(d, loc, 8, 20)}}}}
	now := at(d, loc, 0, 0)

	got := computeSlots(day, now)
	var starts []string
	for _, s := range got {
		starts = append(starts, s.Start.In(loc).Format("15:04"))
	}
	want := []string{"08:30", "08:45", "09:00"}
	if len(starts) != len(want) {
		t.Fatalf("slots = %v, want %v", starts, want)
	}
	for i := range want {
		if starts[i] != want[i] {
			t.Fatalf("slots = %v, want %v", starts, want)
		}
	}

	if got := computeSlots(day, at(d, loc, 8, 45)); len(got) != 1 || got[0].Start.In(loc).Format("15:04") != "09:00" {
		t.Fatalf("slots at or before now not dropped: %v", got)
	}
	closed := day
	closed.Hours = nil
	if got := computeSlots(closed, now); len(got) != 0 {
		t.Fatalf("closed day produced slots: %v", got)
	}
	long := day
	long.ServiceType.DurationMinutes = 180
	if got := computeSlots(long, now); len(got) != 0 {
		t.Fatalf("service longer than the day produced slots: %v", got)
	}
}

func TestNearestSlots(t *testing.T) {
	base := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	mk := func(min int) Slot { return Slot{Start: base.Add(time.Duration(min) * time.Minute)} }
	slots := []Slot{mk(-60), mk(-15), mk(15), mk(30), mk(120)}
	got := nearestSlots(slots, base, 3)
	want := []time.Time{mk(-15).Start, mk(15).Start, mk(30).Start}
	for i := range want {
		if !got[i].Start.Equal(want[i]) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

func TestRequestHash(t *testing.T) {
	bkk := mustLoc(t, "Asia/Bangkok")
	start := time.Date(2026, 12, 1, 9, 0, 0, 0, bkk)
	r := BookingRequest{DealershipID: idN(1), CustomerID: idN(2), VehicleID: idN(3), ServiceTypeID: idN(4), StartAt: start}
	sameInstantUTC := r
	sameInstantUTC.StartAt = start.UTC()
	if string(RequestHash(r)) != string(RequestHash(sameInstantUTC)) {
		t.Fatal("same instant with a different offset hashed differently")
	}
	empty := ""
	withEmptyNotes := r
	withEmptyNotes.Notes = &empty
	if string(RequestHash(r)) != string(RequestHash(withEmptyNotes)) {
		t.Fatal("absent and empty notes hashed differently")
	}
	moved := r
	moved.StartAt = start.Add(time.Minute)
	if string(RequestHash(r)) == string(RequestHash(moved)) {
		t.Fatal("different start times hashed the same")
	}
}
```

- [ ] **Step 4: Run them to verify they fail**

Run: `go mod tidy -e && go test ./internal/scheduling/`
Expected: FAIL, build errors such as `undefined: ClockTime`, `undefined: ParseDate`.

- [ ] **Step 5: Implement the domain types**

`internal/scheduling/types.go`:

```go
// Package scheduling holds the booking rules: time windows, opening hours,
// shifts, candidate ranking, availability, and the insert retry loop. It has no
// SQL and no HTTP; persistence is reached only through the Store interface.
package scheduling

import (
	"time"

	"github.com/google/uuid"
)

// Status is the lifecycle state of an appointment.
type Status string

const (
	StatusConfirmed Status = "confirmed"
	StatusCancelled Status = "cancelled"
)

// ClockTime is a local wall-clock time expressed as minutes after midnight.
// 1440 is allowed and means midnight at the end of the day.
type ClockTime int

// Interval is a half-open time range [Start, End). Two intervals that only
// touch (one ends when the other starts) do not overlap.
type Interval struct {
	Start time.Time
	End   time.Time
}

// Overlaps reports whether the half-open intervals share any instant.
func (i Interval) Overlaps(o Interval) bool {
	return i.Start.Before(o.End) && o.Start.Before(i.End)
}

// Contains reports whether o lies entirely inside i.
func (i Interval) Contains(o Interval) bool {
	return !o.Start.Before(i.Start) && !o.End.After(i.End)
}

// Dealership carries the fields booking needs. Location is the dealership's
// IANA timezone, already loaded.
type Dealership struct {
	ID               uuid.UUID
	Name             string
	Location         *time.Location
	BayBufferMinutes int
}

// OpeningHours for one weekday. A day without OpeningHours is closed.
type OpeningHours struct {
	Open  ClockTime
	Close ClockTime
}

type ServiceType struct {
	ID                uuid.UUID
	Code              string
	Name              string
	DurationMinutes   int
	RequiredBayTypeID uuid.UUID
}

type Customer struct {
	ID uuid.UUID
}

type Vehicle struct {
	ID         uuid.UUID
	CustomerID uuid.UUID
}

type Technician struct {
	ID           uuid.UUID
	DealershipID uuid.UUID
	Name         string
	Active       bool
}

// Shift is one recurring working block on a weekday, in local wall-clock time.
type Shift struct {
	Start ClockTime
	End   ClockTime
}

// Booking is a confirmed appointment as seen by a resource. A technician is
// busy for [Start, End); a bay is busy for [Start, BlockedUntil), which adds
// the cleanup buffer.
type Booking struct {
	Start        time.Time
	End          time.Time
	BlockedUntil time.Time
}

// TechnicianDay is one active technician, certified for the requested service
// type, with everything needed to decide whether they are free on a date.
type TechnicianDay struct {
	ID       uuid.UUID
	Shifts   []Shift
	TimeOff  []Interval
	Bookings []Booking
}

// BayDay is one active bay of the required type with its confirmed bookings.
type BayDay struct {
	ID       uuid.UUID
	Bookings []Booking
}

// DaySnapshot is everything needed to evaluate any start time on one local
// date for one dealership and service type. Booking and availability both
// evaluate against it, so they cannot disagree about a slot.
type DaySnapshot struct {
	Dealership  Dealership
	ServiceType ServiceType
	Date        Date
	Hours       *OpeningHours
	Technicians []TechnicianDay
	Bays        []BayDay
}

// NamedRef is an id plus a display name, used in appointment responses.
type NamedRef struct {
	ID   uuid.UUID
	Name string
}

type ServiceTypeRef struct {
	ID   uuid.UUID
	Code string
}

// Appointment is the read model returned to clients.
type Appointment struct {
	ID           uuid.UUID
	Status       Status
	DealershipID uuid.UUID
	CustomerID   uuid.UUID
	VehicleID    uuid.UUID
	ServiceType  ServiceTypeRef
	Technician   NamedRef
	ServiceBay   NamedRef
	StartAt      time.Time
	EndAt        time.Time
	// Location renders StartAt and EndAt in the dealership's offset.
	Location    *time.Location
	Notes       *string
	CreatedAt   time.Time
	CancelledAt *time.Time
}

// DurationMinutes is the booked duration, derived from the stored window so it
// stays correct if the service type's duration is edited later.
func (a Appointment) DurationMinutes() int {
	return int(a.EndAt.Sub(a.StartAt) / time.Minute)
}

// NewAppointment is the row the insert loop writes.
type NewAppointment struct {
	DealershipID   uuid.UUID
	CustomerID     uuid.UUID
	VehicleID      uuid.UUID
	ServiceTypeID  uuid.UUID
	TechnicianID   uuid.UUID
	ServiceBayID   uuid.UUID
	StartAt        time.Time
	EndAt          time.Time
	BayReleasedAt  time.Time
	IdempotencyKey *string
	RequestHash    []byte
	Notes          *string
}

// BookingRequest is a validated booking command from the HTTP layer.
type BookingRequest struct {
	DealershipID          uuid.UUID
	CustomerID            uuid.UUID
	VehicleID             uuid.UUID
	ServiceTypeID         uuid.UUID
	StartAt               time.Time
	PreferredTechnicianID *uuid.UUID
	Notes                 *string
	IdempotencyKey        *string
}

// BookingResult is a booked or replayed appointment.
type BookingResult struct {
	Appointment Appointment
	Replayed    bool
}

// AppointmentList is one dealership-local day of appointments.
type AppointmentList struct {
	Appointments []Appointment
	Truncated    bool
}

// Slot is a start time at which at least one technician and one bay are free.
type Slot struct {
	Start                time.Time
	End                  time.Time
	AvailableTechnicians int
	AvailableBays        int
}

// Availability is the advisory slot list for one date.
type Availability struct {
	Location    *time.Location
	SlotMinutes int
	Slots       []Slot
}
```

- [ ] **Step 6: Implement business errors**

`internal/scheduling/errors.go`:

```go
package scheduling

import (
	"errors"
	"fmt"
	"time"
)

// Code is a stable, client-facing reason for a rejected request.
type Code string

const (
	CodeNotFound               Code = "NOT_FOUND"
	CodeStartInPast            Code = "START_IN_PAST"
	CodeOutsideOpeningHours    Code = "OUTSIDE_OPENING_HOURS"
	CodeVehicleNotOwned        Code = "VEHICLE_NOT_OWNED_BY_CUSTOMER"
	CodeIdempotencyKeyReused   Code = "IDEMPOTENCY_KEY_REUSED"
	CodeNoQualifiedTechnician  Code = "NO_QUALIFIED_TECHNICIAN"
	CodeTechnicianNotQualified Code = "TECHNICIAN_NOT_QUALIFIED"
	CodeNoCompatibleBay        Code = "NO_COMPATIBLE_BAY"
	CodeTechnicianUnavailable  Code = "TECHNICIAN_UNAVAILABLE"
	CodeBayUnavailable         Code = "BAY_UNAVAILABLE"
	CodeVehicleAlreadyBooked   Code = "VEHICLE_ALREADY_BOOKED"
	CodeConflictRetryExhausted Code = "CONFLICT_RETRY_EXHAUSTED"
)

// IsConflict reports whether the code means "valid request, but the slot is
// taken right now" (HTTP 409), as opposed to a request that can never succeed.
func (c Code) IsConflict() bool {
	switch c {
	case CodeTechnicianUnavailable, CodeBayUnavailable, CodeVehicleAlreadyBooked, CodeConflictRetryExhausted:
		return true
	}
	return false
}

// Error is a business-rule rejection. Suggestions and Location are set only on
// slot conflicts, so the client can offer nearby times in local time.
type Error struct {
	Code        Code
	Detail      string
	Suggestions []Slot
	Location    *time.Location
}

func (e *Error) Error() string { return string(e.Code) + ": " + e.Detail }

func newError(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Detail: fmt.Sprintf(format, args...)}
}

// CodeOf returns the business code carried by err, or "" for infrastructure errors.
func CodeOf(err error) Code {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

// ErrNotFound is returned by Store lookups for a missing row.
var ErrNotFound = errors.New("not found")

// ErrUnavailable wraps infrastructure failures a client may retry: the
// database is unreachable, or a statement timed out.
var ErrUnavailable = errors.New("dependency unavailable")
```

- [ ] **Step 7: Implement local dates**

`internal/scheduling/date.go`:

```go
package scheduling

import (
	"fmt"
	"time"
)

// Date is a calendar date with no time or zone. Opening hours and shifts are
// interpreted on a Date in the dealership's location.
type Date struct {
	Year  int
	Month time.Month
	Day   int
}

// ParseDate parses YYYY-MM-DD and rejects impossible dates such as 2026-02-30.
func ParseDate(s string) (Date, error) {
	t, err := time.Parse(time.DateOnly, s)
	if err != nil {
		return Date{}, fmt.Errorf("date %q: must be YYYY-MM-DD", s)
	}
	return Date{Year: t.Year(), Month: t.Month(), Day: t.Day()}, nil
}

// DateOf returns the local calendar date of t in loc.
func DateOf(t time.Time, loc *time.Location) Date {
	y, m, d := t.In(loc).Date()
	return Date{Year: y, Month: m, Day: d}
}

func (d Date) String() string {
	return fmt.Sprintf("%04d-%02d-%02d", d.Year, d.Month, d.Day)
}

// Weekday uses Go's numbering, 0 = Sunday, which the schema also uses.
func (d Date) Weekday() time.Weekday {
	return time.Date(d.Year, d.Month, d.Day, 12, 0, 0, 0, time.UTC).Weekday()
}

// At returns the instant at wall-clock c on d in loc. Minutes beyond 23:59
// normalise forward, so At(loc, 1440) is the next local midnight. On a DST
// transition day Go resolves a skipped or repeated wall time to one valid
// instant; booking compares instants, so the result stays consistent.
func (d Date) At(loc *time.Location, c ClockTime) time.Time {
	return time.Date(d.Year, d.Month, d.Day, 0, int(c), 0, 0, loc)
}

// Bounds is the local day [midnight, next midnight) as instants. On a DST day
// it is 23 or 25 hours long.
func (d Date) Bounds(loc *time.Location) Interval {
	start := time.Date(d.Year, d.Month, d.Day, 0, 0, 0, 0, loc)
	end := time.Date(d.Year, d.Month, d.Day+1, 0, 0, 0, 0, loc)
	return Interval{Start: start, End: end}
}
```

- [ ] **Step 8: Implement the rules**

`internal/scheduling/rules.go`:

```go
package scheduling

import (
	"bytes"
	"slices"
	"time"

	"github.com/google/uuid"
)

// withinOpeningHours applies booking step 3. It compares instants, not wall
// clocks, so a window crossing a DST change and a window ending at a 24:00
// close both work. The cleanup buffer is deliberately not checked.
func withinOpeningHours(day DaySnapshot, w Interval) bool {
	if day.Hours == nil {
		return false
	}
	loc := day.Dealership.Location
	open := Interval{Start: day.Date.At(loc, day.Hours.Open), End: day.Date.At(loc, day.Hours.Close)}
	return open.Contains(w)
}

// shiftCoverage merges a technician's shifts on date d into disjoint instants.
// Touching or overlapping shifts merge, so 08:00-12:00 plus 12:00-16:00 covers
// a window from 11:30 to 12:30.
func shiftCoverage(d Date, loc *time.Location, shifts []Shift) []Interval {
	ivs := make([]Interval, 0, len(shifts))
	for _, s := range shifts {
		ivs = append(ivs, Interval{Start: d.At(loc, s.Start), End: d.At(loc, s.End)})
	}
	slices.SortFunc(ivs, func(a, b Interval) int { return a.Start.Compare(b.Start) })
	var merged []Interval
	for _, iv := range ivs {
		if n := len(merged); n > 0 && !iv.Start.After(merged[n-1].End) {
			if iv.End.After(merged[n-1].End) {
				merged[n-1].End = iv.End
			}
			continue
		}
		merged = append(merged, iv)
	}
	return merged
}

func coveredByShifts(d Date, loc *time.Location, shifts []Shift, w Interval) bool {
	for _, iv := range shiftCoverage(d, loc, shifts) {
		if iv.Contains(w) {
			return true
		}
	}
	return false
}

func anyOverlap(ivs []Interval, w Interval) bool {
	for _, iv := range ivs {
		if iv.Overlaps(w) {
			return true
		}
	}
	return false
}

// bookedOn sums the part of each booking's working window [Start, End) that
// falls on the local day. The bay buffer is not counted as work.
func bookedOn(day Interval, bookings []Booking) time.Duration {
	var total time.Duration
	for _, b := range bookings {
		start, end := b.Start, b.End
		if start.Before(day.Start) {
			start = day.Start
		}
		if end.After(day.End) {
			end = day.End
		}
		if end.After(start) {
			total += end.Sub(start)
		}
	}
	return total
}

type ranked struct {
	id     uuid.UUID
	booked time.Duration
}

// rank orders by least booked time on the day, then by id so equal loads give
// the same answer on every run and every replica.
func rank(rs []ranked) []uuid.UUID {
	slices.SortFunc(rs, func(a, b ranked) int {
		if a.booked != b.booked {
			if a.booked < b.booked {
				return -1
			}
			return 1
		}
		return bytes.Compare(a.id[:], b.id[:])
	})
	ids := make([]uuid.UUID, len(rs))
	for i, r := range rs {
		ids[i] = r.id
	}
	return ids
}

// freeTechnicians applies booking step 6 and returns ranked ids. When only is
// set, it is the sole candidate considered.
func freeTechnicians(day DaySnapshot, w Interval, only *uuid.UUID) []uuid.UUID {
	loc := day.Dealership.Location
	dayBounds := day.Date.Bounds(loc)
	var rs []ranked
	for _, t := range day.Technicians {
		if only != nil && t.ID != *only {
			continue
		}
		if !coveredByShifts(day.Date, loc, t.Shifts, w) || anyOverlap(t.TimeOff, w) {
			continue
		}
		busy := false
		for _, b := range t.Bookings {
			if (Interval{Start: b.Start, End: b.End}).Overlaps(w) {
				busy = true
				break
			}
		}
		if !busy {
			rs = append(rs, ranked{id: t.ID, booked: bookedOn(dayBounds, t.Bookings)})
		}
	}
	return rank(rs)
}

// freeBays applies booking step 7. The bay must be free until blockedUntil,
// which is the requested end plus the cleanup buffer.
func freeBays(day DaySnapshot, w Interval, blockedUntil time.Time) []uuid.UUID {
	need := Interval{Start: w.Start, End: blockedUntil}
	dayBounds := day.Date.Bounds(day.Dealership.Location)
	var rs []ranked
	for _, b := range day.Bays {
		busy := false
		for _, bk := range b.Bookings {
			if (Interval{Start: bk.Start, End: bk.BlockedUntil}).Overlaps(need) {
				busy = true
				break
			}
		}
		if !busy {
			rs = append(rs, ranked{id: b.ID, booked: bookedOn(dayBounds, b.Bookings)})
		}
	}
	return rank(rs)
}

// SlotStep is the availability grid spacing.
const SlotStep = 15 * time.Minute

// computeSlots walks the grid from the opening instant in elapsed time, so a
// DST day yields correct instants, and evaluates each start with the same
// functions booking uses. Starts at or before now are dropped.
func computeSlots(day DaySnapshot, now time.Time) []Slot {
	if day.Hours == nil {
		return nil
	}
	loc := day.Dealership.Location
	open := day.Date.At(loc, day.Hours.Open)
	closeAt := day.Date.At(loc, day.Hours.Close)
	dur := time.Duration(day.ServiceType.DurationMinutes) * time.Minute
	buffer := time.Duration(day.Dealership.BayBufferMinutes) * time.Minute

	var slots []Slot
	for start := open; !start.Add(dur).After(closeAt); start = start.Add(SlotStep) {
		if !start.After(now) {
			continue
		}
		w := Interval{Start: start, End: start.Add(dur)}
		techs := freeTechnicians(day, w, nil)
		if len(techs) == 0 {
			continue
		}
		bays := freeBays(day, w, w.End.Add(buffer))
		if len(bays) == 0 {
			continue
		}
		slots = append(slots, Slot{Start: w.Start, End: w.End, AvailableTechnicians: len(techs), AvailableBays: len(bays)})
	}
	return slots
}

// nearestSlots returns up to n slots ordered by distance from target, ties
// broken by the earlier start.
func nearestSlots(slots []Slot, target time.Time, n int) []Slot {
	out := slices.Clone(slots)
	dist := func(s Slot) time.Duration {
		d := s.Start.Sub(target)
		if d < 0 {
			return -d
		}
		return d
	}
	slices.SortStableFunc(out, func(a, b Slot) int {
		if da, db := dist(a), dist(b); da != db {
			if da < db {
				return -1
			}
			return 1
		}
		return a.Start.Compare(b.Start)
	})
	if len(out) > n {
		out = out[:n]
	}
	return out
}
```

- [ ] **Step 9: Implement the request hash**

`internal/scheduling/hash.go`:

```go
package scheduling

import (
	"crypto/sha256"
	"strconv"
	"strings"
)

// RequestHash fingerprints the fields that define a booking so a reused
// Idempotency-Key with a different body can be detected. start_at is hashed as
// Unix nanoseconds so the same instant written with different offsets matches.
// Notes is last, so a newline inside it cannot shift another field.
func RequestHash(r BookingRequest) []byte {
	pref := ""
	if r.PreferredTechnicianID != nil {
		pref = r.PreferredTechnicianID.String()
	}
	notes := ""
	if r.Notes != nil {
		notes = *r.Notes
	}
	canonical := strings.Join([]string{
		r.DealershipID.String(),
		r.CustomerID.String(),
		r.VehicleID.String(),
		r.ServiceTypeID.String(),
		strconv.FormatInt(r.StartAt.UnixNano(), 10),
		pref,
		notes,
	}, "\n")
	sum := sha256.Sum256([]byte(canonical))
	return sum[:]
}
```

- [ ] **Step 10: Run the tests**

Run: `go mod tidy -e && go vet ./... && go test ./internal/scheduling/`
Expected: `ok  	scheduler/internal/scheduling`

- [ ] **Step 11: Prove the shift-merge test has teeth**

Temporarily stop merging touching shifts, run the test, then restore:

```bash
cp internal/scheduling/rules.go /tmp/rules.go.bak
perl -pi -e 's/!iv\.Start\.After\(merged\[n-1\]\.End\)/iv.Start.Before(merged[n-1].End)/' internal/scheduling/rules.go
go test -count=1 -run TestShiftCoverage ./internal/scheduling/
```

Expected: `--- FAIL: TestShiftCoverage/covered_only_by_two_touching_shifts` with `got false, want true`.

```bash
cp /tmp/rules.go.bak internal/scheduling/rules.go
go test -count=1 ./internal/scheduling/
```

Expected: `ok`.

- [ ] **Step 12: Checkpoint**

`go vet ./... && go test ./...` passes. No git.

---

### Task 3: Booking service

Implements spec §6 steps 0–9, §7 idempotency, §8 availability, and list/get/cancel, against a `Store` interface. The unit tests use an in-memory fake; that proves control flow only, not overlap prevention (Task 5 does that).

**Files:**
- Create: `internal/scheduling/store.go`, `internal/scheduling/service.go`
- Test: `internal/scheduling/service_test.go`, `internal/scheduling/tracing_test.go`

**Interfaces:**
- Consumes: everything Task 2 produced.
- Produces:
  - `type Store interface` with exactly: `FindByIdempotencyKey(ctx, key string) (Appointment, []byte, error)`, `GetDealership`, `GetServiceType`, `GetCustomer`, `GetVehicle`, `GetTechnician` (each `(ctx, uuid.UUID) (T, error)`), `IsCertified(ctx, technicianID, serviceTypeID uuid.UUID) (bool, error)`, `VehicleHasOverlap(ctx, vehicleID uuid.UUID, w Interval) (bool, error)`, `LoadDay(ctx, Dealership, ServiceType, Date) (DaySnapshot, error)`, `InTx(ctx, fn func(Tx) error) error`, `GetAppointment(ctx, uuid.UUID) (Appointment, error)`, `ListAppointments(ctx, dealershipID uuid.UUID, day Interval, status *Status, limit int) ([]Appointment, error)`, `CancelAppointment(ctx, id uuid.UUID, at time.Time) (Appointment, error)`.
  - `type Tx interface { TryInsert(ctx, NewAppointment) (uuid.UUID, Conflict, error) }`.
  - `type Conflict int`: `NoConflict`, `ConflictTechnician`, `ConflictBay`, `ConflictVehicle`, `ConflictIdempotencyKey`; `String()` returns `technician`, `bay`, `vehicle`, `idempotency_key`.
  - `type Recorder interface { BookingOutcome(string); ConstraintConflict(string); BookingAttempts(int); AvailabilityDuration(time.Duration) }`, `NopRecorder`.
  - `NewService(store Store, now func() time.Time, rec Recorder) *Service`; methods `Book(ctx, BookingRequest) (BookingResult, error)`, `Get(ctx, uuid.UUID) (Appointment, error)`, `List(ctx, dealershipID uuid.UUID, date Date, status *Status) (AppointmentList, error)`, `Cancel(ctx, uuid.UUID) (Appointment, error)`, `Availability(ctx, dealershipID, serviceTypeID uuid.UUID, date Date) (Availability, error)`; constant `MaxInsertAttempts = 10`.
  - Spans: `scheduling.Book`, child `scheduling.insert_attempt` per attempt with an `insert_conflict` event, `scheduling.Availability`.

- [ ] **Step 1: Add dependencies**

```bash
go get go.opentelemetry.io/otel@v1.47.0 go.opentelemetry.io/otel/trace@v1.47.0 go.opentelemetry.io/otel/sdk@v1.47.0
```

- [ ] **Step 2: Write the failing service tests**

`internal/scheduling/service_test.go` (fake store; precedence table proving step order = error precedence; pointer walk; attempt cap; idempotency incl. the same-key race):

```go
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
}

type keyed struct {
	appt Appointment
	hash []byte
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
	if id != idN(250) || len(f.inserted) == 0 {
		return Appointment{}, ErrNotFound
	}
	a := f.inserted[len(f.inserted)-1]
	return Appointment{ID: id, Status: StatusConfirmed, Technician: NamedRef{ID: a.TechnicianID}, ServiceBay: NamedRef{ID: a.ServiceBayID}, StartAt: a.StartAt, EndAt: a.EndAt}, nil
}
func (f *fakeStore) ListAppointments(context.Context, uuid.UUID, Interval, *Status, int) ([]Appointment, error) {
	return nil, nil
}
func (f *fakeStore) CancelAppointment(context.Context, uuid.UUID, time.Time) (Appointment, error) {
	return Appointment{}, ErrNotFound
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
```

- [ ] **Step 3: Write the failing tracing test**

`internal/scheduling/tracing_test.go`:

```go
package scheduling

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// The package tracer delegates to the first global provider ever installed,
// so this must stay the only test in the binary that installs one.
func TestBookTracesEachInsertAttempt(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))

	f, svc, req := newFixture(t)
	f.conflicts = []Conflict{ConflictBay}
	if _, err := svc.Book(context.Background(), req); err != nil {
		t.Fatalf("Book: %v", err)
	}

	var book sdktrace.ReadOnlySpan
	var attempts []sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		switch s.Name() {
		case "scheduling.Book":
			book = s
		case "scheduling.insert_attempt":
			attempts = append(attempts, s)
		}
	}
	if book == nil || len(attempts) != 2 {
		t.Fatalf("book span %v, %d attempt spans; want 1 and 2", book != nil, len(attempts))
	}
	for _, a := range attempts {
		if a.Parent().SpanID() != book.SpanContext().SpanID() {
			t.Fatal("insert_attempt is not a child of scheduling.Book")
		}
	}
	ev := attempts[0].Events()
	if len(ev) != 1 || ev[0].Name != "insert_conflict" || ev[0].Attributes[0].Value.AsString() != "bay" {
		t.Fatalf("first attempt events = %+v, want one insert_conflict on bay", ev)
	}
	if len(attempts[1].Events()) != 0 {
		t.Fatal("successful attempt should have no conflict event")
	}
}
```

- [ ] **Step 4: Run them to verify they fail**

Run: `go mod tidy -e && go test ./internal/scheduling/`
Expected: FAIL, build errors such as `undefined: Conflict`, `undefined: NewService`.

- [ ] **Step 5: Define the store-facing interfaces**

`internal/scheduling/store.go`:

```go
package scheduling

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// Store is the persistence the scheduling service needs. Lookups return
// ErrNotFound for a missing row and wrap retryable infrastructure failures in
// ErrUnavailable.
type Store interface {
	FindByIdempotencyKey(ctx context.Context, key string) (Appointment, []byte, error)
	GetDealership(ctx context.Context, id uuid.UUID) (Dealership, error)
	GetServiceType(ctx context.Context, id uuid.UUID) (ServiceType, error)
	GetCustomer(ctx context.Context, id uuid.UUID) (Customer, error)
	GetVehicle(ctx context.Context, id uuid.UUID) (Vehicle, error)
	GetTechnician(ctx context.Context, id uuid.UUID) (Technician, error)
	IsCertified(ctx context.Context, technicianID, serviceTypeID uuid.UUID) (bool, error)
	VehicleHasOverlap(ctx context.Context, vehicleID uuid.UUID, w Interval) (bool, error)
	// LoadDay reads the snapshot for one date from a single consistent
	// database snapshot.
	LoadDay(ctx context.Context, d Dealership, st ServiceType, date Date) (DaySnapshot, error)
	// InTx runs fn in one READ COMMITTED transaction. fn returning nil commits;
	// an error rolls back and is returned unchanged.
	InTx(ctx context.Context, fn func(Tx) error) error
	GetAppointment(ctx context.Context, id uuid.UUID) (Appointment, error)
	ListAppointments(ctx context.Context, dealershipID uuid.UUID, day Interval, status *Status, limit int) ([]Appointment, error)
	// CancelAppointment is idempotent: an already-cancelled appointment is
	// returned unchanged.
	CancelAppointment(ctx context.Context, id uuid.UUID, at time.Time) (Appointment, error)
}

// Tx is the write side available inside InTx.
type Tx interface {
	// TryInsert writes one row inside a savepoint. A lost race is reported as
	// a Conflict with a nil error, and the savepoint is already rolled back.
	TryInsert(ctx context.Context, a NewAppointment) (uuid.UUID, Conflict, error)
}

// Conflict names the constraint that rejected an insert.
type Conflict int

const (
	NoConflict Conflict = iota
	ConflictTechnician
	ConflictBay
	ConflictVehicle
	ConflictIdempotencyKey
)

func (c Conflict) String() string {
	switch c {
	case ConflictTechnician:
		return "technician"
	case ConflictBay:
		return "bay"
	case ConflictVehicle:
		return "vehicle"
	case ConflictIdempotencyKey:
		return "idempotency_key"
	}
	return "none"
}

// Recorder receives business metrics. The observability package implements
// it; scheduling stays free of any metrics library.
type Recorder interface {
	BookingOutcome(code string)
	ConstraintConflict(kind string)
	BookingAttempts(n int)
	AvailabilityDuration(d time.Duration)
}

// NopRecorder discards metrics.
type NopRecorder struct{}

func (NopRecorder) BookingOutcome(string)              {}
func (NopRecorder) ConstraintConflict(string)          {}
func (NopRecorder) BookingAttempts(int)                {}
func (NopRecorder) AvailabilityDuration(time.Duration) {}
```

- [ ] **Step 6: Implement the service**

`internal/scheduling/service.go`:

```go
package scheduling

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// MaxInsertAttempts bounds the insert loop when both candidate lists are long
// and concurrent bookings keep taking candidates.
const MaxInsertAttempts = 10

// listLimit is the most appointments a day listing returns; one extra row is
// read to detect truncation.
const listLimit = 1000

var tracer = otel.Tracer("scheduler/scheduling")

// Service implements booking, listing, cancellation, and availability.
type Service struct {
	store Store
	now   func() time.Time
	rec   Recorder
	// beforeInsert runs after candidates are chosen and before the insert
	// transaction. It is nil in production; tests set it through
	// export_test.go to force a race deterministically.
	beforeInsert func(ctx context.Context)
}

// NewService wires a Service. now is time.Now in production.
func NewService(store Store, now func() time.Time, rec Recorder) *Service {
	if rec == nil {
		rec = NopRecorder{}
	}
	return &Service{store: store, now: now, rec: rec}
}

// Book runs the booking steps from the design spec, section 6. The step order
// is the error precedence order.
func (s *Service) Book(ctx context.Context, req BookingRequest) (BookingResult, error) {
	ctx, span := tracer.Start(ctx, "scheduling.Book")
	defer span.End()

	res, err := s.book(ctx, req)
	outcome := "BOOKED"
	switch {
	case res.Replayed:
		outcome = "REPLAYED"
	case err != nil:
		outcome = string(CodeOf(err))
		if outcome == "" {
			outcome = "ERROR"
		}
	}
	s.rec.BookingOutcome(outcome)
	span.SetAttributes(attribute.String("booking.outcome", outcome))
	return res, err
}

func (s *Service) book(ctx context.Context, req BookingRequest) (BookingResult, error) {
	hash := RequestHash(req)

	// Step 0: a replay must win before any rule runs. Otherwise it would hit
	// START_IN_PAST once the time passes, or collide with its own appointment.
	if req.IdempotencyKey != nil {
		if res, found, err := s.replay(ctx, *req.IdempotencyKey, hash); found || err != nil {
			return res, err
		}
	}

	res, err := s.bookFresh(ctx, req, hash)

	// Step 9: a request that lost a race may have lost it to a concurrent
	// request carrying the same key. READ COMMITTED lets this fresh lookup see
	// a row committed after step 0.
	if req.IdempotencyKey != nil && CodeOf(err).IsConflict() {
		if replayed, found, rerr := s.replay(ctx, *req.IdempotencyKey, hash); rerr != nil {
			return BookingResult{}, rerr
		} else if found {
			return replayed, nil
		}
	}
	return res, err
}

// replay returns found=true when key exists: either the replayed appointment
// or IDEMPOTENCY_KEY_REUSED when the stored hash differs.
func (s *Service) replay(ctx context.Context, key string, hash []byte) (BookingResult, bool, error) {
	appt, stored, err := s.store.FindByIdempotencyKey(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return BookingResult{}, false, nil
	}
	if err != nil {
		return BookingResult{}, false, err
	}
	if !bytes.Equal(stored, hash) {
		return BookingResult{}, true, newError(CodeIdempotencyKeyReused,
			"Idempotency-Key was already used with a different request body")
	}
	return BookingResult{Appointment: appt, Replayed: true}, true, nil
}

func (s *Service) bookFresh(ctx context.Context, req BookingRequest, hash []byte) (BookingResult, error) {
	// Step 1: resolve references.
	dealer, err := s.store.GetDealership(ctx, req.DealershipID)
	if err != nil {
		return BookingResult{}, notFound(err, "dealership", req.DealershipID)
	}
	st, err := s.store.GetServiceType(ctx, req.ServiceTypeID)
	if err != nil {
		return BookingResult{}, notFound(err, "service type", req.ServiceTypeID)
	}
	if _, err := s.store.GetCustomer(ctx, req.CustomerID); err != nil {
		return BookingResult{}, notFound(err, "customer", req.CustomerID)
	}
	vehicle, err := s.store.GetVehicle(ctx, req.VehicleID)
	if err != nil {
		return BookingResult{}, notFound(err, "vehicle", req.VehicleID)
	}
	var preferred *Technician
	if req.PreferredTechnicianID != nil {
		t, err := s.store.GetTechnician(ctx, *req.PreferredTechnicianID)
		if err != nil {
			return BookingResult{}, notFound(err, "technician", *req.PreferredTechnicianID)
		}
		preferred = &t
	}
	if vehicle.CustomerID != req.CustomerID {
		return BookingResult{}, newError(CodeVehicleNotOwned, "vehicle %s does not belong to customer %s", req.VehicleID, req.CustomerID)
	}

	// Step 2: the window comes from the service type; the client never sends an end.
	w := Interval{Start: req.StartAt, End: req.StartAt.Add(time.Duration(st.DurationMinutes) * time.Minute)}
	bayReleasedAt := w.End.Add(time.Duration(dealer.BayBufferMinutes) * time.Minute)
	if !w.Start.After(s.now()) {
		return BookingResult{}, newError(CodeStartInPast, "start_at must be in the future")
	}

	// Step 3: opening hours, evaluated on the local date of start_at.
	date := DateOf(w.Start, dealer.Location)
	day, err := s.store.LoadDay(ctx, dealer, st, date)
	if err != nil {
		return BookingResult{}, err
	}
	if !withinOpeningHours(day, w) {
		return BookingResult{}, newError(CodeOutsideOpeningHours,
			"the appointment must start and end within opening hours on %s", date)
	}

	// Step 4: structural checks come before occupancy so a request that can
	// never succeed is never told to retry.
	if preferred != nil {
		certified, err := s.store.IsCertified(ctx, preferred.ID, st.ID)
		if err != nil {
			return BookingResult{}, err
		}
		if !preferred.Active || preferred.DealershipID != dealer.ID || !certified {
			return BookingResult{}, newError(CodeTechnicianNotQualified,
				"technician %s cannot perform %s at this dealership", preferred.ID, st.Code)
		}
	} else if len(day.Technicians) == 0 {
		return BookingResult{}, newError(CodeNoQualifiedTechnician, "no active technician at this dealership is certified for %s", st.Code)
	}
	if len(day.Bays) == 0 {
		return BookingResult{}, newError(CodeNoCompatibleBay, "this dealership has no active bay suitable for %s", st.Code)
	}

	// Step 5: one vehicle cannot be in two places at once.
	busy, err := s.store.VehicleHasOverlap(ctx, vehicle.ID, w)
	if err != nil {
		return BookingResult{}, err
	}
	if busy {
		return BookingResult{}, newError(CodeVehicleAlreadyBooked, "vehicle %s already has an appointment overlapping this time", vehicle.ID)
	}

	// Steps 6 and 7: ranked candidates from the snapshot.
	techs := freeTechnicians(day, w, req.PreferredTechnicianID)
	if len(techs) == 0 {
		return BookingResult{}, s.withSuggestions(ctx, day, req.StartAt,
			newError(CodeTechnicianUnavailable, "no qualified technician is free for the whole appointment"))
	}
	bays := freeBays(day, w, bayReleasedAt)
	if len(bays) == 0 {
		return BookingResult{}, s.withSuggestions(ctx, day, req.StartAt,
			newError(CodeBayUnavailable, "no suitable bay is free for the whole appointment"))
	}

	if s.beforeInsert != nil {
		s.beforeInsert(ctx)
	}

	// Step 8: the exclusion constraints decide; the loop only picks the next pair.
	id, err := s.insert(ctx, techs, bays, NewAppointment{
		DealershipID:   dealer.ID,
		CustomerID:     req.CustomerID,
		VehicleID:      vehicle.ID,
		ServiceTypeID:  st.ID,
		StartAt:        w.Start,
		EndAt:          w.End,
		BayReleasedAt:  bayReleasedAt,
		IdempotencyKey: req.IdempotencyKey,
		RequestHash:    hash,
		Notes:          req.Notes,
	})
	if err != nil {
		var be *Error
		if errors.As(err, &be) && be.Code == CodeConflictRetryExhausted {
			return BookingResult{}, s.withSuggestions(ctx, day, req.StartAt, be)
		}
		return BookingResult{}, err
	}
	appt, err := s.store.GetAppointment(ctx, id)
	if err != nil {
		return BookingResult{}, err
	}
	return BookingResult{Appointment: appt}, nil
}

// insert walks two ranked lists with one pointer each. A conflicting resource
// is skipped for good, because its conflict does not depend on its partner.
func (s *Service) insert(ctx context.Context, techs, bays []uuid.UUID, base NewAppointment) (uuid.UUID, error) {
	var id uuid.UUID
	err := s.store.InTx(ctx, func(tx Tx) error {
		i, j, attempts := 0, 0, 0
		for i < len(techs) && j < len(bays) && attempts < MaxInsertAttempts {
			attempts++
			row := base
			row.TechnicianID, row.ServiceBayID = techs[i], bays[j]
			newID, conflict, err := s.tryInsert(ctx, tx, row, attempts)
			if err != nil {
				return err
			}
			switch conflict {
			case NoConflict:
				s.rec.BookingAttempts(attempts)
				id = newID
				return nil
			case ConflictTechnician:
				i++
			case ConflictBay:
				j++
			case ConflictVehicle:
				s.rec.BookingAttempts(attempts)
				return newError(CodeVehicleAlreadyBooked, "vehicle was booked by a concurrent request")
			case ConflictIdempotencyKey:
				s.rec.BookingAttempts(attempts)
				return newError(CodeConflictRetryExhausted, "Idempotency-Key was claimed by a concurrent request")
			}
		}
		s.rec.BookingAttempts(attempts)
		return newError(CodeConflictRetryExhausted, "every candidate was taken by concurrent bookings; retry the request")
	})
	return id, err
}

// tryInsert is one savepoint-guarded insert. Each attempt is its own span,
// and a lost race is an event on it naming the constraint, so a trace shows
// which candidates a booking burned through and why.
func (s *Service) tryInsert(ctx context.Context, tx Tx, row NewAppointment, attempt int) (uuid.UUID, Conflict, error) {
	ctx, span := tracer.Start(ctx, "scheduling.insert_attempt", trace.WithAttributes(
		attribute.Int("attempt", attempt),
		attribute.String("technician_id", row.TechnicianID.String()),
		attribute.String("service_bay_id", row.ServiceBayID.String()),
	))
	defer span.End()
	id, conflict, err := tx.TryInsert(ctx, row)
	switch {
	case err != nil:
		span.RecordError(err)
		span.SetStatus(codes.Error, "insert failed")
	case conflict != NoConflict:
		s.rec.ConstraintConflict(conflict.String())
		span.AddEvent("insert_conflict", trace.WithAttributes(attribute.String("constraint", conflict.String())))
	}
	return id, conflict, err
}

// withSuggestions attaches up to three nearby open slots from a fresh
// snapshot. Failure to compute them never hides the original conflict.
func (s *Service) withSuggestions(ctx context.Context, stale DaySnapshot, target time.Time, e *Error) *Error {
	e.Location = stale.Dealership.Location
	day, err := s.store.LoadDay(ctx, stale.Dealership, stale.ServiceType, stale.Date)
	if err != nil {
		return e
	}
	e.Suggestions = nearestSlots(computeSlots(day, s.now()), target, 3)
	return e
}

// Get returns one appointment.
func (s *Service) Get(ctx context.Context, id uuid.UUID) (Appointment, error) {
	a, err := s.store.GetAppointment(ctx, id)
	if err != nil {
		return Appointment{}, notFound(err, "appointment", id)
	}
	return a, nil
}

// Cancel releases the appointment's technician, bay, and vehicle.
func (s *Service) Cancel(ctx context.Context, id uuid.UUID) (Appointment, error) {
	a, err := s.store.CancelAppointment(ctx, id, s.now())
	if err != nil {
		return Appointment{}, notFound(err, "appointment", id)
	}
	return a, nil
}

// List returns appointments starting on the dealership-local date.
func (s *Service) List(ctx context.Context, dealershipID uuid.UUID, date Date, status *Status) (AppointmentList, error) {
	dealer, err := s.store.GetDealership(ctx, dealershipID)
	if err != nil {
		return AppointmentList{}, notFound(err, "dealership", dealershipID)
	}
	appts, err := s.store.ListAppointments(ctx, dealer.ID, date.Bounds(dealer.Location), status, listLimit+1)
	if err != nil {
		return AppointmentList{}, err
	}
	out := AppointmentList{Appointments: appts}
	if len(appts) > listLimit {
		out.Appointments, out.Truncated = appts[:listLimit], true
	}
	return out, nil
}

// Availability lists open slots for one date. It reserves nothing.
func (s *Service) Availability(ctx context.Context, dealershipID, serviceTypeID uuid.UUID, date Date) (Availability, error) {
	ctx, span := tracer.Start(ctx, "scheduling.Availability")
	defer span.End()
	started := time.Now()
	defer func() { s.rec.AvailabilityDuration(time.Since(started)) }()

	dealer, err := s.store.GetDealership(ctx, dealershipID)
	if err != nil {
		return Availability{}, notFound(err, "dealership", dealershipID)
	}
	st, err := s.store.GetServiceType(ctx, serviceTypeID)
	if err != nil {
		return Availability{}, notFound(err, "service type", serviceTypeID)
	}
	day, err := s.store.LoadDay(ctx, dealer, st, date)
	if err != nil {
		return Availability{}, err
	}
	return Availability{
		Location:    dealer.Location,
		SlotMinutes: int(SlotStep / time.Minute),
		Slots:       computeSlots(day, s.now()),
	}, nil
}

// notFound converts a Store ErrNotFound into a NOT_FOUND business error and
// passes every other error through unchanged.
func notFound(err error, what string, id uuid.UUID) error {
	if errors.Is(err, ErrNotFound) {
		return newError(CodeNotFound, "%s %s not found", what, id)
	}
	return fmt.Errorf("load %s: %w", what, err)
}
```

- [ ] **Step 7: Run the tests**

Run: `go mod tidy -e && go vet ./... && go test -race ./internal/scheduling/`
Expected: `ok  	scheduler/internal/scheduling`

- [ ] **Step 8: Checkpoint**

`go test ./...` passes. No git.

---

### Task 4: PostgreSQL schema, store, and test harness

The schema's exclusion constraints are the double-booking guarantee (spec §5). The store translates constraint names into typed conflicts and takes the ordered row locks that keep the system live under contention (spec §6 step 8).

**Files:**
- Create: `migrations/00001_schema.sql`, `migrations/embed.go`
- Create: `internal/store/store.go`, `reference.go`, `day.go`, `appointments.go`
- Create: `internal/testdb/testdb.go`, `internal/testdb/fixtures.go`
- Test: `internal/store/store_test.go`

**Interfaces:**
- Consumes: `scheduling` types, `Store`, `Tx`, `Conflict`, `ErrNotFound`, `ErrUnavailable` (Tasks 2–3).
- Produces:
  - `migrations.FS embed.FS`.
  - `store.New(*pgxpool.Pool) *store.Store` (implements `scheduling.Store`), `store.Connect(ctx, url string) (*pgxpool.Pool, error)`, `store.WaitReady(ctx, *pgxpool.Pool, timeout time.Duration) error`, `store.Migrate(ctx, *pgxpool.Pool) error`.
  - `testdb.Main(m *testing.M, pool **pgxpool.Pool)`, `testdb.RequireDB(t, pool)`, `testdb.Reset(t, pool)`, `testdb.NewFixture(t, pool) *Fixture` with `Dealership(tz string, bufferMinutes int, open, close string) uuid.UUID`, `BayType(code)`, `ServiceType(code, minutes, bayType)`, `Bay(dealer, bayType)`, `Technician(dealer, start, end string, certs ...uuid.UUID)`, `TimeOff(tech, from, to time.Time)`, `CustomerWithVehicle() (customer, vehicle uuid.UUID)`, `Shop(techs, bays int) Shop`; `Shop{Dealer, ServiceType, BayType, Techs, Bays, Location}` with `Tomorrow(now, h, m) time.Time`.

- [ ] **Step 1: Add dependencies**

```bash
go get github.com/jackc/pgx/v5@v5.13.0 github.com/pressly/goose/v3@v3.30.2 github.com/exaring/otelpgx@v0.13.0 \
  github.com/testcontainers/testcontainers-go@v0.45.0 github.com/testcontainers/testcontainers-go/modules/postgres@v0.45.0
```

- [ ] **Step 2: Write the schema**

`migrations/00001_schema.sql`:

```sql
-- +goose Up
-- btree_gist lets an exclusion constraint mix "=" on a uuid with "&&" on a range.
CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE dealerships (
    id                 uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name               text    NOT NULL,
    timezone           text    NOT NULL,
    bay_buffer_minutes integer NOT NULL DEFAULT 0 CHECK (bay_buffer_minutes >= 0)
);

-- A weekday with no row is a closed day. Weekdays follow Go's time.Weekday
-- (0 = Sunday). Times are local wall-clock times in the dealership's
-- timezone; close_time may be 24:00.
CREATE TABLE dealership_hours (
    dealership_id uuid     NOT NULL REFERENCES dealerships (id) ON DELETE CASCADE,
    weekday       smallint NOT NULL CHECK (weekday BETWEEN 0 AND 6),
    open_time     time     NOT NULL,
    close_time    time     NOT NULL,
    PRIMARY KEY (dealership_id, weekday),
    CHECK (close_time > open_time)
);

CREATE TABLE bay_types (
    id   uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    code text NOT NULL UNIQUE
);

CREATE TABLE service_bays (
    id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dealership_id uuid    NOT NULL REFERENCES dealerships (id) ON DELETE CASCADE,
    bay_type_id   uuid    NOT NULL REFERENCES bay_types (id),
    name          text    NOT NULL,
    active        boolean NOT NULL DEFAULT true,
    UNIQUE (dealership_id, name)
);

CREATE TABLE service_types (
    id                   uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    code                 text    NOT NULL UNIQUE,
    name                 text    NOT NULL,
    duration_minutes     integer NOT NULL CHECK (duration_minutes > 0),
    required_bay_type_id uuid    NOT NULL REFERENCES bay_types (id)
);

CREATE TABLE technicians (
    id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dealership_id uuid    NOT NULL REFERENCES dealerships (id) ON DELETE CASCADE,
    name          text    NOT NULL,
    active        boolean NOT NULL DEFAULT true
);

-- The qualification link: a technician may perform a service type only when
-- a row exists here.
CREATE TABLE technician_certifications (
    technician_id   uuid NOT NULL REFERENCES technicians (id) ON DELETE CASCADE,
    service_type_id uuid NOT NULL REFERENCES service_types (id) ON DELETE CASCADE,
    PRIMARY KEY (technician_id, service_type_id)
);

-- Recurring weekly shifts in local wall-clock time. Several per weekday are
-- allowed; booking uses their union. Shifts never cross midnight.
CREATE TABLE technician_shifts (
    id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    technician_id uuid     NOT NULL REFERENCES technicians (id) ON DELETE CASCADE,
    weekday       smallint NOT NULL CHECK (weekday BETWEEN 0 AND 6),
    start_time    time     NOT NULL,
    end_time      time     NOT NULL,
    CHECK (end_time > start_time)
);
CREATE INDEX technician_shifts_tech_weekday_idx ON technician_shifts (technician_id, weekday);

-- Absolute, half-open, bounded ranges only.
CREATE TABLE technician_time_off (
    id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    technician_id uuid      NOT NULL REFERENCES technicians (id) ON DELETE CASCADE,
    during        tstzrange NOT NULL CHECK (
        NOT isempty(during) AND lower_inc(during) AND NOT upper_inc(during)
        AND NOT lower_inf(during) AND NOT upper_inf(during)
    )
);
CREATE INDEX technician_time_off_during_idx ON technician_time_off USING gist (technician_id, during);

CREATE TABLE customers (
    id   uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL
);

CREATE TABLE vehicles (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id uuid    NOT NULL REFERENCES customers (id),
    vin         text    NOT NULL UNIQUE,
    make        text    NOT NULL,
    model       text    NOT NULL,
    year        integer NOT NULL
);

CREATE TABLE appointments (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dealership_id   uuid        NOT NULL REFERENCES dealerships (id),
    customer_id     uuid        NOT NULL REFERENCES customers (id),
    vehicle_id      uuid        NOT NULL REFERENCES vehicles (id),
    service_type_id uuid        NOT NULL REFERENCES service_types (id),
    technician_id   uuid        NOT NULL REFERENCES technicians (id),
    service_bay_id  uuid        NOT NULL REFERENCES service_bays (id),
    start_at        timestamptz NOT NULL,
    end_at          timestamptz NOT NULL,
    -- end_at plus the dealership buffer captured at booking time, so changing
    -- the buffer later does not rewrite existing bookings.
    bay_released_at timestamptz NOT NULL,
    status          text        NOT NULL DEFAULT 'confirmed' CHECK (status IN ('confirmed', 'cancelled')),
    idempotency_key text CHECK (char_length(idempotency_key) BETWEEN 1 AND 255),
    request_hash    bytea       NOT NULL,
    notes           text CHECK (char_length(notes) <= 1000),
    created_at      timestamptz NOT NULL DEFAULT now(),
    cancelled_at    timestamptz,
    CHECK (end_at > start_at),
    CHECK (bay_released_at >= end_at),
    CHECK ((status = 'cancelled') = (cancelled_at IS NOT NULL)),

    -- These three constraints are the double-booking guarantee. They hold for
    -- every writer, every replica, and every isolation level. Only confirmed
    -- rows participate, so cancelling releases the resources. Ranges are
    -- half-open, so back-to-back appointments are allowed.
    CONSTRAINT appointments_technician_overlap EXCLUDE USING gist (
        technician_id WITH =, tstzrange(start_at, end_at, '[)') WITH &&
    ) WHERE (status = 'confirmed'),
    CONSTRAINT appointments_bay_overlap EXCLUDE USING gist (
        service_bay_id WITH =, tstzrange(start_at, bay_released_at, '[)') WITH &&
    ) WHERE (status = 'confirmed'),
    CONSTRAINT appointments_vehicle_overlap EXCLUDE USING gist (
        vehicle_id WITH =, tstzrange(start_at, end_at, '[)') WITH &&
    ) WHERE (status = 'confirmed')
);

-- NULL keys never collide, so requests without a key are unaffected.
CREATE UNIQUE INDEX appointments_idempotency_key_uniq ON appointments (idempotency_key);
CREATE INDEX appointments_dealership_start_idx ON appointments (dealership_id, start_at);

-- +goose Down
DROP TABLE appointments;
DROP TABLE vehicles;
DROP TABLE customers;
DROP TABLE technician_time_off;
DROP TABLE technician_shifts;
DROP TABLE technician_certifications;
DROP TABLE technicians;
DROP TABLE service_types;
DROP TABLE service_bays;
DROP TABLE bay_types;
DROP TABLE dealership_hours;
DROP TABLE dealerships;
```

`migrations/embed.go`:

```go
// Package migrations embeds the goose SQL migrations into the binary so the
// service can migrate itself at startup without files on disk.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
```

- [ ] **Step 3: Write the test harness**

`internal/testdb/testdb.go` (one container per test package; `-short` skips; `TEST_DATABASE_URL` overrides):

```go
// Package testdb provides a migrated PostgreSQL for integration tests: a
// testcontainers PostgreSQL 16 by default, or TEST_DATABASE_URL when set. It
// is imported only from _test.go files.
package testdb

import (
	"context"
	"flag"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"scheduler/internal/store"
)

// Main is a TestMain body for packages with integration tests:
//
//	func TestMain(m *testing.M) { testdb.Main(m, &pool) }
//
// With -short the database is not started and *pool stays nil; integration
// tests call RequireDB, which skips them. Unit tests in the package still run.
func Main(m *testing.M, pool **pgxpool.Pool) {
	flag.Parse()
	if testing.Short() {
		os.Exit(m.Run())
	}
	ctx := context.Background()
	p, cleanup, err := start(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "testdb: %v\n(start Docker, set TEST_DATABASE_URL, or run with -short to skip integration tests)\n", err)
		os.Exit(1)
	}
	*pool = p
	code := m.Run()
	cleanup()
	os.Exit(code)
}

// RequireDB skips the calling test when running with -short.
func RequireDB(t testing.TB, pool *pgxpool.Pool) {
	t.Helper()
	if pool == nil {
		t.Skip("integration test skipped in -short mode")
	}
}

func start(ctx context.Context) (*pgxpool.Pool, func(), error) {
	url := os.Getenv("TEST_DATABASE_URL")
	terminate := func() {}
	if url == "" {
		ctr, err := postgres.Run(ctx, "postgres:16-alpine",
			postgres.WithDatabase("scheduler_test"),
			postgres.WithUsername("postgres"),
			postgres.WithPassword("postgres"),
			postgres.BasicWaitStrategies(),
		)
		if err != nil {
			return nil, nil, fmt.Errorf("start postgres container: %w", err)
		}
		terminate = func() { _ = testcontainers.TerminateContainer(ctr) }
		if url, err = ctr.ConnectionString(ctx, "sslmode=disable"); err != nil {
			terminate()
			return nil, nil, err
		}
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		terminate()
		return nil, nil, err
	}
	// Concurrency tests open many simultaneous transactions.
	cfg.MaxConns = 60
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		terminate()
		return nil, nil, err
	}
	if err := store.WaitReady(ctx, pool, 30*time.Second); err != nil {
		pool.Close()
		terminate()
		return nil, nil, err
	}
	if err := store.Migrate(ctx, pool); err != nil {
		pool.Close()
		terminate()
		return nil, nil, err
	}
	return pool, func() { pool.Close(); terminate() }, nil
}

// Reset empties every table. Integration tests in one package share a
// database, so they call Reset first and do not use t.Parallel.
func Reset(t testing.TB, pool *pgxpool.Pool) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `
		TRUNCATE appointments, technician_time_off, technician_shifts, technician_certifications,
		         technicians, service_bays, service_types, bay_types, dealership_hours,
		         vehicles, customers, dealerships CASCADE`)
	if err != nil {
		t.Fatalf("reset database: %v", err)
	}
}
```

`internal/testdb/fixtures.go`:

```go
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
```

- [ ] **Step 4: Write the failing store tests**

`internal/store/store_test.go`:

```go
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
```

- [ ] **Step 5: Run them to verify they fail**

Run: `go mod tidy -e && go test ./internal/store/`
Expected: FAIL, `scheduler/internal/store: no non-test Go files` (the package does not exist yet).

- [ ] **Step 6: Implement connection, migration, and error classification**

`internal/store/store.go`:

```go
// Package store implements scheduling.Store on PostgreSQL with pgx. It owns
// SQL, transactions, savepoints, migrations, and the translation of database
// errors into scheduling's typed conflicts and sentinel errors.
package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"scheduler/internal/scheduling"
	"scheduler/migrations"
)

// Store is the PostgreSQL implementation of scheduling.Store.
type Store struct {
	pool *pgxpool.Pool
	locs sync.Map // timezone name -> *time.Location
}

var _ scheduling.Store = (*Store)(nil)

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Connect builds a pool with OpenTelemetry query tracing. It does not wait for
// the database; call WaitReady for that.
func Connect(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	cfg.ConnConfig.Tracer = otelpgx.NewTracer()
	return pgxpool.NewWithConfig(ctx, cfg)
}

// WaitReady pings until the database answers or timeout elapses, so the API
// survives starting slightly before PostgreSQL.
func WaitReady(ctx context.Context, pool *pgxpool.Pool, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		err := pool.Ping(ctx)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("database not ready after %s: %w", timeout, err)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// Migrate applies embedded migrations. Goose's Postgres session lock makes
// concurrent replicas wait instead of applying the same migration twice.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	db := stdlib.OpenDBFromPool(pool)
	defer func() { _ = db.Close() }() // releases the wrapper only; the pool stays open
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return err
	}
	p, err := goose.NewProvider(goose.DialectPostgres, db, migrations.FS, goose.WithSessionLocker(locker))
	if err != nil {
		return err
	}
	if _, err := p.Up(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	return nil
}

func (s *Store) location(name string) (*time.Location, error) {
	if v, ok := s.locs.Load(name); ok {
		return v.(*time.Location), nil
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		return nil, fmt.Errorf("dealership timezone %q: %w", name, err)
	}
	s.locs.Store(name, loc)
	return loc, nil
}

// SQLSTATE codes this package interprets.
const (
	sqlstateExclusionViolation = "23P01"
	sqlstateUniqueViolation    = "23505"
	sqlstateQueryCanceled      = "57014" // raised by statement_timeout
	sqlstateDeadlockDetected   = "40P01" // should not happen given resourceLocks; retryable if it does
)

// classify maps driver errors to scheduling's sentinels: a missing row to
// ErrNotFound, and failures a client may retry to ErrUnavailable.
func classify(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return scheduling.ErrNotFound
	}
	var pgErr *pgconn.PgError
	var connErr *pgconn.ConnectError
	switch {
	case errors.As(err, &pgErr) && (pgErr.Code == sqlstateQueryCanceled || pgErr.Code == sqlstateDeadlockDetected),
		errors.As(err, &connErr),
		errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%w: %w", scheduling.ErrUnavailable, err)
	}
	return err
}

// conflictOf names the constraint behind a lost insert race.
func conflictOf(err error) (scheduling.Conflict, bool) {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return scheduling.NoConflict, false
	}
	switch {
	case pgErr.Code == sqlstateExclusionViolation && pgErr.ConstraintName == "appointments_technician_overlap":
		return scheduling.ConflictTechnician, true
	case pgErr.Code == sqlstateExclusionViolation && pgErr.ConstraintName == "appointments_bay_overlap":
		return scheduling.ConflictBay, true
	case pgErr.Code == sqlstateExclusionViolation && pgErr.ConstraintName == "appointments_vehicle_overlap":
		return scheduling.ConflictVehicle, true
	case pgErr.Code == sqlstateUniqueViolation && pgErr.ConstraintName == "appointments_idempotency_key_uniq":
		return scheduling.ConflictIdempotencyKey, true
	}
	return scheduling.NoConflict, false
}
```

- [ ] **Step 7: Implement reference lookups**

`internal/store/reference.go`:

```go
package store

import (
	"context"

	"github.com/google/uuid"

	"scheduler/internal/scheduling"
)

func (s *Store) GetDealership(ctx context.Context, id uuid.UUID) (scheduling.Dealership, error) {
	var d scheduling.Dealership
	var tz string
	err := s.pool.QueryRow(ctx,
		`SELECT id, name, timezone, bay_buffer_minutes FROM dealerships WHERE id = $1`, id,
	).Scan(&d.ID, &d.Name, &tz, &d.BayBufferMinutes)
	if err != nil {
		return scheduling.Dealership{}, classify(err)
	}
	if d.Location, err = s.location(tz); err != nil {
		return scheduling.Dealership{}, err
	}
	return d, nil
}

func (s *Store) GetServiceType(ctx context.Context, id uuid.UUID) (scheduling.ServiceType, error) {
	var st scheduling.ServiceType
	err := s.pool.QueryRow(ctx,
		`SELECT id, code, name, duration_minutes, required_bay_type_id FROM service_types WHERE id = $1`, id,
	).Scan(&st.ID, &st.Code, &st.Name, &st.DurationMinutes, &st.RequiredBayTypeID)
	return st, classify(err)
}

func (s *Store) GetCustomer(ctx context.Context, id uuid.UUID) (scheduling.Customer, error) {
	var c scheduling.Customer
	err := s.pool.QueryRow(ctx, `SELECT id FROM customers WHERE id = $1`, id).Scan(&c.ID)
	return c, classify(err)
}

func (s *Store) GetVehicle(ctx context.Context, id uuid.UUID) (scheduling.Vehicle, error) {
	var v scheduling.Vehicle
	err := s.pool.QueryRow(ctx, `SELECT id, customer_id FROM vehicles WHERE id = $1`, id).Scan(&v.ID, &v.CustomerID)
	return v, classify(err)
}

func (s *Store) GetTechnician(ctx context.Context, id uuid.UUID) (scheduling.Technician, error) {
	var t scheduling.Technician
	err := s.pool.QueryRow(ctx,
		`SELECT id, dealership_id, name, active FROM technicians WHERE id = $1`, id,
	).Scan(&t.ID, &t.DealershipID, &t.Name, &t.Active)
	return t, classify(err)
}

func (s *Store) IsCertified(ctx context.Context, technicianID, serviceTypeID uuid.UUID) (bool, error) {
	var ok bool
	err := s.pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM technician_certifications WHERE technician_id = $1 AND service_type_id = $2)`,
		technicianID, serviceTypeID,
	).Scan(&ok)
	return ok, classify(err)
}

func (s *Store) VehicleHasOverlap(ctx context.Context, vehicleID uuid.UUID, w scheduling.Interval) (bool, error) {
	var ok bool
	err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM appointments
			WHERE vehicle_id = $1 AND status = 'confirmed'
			  AND tstzrange(start_at, end_at, '[)') && tstzrange($2::timestamptz, $3::timestamptz, '[)')
		)`, vehicleID, w.Start, w.End,
	).Scan(&ok)
	return ok, classify(err)
}
```

- [ ] **Step 8: Implement the day snapshot**

`internal/store/day.go`:

```go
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
```

- [ ] **Step 9: Implement appointments, transactions, and the locked insert**

`internal/store/appointments.go`:

```go
package store

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"scheduler/internal/scheduling"
)

// appointmentSelect joins the names a response needs. Callers append WHERE
// and ORDER BY.
const appointmentSelect = `
	SELECT a.id, a.status, a.dealership_id, a.customer_id, a.vehicle_id,
	       st.id, st.code, t.id, t.name, b.id, b.name,
	       a.start_at, a.end_at, a.notes, a.created_at, a.cancelled_at,
	       d.timezone, a.request_hash
	FROM appointments a
	JOIN service_types st ON st.id = a.service_type_id
	JOIN technicians t ON t.id = a.technician_id
	JOIN service_bays b ON b.id = a.service_bay_id
	JOIN dealerships d ON d.id = a.dealership_id`

// scanAppointment scans one appointmentSelect row and returns the stored
// request hash alongside it.
func (s *Store) scanAppointment(row pgx.Row) (scheduling.Appointment, []byte, error) {
	var a scheduling.Appointment
	var status, tz string
	var hash []byte
	err := row.Scan(&a.ID, &status, &a.DealershipID, &a.CustomerID, &a.VehicleID,
		&a.ServiceType.ID, &a.ServiceType.Code, &a.Technician.ID, &a.Technician.Name,
		&a.ServiceBay.ID, &a.ServiceBay.Name,
		&a.StartAt, &a.EndAt, &a.Notes, &a.CreatedAt, &a.CancelledAt, &tz, &hash)
	if err != nil {
		return scheduling.Appointment{}, nil, classify(err)
	}
	a.Status = scheduling.Status(status)
	if a.Location, err = s.location(tz); err != nil {
		return scheduling.Appointment{}, nil, err
	}
	return a, hash, nil
}

func (s *Store) GetAppointment(ctx context.Context, id uuid.UUID) (scheduling.Appointment, error) {
	a, _, err := s.scanAppointment(s.pool.QueryRow(ctx, appointmentSelect+` WHERE a.id = $1`, id))
	return a, err
}

func (s *Store) FindByIdempotencyKey(ctx context.Context, key string) (scheduling.Appointment, []byte, error) {
	return s.scanAppointment(s.pool.QueryRow(ctx, appointmentSelect+` WHERE a.idempotency_key = $1`, key))
}

func (s *Store) ListAppointments(ctx context.Context, dealershipID uuid.UUID, day scheduling.Interval, status *scheduling.Status, limit int) ([]scheduling.Appointment, error) {
	var statusFilter *string
	if status != nil {
		v := string(*status)
		statusFilter = &v
	}
	rows, err := s.pool.Query(ctx, appointmentSelect+`
		WHERE a.dealership_id = $1 AND a.start_at >= $2 AND a.start_at < $3
		  AND ($4::text IS NULL OR a.status = $4)
		ORDER BY a.start_at, a.id
		LIMIT $5`, dealershipID, day.Start, day.End, statusFilter, limit)
	if err != nil {
		return nil, classify(err)
	}
	defer rows.Close()
	var out []scheduling.Appointment
	for rows.Next() {
		a, _, err := s.scanAppointment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, classify(rows.Err())
}

// CancelAppointment only transitions confirmed rows, so a second cancel keeps
// the original cancelled_at.
func (s *Store) CancelAppointment(ctx context.Context, id uuid.UUID, at time.Time) (scheduling.Appointment, error) {
	if _, err := s.pool.Exec(ctx, `
		UPDATE appointments SET status = 'cancelled', cancelled_at = $2
		WHERE id = $1 AND status = 'confirmed'`, id, at); err != nil {
		return scheduling.Appointment{}, classify(err)
	}
	return s.GetAppointment(ctx, id)
}

// InTx runs fn in a READ COMMITTED transaction with a statement timeout below
// the 5s request deadline, so a slow query surfaces as ErrUnavailable rather
// than a hung request. fn's error is returned unchanged.
func (s *Store) InTx(ctx context.Context, fn func(scheduling.Tx) error) error {
	var fnErr error
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '4s'`); err != nil {
			return err
		}
		fnErr = fn(&txStore{tx: tx})
		return fnErr
	})
	if fnErr != nil {
		return fnErr
	}
	return classify(err)
}

type txStore struct{ tx pgx.Tx }

// resourceLocks serialise contenders for the same vehicle, technician, or bay
// before they insert. Without them, concurrent inserts of conflicting rows
// deadlock inside the exclusion-constraint check: PostgreSQL writes the new
// index entry first and then waits for any in-progress conflicting entry, so
// two inserters wait for each other until the deadlock detector (1s
// deadlock_timeout) kills one. Measured on 50 concurrent bookings for 3
// technicians and 3 bays: 1 success, 5 deadlocks, 44 statement timeouts.
//
// The order (vehicle, technician, bay) is fixed for every request, and the
// locks live inside the attempt's savepoint, so a request holds at most one
// attempt's locks at a time and no lock cycle can form. FOR NO KEY UPDATE does
// not block the FOR KEY SHARE locks taken by foreign-key checks. The
// exclusion constraints remain the correctness guarantee; these locks only
// keep the system live under contention.
var resourceLocks = []string{
	`SELECT 1 FROM vehicles WHERE id = $1 FOR NO KEY UPDATE`,
	`SELECT 1 FROM technicians WHERE id = $1 FOR NO KEY UPDATE`,
	`SELECT 1 FROM service_bays WHERE id = $1 FOR NO KEY UPDATE`,
}

// TryInsert wraps the locks and insert in a savepoint (pgx's nested
// transaction). On a constraint conflict it rolls back to the savepoint, which
// releases the locks and keeps the outer transaction usable for the next pair.
func (t *txStore) TryInsert(ctx context.Context, a scheduling.NewAppointment) (uuid.UUID, scheduling.Conflict, error) {
	sp, err := t.tx.Begin(ctx)
	if err != nil {
		return uuid.Nil, scheduling.NoConflict, classify(err)
	}
	for i, id := range []uuid.UUID{a.VehicleID, a.TechnicianID, a.ServiceBayID} {
		if _, err := sp.Exec(ctx, resourceLocks[i], id); err != nil {
			_ = sp.Rollback(ctx)
			return uuid.Nil, scheduling.NoConflict, classify(err)
		}
	}
	var id uuid.UUID
	err = sp.QueryRow(ctx, `
		INSERT INTO appointments (dealership_id, customer_id, vehicle_id, service_type_id, technician_id,
		                          service_bay_id, start_at, end_at, bay_released_at, idempotency_key,
		                          request_hash, notes)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		RETURNING id`,
		a.DealershipID, a.CustomerID, a.VehicleID, a.ServiceTypeID, a.TechnicianID,
		a.ServiceBayID, a.StartAt, a.EndAt, a.BayReleasedAt, a.IdempotencyKey,
		a.RequestHash, a.Notes,
	).Scan(&id)
	if err != nil {
		if rbErr := sp.Rollback(ctx); rbErr != nil {
			return uuid.Nil, scheduling.NoConflict, classify(rbErr)
		}
		if c, ok := conflictOf(err); ok {
			return uuid.Nil, c, nil
		}
		return uuid.Nil, scheduling.NoConflict, classify(err)
	}
	if err := sp.Commit(ctx); err != nil {
		return uuid.Nil, scheduling.NoConflict, classify(err)
	}
	return id, scheduling.NoConflict, nil
}
```

- [ ] **Step 10: Run the tests (Docker must be running)**

Run: `go mod tidy -e && go vet ./... && go test -race -count=1 ./internal/store/`
Expected: testcontainers logs, then `ok  	scheduler/internal/store`.

Run: `go mod tidy -e && go test -short -count=1 ./internal/store/`
Expected: `ok` (database tests skipped).

- [ ] **Step 11: Checkpoint**

`go test -race ./...` passes. No git.

---

### Task 5: Concurrency proofs against real PostgreSQL

These tests are the evidence for the central claim: no double-booking under concurrency, and exactly *k* successes for *k* free pairs (spec §6 invariant, §11). They test code that already exists, so they pass on first run; Step 3 proves they are not vacuous.

**Files:**
- Create: `internal/scheduling/export_test.go`
- Test: `internal/scheduling/booking_integration_test.go`

**Interfaces:**
- Consumes: `scheduling.NewService`, `store.New`, `testdb.*` (Tasks 3–4).
- Produces: `scheduling.SetBeforeInsert(s *Service, fn func(ctx context.Context))`, visible only to tests in `internal/scheduling/` (it lives in a `_test.go` file).

- [ ] **Step 1: Expose the race hook to tests only**

`internal/scheduling/export_test.go`:

```go
package scheduling

import "context"

// SetBeforeInsert lets external tests in this directory (package
// scheduling_test) inject a callback between candidate selection and insert.
// Files ending in _test.go are never compiled into the production binary.
func SetBeforeInsert(s *Service, fn func(ctx context.Context)) { s.beforeInsert = fn }
```

- [ ] **Step 2: Write the integration tests**

`internal/scheduling/booking_integration_test.go` (external package `scheduling_test`, because package `scheduling` importing `store` would be an import cycle):

```go
package scheduling_test

import (
	"context"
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

// bookConcurrently fires every request at once and returns the results.
func (h harness) bookConcurrently(reqs []scheduling.BookingRequest) ([]scheduling.BookingResult, []error) {
	results := make([]scheduling.BookingResult, len(reqs))
	errs := make([]error, len(reqs))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, r := range reqs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results[i], errs[i] = h.svc.Book(context.Background(), r)
		}()
	}
	close(start)
	wg.Wait()
	return results, errs
}

func TestConcurrentBookingsNeverDoubleBook(t *testing.T) {
	for _, k := range []int{1, 3} {
		t.Run("", func(t *testing.T) {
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
```

Run: `go mod tidy -e && go test -race -count=3 ./internal/scheduling/`
Expected: `ok  	scheduler/internal/scheduling`

- [ ] **Step 3: Prove the row locks are load-bearing**

Temporarily remove the locks:

```bash
cp internal/store/appointments.go /tmp/appointments.go.bak
perl -pi -e 's/ FOR NO KEY UPDATE`/`/' internal/store/appointments.go
go test -count=1 -run TestConcurrentBookingsNeverDoubleBook ./internal/scheduling/
```

Expected: FAIL, e.g. `request 0: unexpected error dependency unavailable: ERROR: canceling statement due to statement timeout (SQLSTATE 57014)`. This is the exclusion-constraint wait cycle described in spec §6.

Restore and re-run:

```bash
cp /tmp/appointments.go.bak internal/store/appointments.go
grep -c 'FOR NO KEY UPDATE`' internal/store/appointments.go   # expect 3
go test -race -count=1 ./internal/scheduling/
```

Expected: `ok`.

- [ ] **Step 4: Checkpoint**

`go test -race ./...` passes. No git.

---

### Task 6: Observability

**Files:**
- Create: `internal/observability/observability.go`
- Test: `internal/observability/observability_test.go`

**Interfaces:**
- Consumes: nothing from earlier tasks (pgxpool type only).
- Produces: `NewLogger(w io.Writer, level slog.Level) *slog.Logger`; `NewMetrics() *Metrics` (implements `scheduling.Recorder`); `(*Metrics).ObserveHTTP(route, method string, status int, d time.Duration)`; `(*Metrics).Handler() http.Handler`; `(*Metrics).RegisterPool(*pgxpool.Pool)`; `SetupTracing(ctx, endpoint, serviceName string) (shutdown func(context.Context) error, err error)`.

- [ ] **Step 1: Add dependencies**

```bash
go get github.com/prometheus/client_golang@v1.25.0 go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp@v1.47.0
```

- [ ] **Step 2: Write the failing tests**

`internal/observability/observability_test.go`:

```go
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
	shutdown, err := SetupTracing(context.Background(), "", "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}
```

- [ ] **Step 3: Run them to verify they fail**

Run: `go mod tidy -e && go test ./internal/observability/`
Expected: FAIL, `undefined: NewLogger`.

- [ ] **Step 4: Implement**

`internal/observability/observability.go`:

```go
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
```

- [ ] **Step 5: Run the tests**

Run: `go mod tidy -e && go vet ./... && go test ./internal/observability/`
Expected: `ok  	scheduler/internal/observability`

- [ ] **Step 6: Checkpoint**

`go test ./...` passes. No git.

---

### Task 7: OpenAPI contract and HTTP API

The contract is hand-written and authoritative. Every response produced in the tests, including every error code, is validated against it, and an undocumented status code fails the test.

**Files:**
- Create: `api/openapi.yaml`, `api/embed.go`
- Create: `internal/httpapi/problem.go`, `dto.go`, `decode.go`, `middleware.go`, `handlers.go`
- Test: `internal/httpapi/contract_test.go`, `handlers_test.go`, `e2e_test.go`

**Interfaces:**
- Consumes: `scheduling` types and errors; `observability.NewLogger`, `NewMetrics`, `Metrics.Handler`, `Metrics.ObserveHTTP`; `store.New`, `testdb.*` (e2e only).
- Produces: `api.Spec []byte`; `httpapi.Service` interface (`Book`, `Get`, `List`, `Cancel`, `Availability` with the `scheduling.Service` signatures); `httpapi.Pinger{ Ping(ctx) error }`; `httpapi.Deps{Service, DB Pinger, Logger *slog.Logger, Metrics *observability.Metrics, RequestTimeout time.Duration}`; `httpapi.NewHandler(Deps) http.Handler`.

- [ ] **Step 1: Add dependencies**

```bash
go get github.com/getkin/kin-openapi@v0.153.0 go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp@v0.72.0
```

- [ ] **Step 2: Write the contract**

`api/openapi.yaml`:

```yaml
openapi: 3.0.3
info:
  title: Unified Service Scheduler
  version: 1.0.0
  description: |
    Books vehicle service appointments only when a qualified technician and a
    compatible service bay are both free for the whole service duration.

    The server chooses the technician and bay. Times are RFC 3339 with an
    offset; appointment times are rendered in the dealership's offset.
    Errors use RFC 9457 problem documents with a stable `code`.
paths:
  /v1/appointments:
    post:
      operationId: bookAppointment
      summary: Book an appointment
      parameters:
        - name: Idempotency-Key
          in: header
          required: false
          description: Replaying the same key with the same body returns the original appointment.
          schema: { type: string, minLength: 1, maxLength: 255 }
      requestBody:
        required: true
        content:
          application/json:
            schema: { $ref: '#/components/schemas/BookingRequest' }
      responses:
        '201':
          description: Booked.
          headers:
            Location:
              schema: { type: string }
          content:
            application/json:
              schema: { $ref: '#/components/schemas/Appointment' }
        '200':
          description: Replay of an earlier request with the same Idempotency-Key.
          headers:
            Idempotent-Replayed:
              schema: { type: string, enum: ['true'] }
          content:
            application/json:
              schema: { $ref: '#/components/schemas/Appointment' }
        '400': { $ref: '#/components/responses/Problem' }
        '404': { $ref: '#/components/responses/Problem' }
        '409': { $ref: '#/components/responses/Problem' }
        '422': { $ref: '#/components/responses/Problem' }
        '500': { $ref: '#/components/responses/Problem' }
        '503': { $ref: '#/components/responses/Problem' }
    get:
      operationId: listAppointments
      summary: List appointments starting on a dealership-local date
      parameters:
        - { $ref: '#/components/parameters/DealershipID' }
        - { $ref: '#/components/parameters/Date' }
        - name: status
          in: query
          required: false
          schema: { type: string, enum: [confirmed, cancelled] }
      responses:
        '200':
          description: Appointments ordered by start time.
          content:
            application/json:
              schema: { $ref: '#/components/schemas/AppointmentList' }
        '400': { $ref: '#/components/responses/Problem' }
        '404': { $ref: '#/components/responses/Problem' }
        '500': { $ref: '#/components/responses/Problem' }
        '503': { $ref: '#/components/responses/Problem' }
  /v1/appointments/{id}:
    get:
      operationId: getAppointment
      parameters:
        - { $ref: '#/components/parameters/AppointmentID' }
      responses:
        '200':
          description: The appointment.
          content:
            application/json:
              schema: { $ref: '#/components/schemas/Appointment' }
        '400': { $ref: '#/components/responses/Problem' }
        '404': { $ref: '#/components/responses/Problem' }
        '500': { $ref: '#/components/responses/Problem' }
        '503': { $ref: '#/components/responses/Problem' }
  /v1/appointments/{id}/cancel:
    post:
      operationId: cancelAppointment
      summary: Cancel; repeating the call returns the cancelled appointment unchanged
      parameters:
        - { $ref: '#/components/parameters/AppointmentID' }
      responses:
        '200':
          description: The cancelled appointment.
          content:
            application/json:
              schema: { $ref: '#/components/schemas/Appointment' }
        '400': { $ref: '#/components/responses/Problem' }
        '404': { $ref: '#/components/responses/Problem' }
        '500': { $ref: '#/components/responses/Problem' }
        '503': { $ref: '#/components/responses/Problem' }
  /v1/availability:
    get:
      operationId: getAvailability
      summary: Advisory list of open start times; reserves nothing
      parameters:
        - { $ref: '#/components/parameters/DealershipID' }
        - name: service_type_id
          in: query
          required: true
          schema: { type: string, format: uuid }
        - { $ref: '#/components/parameters/Date' }
      responses:
        '200':
          description: Open slots.
          content:
            application/json:
              schema: { $ref: '#/components/schemas/Availability' }
        '400': { $ref: '#/components/responses/Problem' }
        '404': { $ref: '#/components/responses/Problem' }
        '500': { $ref: '#/components/responses/Problem' }
        '503': { $ref: '#/components/responses/Problem' }
  /healthz:
    get:
      operationId: healthz
      responses:
        '200':
          description: The process is up.
          content:
            application/json:
              schema: { $ref: '#/components/schemas/Status' }
  /readyz:
    get:
      operationId: readyz
      responses:
        '200':
          description: The database answers.
          content:
            application/json:
              schema: { $ref: '#/components/schemas/Status' }
        '503': { $ref: '#/components/responses/Problem' }
components:
  parameters:
    AppointmentID:
      name: id
      in: path
      required: true
      schema: { type: string, format: uuid }
    DealershipID:
      name: dealership_id
      in: query
      required: true
      schema: { type: string, format: uuid }
    Date:
      name: date
      in: query
      required: true
      description: Calendar date in the dealership's timezone.
      schema: { type: string, format: date }
  responses:
    Problem:
      description: RFC 9457 problem document.
      content:
        application/problem+json:
          schema: { $ref: '#/components/schemas/Problem' }
  schemas:
    BookingRequest:
      type: object
      additionalProperties: false
      required: [dealership_id, customer_id, vehicle_id, service_type_id, start_at]
      properties:
        dealership_id: { type: string, format: uuid }
        customer_id: { type: string, format: uuid }
        vehicle_id: { type: string, format: uuid }
        service_type_id: { type: string, format: uuid }
        start_at:
          type: string
          format: date-time
          description: RFC 3339 with an offset or Z. The server derives the end from the service type.
          example: '2026-12-01T09:00:00+07:00'
        preferred_technician_id: { type: string, format: uuid }
        notes: { type: string, maxLength: 1000 }
    Ref:
      type: object
      additionalProperties: false
      required: [id, name]
      properties:
        id: { type: string, format: uuid }
        name: { type: string }
    ServiceTypeRef:
      type: object
      additionalProperties: false
      required: [id, code, duration_minutes]
      properties:
        id: { type: string, format: uuid }
        code: { type: string }
        duration_minutes: { type: integer, minimum: 1 }
    Appointment:
      type: object
      additionalProperties: false
      required: [id, status, dealership_id, customer_id, vehicle_id, service_type, technician, service_bay, start_at, end_at, notes, created_at, cancelled_at]
      properties:
        id: { type: string, format: uuid }
        status: { type: string, enum: [confirmed, cancelled] }
        dealership_id: { type: string, format: uuid }
        customer_id: { type: string, format: uuid }
        vehicle_id: { type: string, format: uuid }
        service_type: { $ref: '#/components/schemas/ServiceTypeRef' }
        technician: { $ref: '#/components/schemas/Ref' }
        service_bay: { $ref: '#/components/schemas/Ref' }
        start_at: { type: string, format: date-time }
        end_at: { type: string, format: date-time }
        notes: { type: string, nullable: true }
        created_at: { type: string, format: date-time }
        cancelled_at: { type: string, format: date-time, nullable: true }
    AppointmentList:
      type: object
      additionalProperties: false
      required: [appointments, truncated]
      properties:
        appointments:
          type: array
          items: { $ref: '#/components/schemas/Appointment' }
        truncated:
          type: boolean
          description: True when more than 1000 appointments matched and only the first 1000 are returned.
    Slot:
      type: object
      additionalProperties: false
      required: [start_at, end_at, available_technicians, available_bays]
      properties:
        start_at: { type: string, format: date-time }
        end_at: { type: string, format: date-time }
        available_technicians: { type: integer, minimum: 1 }
        available_bays: { type: integer, minimum: 1 }
    Availability:
      type: object
      additionalProperties: false
      required: [dealership_timezone, slot_minutes, slots]
      properties:
        dealership_timezone: { type: string, example: Asia/Bangkok }
        slot_minutes: { type: integer, example: 15 }
        slots:
          type: array
          items: { $ref: '#/components/schemas/Slot' }
    Suggestion:
      type: object
      additionalProperties: false
      required: [start_at, end_at]
      properties:
        start_at: { type: string, format: date-time }
        end_at: { type: string, format: date-time }
    FieldError:
      type: object
      additionalProperties: false
      required: [field, message]
      properties:
        field: { type: string }
        message: { type: string }
    Problem:
      type: object
      additionalProperties: false
      required: [type, title, status, code, request_id]
      properties:
        type: { type: string }
        title: { type: string }
        status: { type: integer }
        code:
          type: string
          enum:
            - INVALID_REQUEST
            - NOT_FOUND
            - START_IN_PAST
            - OUTSIDE_OPENING_HOURS
            - VEHICLE_NOT_OWNED_BY_CUSTOMER
            - IDEMPOTENCY_KEY_REUSED
            - NO_QUALIFIED_TECHNICIAN
            - TECHNICIAN_NOT_QUALIFIED
            - NO_COMPATIBLE_BAY
            - TECHNICIAN_UNAVAILABLE
            - BAY_UNAVAILABLE
            - VEHICLE_ALREADY_BOOKED
            - CONFLICT_RETRY_EXHAUSTED
            - UNAVAILABLE
            - INTERNAL
        detail: { type: string }
        request_id: { type: string }
        errors:
          type: array
          items: { $ref: '#/components/schemas/FieldError' }
        suggestions:
          type: array
          maxItems: 3
          items: { $ref: '#/components/schemas/Suggestion' }
    Status:
      type: object
      additionalProperties: false
      required: [status]
      properties:
        status: { type: string }
```

`api/embed.go`:

```go
// Package api embeds the OpenAPI contract so the server can serve it and the
// tests can validate responses against the exact same file.
package api

import _ "embed"

//go:embed openapi.yaml
var Spec []byte
```

- [ ] **Step 3: Write the contract validator used by the tests**

`internal/httpapi/contract_test.go`:

```go
package httpapi_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers"
	"github.com/getkin/kin-openapi/routers/legacy"

	"scheduler/api"
)

// contract validates responses against api/openapi.yaml, the same bytes the
// server serves. IncludeResponseStatus makes an undocumented status a failure.
type contract struct{ router routers.Router }

func loadContract(t *testing.T) contract {
	t.Helper()
	doc, err := openapi3.NewLoader().LoadFromData(api.Spec)
	if err != nil {
		t.Fatalf("load spec: %v", err)
	}
	router, err := legacy.NewRouter(doc) // validates the document too
	if err != nil {
		t.Fatalf("spec invalid: %v", err)
	}
	return contract{router: router}
}

func (c contract) check(t *testing.T, req *http.Request, rec *httptest.ResponseRecorder) {
	t.Helper()
	route, params, err := c.router.FindRoute(req)
	if err != nil {
		t.Fatalf("%s %s is not in the spec: %v", req.Method, req.URL.Path, err)
	}
	body, _ := io.ReadAll(bytes.NewReader(rec.Body.Bytes()))
	input := &openapi3filter.ResponseValidationInput{
		RequestValidationInput: &openapi3filter.RequestValidationInput{
			Request: req, PathParams: params, Route: route,
		},
		Status:  rec.Code,
		Header:  rec.Header(),
		Options: &openapi3filter.Options{IncludeResponseStatus: true},
	}
	input.SetBodyBytes(body)
	if err := openapi3filter.ValidateResponse(context.Background(), input); err != nil {
		t.Fatalf("%s %s -> %d violates the spec: %v\nbody: %s", req.Method, req.URL.Path, rec.Code, err, body)
	}
}
```

- [ ] **Step 4: Write the failing handler tests**

`internal/httpapi/handlers_test.go` (stub service; every error code; strict decoding; panic recovery; access log; metrics):

```go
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
	"testing"
	"time"

	"github.com/google/uuid"

	"scheduler/internal/httpapi"
	"scheduler/internal/observability"
	"scheduler/internal/scheduling"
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

func TestUnknownRouteIsProblem(t *testing.T) {
	ts := newTestServer(t)
	rec := httptest.NewRecorder()
	ts.h.ServeHTTP(rec, httptest.NewRequest("GET", "/nope", nil))
	if rec.Code != http.StatusNotFound || rec.Header().Get("Content-Type") != "application/problem+json" {
		t.Fatalf("status %d type %q", rec.Code, rec.Header().Get("Content-Type"))
	}
}
```

- [ ] **Step 5: Write the failing end-to-end test**

`internal/httpapi/e2e_test.go` (real handler, service, and PostgreSQL through book → replay → conflict with suggestions → cancel → rebook → list → availability):

```go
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
```

- [ ] **Step 6: Run them to verify they fail**

Run: `go mod tidy -e && go test -short ./internal/httpapi/`
Expected: FAIL, `scheduler/internal/httpapi: no non-test Go files` (the package does not exist yet).

- [ ] **Step 7: Implement problem documents**

`internal/httpapi/problem.go`:

```go
package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"scheduler/internal/scheduling"
)

// HTTP-only codes; business codes come from scheduling.
const (
	codeInvalidRequest = "INVALID_REQUEST"
	codeUnavailable    = "UNAVAILABLE"
	codeInternal       = "INTERNAL"
)

type problemInfo struct {
	status int
	title  string
}

var problems = map[string]problemInfo{
	codeInvalidRequest:                            {http.StatusBadRequest, "Invalid request"},
	string(scheduling.CodeNotFound):               {http.StatusNotFound, "Not found"},
	string(scheduling.CodeStartInPast):            {http.StatusUnprocessableEntity, "Start time is in the past"},
	string(scheduling.CodeOutsideOpeningHours):    {http.StatusUnprocessableEntity, "Outside opening hours"},
	string(scheduling.CodeVehicleNotOwned):        {http.StatusUnprocessableEntity, "Vehicle not owned by customer"},
	string(scheduling.CodeIdempotencyKeyReused):   {http.StatusUnprocessableEntity, "Idempotency key reused"},
	string(scheduling.CodeNoQualifiedTechnician):  {http.StatusUnprocessableEntity, "No qualified technician"},
	string(scheduling.CodeTechnicianNotQualified): {http.StatusUnprocessableEntity, "Technician not qualified"},
	string(scheduling.CodeNoCompatibleBay):        {http.StatusUnprocessableEntity, "No compatible service bay"},
	string(scheduling.CodeTechnicianUnavailable):  {http.StatusConflict, "Technician unavailable"},
	string(scheduling.CodeBayUnavailable):         {http.StatusConflict, "Service bay unavailable"},
	string(scheduling.CodeVehicleAlreadyBooked):   {http.StatusConflict, "Vehicle already booked"},
	string(scheduling.CodeConflictRetryExhausted): {http.StatusConflict, "Booking contention"},
	codeUnavailable:                               {http.StatusServiceUnavailable, "Service unavailable"},
	codeInternal:                                  {http.StatusInternalServerError, "Internal error"},
}

type fieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

type suggestionDTO struct {
	StartAt string `json:"start_at"`
	EndAt   string `json:"end_at"`
}

type problem struct {
	Type        string          `json:"type"`
	Title       string          `json:"title"`
	Status      int             `json:"status"`
	Code        string          `json:"code"`
	Detail      string          `json:"detail,omitempty"`
	RequestID   string          `json:"request_id"`
	Errors      []fieldError    `json:"errors,omitempty"`
	Suggestions []suggestionDTO `json:"suggestions,omitempty"`
}

func newProblem(r *http.Request, code, detail string) problem {
	info := problems[code]
	return problem{
		Type:      "https://errors.scheduler.local/" + strings.ToLower(strings.ReplaceAll(code, "_", "-")),
		Title:     info.title,
		Status:    info.status,
		Code:      code,
		Detail:    detail,
		RequestID: requestIDFrom(r.Context()),
	}
}

func writeProblem(w http.ResponseWriter, r *http.Request, p problem) {
	setOutcome(r.Context(), p.Code)
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(p.Status)
	_ = encodeJSON(w, p)
}

func writeInvalid(w http.ResponseWriter, r *http.Request, errs []fieldError) {
	p := newProblem(r, codeInvalidRequest, "the request is malformed; see errors")
	p.Errors = errs
	writeProblem(w, r, p)
}

// writeError maps any service error to a problem. Unknown errors become a
// fixed 500 body; the cause is logged with the request id, never returned.
func (a *server) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var be *scheduling.Error
	switch {
	case errors.As(err, &be):
		p := newProblem(r, string(be.Code), be.Detail)
		for _, s := range be.Suggestions {
			p.Suggestions = append(p.Suggestions, suggestionDTO{
				StartAt: formatIn(s.Start, be.Location), EndAt: formatIn(s.End, be.Location),
			})
		}
		writeProblem(w, r, p)
	case errors.Is(err, scheduling.ErrUnavailable), errors.Is(err, context.DeadlineExceeded):
		a.log.WarnContext(r.Context(), "dependency unavailable", "request_id", requestIDFrom(r.Context()), "error", err)
		writeProblem(w, r, newProblem(r, codeUnavailable, "a dependency is unavailable; retry later"))
	default:
		a.log.ErrorContext(r.Context(), "internal error", "request_id", requestIDFrom(r.Context()), "error", err)
		writeProblem(w, r, newProblem(r, codeInternal, "an unexpected error occurred"))
	}
}
```

- [ ] **Step 8: Implement response DTOs**

`internal/httpapi/dto.go`:

```go
package httpapi

import (
	"encoding/json"
	"io"
	"net/http"
	"time"

	"scheduler/internal/scheduling"
)

type refDTO struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type serviceTypeDTO struct {
	ID              string `json:"id"`
	Code            string `json:"code"`
	DurationMinutes int    `json:"duration_minutes"`
}

type appointmentDTO struct {
	ID           string         `json:"id"`
	Status       string         `json:"status"`
	DealershipID string         `json:"dealership_id"`
	CustomerID   string         `json:"customer_id"`
	VehicleID    string         `json:"vehicle_id"`
	ServiceType  serviceTypeDTO `json:"service_type"`
	Technician   refDTO         `json:"technician"`
	ServiceBay   refDTO         `json:"service_bay"`
	StartAt      string         `json:"start_at"`
	EndAt        string         `json:"end_at"`
	Notes        *string        `json:"notes"`
	CreatedAt    string         `json:"created_at"`
	CancelledAt  *string        `json:"cancelled_at"`
}

type appointmentListDTO struct {
	Appointments []appointmentDTO `json:"appointments"`
	Truncated    bool             `json:"truncated"`
}

type slotDTO struct {
	StartAt              string `json:"start_at"`
	EndAt                string `json:"end_at"`
	AvailableTechnicians int    `json:"available_technicians"`
	AvailableBays        int    `json:"available_bays"`
}

type availabilityDTO struct {
	DealershipTimezone string    `json:"dealership_timezone"`
	SlotMinutes        int       `json:"slot_minutes"`
	Slots              []slotDTO `json:"slots"`
}

type statusDTO struct {
	Status string `json:"status"`
}

// formatIn renders t in loc (UTC when loc is nil) as RFC 3339.
func formatIn(t time.Time, loc *time.Location) string {
	if loc == nil {
		loc = time.UTC
	}
	return t.In(loc).Format(time.RFC3339)
}

func toAppointmentDTO(a scheduling.Appointment) appointmentDTO {
	d := appointmentDTO{
		ID:           a.ID.String(),
		Status:       string(a.Status),
		DealershipID: a.DealershipID.String(),
		CustomerID:   a.CustomerID.String(),
		VehicleID:    a.VehicleID.String(),
		ServiceType:  serviceTypeDTO{ID: a.ServiceType.ID.String(), Code: a.ServiceType.Code, DurationMinutes: a.DurationMinutes()},
		Technician:   refDTO{ID: a.Technician.ID.String(), Name: a.Technician.Name},
		ServiceBay:   refDTO{ID: a.ServiceBay.ID.String(), Name: a.ServiceBay.Name},
		StartAt:      formatIn(a.StartAt, a.Location),
		EndAt:        formatIn(a.EndAt, a.Location),
		Notes:        a.Notes,
		CreatedAt:    formatIn(a.CreatedAt, time.UTC),
	}
	if a.CancelledAt != nil {
		s := formatIn(*a.CancelledAt, time.UTC)
		d.CancelledAt = &s
	}
	return d
}

func toAvailabilityDTO(a scheduling.Availability) availabilityDTO {
	d := availabilityDTO{DealershipTimezone: a.Location.String(), SlotMinutes: a.SlotMinutes, Slots: []slotDTO{}}
	for _, s := range a.Slots {
		d.Slots = append(d.Slots, slotDTO{
			StartAt: formatIn(s.Start, a.Location), EndAt: formatIn(s.End, a.Location),
			AvailableTechnicians: s.AvailableTechnicians, AvailableBays: s.AvailableBays,
		})
	}
	return d
}

func encodeJSON(w io.Writer, v any) error { return json.NewEncoder(w).Encode(v) }

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = encodeJSON(w, v)
}
```

- [ ] **Step 9: Implement request decoding**

`internal/httpapi/decode.go`:

```go
package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"scheduler/internal/scheduling"
)

const maxBodyBytes = 1 << 20

type bookingBody struct {
	DealershipID          *string `json:"dealership_id"`
	CustomerID            *string `json:"customer_id"`
	VehicleID             *string `json:"vehicle_id"`
	ServiceTypeID         *string `json:"service_type_id"`
	StartAt               *string `json:"start_at"`
	PreferredTechnicianID *string `json:"preferred_technician_id"`
	Notes                 *string `json:"notes"`
}

// decodeBooking parses and validates POST /v1/appointments. It reports every
// field problem at once. Unknown fields and trailing data are rejected.
func decodeBooking(w http.ResponseWriter, r *http.Request) (scheduling.BookingRequest, []fieldError) {
	var body bookingBody
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		return scheduling.BookingRequest{}, []fieldError{{Field: "body", Message: jsonMessage(err)}}
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return scheduling.BookingRequest{}, []fieldError{{Field: "body", Message: "must contain a single JSON object"}}
	}

	var req scheduling.BookingRequest
	var errs []fieldError
	req.DealershipID = requiredUUID("dealership_id", body.DealershipID, &errs)
	req.CustomerID = requiredUUID("customer_id", body.CustomerID, &errs)
	req.VehicleID = requiredUUID("vehicle_id", body.VehicleID, &errs)
	req.ServiceTypeID = requiredUUID("service_type_id", body.ServiceTypeID, &errs)

	if body.StartAt == nil {
		errs = append(errs, fieldError{"start_at", "is required"})
	} else {
		// RFC 3339 requires an offset or Z, so a bare local time fails here
		// instead of being guessed.
		t, err := time.Parse(time.RFC3339, *body.StartAt)
		if err != nil {
			errs = append(errs, fieldError{"start_at", "must be RFC 3339 with a timezone offset, e.g. 2026-12-01T09:00:00+07:00"})
		}
		req.StartAt = t
	}
	if body.PreferredTechnicianID != nil {
		id := requiredUUID("preferred_technician_id", body.PreferredTechnicianID, &errs)
		req.PreferredTechnicianID = &id
	}
	if body.Notes != nil && *body.Notes != "" {
		if utf8.RuneCountInString(*body.Notes) > 1000 {
			errs = append(errs, fieldError{"notes", "must be at most 1000 characters"})
		}
		req.Notes = body.Notes
	}
	if key, present := r.Header["Idempotency-Key"]; present {
		if len(key) != 1 || key[0] == "" || len(key[0]) > 255 {
			errs = append(errs, fieldError{"Idempotency-Key", "must be a single value of 1 to 255 characters"})
		} else {
			req.IdempotencyKey = &key[0]
		}
	}
	return req, errs
}

func requiredUUID(field string, v *string, errs *[]fieldError) uuid.UUID {
	if v == nil {
		*errs = append(*errs, fieldError{field, "is required"})
		return uuid.Nil
	}
	id, err := uuid.Parse(*v)
	if err != nil {
		*errs = append(*errs, fieldError{field, "must be a UUID"})
	}
	return id
}

func jsonMessage(err error) string {
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		return fmt.Sprintf("must be at most %d bytes", maxBodyBytes)
	}
	return "must be a valid JSON object: " + err.Error()
}

// query helpers for GET endpoints

func queryUUID(q url.Values, field string, errs *[]fieldError) uuid.UUID {
	v := q.Get(field)
	if v == "" {
		*errs = append(*errs, fieldError{field, "is required"})
		return uuid.Nil
	}
	return requiredUUID(field, &v, errs)
}

func queryDate(q url.Values, errs *[]fieldError) scheduling.Date {
	v := q.Get("date")
	if v == "" {
		*errs = append(*errs, fieldError{"date", "is required"})
		return scheduling.Date{}
	}
	d, err := scheduling.ParseDate(v)
	if err != nil {
		*errs = append(*errs, fieldError{"date", "must be YYYY-MM-DD"})
	}
	return d
}

func queryStatus(q url.Values, errs *[]fieldError) *scheduling.Status {
	switch v := q.Get("status"); v {
	case "":
		return nil
	case string(scheduling.StatusConfirmed), string(scheduling.StatusCancelled):
		s := scheduling.Status(v)
		return &s
	default:
		*errs = append(*errs, fieldError{"status", "must be confirmed or cancelled"})
		return nil
	}
}
```

- [ ] **Step 10: Implement middleware**

`internal/httpapi/middleware.go`:

```go
package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
)

// requestInfo is shared by the middleware and the handler for one request.
// Outer middleware cannot see the matched route, so the per-route wrapper
// writes it here, and writeProblem records the outcome code.
type requestInfo struct {
	id      string
	route   string
	outcome string
}

type ctxKey struct{}

func infoFrom(ctx context.Context) *requestInfo {
	if ri, ok := ctx.Value(ctxKey{}).(*requestInfo); ok {
		return ri
	}
	return &requestInfo{}
}

func requestIDFrom(ctx context.Context) string { return infoFrom(ctx).id }

func setOutcome(ctx context.Context, code string) { infoFrom(ctx).outcome = code }

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

// validRequestID accepts a caller-supplied id of at most 128 printable ASCII
// characters, so a hostile header cannot inject newlines into logs.
func validRequestID(s string) bool {
	if s == "" || len(s) > 128 {
		return false
	}
	for _, c := range s {
		if c < 0x21 || c > 0x7e {
			return false
		}
	}
	return true
}

// observe assigns the request id, recovers panics, applies the request
// deadline, and emits one access log line and the HTTP metrics per request.
func (a *server) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		ri := &requestInfo{route: "unmatched"}
		if ri.id = r.Header.Get("X-Request-ID"); !validRequestID(ri.id) {
			ri.id = uuid.NewString()
		}
		w.Header().Set("X-Request-ID", ri.id)

		ctx, cancel := context.WithTimeout(context.WithValue(r.Context(), ctxKey{}, ri), a.requestTimeout)
		defer cancel()
		r = r.WithContext(ctx)
		rec := &statusRecorder{ResponseWriter: w}

		defer func() {
			if p := recover(); p != nil {
				a.log.ErrorContext(ctx, "panic", "request_id", ri.id, "panic", p, "stack", string(debug.Stack()))
				if rec.status == 0 {
					writeProblem(rec, r, newProblem(r, codeInternal, "an unexpected error occurred"))
				}
			}
			status := rec.status
			if status == 0 {
				status = http.StatusOK
			}
			elapsed := time.Since(started)
			a.metrics.ObserveHTTP(ri.route, r.Method, status, elapsed)
			attrs := []any{
				"request_id", ri.id, "method", r.Method, "route", ri.route,
				"status", status, "duration_ms", elapsed.Milliseconds(),
			}
			if sc := trace.SpanContextFromContext(ctx); sc.HasTraceID() {
				attrs = append(attrs, "trace_id", sc.TraceID().String())
			}
			if ri.outcome != "" {
				attrs = append(attrs, "code", ri.outcome)
			}
			level := slog.LevelInfo
			if status >= 500 {
				level = slog.LevelError
			}
			a.log.Log(ctx, level, "http_request", attrs...)
		}()
		next.ServeHTTP(rec, r)
	})
}
```

- [ ] **Step 11: Implement handlers and routing**

`internal/httpapi/handlers.go`:

```go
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
	return otelhttp.NewHandler(a.observe(mux), "http.server")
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
```

- [ ] **Step 12: Run the tests**

Run: `go mod tidy -e && go vet ./... && go test -race -count=1 ./internal/httpapi/`
Expected: `ok  	scheduler/internal/httpapi`

- [ ] **Step 13: Prove the contract validation has teeth**

In `dto.go`, temporarily change the `appointmentDTO.StartAt` tag from `json:"start_at"` to `json:"start"`. Run `go test -short ./internal/httpapi/`. Expected: FAIL with `violates the spec: response body doesn't match schema #/components/schemas/Appointment: property "start" is unsupported`. Revert and re-run: PASS.

- [ ] **Step 14: Checkpoint**

`go test -race ./...` passes. No git.

---

### Task 8: Server entry point and container stack

**Files:**
- Create: `cmd/api/main.go`
- Create: `Dockerfile`, `.dockerignore`, `compose.yaml`, `deploy/prometheus.yml`, `Makefile`

**Interfaces:**
- Consumes: `config.Load`, `observability.*`, `store.Connect`, `store.WaitReady`, `store.Migrate`, `store.New`, `scheduling.NewService`, `httpapi.NewHandler`.
- Produces: the `api` binary and image; `make up`, `make up-observability`, `make down`, `make seed`, `make demo`, `make test`, `make test-unit`, `make lint`, `make run`. `API_PORT` (default 8080) selects the host port.

- [ ] **Step 1: Write the entry point**

`cmd/api/main.go`:

```go
// Command api runs the Unified Service Scheduler HTTP server.
//
// Startup order: config, logger, tracing, database (wait, then migrate),
// HTTP. SIGINT/SIGTERM stop accepting connections, drain in-flight requests
// for up to SHUTDOWN_TIMEOUT, then flush traces and close the pool.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	// The distroless runtime image has no zoneinfo; embed it so
	// time.LoadLocation works for every dealership timezone.
	_ "time/tzdata"

	"scheduler/internal/config"
	"scheduler/internal/httpapi"
	"scheduler/internal/observability"
	"scheduler/internal/scheduling"
	"scheduler/internal/store"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return err
	}
	log := observability.NewLogger(os.Stdout, cfg.LogLevel)
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := observability.SetupTracing(ctx, cfg.OTLPEndpoint, cfg.ServiceName)
	if err != nil {
		return fmt.Errorf("tracing: %w", err)
	}

	pool, err := store.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("database: %w", err)
	}
	defer pool.Close()
	// Compose starts the API once PostgreSQL is healthy, but other
	// orchestrators may not; wait rather than crash-loop.
	if err := store.WaitReady(ctx, pool, 30*time.Second); err != nil {
		return fmt.Errorf("database not ready: %w", err)
	}
	if err := store.Migrate(ctx, pool); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	metrics := observability.NewMetrics()
	metrics.RegisterPool(pool)
	svc := scheduling.NewService(store.New(pool), time.Now, metrics)

	srv := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: httpapi.NewHandler(httpapi.Deps{
			Service: svc, DB: pool, Logger: log, Metrics: metrics, RequestTimeout: 5 * time.Second,
		}),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() {
		log.Info("listening", "addr", cfg.HTTPAddr)
		serveErr <- srv.ListenAndServe()
	}()

	select {
	case err := <-serveErr:
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
	}

	log.Info("shutting down", "timeout", cfg.ShutdownTimeout.String())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	err = srv.Shutdown(shutdownCtx)
	if tErr := shutdownTracing(shutdownCtx); tErr != nil {
		log.Warn("trace flush failed", "error", tErr)
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("shutdown: %w", err)
	}
	return nil
}
```

- [ ] **Step 2: Verify it builds and fails fast on bad config**

```bash
go mod tidy -e && go vet ./... && go build -o /tmp/scheduler-api ./cmd/api
DATABASE_URL= /tmp/scheduler-api; echo "exit=$?"
```

Expected: `fatal: DATABASE_URL is required` and `exit=1`.

- [ ] **Step 3: Write the image**

`Dockerfile`:

```dockerfile
# syntax=docker/dockerfile:1
FROM golang:1.27.4-alpine AS build
WORKDIR /src
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=bind,source=go.mod,target=go.mod \
    --mount=type=bind,source=go.sum,target=go.sum \
    go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/api ./cmd/api

# Static binary on distroless: no shell, no package manager, non-root.
# Zone data is embedded in the binary via time/tzdata.
FROM gcr.io/distroless/static-debian12:nonroot AS runtime
COPY --link --from=build /out/api /api
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/api"]
```

`.dockerignore`:

```text
.git/
.github/
.vscode/
.idea/
docs/
*.md
*.pdf
.env
*.pem
```

- [ ] **Step 4: Write the compose stack**

`compose.yaml`:

```yaml
# Local stack. `docker compose up -d --build` starts postgres + api.
# `--profile observability` adds Jaeger (traces) and Prometheus (metrics);
# set OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 to send traces there
# (`make up-observability` does both).
services:
  postgres:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: scheduler
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:-scheduler}
      POSTGRES_DB: scheduler
    ports:
      - "5433:5432" # 5433 avoids clashing with a PostgreSQL already on the host
    volumes:
      - pgdata:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U scheduler -d scheduler"]
      interval: 2s
      timeout: 3s
      retries: 15
      start_period: 5s
    restart: unless-stopped

  api:
    build: .
    environment:
      DATABASE_URL: postgres://scheduler:${POSTGRES_PASSWORD:-scheduler}@postgres:5432/scheduler?sslmode=disable
      HTTP_ADDR: ":8080"
      LOG_LEVEL: ${LOG_LEVEL:-info}
      OTEL_EXPORTER_OTLP_ENDPOINT: ${OTEL_EXPORTER_OTLP_ENDPOINT:-}
      OTEL_SERVICE_NAME: scheduler
    ports:
      - "${API_PORT:-8080}:8080"
    depends_on:
      postgres:
        condition: service_healthy
    # No healthcheck: the distroless image has no shell or curl. /readyz is
    # the readiness signal.
    restart: unless-stopped

  jaeger:
    profiles: [observability]
    image: jaegertracing/jaeger:2.23.0
    ports:
      - "16686:16686" # UI

  prometheus:
    profiles: [observability]
    image: prom/prometheus:v3.16.0
    volumes:
      - ./deploy/prometheus.yml:/etc/prometheus/prometheus.yml:ro
    ports:
      - "9090:9090"

volumes:
  pgdata:
```

`deploy/prometheus.yml`:

```yaml
global:
  scrape_interval: 5s

scrape_configs:
  - job_name: scheduler
    static_configs:
      - targets: ["api:8080"]
```

- [ ] **Step 5: Write the Makefile**

`Makefile` (recipe lines must be indented with a tab):

```makefile
.PHONY: up up-observability down seed demo test test-unit lint run

API_PORT ?= 8080
export API_PORT

up: ## Start postgres + api (builds the image)
	docker compose up -d --build

up-observability: ## Also start Jaeger (:16686) and Prometheus (:9090), with tracing on
	OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 docker compose --profile observability up -d --build

down: ## Stop containers; keeps the database volume
	docker compose --profile observability down

seed: ## DESTRUCTIVE: truncates every table, then loads demo data
	docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -q -U scheduler -d scheduler < seed/seed.sql

demo: seed ## Re-seed, then walk through the booking lifecycle (needs curl + jq)
	./scripts/demo.sh

test: ## All tests, including PostgreSQL integration tests (needs Docker)
	go test -race -count=1 ./...

test-unit: ## Unit tests only, no Docker
	go test -short -count=1 ./...

lint:
	go vet ./...
	golangci-lint run

run: ## Run the API on the host against the compose database
	DATABASE_URL=postgres://scheduler:scheduler@localhost:5433/scheduler?sslmode=disable go run ./cmd/api
```

- [ ] **Step 6: Bring the stack up and check readiness**

```bash
docker compose config --quiet && make up
curl -s localhost:${API_PORT:-8080}/readyz
```

Expected: `{"status":"ready"}`. If port 8080 is taken on the machine, use `make up API_PORT=8090` and `curl -s localhost:8090/readyz`. `docker compose logs api` shows JSON lines including `"msg":"listening"`.

- [ ] **Step 7: Checkpoint**

Stack is up; `go test ./...` passes. No git.

---

### Task 9: Seed data, demo script, request file

**Files:**
- Create: `seed/seed.sql`, `scripts/demo.sh`, `requests.http`

**Interfaces:**
- Consumes: the running stack (Task 8), schema (Task 4).
- Produces: fixed seed UUIDs (listed in the README in Task 11), `make demo`.

- [ ] **Step 1: Write the seed**

`seed/seed.sql` (truncates everything; dates relative to `now()`; fixed UUIDs):

```sql
-- Demo data for local runs ONLY. This script TRUNCATES every table first,
-- including appointments, so it must never be pointed at a real database.
--
-- UUIDs are fixed so scripts/demo.sh, requests.http and the README can refer
-- to them. Dates are relative to now() so the data never goes stale:
-- "tomorrow" means tomorrow in the dealership's own timezone.
BEGIN;

TRUNCATE appointments, technician_time_off, technician_shifts, technician_certifications,
         technicians, service_bays, service_types, bay_types, vehicles, customers,
         dealership_hours, dealerships;

-- Dealership A is open every day so "tomorrow" is always bookable.
-- Dealership B has a different timezone and buffer, and is closed on Sunday.
INSERT INTO dealerships (id, name, timezone, bay_buffer_minutes) VALUES
    ('aaaaaaaa-0000-4000-8000-000000000001', 'Bangkok Central', 'Asia/Bangkok', 15),
    ('aaaaaaaa-0000-4000-8000-000000000002', 'London West', 'Europe/London', 10);

-- weekday follows Go's time.Weekday: 0 = Sunday.
INSERT INTO dealership_hours (dealership_id, weekday, open_time, close_time)
SELECT 'aaaaaaaa-0000-4000-8000-000000000001'::uuid, d, '08:00'::time, '18:00'::time FROM generate_series(0, 6) AS d
UNION ALL
SELECT 'aaaaaaaa-0000-4000-8000-000000000002', d, '09:00', '17:30' FROM generate_series(1, 6) AS d;

INSERT INTO bay_types (id, code) VALUES
    ('bbbbbbbb-0000-4000-8000-000000000001', 'GENERAL'),
    ('bbbbbbbb-0000-4000-8000-000000000002', 'ALIGNMENT');

INSERT INTO service_types (id, code, name, duration_minutes, required_bay_type_id) VALUES
    ('cccccccc-0000-4000-8000-000000000001', 'OIL_CHANGE', 'Oil change', 60, 'bbbbbbbb-0000-4000-8000-000000000001'),
    ('cccccccc-0000-4000-8000-000000000002', 'BRAKE_SERVICE', 'Brake service', 120, 'bbbbbbbb-0000-4000-8000-000000000001'),
    ('cccccccc-0000-4000-8000-000000000003', 'WHEEL_ALIGNMENT', 'Wheel alignment', 90, 'bbbbbbbb-0000-4000-8000-000000000002');

-- Bay 3 is inactive, so it is never offered. Dealership A has one alignment bay.
INSERT INTO service_bays (id, dealership_id, bay_type_id, name, active) VALUES
    ('dddddddd-0000-4000-8000-000000000001', 'aaaaaaaa-0000-4000-8000-000000000001', 'bbbbbbbb-0000-4000-8000-000000000001', 'Bay 1', true),
    ('dddddddd-0000-4000-8000-000000000002', 'aaaaaaaa-0000-4000-8000-000000000001', 'bbbbbbbb-0000-4000-8000-000000000001', 'Bay 2', true),
    ('dddddddd-0000-4000-8000-000000000003', 'aaaaaaaa-0000-4000-8000-000000000001', 'bbbbbbbb-0000-4000-8000-000000000001', 'Bay 3', false),
    ('dddddddd-0000-4000-8000-000000000004', 'aaaaaaaa-0000-4000-8000-000000000001', 'bbbbbbbb-0000-4000-8000-000000000002', 'Alignment Bay', true),
    ('dddddddd-0000-4000-8000-000000000005', 'aaaaaaaa-0000-4000-8000-000000000002', 'bbbbbbbb-0000-4000-8000-000000000001', 'London Bay 1', true);

-- Ari can do everything (and is the only alignment-certified technician at A).
-- Bea is certified for oil changes only. Chai works a split shift and has
-- time off tomorrow afternoon.
INSERT INTO technicians (id, dealership_id, name) VALUES
    ('eeeeeeee-0000-4000-8000-000000000001', 'aaaaaaaa-0000-4000-8000-000000000001', 'Ari'),
    ('eeeeeeee-0000-4000-8000-000000000002', 'aaaaaaaa-0000-4000-8000-000000000001', 'Bea'),
    ('eeeeeeee-0000-4000-8000-000000000003', 'aaaaaaaa-0000-4000-8000-000000000001', 'Chai'),
    ('eeeeeeee-0000-4000-8000-000000000004', 'aaaaaaaa-0000-4000-8000-000000000002', 'Dee');

INSERT INTO technician_certifications (technician_id, service_type_id) VALUES
    ('eeeeeeee-0000-4000-8000-000000000001', 'cccccccc-0000-4000-8000-000000000001'),
    ('eeeeeeee-0000-4000-8000-000000000001', 'cccccccc-0000-4000-8000-000000000002'),
    ('eeeeeeee-0000-4000-8000-000000000001', 'cccccccc-0000-4000-8000-000000000003'),
    ('eeeeeeee-0000-4000-8000-000000000002', 'cccccccc-0000-4000-8000-000000000001'),
    ('eeeeeeee-0000-4000-8000-000000000003', 'cccccccc-0000-4000-8000-000000000001'),
    ('eeeeeeee-0000-4000-8000-000000000003', 'cccccccc-0000-4000-8000-000000000002'),
    ('eeeeeeee-0000-4000-8000-000000000004', 'cccccccc-0000-4000-8000-000000000001'),
    ('eeeeeeee-0000-4000-8000-000000000004', 'cccccccc-0000-4000-8000-000000000002');

INSERT INTO technician_shifts (technician_id, weekday, start_time, end_time)
SELECT 'eeeeeeee-0000-4000-8000-000000000001'::uuid, d, '08:00'::time, '18:00'::time FROM generate_series(0, 6) AS d
UNION ALL
SELECT 'eeeeeeee-0000-4000-8000-000000000002', d, '08:00', '17:00' FROM generate_series(0, 6) AS d
UNION ALL
SELECT 'eeeeeeee-0000-4000-8000-000000000003', d, '08:00', '12:00' FROM generate_series(0, 6) AS d
UNION ALL
SELECT 'eeeeeeee-0000-4000-8000-000000000003', d, '13:00', '18:00' FROM generate_series(0, 6) AS d
UNION ALL
SELECT 'eeeeeeee-0000-4000-8000-000000000004', d, '09:00', '17:30' FROM generate_series(1, 6) AS d;

-- Chai: off 14:00-16:00 tomorrow, Bangkok time.
INSERT INTO technician_time_off (technician_id, during)
SELECT 'eeeeeeee-0000-4000-8000-000000000003',
       tstzrange((tomorrow + time '14:00') AT TIME ZONE 'Asia/Bangkok',
                 (tomorrow + time '16:00') AT TIME ZONE 'Asia/Bangkok', '[)')
FROM (SELECT (now() AT TIME ZONE 'Asia/Bangkok')::date + 1 AS tomorrow) AS t;

INSERT INTO customers (id, name) VALUES
    ('ffffffff-0000-4000-8000-000000000001', 'Alice Tan'),
    ('ffffffff-0000-4000-8000-000000000002', 'Bob Smith'),
    ('ffffffff-0000-4000-8000-000000000003', 'Carol Wong');

INSERT INTO vehicles (id, customer_id, vin, make, model, year) VALUES
    ('99999999-0000-4000-8000-000000000001', 'ffffffff-0000-4000-8000-000000000001', 'JTDBR32E720000001', 'Toyota', 'Corolla', 2021),
    ('99999999-0000-4000-8000-000000000002', 'ffffffff-0000-4000-8000-000000000002', 'WVWZZZ1KZ80000002', 'Volkswagen', 'Golf', 2019),
    ('99999999-0000-4000-8000-000000000003', 'ffffffff-0000-4000-8000-000000000003', 'JHMFA16586S000003', 'Honda', 'Civic', 2023),
    ('99999999-0000-4000-8000-000000000004', 'ffffffff-0000-4000-8000-000000000003', 'SALGS2SE0FA000004', 'Land Rover', 'Defender', 2022);

-- Alice's oil change tomorrow 10:00-11:00 Bangkok with Ari in Bay 1. Bay 1 is
-- held until 11:15 (15-minute buffer). It has no idempotency key, so the
-- placeholder request_hash is never compared.
INSERT INTO appointments (id, dealership_id, customer_id, vehicle_id, service_type_id, technician_id,
                          service_bay_id, start_at, end_at, bay_released_at, request_hash, notes)
SELECT '12345678-0000-4000-8000-000000000001', 'aaaaaaaa-0000-4000-8000-000000000001',
       'ffffffff-0000-4000-8000-000000000001', '99999999-0000-4000-8000-000000000001',
       'cccccccc-0000-4000-8000-000000000001', 'eeeeeeee-0000-4000-8000-000000000001',
       'dddddddd-0000-4000-8000-000000000001',
       (tomorrow + time '10:00') AT TIME ZONE 'Asia/Bangkok',
       (tomorrow + time '11:00') AT TIME ZONE 'Asia/Bangkok',
       (tomorrow + time '11:15') AT TIME ZONE 'Asia/Bangkok',
       sha256('seed'), 'Seeded demo appointment'
FROM (SELECT (now() AT TIME ZONE 'Asia/Bangkok')::date + 1 AS tomorrow) AS t;

COMMIT;
```

- [ ] **Step 2: Write the demo script**

`scripts/demo.sh`:

```bash
#!/usr/bin/env bash
# Walks through the booking lifecycle against a freshly seeded stack:
#   make up && make seed && ./scripts/demo.sh
# Requires curl and jq. BASE_URL defaults to http://localhost:${API_PORT:-8080}.
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:${API_PORT:-8080}}"
DEALER=aaaaaaaa-0000-4000-8000-000000000001        # Bangkok Central
OIL=cccccccc-0000-4000-8000-000000000001           # OIL_CHANGE, 60 min
ALIGNMENT=cccccccc-0000-4000-8000-000000000003     # WHEEL_ALIGNMENT, needs the alignment bay
BOB=ffffffff-0000-4000-8000-000000000002
BOB_GOLF=99999999-0000-4000-8000-000000000002
CAROL=ffffffff-0000-4000-8000-000000000003
CAROL_DEFENDER=99999999-0000-4000-8000-000000000004
SEEDED=12345678-0000-4000-8000-000000000001        # Alice, tomorrow 10:00 with Ari

# "Tomorrow" in the dealership's timezone (GNU date first, then BSD/macOS).
TOMORROW=$(TZ=Asia/Bangkok date -d tomorrow +%F 2>/dev/null || TZ=Asia/Bangkok date -v+1d +%F)
AT_10="${TOMORROW}T10:00:00+07:00"

step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

# call METHOD PATH [BODY] [extra curl args...]; prints status, key headers and body.
call() {
  local method=$1 path=$2 body=${3:-}
  shift $(( $# < 3 ? $# : 3 ))
  local args=(-sS -X "$method" "$BASE_URL$path" -D /tmp/demo-headers -o /tmp/demo-body -w '%{http_code}')
  [[ -n $body ]] && args+=(-H 'Content-Type: application/json' -d "$body")
  local status
  status=$(curl "${args[@]}" "$@")
  echo "HTTP $status"
  grep -iE '^(location|idempotent-replayed):' /tmp/demo-headers || true
  jq . /tmp/demo-body
}

booking() { # customer vehicle service_type start_at
  printf '{"dealership_id":"%s","customer_id":"%s","vehicle_id":"%s","service_type_id":"%s","start_at":"%s"}' \
    "$DEALER" "$1" "$2" "$3" "$4"
}

step "Readiness"
for _ in $(seq 1 30); do
  curl -fsS "$BASE_URL/readyz" >/dev/null 2>&1 && break
  sleep 1
done
call GET /readyz

step "Oil-change availability tomorrow ($TOMORROW), first 3 slots"
curl -fsS "$BASE_URL/v1/availability?dealership_id=$DEALER&service_type_id=$OIL&date=$TOMORROW" |
  jq '{dealership_timezone, slot_minutes, total_slots: (.slots | length), first: .slots[:3]}'

step "Book Bob's oil change at 10:00 (Ari is taken by the seeded booking, so another technician is chosen)"
call POST /v1/appointments "$(booking $BOB $BOB_GOLF $OIL "$AT_10")" -H 'Idempotency-Key: demo-bob-oil'

step "Retry the same request with the same Idempotency-Key: same appointment, 200 + Idempotent-Replayed"
call POST /v1/appointments "$(booking $BOB $BOB_GOLF $OIL "$AT_10")" -H 'Idempotency-Key: demo-bob-oil'

step "Book Carol's wheel alignment at 10:00: Ari is the only alignment technician and is busy -> 409 with suggestions"
call POST /v1/appointments "$(booking $CAROL $CAROL_DEFENDER $ALIGNMENT "$AT_10")"

step "Cancel the seeded 10:00 appointment to free Ari"
call POST "/v1/appointments/$SEEDED/cancel"

step "Book the alignment again: now it succeeds"
call POST /v1/appointments "$(booking $CAROL $CAROL_DEFENDER $ALIGNMENT "$AT_10")"

step "Tomorrow's confirmed appointments"
curl -fsS "$BASE_URL/v1/appointments?dealership_id=$DEALER&date=$TOMORROW&status=confirmed" |
  jq '.appointments[] | {start_at, service: .service_type.code, technician: .technician.name, bay: .service_bay.name}'
```

Run: `chmod +x scripts/demo.sh`

- [ ] **Step 3: Write the request file**

`requests.http`:

```http
# Requests for the VS Code REST Client / JetBrains HTTP Client.
# Run `make up && make seed` first. IDs are the fixed seed UUIDs (see README).
# Replace {{tomorrow}} with tomorrow's date in Asia/Bangkok, e.g. 2026-12-03.

@base = http://localhost:8080
@dealer = aaaaaaaa-0000-4000-8000-000000000001
@oil = cccccccc-0000-4000-8000-000000000001
@alignment = cccccccc-0000-4000-8000-000000000003
@tomorrow = 2026-12-03

### Readiness
GET {{base}}/readyz

### Oil-change availability tomorrow
GET {{base}}/v1/availability?dealership_id={{dealer}}&service_type_id={{oil}}&date={{tomorrow}}

### Book an oil change (auto-assigns technician and bay)
POST {{base}}/v1/appointments
Content-Type: application/json
Idempotency-Key: http-client-1

{
  "dealership_id": "{{dealer}}",
  "customer_id": "ffffffff-0000-4000-8000-000000000002",
  "vehicle_id": "99999999-0000-4000-8000-000000000002",
  "service_type_id": "{{oil}}",
  "start_at": "{{tomorrow}}T14:00:00+07:00",
  "notes": "Customer will wait on site"
}

### Book with a preferred technician (Bea is oil-only, so alignment is 422 TECHNICIAN_NOT_QUALIFIED)
POST {{base}}/v1/appointments
Content-Type: application/json

{
  "dealership_id": "{{dealer}}",
  "customer_id": "ffffffff-0000-4000-8000-000000000003",
  "vehicle_id": "99999999-0000-4000-8000-000000000003",
  "service_type_id": "{{alignment}}",
  "preferred_technician_id": "eeeeeeee-0000-4000-8000-000000000002",
  "start_at": "{{tomorrow}}T15:00:00+07:00"
}

### Outside opening hours (422 OUTSIDE_OPENING_HOURS)
POST {{base}}/v1/appointments
Content-Type: application/json

{
  "dealership_id": "{{dealer}}",
  "customer_id": "ffffffff-0000-4000-8000-000000000003",
  "vehicle_id": "99999999-0000-4000-8000-000000000003",
  "service_type_id": "{{oil}}",
  "start_at": "{{tomorrow}}T17:30:00+07:00"
}

### Get the seeded appointment
GET {{base}}/v1/appointments/12345678-0000-4000-8000-000000000001

### List tomorrow's confirmed appointments
GET {{base}}/v1/appointments?dealership_id={{dealer}}&date={{tomorrow}}&status=confirmed

### Cancel the seeded appointment (idempotent)
POST {{base}}/v1/appointments/12345678-0000-4000-8000-000000000001/cancel

### Metrics
GET {{base}}/metrics

### OpenAPI contract
GET {{base}}/openapi.yaml
```

- [ ] **Step 4: Run the demo**

Run: `make demo` (add `API_PORT=8090` if you used it in Task 8).
Expected, in order: `HTTP 200` (readyz); an availability summary with `"dealership_timezone": "Asia/Bangkok"`, `"slot_minutes": 15`, `"total_slots": 37` (08:00 to 17:00 every 15 minutes; always 37 because the date is tomorrow and two other technicians and Bay 2 stay free at 10:00); `HTTP 201` with a technician other than Ari; `HTTP 200` with `Idempotent-Replayed: true` and the same id; `HTTP 409` with `"code": "TECHNICIAN_UNAVAILABLE"` and three `suggestions` (11:00, 11:15, 08:30 local); `HTTP 200` with `"status": "cancelled"`; `HTTP 201` with technician Ari and the Alignment Bay; finally two confirmed appointments at 10:00.

- [ ] **Step 5: Checkpoint**

Demo output matches. No git.

---

### Task 10: Lint and CI

**Files:**
- Create: `.golangci.yml`, `.github/workflows/ci.yml`

**Interfaces:**
- Consumes: the whole module.
- Produces: `make lint` and a CI workflow running tests, lint, and a Docker build.

- [ ] **Step 1: Write the linter config**

`.golangci.yml` (golangci-lint v2 format):

```yaml
version: "2"

linters:
  default: standard
  enable:
    - bodyclose
    - errorlint
    - gosec
    - misspell
    - noctx
    - revive
    - sqlclosecheck
    - unconvert
  settings:
    revive:
      rules:
        - name: exported
          disabled: true
  exclusions:
    rules:
      - path: _test\.go
        linters: [gosec, noctx]

formatters:
  enable:
    - gofmt
    - goimports
```

- [ ] **Step 2: Write the CI workflow**

`.github/workflows/ci.yml`:

```yaml
name: ci

on:
  push:
  pull_request:

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v5
      - uses: actions/setup-go@v6
        with:
          go-version-file: go.mod
      - run: go vet ./...
      # Integration tests start PostgreSQL through testcontainers; the
      # ubuntu runner ships with Docker.
      - run: go test -race -count=1 ./...

  lint:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v5
      - uses: actions/setup-go@v6
        with:
          go-version-file: go.mod
      - uses: golangci/golangci-lint-action@v8
        with:
          version: latest

  docker:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v5
      - run: docker build -t scheduler:ci .
```

- [ ] **Step 3: Run the linter**

If `golangci-lint` is installed: `make lint`. Otherwise:

```bash
docker run --rm -v "$PWD":/app -w /app -e GOFLAGS=-buildvcs=false golangci/golangci-lint:latest golangci-lint run ./...
```

Expected: `0 issues.` Fix any finding rather than suppressing it; the prototype's findings (an unchecked `Close`, an error wrapped with `%v`, unformatted files) are already fixed in the code above.

- [ ] **Step 4: Checkpoint**

Lint clean, `go test -race ./...` passes. No git.

---

### Task 11: Assessment documents

Both documents are derived from the spec and from the session record; every claim must be backed by a test or a measured run (they are, as of the prototype). If any number changes during implementation (e.g. the Task 5 measurement), update both documents.

**Files:**
- Create: `docs/system-design.md`
- Create: `README.md`

**Interfaces:**
- Consumes: everything.
- Produces: the System Design Document and README required by the brief, including the AI Collaboration Narrative.

- [ ] **Step 1: Write the System Design Document**

`docs/system-design.md`:

````markdown
# Unified Service Scheduler: System Design

Keyloop Technical Assessment, Scenario A. This document covers the
architecture, components, data flow, technology choices, observability, and how
generative AI was used during design. The detailed specification, which every
statement here traces back to, is
[`docs/superpowers/specs/2026-11-29-unified-service-scheduler-design.md`](superpowers/specs/2026-11-29-unified-service-scheduler-design.md).

## 1. Problem

Service appointments are booked by hand. A booking is valid only when a
**service bay** of the right type and a **qualified technician** are both free
for the **whole** service duration. The result must be a persistent
appointment linking customer, vehicle, technician, and bay.

The hard part is not the availability arithmetic. It is that two advisors can
book the last free technician at the same moment. Any design that checks and
then inserts can double-book unless something below the application refuses
the second write.

Scope: the backend is fully implemented (REST API plus PostgreSQL). The client
layer is stubbed by `api/openapi.yaml`, `scripts/demo.sh`, and
`requests.http`.

## 2. Architecture

```mermaid
flowchart TB
    client["Client stubs<br/>scripts/demo.sh · requests.http · api/openapi.yaml"]
    subgraph api["Go API (single static binary, stateless)"]
        mw["Middleware<br/>OpenTelemetry · request id · deadline · recovery<br/>JSON access log · Prometheus"]
        http["internal/httpapi<br/>decode · validate · problem+json"]
        svc["internal/scheduling<br/>window · hours · shifts · ranking · insert loop<br/>(no SQL)"]
        store["internal/store<br/>pgx queries · transactions · savepoints<br/>constraint name → typed conflict"]
        mw --> http --> svc --> store
    end
    pg[("PostgreSQL 16<br/>exclusion constraints<br/>(the double-booking guarantee)")]
    mig["goose migrations<br/>(embedded, applied at startup)"]
    jaeger["Jaeger (optional)"]
    prom["Prometheus (optional)"]

    client -- "HTTP JSON" --> mw
    store --> pg
    mig --> pg
    api -. "OTLP/HTTP traces" .-> jaeger
    prom -. "scrape /metrics" .-> api
```

The API is stateless. Every correctness rule that must hold across concurrent
requests or across replicas lives in PostgreSQL, so the API can be scaled
horizontally without coordination.

## 3. Components

| Component | Responsibility | Depends on |
|---|---|---|
| `cmd/api` | Loads config, connects (waiting up to 30s), migrates, wires the handler, serves, drains on SIGTERM. | everything below |
| `internal/config` | Reads environment variables; reports every invalid value at once and refuses to start. | stdlib |
| `internal/httpapi` | Routes (stdlib `ServeMux`), strict JSON decoding, query validation, domain error → RFC 9457 problem mapping, middleware. No booking rules. | `scheduling`, `observability` |
| `internal/scheduling` | Domain types, booking steps 0–9, availability, the candidate ranking, and the insert loop. Defines the `Store` interface it needs. No SQL. | `Store` interface |
| `internal/store` | Implements `Store` with hand-written pgx queries. Owns transactions, savepoints, row locks, migrations, and SQLSTATE/constraint-name translation. | pgx, goose |
| `internal/observability` | slog JSON logger, private Prometheus registry and metrics, OpenTelemetry tracer provider. | slog, prometheus, otel |
| `internal/testdb` | Test-only: starts PostgreSQL via testcontainers (or `TEST_DATABASE_URL`), truncates, builds fixtures. | pgx, testcontainers |
| PostgreSQL 16 | Source of truth; exclusion constraints reject overlapping confirmed appointments. | `btree_gist` |

Dependency direction: `httpapi → scheduling ← store`. `scheduling` imports
neither, so the booking rules are unit-tested without a database and the HTTP
layer is tested with a stub service.

## 4. Data model

```mermaid
erDiagram
    dealerships ||--o{ dealership_hours : "open on"
    dealerships ||--o{ service_bays : has
    dealerships ||--o{ technicians : employs
    bay_types ||--o{ service_bays : "is type of"
    bay_types ||--o{ service_types : "required by"
    technicians ||--o{ technician_certifications : holds
    service_types ||--o{ technician_certifications : "certified for"
    technicians ||--o{ technician_shifts : works
    technicians ||--o{ technician_time_off : takes
    customers ||--o{ vehicles : owns
    appointments }o--|| dealerships : at
    appointments }o--|| customers : for
    appointments }o--|| vehicles : services
    appointments }o--|| service_types : performs
    appointments }o--|| technicians : "assigned to"
    appointments }o--|| service_bays : "occupies"
```

- Instants are `timestamptz` (UTC). Opening hours and shifts are local
  wall-clock `time` values interpreted in the dealership's IANA timezone.
- Qualification is the many-to-many `technician_certifications`.
- `appointments.bay_released_at = end_at + buffer`, captured at booking time
  so changing a dealership's buffer later does not rewrite history.

Three exclusion constraints, each over **confirmed** rows only and half-open
ranges (back-to-back bookings are allowed):

| Constraint | Resource | Range |
|---|---|---|
| `appointments_technician_overlap` | `technician_id` | `[start_at, end_at)` |
| `appointments_bay_overlap` | `service_bay_id` | `[start_at, bay_released_at)`, includes the cleanup buffer |
| `appointments_vehicle_overlap` | `vehicle_id` | `[start_at, end_at)` |

Cancelling sets `status = 'cancelled'`, which removes the row from all three
constraints and frees the resources.

## 5. Data flow

### Booking: `POST /v1/appointments`

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant H as httpapi
    participant S as scheduling.Service
    participant DB as PostgreSQL
    C->>H: POST /v1/appointments (+ Idempotency-Key)
    H->>H: strict decode (unknown fields, offset required) → 400
    H->>S: Book(request)
    S->>DB: find by idempotency key
    alt key seen, same request hash
        S-->>H: stored appointment (replayed)
        H-->>C: 200 Idempotent-Replayed: true
    end
    S->>DB: load dealership, service type, customer, vehicle, technician
    S->>S: window = start + duration, then past? opening hours? (422)
    S->>DB: certifications, compatible bays, vehicle overlap (422 / 409)
    S->>DB: LoadDay snapshot (REPEATABLE READ, read only)
    S->>S: rank free technicians and free bays (least booked, then id)
    S->>DB: BEGIN (READ COMMITTED)
    loop up to 10 attempts, one pointer per list
        S->>DB: SAVEPOINT, lock vehicle → technician → bay rows (FOR NO KEY UPDATE), INSERT
        alt technician constraint
            DB-->>S: 23P01 appointments_technician_overlap → next technician
        else bay constraint
            DB-->>S: 23P01 appointments_bay_overlap → next bay
        end
    end
    S->>DB: COMMIT
    S-->>H: appointment
    H-->>C: 201 Location: /v1/appointments/{id}
```

The step order is the error precedence order. Structural problems (`422`: the
request can never succeed) are reported before occupancy problems (`409`: it
may succeed at another time). Every 409 for an occupied technician or bay
carries up to three nearest alternative slots computed from a fresh snapshot.

### Availability: `GET /v1/availability`

One read-only `REPEATABLE READ` transaction loads the day: hours, certified
technicians with shifts, time off and bookings, and compatible bays with
bookings (including buffers that spill in from earlier appointments). Starts
are generated every 15 minutes of elapsed time from opening, so DST days
produce correct instants. Each start is evaluated by **the same functions
booking uses**, so availability and booking cannot disagree except through
concurrent writes. A test asserts every offered slot books and an omitted slot
is rejected.

### Cancellation: `POST /v1/appointments/{id}/cancel`

A single `UPDATE … WHERE status = 'confirmed'`. Repeating it returns the
already-cancelled appointment unchanged.

## 6. Concurrency and correctness

**Guarantee.** The exclusion constraints make overlap impossible for every
writer, every replica, and every isolation level. Application code cannot
bypass them.

**Liveness.** Exclusion constraints alone are correct but not live under
contention. PostgreSQL inserts the index entry first and then waits on any
in-progress conflicting row, so two concurrent conflicting inserts wait on each
other until the deadlock detector fires. Measured on the prototype with 50
concurrent bookings for 3 technicians and 3 bays:

| Variant | Successes | Deadlocks (40P01) | Statement timeouts | Clean 409 |
|---|---|---|---|---|
| Exclusion constraints only | 1 | 5 | 44 | 0 |
| + ordered row locks | 3 | 0 | 0 | 47 (0.4s total) |

Each attempt therefore locks the vehicle, technician, and bay rows with
`SELECT … FOR NO KEY UPDATE` in that fixed order inside its savepoint. The
fixed order prevents lock cycles; the savepoint releases the locks when an
attempt is rolled back; `FOR NO KEY UPDATE` does not block foreign-key checks.

**Retry walk.** A conflicting technician is skipped for good (its conflict does
not depend on the bay), and likewise for bays. With *k* technicians, *k* bays,
and *k* or more concurrent requests for distinct vehicles, exactly *k*
succeed. The integration test asserts exactly that for *k* = 1 and *k* = 3
with 50 goroutines.

**Idempotency.** An optional `Idempotency-Key` is stored with a SHA-256 hash
of the normalized request. Replays are detected before any validation (a replay
after the start time must not become `START_IN_PAST`), and rechecked whenever
a keyed request is about to return a 409 (the loser of a same-key race returns
the winner's appointment, not `VEHICLE_ALREADY_BOOKED`).

**Time.** Clients must send an offset, so every timestamp is an absolute
instant. Opening hours and shifts are compared as instants built on the local
date, which handles DST gaps and repeated hours. `time/tzdata` is compiled in
because the distroless image ships no zoneinfo.

## 7. Technology choices

| Choice | Why | Rejected alternative |
|---|---|---|
| Go 1.27 | Static binary, strong stdlib HTTP, cheap goroutines for the concurrency tests. | — |
| PostgreSQL 16 + `btree_gist` | Exclusion constraints over ranges express "no overlap" declaratively and are enforced for every writer. | `SERIALIZABLE` + app-level check: correct only if every write path uses it; invisible in the schema. Pure row locking: correct only if every writer remembers the locks. |
| `net/http.ServeMux` | Method and path-parameter routing are in the stdlib; five routes. | chi (proposed first, dropped: adds a dependency for nothing). |
| pgx v5, hand-written SQL | Exposes SQLSTATE and constraint names, which the retry loop maps to typed conflicts. ~20 queries, each next to its scan code. | sqlc (proposed first, dropped: adds a generator and build step for little gain at this size). |
| goose, embedded | Migrations ship in the binary; a Postgres session lock stops two replicas migrating at once. | — |
| RFC 9457 problem+json | One error shape with a stable machine-readable `code`. | Ad-hoc error bodies. |
| testcontainers-go | Concurrency claims are tested against real PostgreSQL, not a mock. | In-memory fake for everything (would prove nothing about overlap). |
| kin-openapi | Tests validate every response, including every error code, against the hand-written contract. | Generated server stubs. |
| Distroless static, non-root | No shell or package manager in the runtime image. | Alpine runtime. |

## 8. Observability

**Logs** (slog JSON, one line per request): `request_id` (from a safe
`X-Request-ID` or generated), `trace_id`, route **pattern** (not path, so IDs
do not explode cardinality), method, status, duration, outcome `code`. Panics
are logged with stack and returned as a fixed 500. No names, VINs, or other
personal data are logged.

**Metrics** at `/metrics`:

| Metric | Use |
|---|---|
| `http_requests_total{route,method,status}`, `http_request_duration_seconds{route}` | RED dashboards, error-rate alerts |
| `booking_outcomes_total{code}` | Business view: booked vs each rejection reason |
| `booking_constraint_conflicts_total{constraint}` | Rising rate = requests racing for the same resources |
| `booking_attempts` (histogram) | Candidate pairs tried per booking |
| `availability_duration_seconds` | Cost of the availability computation |
| `pgxpool_*` | Pool saturation (acquired, idle, waits) |

No metric has a dealership label, so cardinality is constant as dealerships
are added.

**Traces** (OpenTelemetry, OTLP/HTTP, off unless
`OTEL_EXPORTER_OTLP_ENDPOINT` is set): HTTP span named by route →
`scheduling.Book` → one `scheduling.insert_attempt` per candidate pair, with an
`insert_conflict` event naming the constraint that rejected it → pgx query
spans. `scheduling.Availability` likewise. A slow or contended booking shows
exactly which candidates it burned through and why.

**Suggested alerts** (documented, not deployed): 5xx rate > 1% for 5 min;
booking p99 > 500 ms; constraint conflicts > 5/s; pool wait > 100 ms.

`make up-observability` starts Jaeger (http://localhost:16686) and Prometheus
(http://localhost:9090) next to the API with tracing enabled.

## 9. Failure modes

| Failure | Behaviour |
|---|---|
| Database unreachable at startup | Retries for 30s, then exits non-zero. |
| Database unreachable later | `/readyz` returns 503; requests return `503 UNAVAILABLE`. |
| Slow query | `SET LOCAL statement_timeout = '4s'` inside request transactions, under the 5s request deadline, so the handler can still answer 503. |
| Deadlock (should not happen given the locks) | `40P01` mapped to `503 UNAVAILABLE`; safe to retry. |
| Two replicas start together | goose session lock serializes migrations. |
| SIGTERM | Stop accepting, drain in-flight requests up to `SHUTDOWN_TIMEOUT`, flush traces. |
| Client retries a POST | Same `Idempotency-Key` returns the original appointment. |

## 10. Limits and future work

- **No authentication.** Idempotency keys are therefore global and kept
  forever. With auth they become `(client_id, key)` with an expiry.
- **Reference data is seeded**, not managed through the API. A future
  time-off endpoint must conflict with confirmed appointments (or reject the
  write), otherwise the guarantee is incomplete.
- **List endpoint** returns at most 1000 rows per dealership-day with a
  `truncated` flag instead of pagination.
- **Availability is advisory**; it reserves nothing.
- Rescheduling, notifications, and a web UI are out of scope.

## 11. How generative AI was used during design

The design was produced in a structured session with an AI assistant (Cursor,
using the *superpowers* brainstorming → spec → plan workflow). The division of
labour:

**Decisions taken by me, from options the assistant laid out:** implement the
backend layer; Go + PostgreSQL; qualification as a technician↔service-type
certification; the constraint set (duration from service type, opening hours,
bay types, technician shifts and time off, bay cleanup buffer); server-side
auto-assignment plus an availability query; and, of three concurrency options
(exclusion constraints, `SERIALIZABLE` + app check, pessimistic locks), the
exclusion-constraint approach.

**What the assistant contributed:** the option analysis and trade-offs, the
section-by-section design, the written spec, two adversarial review passes over
that spec, and a full working prototype before the implementation plan was
written, so the plan contains code that has already compiled and passed.

**Where the AI's first answer was wrong, and how that was caught:**

1. *"Exclusion constraints need no explicit locks."* The original
   recommendation said so and counted deadlock risk against row locking. The
   prototype's 50-goroutine test disproved it (1 success, 5 deadlocks, 44
   timeouts). The final design keeps the constraints as the guarantee and adds
   ordered row locks for liveness (section 6). This is the single most
   important finding of the session, and it only surfaced because the claim
   was tested against a real database instead of accepted.
2. **Spec review found correctness gaps** in the first draft: replay was
   checked after validation (a retry after the start time would have returned
   `START_IN_PAST`); the same-key race could return `VEHICLE_ALREADY_BOOKED`
   instead of a replay; 409 and 422 semantics were blurred; touching shifts
   were not merged; opening hours were compared as wall-clock times (wrong on
   DST days); the distroless image would have had no timezone data; and the
   statement timeout was set pool-wide, where it would have hit migrations.
3. **Tooling was over-specified:** chi and sqlc were proposed and later
   removed as unnecessary.
4. **AI-written tests had bugs:** a map keyed by `time.Time` compared
   `*Location` pointers and failed spuriously; one constraint test reused a
   vehicle across cases, so the wrong constraint could have fired and still
   passed.
5. **Spec-to-code drift** found by running the real stack: per-attempt trace
   spans promised by the spec were missing, HTTP spans were named only by
   method, and the server's write timeout disagreed with the spec.

**How AI output was verified rather than trusted:** every claim about
concurrency is an integration test against PostgreSQL run with `-race`;
mutation checks confirmed key tests fail when the code is broken; every HTTP
response in the test suite is validated against the OpenAPI contract; the demo
script was run end to end against `docker compose`; Jaeger and Prometheus were
queried to confirm the telemetry exists; and golangci-lint runs in CI.
````

- [ ] **Step 2: Write the README**

`README.md`:

````markdown
# Unified Service Scheduler

Keyloop Technical Assessment, **Scenario A**. A REST API that books a vehicle
service appointment only when a compatible **service bay** and a **qualified
technician** are both free for the whole service duration, and persists the
appointment. Double-booking is prevented by PostgreSQL exclusion constraints,
so it holds under any concurrency and across replicas.

- Design: [`docs/system-design.md`](docs/system-design.md)
- Full specification: [`docs/superpowers/specs/2026-11-29-unified-service-scheduler-design.md`](docs/superpowers/specs/2026-11-29-unified-service-scheduler-design.md)
- API contract: [`api/openapi.yaml`](api/openapi.yaml) (also served at `GET /openapi.yaml`)

Implemented layer: **backend** (Go + PostgreSQL). The client layer is stubbed
by the OpenAPI contract, [`scripts/demo.sh`](scripts/demo.sh), and
[`requests.http`](requests.http).

## Quick start

Prerequisites: Docker with Compose v2. For the demo script: `curl` and `jq`.
For running tests on the host: Go 1.27.4 (an older Go downloads it
automatically because `go.mod` pins it).

```bash
make up      # build and start postgres + api on http://localhost:8080
make demo    # reseed demo data, then walk through the booking lifecycle
```

If port 8080 is taken: `make up API_PORT=8090 && make demo API_PORT=8090`.

`make demo` reloads the seed (destructive, see below) and runs
`scripts/demo.sh`, which:

1. waits for `/readyz`;
2. lists tomorrow's oil-change slots;
3. books an oil change at 10:00 with an `Idempotency-Key` (`201`; the seeded
   10:00 booking occupies Ari, so another technician is assigned);
4. repeats the identical request (`200`, `Idempotent-Replayed: true`, same id);
5. books a wheel alignment at 10:00 (`409 TECHNICIAN_UNAVAILABLE` with three
   suggested slots, because Ari is the only alignment-certified technician);
6. cancels the seeded appointment;
7. books the alignment again (`201`);
8. lists tomorrow's confirmed appointments.

`make down` stops the stack and keeps the database volume.

## API

| Request | Success |
|---|---|
| `POST /v1/appointments` | `201` + `Location`; `200` + `Idempotent-Replayed: true` on replay |
| `GET /v1/appointments/{id}` | `200` |
| `GET /v1/appointments?dealership_id=&date=YYYY-MM-DD[&status=confirmed\|cancelled]` | `200`, at most 1000 rows with a `truncated` flag |
| `POST /v1/appointments/{id}/cancel` | `200`; idempotent |
| `GET /v1/availability?dealership_id=&service_type_id=&date=YYYY-MM-DD` | `200`, 15-minute slot grid with free technician/bay counts |
| `GET /healthz`, `GET /readyz` | liveness; readiness (database ping) |
| `GET /metrics` | Prometheus |
| `GET /openapi.yaml` | the contract |

Booking request:

```json
{
  "dealership_id": "aaaaaaaa-0000-4000-8000-000000000001",
  "customer_id": "ffffffff-0000-4000-8000-000000000002",
  "vehicle_id": "99999999-0000-4000-8000-000000000002",
  "service_type_id": "cccccccc-0000-4000-8000-000000000001",
  "start_at": "2026-12-03T10:00:00+07:00",
  "preferred_technician_id": "eeeeeeee-0000-4000-8000-000000000002",
  "notes": "optional, at most 1000 characters"
}
```

`start_at` must carry an offset; the end time is computed from the service
type. The server assigns the technician (the preferred one if given and
qualified) and the bay.

Errors are RFC 9457 `application/problem+json` with a stable `code`:

| Status | Codes | Meaning |
|---|---|---|
| 400 | `INVALID_REQUEST` | malformed input, with per-field `errors` |
| 404 | `NOT_FOUND` | unknown id |
| 422 | `START_IN_PAST`, `OUTSIDE_OPENING_HOURS`, `VEHICLE_NOT_OWNED_BY_CUSTOMER`, `IDEMPOTENCY_KEY_REUSED`, `NO_QUALIFIED_TECHNICIAN`, `TECHNICIAN_NOT_QUALIFIED`, `NO_COMPATIBLE_BAY` | this request can never succeed |
| 409 | `TECHNICIAN_UNAVAILABLE`, `BAY_UNAVAILABLE`, `VEHICLE_ALREADY_BOOKED`, `CONFLICT_RETRY_EXHAUSTED` | busy now; may succeed at another time. The first two and the last include up to three `suggestions`. |
| 503 | `UNAVAILABLE` | database unreachable or deadline exceeded; retry |
| 500 | `INTERNAL` | fixed message; details only in logs |

To browse the contract in Swagger UI (rendering only; the API sends no CORS
headers, so "try it out" will not reach it):

```bash
docker run --rm -p 8082:8080 -e SWAGGER_JSON=/spec/openapi.yaml -v "$PWD/api:/spec" swaggerapi/swagger-ui
```

## Tests

```bash
make test       # everything, with -race; needs a running Docker daemon
make test-unit  # -short: unit tests only, no Docker
make lint       # go vet + golangci-lint
```

| Package | What the tests prove |
|---|---|
| `internal/scheduling` (unit) | Opening hours across DST, shift unions, time off, ranking, buffer, slot grid, request hash, error precedence for every code, the insert pointer walk and its 10-attempt cap, idempotency including the same-key race, trace spans per insert attempt. Uses an in-memory store, which proves control flow only. |
| `internal/scheduling` (integration) | 50 concurrent bookings for 1 and for 3 technician/bay pairs produce **exactly** 1 and 3 appointments; 10 concurrent same-key requests produce one appointment and 9 replays; a forced race between candidate selection and insert is retried; every slot availability offers can be booked. |
| `internal/store` | Each exclusion constraint rejects overlap and allows back-to-back; the bay buffer; cancel releases all resources; idempotency key uniqueness; day loading; listing; not-found mapping. |
| `internal/httpapi` | Every error code's status and body; strict decoding; panic → 500; access log and metrics; **every response validated against `api/openapi.yaml`**; one end-to-end lifecycle over the real database. |
| `internal/config`, `internal/observability` | Defaults, validation, metric exposition, JSON logs. |

Integration tests start PostgreSQL 16 with testcontainers. Set
`TEST_DATABASE_URL` to use an existing database instead (it will be
truncated).

## Seed data

`make seed` runs [`seed/seed.sql`](seed/seed.sql). **It truncates every
table**, including appointments; it is for local demos only. Dates are
relative to `now()`, so "tomorrow" is always tomorrow in the dealership's
timezone.

| Entity | ID | Notes |
|---|---|---|
| Bangkok Central | `aaaaaaaa-0000-4000-8000-000000000001` | Asia/Bangkok, open daily 08:00–18:00, 15-min bay buffer |
| London West | `aaaaaaaa-0000-4000-8000-000000000002` | Europe/London, Mon–Sat 09:00–17:30, closed Sunday, 10-min buffer |
| OIL_CHANGE | `cccccccc-0000-4000-8000-000000000001` | 60 min, general bay |
| BRAKE_SERVICE | `cccccccc-0000-4000-8000-000000000002` | 120 min, general bay |
| WHEEL_ALIGNMENT | `cccccccc-0000-4000-8000-000000000003` | 90 min, alignment bay |
| Bay 1, Bay 2 | `dddddddd-…-000000000001`, `…002` | Bangkok, general |
| Bay 3 | `dddddddd-…-000000000003` | Bangkok, general, **inactive** |
| Alignment Bay | `dddddddd-…-000000000004` | Bangkok, alignment |
| London Bay 1 | `dddddddd-…-000000000005` | London, general |
| Ari | `eeeeeeee-…-000000000001` | Bangkok, all three services, 08:00–18:00 |
| Bea | `eeeeeeee-…-000000000002` | Bangkok, oil change only, 08:00–17:00 |
| Chai | `eeeeeeee-…-000000000003` | Bangkok, oil + brakes, split shift 08:00–12:00 and 13:00–18:00, off tomorrow 14:00–16:00 |
| Dee | `eeeeeeee-…-000000000004` | London, oil + brakes |
| Alice Tan / Corolla | `ffffffff-…-000000000001` / `99999999-…-000000000001` | owns the seeded appointment |
| Bob Smith / Golf | `ffffffff-…-000000000002` / `99999999-…-000000000002` | |
| Carol Wong / Civic, Defender | `ffffffff-…-000000000003` / `99999999-…-000000000003`, `…004` | |
| Seeded appointment | `12345678-0000-4000-8000-000000000001` | tomorrow 10:00–11:00 Bangkok, Ari, Bay 1 |

All IDs follow the pattern `xxxxxxxx-0000-4000-8000-00000000000N`.

## Configuration

| Variable | Default | |
|---|---|---|
| `DATABASE_URL` | required | |
| `HTTP_ADDR` | `:8080` | |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `SHUTDOWN_TIMEOUT` | `10s` | drain time on SIGTERM |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | empty (tracing off) | e.g. `http://jaeger:4318` |
| `OTEL_SERVICE_NAME` | `scheduler` | |

`make run` runs the API on the host against the compose database
(`localhost:5433`).

## Observability

```bash
make up-observability   # adds Jaeger and Prometheus, enables tracing
```

- Traces: http://localhost:16686, service `scheduler`. A booking shows
  `POST /v1/appointments` → `scheduling.Book` → one `scheduling.insert_attempt`
  per candidate (conflicts appear as `insert_conflict` events) → SQL spans.
- Metrics: http://localhost:9090, e.g. `booking_outcomes_total`,
  `booking_constraint_conflicts_total`, `http_request_duration_seconds`.
- Logs: one JSON line per request with `request_id`, `trace_id`, route,
  status, duration, and outcome `code`.

## Known limitations

- No authentication. Idempotency keys are therefore global and kept forever.
- Reference data (dealerships, technicians, shifts, time off, customers) is
  seeded, not managed by the API. A future time-off endpoint must conflict
  with confirmed appointments, or the no-double-booking guarantee is
  incomplete.
- Availability is advisory and reserves nothing; booking is the authority.
- Appointments cannot span midnight; shifts cannot cross midnight.
- No rescheduling; cancel and rebook.

## Project layout

```
cmd/api/                 entry point: config, migrate, serve, graceful shutdown
internal/config/         environment configuration
internal/httpapi/        routing, validation, problem+json, middleware
internal/scheduling/     domain types, booking rules, availability (no SQL)
internal/store/          PostgreSQL implementation (pgx), row locks, migrations
internal/observability/  logger, Prometheus metrics, OpenTelemetry
internal/testdb/         test-only PostgreSQL harness and fixtures
migrations/              goose SQL, embedded in the binary
api/                     OpenAPI contract, embedded in the binary
seed/ scripts/           demo data and demo script
deploy/                  Prometheus scrape config
docs/                    system design and specification
```

## AI Collaboration Narrative

I built this with an AI assistant in Cursor, following a fixed workflow:
brainstorm → written spec → spec review → working prototype → implementation
plan → implementation. My aim was to use the assistant for breadth and speed,
and to keep every decision and every claim checkable.

**How the work was split.** The assistant asked clarifying questions as
multiple-choice options, and I made the calls: backend layer; Go and
PostgreSQL; certifications as the qualification model; the constraint set
(service duration, opening hours, bay types, shifts and time off, cleanup
buffer); server-side assignment plus an availability query. For the core
concurrency question it proposed three designs (exclusion constraints,
`SERIALIZABLE` with an application check, pessimistic row locks) with
trade-offs, and I chose exclusion constraints. It then presented the design in
four sections, each of which I approved before it wrote the spec.

**Where I did not take the first answer.**

- *The concurrency design was incomplete.* The first proposal claimed
  exclusion constraints needed no explicit locks. Instead of accepting that,
  the prototype ran 50 concurrent bookings for 3 technicians and 3 bays:
  **1 success, 5 deadlocks, 44 timeouts.** PostgreSQL checks an exclusion
  constraint after inserting, so concurrent conflicting inserts wait on each
  other. Adding ordered `FOR NO KEY UPDATE` row locks inside each attempt's
  savepoint gave **3 successes and 47 clean 409s in 0.4s**. The constraints
  stay the correctness guarantee; the locks make it usable under load.
- *Two review passes of the spec* found real defects before any code existed:
  replays checked after validation (a retry after the start time would fail),
  a same-key race that could return the wrong error, blurred 409/422
  semantics, unmerged touching shifts, wall-clock hour comparison that breaks
  on DST days, missing timezone data in the distroless image, and a pool-wide
  statement timeout that would have hit migrations.
- *Over-engineering was removed:* the first architecture used chi and sqlc;
  both were dropped as unnecessary for five routes and twenty queries.
- *AI-written tests were wrong twice:* a map keyed by `time.Time` (compares
  location pointers) and a constraint test that reused a vehicle across cases
  so the wrong constraint could fire.
- *Running the real stack caught drift* that unit tests did not: trace spans
  the spec promised were missing, HTTP spans were named only by method, a
  seed `UNION` had a type error, the demo printed a wrong field, and the write
  timeout disagreed with the spec.

**How I verified instead of trusting.** Concurrency claims are integration
tests against real PostgreSQL run with `-race`. Mutation checks (breaking the
shift merge, renaming a response field) confirmed that key tests fail when
the code is wrong. Every HTTP response in the tests is validated against the
OpenAPI contract. The demo was run end to end on Docker Compose, Jaeger and
Prometheus were queried to confirm traces and metrics exist, and
golangci-lint runs in CI (it caught an error wrapped with `%v` that hid the
cause from `errors.Is`).

**What I would not delegate.** The scope and constraint decisions, the choice
of where the correctness guarantee lives (the database, not the application),
and the acceptance bar: no claim in the docs without a test or a measured
run behind it.
````

- [ ] **Step 3: Check the documents against reality**

- Every seed UUID in the README matches `seed/seed.sql`: `grep -o '[0-9a-f]\{8\}-0000-4000-8000-[0-9a-f]\{12\}' seed/seed.sql | sort -u`.
- Every metric named in both documents exists: `curl -s localhost:${API_PORT:-8080}/metrics | grep -E '^(http_requests_total|booking_outcomes_total|booking_constraint_conflicts_total|booking_attempts|availability_duration_seconds|pgxpool_)' | cut -d'{' -f1 | sort -u` (book once first so the booking series exist).
- Mermaid diagrams render (paste into https://mermaid.live or view on GitHub).

- [ ] **Step 4: Checkpoint**

Documents match the code. No git.

---

### Task 12: Final verification

- [ ] **Step 1: Full suite**

```bash
gofmt -l .            # expect no output
go vet ./...
go test -race -count=1 ./...
go test -short -count=1 ./...
```

Expected: every package `ok`; no `FAIL`.

- [ ] **Step 2: Observability end to end**

```bash
make up-observability   # add API_PORT=8090 if needed
make demo
curl -s localhost:9090/api/v1/targets | jq -r '.data.activeTargets[] | "\(.labels.job) \(.health)"'
curl -s localhost:16686/api/v3/services | jq -c .
```

Expected: `scheduler up`; `{"services":["jaeger","scheduler"]}` (order may vary). In the Jaeger UI (http://localhost:16686), a `POST /v1/appointments` trace contains `scheduling.Book` and one or more `scheduling.insert_attempt` spans. Note: Jaeger 2.x serves its HTTP query API under `/api/v3/`; the legacy `/api/traces` returns 404.

- [ ] **Step 3: Stop the stack**

Run: `make down` (keeps the database volume; do not add `-v` without asking, it deletes data).

- [ ] **Step 4: Spec coverage sign-off**

Walk spec §6 steps 0–9, §7, §8, §9 table, §10, §11 and tick each against a test name or file above. Any gap is a defect, not a follow-up.
