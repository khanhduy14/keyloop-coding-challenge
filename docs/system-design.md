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
