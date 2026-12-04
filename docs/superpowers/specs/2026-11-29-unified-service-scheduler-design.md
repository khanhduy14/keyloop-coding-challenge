# Unified Service Scheduler — Design

Date: 2026-11-29
Status: approved; reviewed twice; prototype-verified; implementation plan at `docs/superpowers/plans/2026-11-29-unified-service-scheduler.md`
Scenario: Keyloop Technical Assessment, Scenario A (Ownership)

## 1. Goal

Replace a manual booking process with a service that books a vehicle service appointment only when a service bay and a qualified technician are both free for the whole service duration, then persists the appointment.

The assessment allows one fully implemented layer. This project implements the backend: a REST API over a persistent database. The client layer is stubbed with an OpenAPI spec, a cURL script, and an HTTP request file.

## 2. Decisions and assumptions

Decisions made with the user:

- Stack: Go, PostgreSQL, Docker Compose.
- Qualification: a technician is qualified for a booking when they are active, employed by the requested dealership, and certified for the requested service type. Certifications are a many-to-many link between technicians and service types.
- Constraints enforced on every booking: service duration is a property of the service type (the client cannot send an end time); the appointment must fit inside the dealership's opening hours; the bay must be of the type the service requires; the technician's shift must cover the window and must not overlap time off; a cleanup buffer blocks the bay after the appointment ends.
- Assignment: the server picks the technician and the bay. The client may name a preferred technician. A separate endpoint lists open slots and does not reserve them.
- Concurrency: PostgreSQL exclusion constraints are the guarantee against double-booking. The application ranks candidates and retries the next candidate when an insert loses a race. See section 6.

Assumptions, stated because the brief does not specify them:

- Customers, vehicles, dealerships, bays, technicians, shifts, time off, and service types are reference data. They are loaded by a seed script. The API does not create or edit them.
- A booking names a customer and a vehicle. The vehicle must belong to that customer.
- One vehicle cannot be in two appointments at once, even though the brief does not say so.
- There is no authentication and no multi-tenancy beyond `dealership_id` on each request. Documented as out of scope.
- The cleanup buffer may extend past closing time. The appointment itself may not.
- An appointment occupies a single local calendar day. It cannot start before midnight and end after midnight.
- Technician shifts do not cross midnight. A technician may have more than one shift on the same weekday.
- Cancelling an appointment is always allowed, including after it has started or ended.
- The availability endpoint is advisory. It can be stale by the time the client books. The exclusion constraints are what make a booking correct.

Explicitly out of scope: authentication, customer and vehicle management, editing appointments, rescheduling, notifications, payments, parts inventory, recurring appointments, and a web UI.

## 3. Architecture

```
 scripts/demo.sh / requests.http / api/openapi.yaml
            |  HTTP JSON
 +----------v--------------------------------------+
 | Go API (net/http ServeMux)                      |
 |  middleware: request id, JSON access log,       |
 |   Prometheus metrics, OpenTelemetry, recovery   |
 |  handlers: HTTP mapping only                    |
 |  scheduling: rules, ranking, assignment retry   |
 |  store: pgx queries, transactions, savepoints   |
 +----------|--------------------------------------+
            |
 +----------v-----------+    +------------------+
 | PostgreSQL 16        |<---| goose migrations |
 | exclusion constraints|    | seed data        |
 +----------------------+    +------------------+
```

Packages, each with one job:

| Package | Does | Depends on |
|---|---|---|
| `cmd/api` | Reads config, builds the pool, runs migrations, wires handlers, serves HTTP, shuts down gracefully. | everything below |
| `internal/config` | Loads configuration from the environment and fails startup on missing or invalid values. | standard library |
| `internal/httpapi` | Decodes and validates requests, calls the scheduling service, writes responses and problem documents. Contains no booking rules. | `scheduling`, `observability` |
| `internal/scheduling` | Computes the time window, checks hours, shifts, and time off, ranks candidates, and drives the insert retry loop. Contains no SQL. | a `Store` interface it defines |
| `internal/store` | Implements `Store` with hand-written pgx queries. Owns transactions, savepoints, migrations, and translation of constraint names into typed conflicts. | pgx, goose |
| `internal/testdb` | Test-only: starts or connects to PostgreSQL, truncates tables, and builds fixtures. | pgx, testcontainers-go |
| `internal/observability` | Constructs the logger, the Prometheus registry, and the OpenTelemetry tracer provider. | slog, prometheus client, otel SDK |

`scheduling` defines the `Store` interface and the domain types. `store` imports `scheduling` to implement that interface. `httpapi` imports `scheduling` for domain types and errors, and defines a small `Service` interface of its own that the scheduling service satisfies, so every error-to-status mapping can be tested with a stub. Nothing imports `httpapi` except `cmd/api`. The booking rules are testable without a database, and the HTTP layer is testable without booking rules.

The insert loop needs transactions and savepoints, which `scheduling` cannot see. `Store` therefore exposes a transactional method that takes a callback, and inside it an attempt method that wraps one insert in a savepoint and returns a typed conflict (`technician`, `bay`, `vehicle`, `idempotency_key`) instead of a driver error.

## 4. Technology choices

| Choice | Why |
|---|---|
| Go 1.27.4 | Current stable release. Pinned by the `go 1.27.4` line in `go.mod`; with the default `GOTOOLCHAIN=auto`, the machine's Go 1.22.5 downloads 1.27.4 on the first build. |
| `net/http.ServeMux` | Method and path-parameter routing has been in the standard library since Go 1.22. The API has five routes. A router library adds nothing. |
| pgx v5 (`pgxpool`) | Native PostgreSQL driver. `pgconn.PgError` exposes the SQLSTATE (`23P01` exclusion violation, `23505` unique violation) and the constraint name, which the retry loop needs. |
| otelpgx | Adds OpenTelemetry spans to pgx queries. |
| Hand-written pgx queries | About twenty queries, each next to the Go code that scans it. sqlc was considered and rejected: generated types do not exist until the generator runs, which adds a tool to install and a build step to keep in sync for little gain at this size. |
| goose | SQL migrations, embedded in the binary and applied at startup. Goose takes an advisory lock, so two replicas starting together do not apply the same migration twice. |
| PostgreSQL 16 | Exclusion constraints over ranges, which are the double-booking guarantee. The official image includes the `btree_gist` extension. |
| testcontainers-go | Integration tests start a real PostgreSQL 16. `TEST_DATABASE_URL`, when set, overrides the container. |
| OpenTelemetry SDK, Prometheus client | Required by the observability section. Tracing is a no-op without an exporter endpoint. Prometheus metrics are in-process and served at `/metrics`. Neither needs an extra container, so the default `docker compose up` stays at two. |
| kin-openapi | Tests validate responses against `api/openapi.yaml`. |

Docker Compose runs `api` and `postgres`. `postgres` has a `pg_isready` healthcheck, and `api` waits for it with `depends_on: condition: service_healthy`. The API also retries its first database connection for up to 30 seconds, so it survives being started on its own. The distroless image has no shell or curl, so the `api` container has no Docker healthcheck. `/readyz` is the readiness signal for an orchestrator. A second compose profile, `observability`, adds Jaeger and Prometheus. It is not required to run or test the service.

Prerequisite: a running Docker daemon. Compose and the integration tests both need it.

## 5. Data model

All instants are `timestamptz`, stored in UTC. Opening hours and shifts are local wall-clock `time` values and are interpreted in the dealership's IANA timezone. Primary keys are UUIDs generated by the database (`gen_random_uuid()`).

### Tables

`dealerships`: `id`, `name`, `timezone`, `bay_buffer_minutes` (integer, `>= 0`).

`dealership_hours`: `dealership_id`, `weekday` (0 = Sunday through 6 = Saturday, matching Go's `time.Weekday`), `open_time`, `close_time`, with `close_time > open_time`. Primary key `(dealership_id, weekday)`. A weekday with no row is a closed day. One row per day; split hours are not supported.

`bay_types`: `id`, `code` (unique, e.g. `GENERAL_LIFT`, `ALIGNMENT`).

`service_bays`: `id`, `dealership_id`, `bay_type_id`, `name`, `active`. Unique `(dealership_id, name)`.

`service_types`: `id`, `code` (unique), `name`, `duration_minutes` (`> 0`), `required_bay_type_id`.

`technicians`: `id`, `dealership_id`, `name`, `active`.

`technician_certifications`: `technician_id`, `service_type_id`. Primary key is both columns.

`technician_shifts`: `id`, `technician_id`, `weekday`, `start_time`, `end_time`, with `end_time > start_time`. Several rows per technician per weekday are allowed, and they may touch or overlap; coverage uses their union (section 6 step 6). Shifts do not cross midnight.

`technician_time_off`: `id`, `technician_id`, `during tstzrange`. `during` is half-open and must be non-empty.

`customers`: `id`, `name`.

`vehicles`: `id`, `customer_id`, `vin` (unique), `make`, `model`, `year`.

`appointments`:

| Column | Notes |
|---|---|
| `id` | UUID primary key |
| `dealership_id`, `customer_id`, `vehicle_id`, `service_type_id`, `technician_id`, `service_bay_id` | all non-null foreign keys |
| `start_at`, `end_at` | `timestamptz`, `end_at > start_at` |
| `bay_released_at` | `timestamptz`, `>= end_at`. Equals `end_at` plus the dealership buffer captured at booking time, so a later change to `bay_buffer_minutes` does not rewrite history. |
| `status` | `confirmed` or `cancelled` |
| `idempotency_key` | text, nullable, at most 255 characters |
| `request_hash` | bytea, non-null. See section 7. |
| `notes` | text, nullable, at most 1000 characters |
| `created_at`, `cancelled_at` | `cancelled_at` is null unless `status = cancelled`, and non-null when it is |

### Exclusion constraints

`CREATE EXTENSION btree_gist` comes before these. Each constraint covers confirmed appointments only, and each range is half-open, so an appointment ending at 10:00 does not conflict with one starting at 10:00.

```sql
EXCLUDE USING gist (
  technician_id WITH =,
  tstzrange(start_at, end_at, '[)') WITH &&
) WHERE (status = 'confirmed');

EXCLUDE USING gist (
  service_bay_id WITH =,
  tstzrange(start_at, bay_released_at, '[)') WITH &&
) WHERE (status = 'confirmed');

EXCLUDE USING gist (
  vehicle_id WITH =,
  tstzrange(start_at, end_at, '[)') WITH &&
) WHERE (status = 'confirmed');
```

The constraints are named `appointments_technician_overlap`, `appointments_bay_overlap`, and `appointments_vehicle_overlap`. The store maps those names to domain errors. Cancelling an appointment removes it from all three constraints.

A unique index on `idempotency_key` allows many nulls, so requests without a key never collide with each other.

A btree index on `(dealership_id, start_at)` serves the list and availability queries.

### Seed data

`seed/seed.sql` resets the database: it truncates every table and reinserts demo data. Deleting only seeded rows would fail as soon as a demo booking referenced a seeded vehicle. It is for local demos only, and the README says so.

It creates two dealerships in different timezones with different buffers. Dealership A is open every day, so "tomorrow" is always bookable in the demo. Dealership B is closed on Sundays. Between them the seed covers:
- a technician certified for only one service type;
- a service type that requires the alignment bay;
- a technician with a split shift and a block of time off;
- an inactive bay;
- one confirmed appointment at Dealership A, tomorrow at 10:00 local time.

Dates in the seed are computed relative to `now()` in SQL, so the seed does not go stale. UUIDs are fixed and listed in the README so the demo script and `requests.http` can reference them.

Integration tests do not use the seed. Each test builds its own rows through fixture helpers, so a test states exactly the data it depends on.

## 6. Booking

`POST /v1/appointments` runs these steps in order. The first step that fails decides the response, so the step order is also the precedence order of the error codes. Only step 8 writes.

0. **Idempotency lookup.** If `Idempotency-Key` is present, look it up. A hit with a matching `request_hash` returns `200` with the stored appointment and `Idempotent-Replayed: true`. A hit with a different hash returns `422 IDEMPOTENCY_KEY_REUSED`. This runs before every other step. Otherwise a replay would fail later steps: after the start time passes it would get `START_IN_PAST`, and at any time it would collide with its own appointment and get `VEHICLE_ALREADY_BOOKED`.
1. **Resolve references.** Load the dealership, service type, customer, vehicle, and the preferred technician when one is named. Any missing row is `404 NOT_FOUND`. A vehicle whose `customer_id` differs from the request is `422 VEHICLE_NOT_OWNED_BY_CUSTOMER`.
2. **Compute the window.** `end_at = start_at + duration_minutes`. `bay_released_at = end_at + bay_buffer_minutes`. `start_at <= now` is `422 START_IN_PAST`. `now` comes from a clock injected into the scheduling service: the wall clock in production, a fixed time in tests.
3. **Opening hours.** Let D be the local date of `start_at` in the dealership's timezone. Build the open and close instants by combining D with `open_time` and `close_time` in that timezone. The request is valid when D has an hours row, `open <= start_at`, and `end_at <= close`. Otherwise `422 OUTSIDE_OPENING_HOURS`. Comparing instants instead of wall-clock times handles a window that crosses a DST transition, and an appointment ending exactly at a midnight close. The buffer may extend past `close`.
4. **Structural checks.** These ask whether the dealership could ever serve the request, ignoring occupancy:
   - A preferred technician who is inactive, works at another dealership, or is not certified is `422 TECHNICIAN_NOT_QUALIFIED`.
   - Otherwise, no active certified technician at the dealership is `422 NO_QUALIFIED_TECHNICIAN`.
   - No active bay of the required type at the dealership is `422 NO_COMPATIBLE_BAY`.

   Structural checks come before occupancy checks. A request that can never succeed gets a 422 even if everything is also busy, so the client is never told to retry it.
5. **Vehicle check.** A confirmed appointment for this vehicle overlapping `[start_at, end_at)` is `409 VEHICLE_ALREADY_BOOKED`. This also catches a double submit sent without an idempotency key.
6. **Technician candidates.** Start from the qualified set in step 4, or the preferred technician alone. Keep a technician when:
   - `[start_at, end_at)` lies inside the union of their shifts for D's weekday. Shift instants are built on D the same way as opening hours. Overlapping or touching shifts are merged first, so a technician working 08:00–12:00 and 12:00–16:00 can take 11:30–12:30.
   - No time off overlaps the window.
   - No confirmed appointment overlaps the window.

   An empty set is `409 TECHNICIAN_UNAVAILABLE`. Candidates are ordered by booked minutes on D ascending, then by `id` ascending. Booked minutes count only confirmed appointments, and only the part of each that falls on D.
7. **Bay candidates.** Keep active bays of the required type with no confirmed appointment whose `[start_at, bay_released_at)` overlaps the requested `[start_at, bay_released_at)`. An empty set is `409 BAY_UNAVAILABLE`. Ordered like technicians, counting booked minutes from `end_at - start_at`, without the buffer.
8. **Insert.** Open one transaction at `READ COMMITTED`, the PostgreSQL default, which this design relies on. Keep a pointer into each ranked list, both starting at the best candidate. For the current pair, set a savepoint, lock the vehicle, technician, and bay rows with `SELECT … FOR NO KEY UPDATE` in that fixed order, and insert:
   - Success: commit and return `201`.
   - `appointments_technician_overlap`: roll back to the savepoint and advance the technician pointer.
   - `appointments_bay_overlap`: roll back to the savepoint and advance the bay pointer.
   - `appointments_vehicle_overlap`: roll back and return `409 VEHICLE_ALREADY_BOOKED`.
   - Unique violation on `idempotency_key`: roll back and go to step 9.
   - Either list exhausted, or 10 failed attempts: `409 CONFLICT_RETRY_EXHAUSTED`.

   Why the row locks: PostgreSQL checks an exclusion constraint after writing the new index entry, then waits for any in-progress conflicting entry. Two concurrent inserts of conflicting rows therefore wait for each other, and only the deadlock detector (`deadlock_timeout`, 1s) breaks the cycle. A prototype measured 50 concurrent bookings for 3 technicians and 3 bays at 1 success, 5 deadlocks, and 44 statement timeouts. With the locks: 3 successes, 47 clean 409s, in 0.4s. The locks sit inside the savepoint, so rolling back an attempt releases them; a request holds one attempt's locks at a time, and the fixed order prevents lock cycles. `FOR NO KEY UPDATE` does not block the `FOR KEY SHARE` locks that foreign-key checks take. The exclusion constraints remain the correctness guarantee; the locks keep the system live under contention. A `40P01` deadlock, which the locks should prevent, is mapped to `503 UNAVAILABLE` so a client may retry.

   A resource that conflicts is never retried with a different partner, because its conflict does not depend on the partner. A walk makes at most `technicians + bays - 1` attempts, and the cap of 10 bounds latency when both lists are long.

   Invariant: during a request, resources only become busier. Every resource still free when the request ends was in its candidate list, and the pointers only skip resources that conflicted. A request therefore fails only when concurrent commits took all of its technician candidates or all of its bay candidates, or when it hit the cap. With k technicians, k bays, and k or more concurrent requests for distinct vehicles, exactly k succeed. The concurrency test asserts exactly this.
9. **Idempotency recheck.** When a request with a key is about to return any 409, or hit the key's unique violation, it looks the key up again and applies the step 0 rules if it finds a row. If it finds nothing, the original 409 stands; after a key unique violation, which implies a committed row, that is `409 CONFLICT_RETRY_EXHAUSTED`. Under `READ COMMITTED` a new statement sees rows committed after step 0. Without the recheck, the loser of two concurrent requests sharing a key could trip the vehicle constraint before the key index and return `VEHICLE_ALREADY_BOOKED` instead of the replay.

A 422 means the same request will never succeed. A 409 means it might succeed at another time or after a cancellation.

### Suggestions

A 409 response for `TECHNICIAN_UNAVAILABLE`, `BAY_UNAVAILABLE`, and `CONFLICT_RETRY_EXHAUSTED` includes up to three `suggestions`. They are slots from the section 8 grid for the requested local day, ordered by absolute distance from the requested `start_at` and then by `start_at`, taking the first three. `VEHICLE_ALREADY_BOOKED` has no suggestions, because the vehicle is busy regardless of slot. Suggestions are best-effort and are omitted if computing them fails; the 409 is still returned.

### Daylight saving

Local conversions use Go's `time.LoadLocation`, and `main` imports `time/tzdata` so the zone database is in the binary. A distroless image does not ship zoneinfo files, and without the import every timezone lookup fails in production while passing on a developer machine.

A client timestamp always carries an offset, so it is an absolute instant and always maps to exactly one local time. The spring-forward gap cannot be requested: an instant inside the skipped hour does not exist, and the same wall clock written with the pre-gap offset lands after the gap once converted. The fall-back hour occurs twice, and the offset selects which occurrence. Tests cover an appointment starting in the repeated hour, and an appointment whose local window crosses the spring-forward gap, where the local window in wall-clock minutes is longer than the service duration (01:30 EST plus 120 minutes ends at 04:30 EDT), so a naive wall-clock check would wrongly accept it against a 04:00 close.

### Time off writes

No endpoint writes time off, so time off cannot change between the candidate query and the insert. If a time-off endpoint is added later, it must conflict with confirmed appointments or the booking guarantee is incomplete. The system design document records this.

## 7. Idempotency

`Idempotency-Key` is optional. Without it, every call creates a new appointment.

`request_hash` is SHA-256 over the UTF-8 string formed by joining these fields with a newline: `dealership_id`, `customer_id`, `vehicle_id`, `service_type_id`, `start_at` as Unix nanoseconds, `preferred_technician_id` (empty when absent), and `notes` (empty when absent or `""`). Equivalent instants hash the same regardless of the offset the client wrote. A failed booking does not store the key, so a later retry of a 409 or 422 uses the same key and is attempted again.

Lookup happens in section 6 step 0, and again in step 9 when a request with a key loses a race. A replay returns the stored appointment whatever its current status, including `cancelled`.

Keys are global, not scoped to a client, because there is no authentication to identify a client. Keys are kept indefinitely. Both limits are documented in the README. With authentication, the unique index would become `(client_id, idempotency_key)` with an expiry.

## 8. Availability

`GET /v1/availability?dealership_id&service_type_id&date` takes a local date (`YYYY-MM-DD`) in the dealership's timezone.

The service loads, in one `REPEATABLE READ READ ONLY` transaction so every query sees the same snapshot, the date's opening hours, the service type, active certified technicians with their shifts and time off, active bays of the required type, and confirmed appointments whose `[start_at, bay_released_at)` overlaps `[open, close + bay_buffer)` for that date. Using `bay_released_at` makes a buffer from an earlier appointment visible.

Candidate starts are `open + k × 15 minutes` for k = 0, 1, 2, …, continuing while `start + duration <= close`. Steps are counted in elapsed time from the open instant, not on the wall clock, so a DST day produces correct instants. Starts at or before `now` are dropped. Each remaining start is evaluated with the same pure functions as booking steps 3, 6, and 7. A slot is returned when at least one technician and one bay survive. Availability does not consider a vehicle or a preferred technician. Because it shares the booking functions, availability and booking cannot disagree about a slot except through concurrent writes. Each slot is:

```json
{ "start_at": "...", "end_at": "...", "available_technicians": 2, "available_bays": 1 }
```

A closed day, or a day where the duration is longer than the open hours, returns an empty list and `200`. The response also carries `dealership_timezone` and `slot_minutes` so a client can interpret the list without a second call.

The result reserves nothing.

## 9. HTTP contract

Base path `/v1`. Bodies are JSON. `api/openapi.yaml` is hand-written and is the contract. Integration tests reject any response that does not match it.

| Request | Success |
|---|---|
| `POST /v1/appointments` | `201` with `Location: /v1/appointments/{id}`; `200` and `Idempotent-Replayed: true` on replay |
| `GET /v1/appointments/{id}` | `200` |
| `GET /v1/appointments?dealership_id&date[&status]` | `200`. Appointments whose `start_at` falls on the dealership-local date, ordered by `start_at`. `status` filters to `confirmed` or `cancelled`; omitting it returns both. |
| `POST /v1/appointments/{id}/cancel` | `200`. Cancelling an already-cancelled appointment returns it unchanged. |
| `GET /v1/availability?dealership_id&service_type_id&date` | `200` |
| `GET /healthz` | `200` when the process is up |
| `GET /readyz` | `200` when the database answers `SELECT 1`, otherwise `503` |
| `GET /metrics` | Prometheus text |
| `GET /openapi.yaml` | the spec, served from the same embedded bytes the tests validate against. The API sends no CORS headers, so a browser-hosted Swagger UI can render the file but cannot "try it out" against the server; the README shows how to run Swagger UI locally. |

The list endpoint has no pagination. The query reads at most 1001 rows. Up to 1000 are returned, and the response includes `"truncated": true` when a 1001st row exists, otherwise `"truncated": false`. A single dealership day should never reach this. The flag exists so a client can detect it instead of silently missing rows.

### Booking request

```json
{
  "dealership_id": "uuid",
  "customer_id": "uuid",
  "vehicle_id": "uuid",
  "service_type_id": "uuid",
  "start_at": "2026-12-01T09:00:00+07:00",
  "preferred_technician_id": "uuid",
  "notes": "at most 1000 characters"
}
```

`preferred_technician_id` and `notes` are optional. `start_at` must be RFC 3339 and must include a numeric offset or `Z`. A time with no offset is `400`, not guessed. Unknown JSON fields are `400`. The body limit is 1 MB.

### Appointment response

```json
{
  "id": "uuid",
  "status": "confirmed",
  "dealership_id": "uuid",
  "customer_id": "uuid",
  "vehicle_id": "uuid",
  "service_type": { "id": "uuid", "code": "OIL_CHANGE", "duration_minutes": 60 },
  "technician": { "id": "uuid", "name": "Ari Nguyen" },
  "service_bay": { "id": "uuid", "name": "Bay 2" },
  "start_at": "2026-12-01T09:00:00+07:00",
  "end_at": "2026-12-01T10:00:00+07:00",
  "notes": null,
  "created_at": "2026-11-29T16:00:00Z",
  "cancelled_at": null
}
```

`start_at` and `end_at` are rendered with the dealership's offset. `created_at` and `cancelled_at` are UTC. `bay_released_at` is not in the response.

`GET /v1/appointments` returns `{ "appointments": [ ... ], "truncated": false }` with each element shaped as above. `GET /v1/availability` returns `{ "dealership_timezone": "Asia/Bangkok", "slot_minutes": 15, "slots": [ ... ] }` using the slot shape in section 8.

### Errors

`Content-Type: application/problem+json`, following RFC 9457.

```json
{
  "type": "https://errors.scheduler.local/bay-unavailable",
  "title": "Service bay unavailable",
  "status": 409,
  "code": "BAY_UNAVAILABLE",
  "detail": "All compatible bays are booked for 2026-12-01T09:00:00+07:00.",
  "request_id": "uuid",
  "errors": [{ "field": "start_at", "message": "must include a timezone offset" }],
  "suggestions": [{ "start_at": "...", "end_at": "..." }]
}
```

`errors` appears only on `400`. `suggestions` appears only on the 409 codes listed in section 6. `type` is a stable URI per code and is not fetched.

| Status | Codes |
|---|---|
| 400 | `INVALID_REQUEST` |
| 404 | `NOT_FOUND` |
| 422 | `START_IN_PAST`, `OUTSIDE_OPENING_HOURS`, `VEHICLE_NOT_OWNED_BY_CUSTOMER`, `IDEMPOTENCY_KEY_REUSED`, `NO_QUALIFIED_TECHNICIAN`, `TECHNICIAN_NOT_QUALIFIED`, `NO_COMPATIBLE_BAY` |
| 409 | `TECHNICIAN_UNAVAILABLE`, `BAY_UNAVAILABLE`, `VEHICLE_ALREADY_BOOKED`, `CONFLICT_RETRY_EXHAUSTED` |
| 503 | `UNAVAILABLE` (database unreachable or request deadline exceeded) |
| 500 | `INTERNAL` |

A 500 body is a fixed message. It never includes a stack trace, SQL text, or a driver error. The detail goes to the log with the `request_id`.

### Hardening

- Read header timeout 5s, read timeout 10s, write timeout 10s, idle timeout 60s.
- Each request carries a 5s context deadline.
- Each request transaction runs `SET LOCAL statement_timeout = '4s'`, below the request deadline, so a slow query returns an error the handler can map to 503. The timeout is not set on the pool: startup migrations and `readyz` are not request transactions and must not inherit it.
- Shutdown stops accepting, then waits up to `SHUTDOWN_TIMEOUT` (default 10s) for in-flight requests.

### Configuration

| Variable | Required | Default |
|---|---|---|
| `DATABASE_URL` | yes | — |
| `HTTP_ADDR` | no | `:8080` |
| `LOG_LEVEL` | no | `info` |
| `SHUTDOWN_TIMEOUT` | no | `10s` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | no | empty, tracing disabled |
| `OTEL_SERVICE_NAME` | no | `scheduler` |

## 10. Observability

**Logs.** `slog` JSON, one line per request: `request_id` (from `X-Request-ID` when present and at most 128 characters, otherwise generated), `trace_id`, route pattern, method, status, duration, and the outcome `code`. The route pattern is logged, not the path, so appointment IDs do not multiply series or log lines. Logs contain no names, email addresses, phone numbers, or VINs.

**Metrics**, exposed at `/metrics`:

- `http_requests_total{route, method, status}` and `http_request_duration_seconds{route}`.
- `booking_outcomes_total{code}`, counting both success and every rejection code.
- `booking_constraint_conflicts_total{constraint}` with `constraint` one of `technician`, `bay`, `vehicle`. A rising rate means requests are racing.
- `booking_attempts` histogram, the number of candidate pairs tried per booking.
- `availability_duration_seconds`.
- pgx pool stats: acquired connections, idle connections, and waits.

No metric has a dealership label. Cardinality stays constant as dealerships are added.

**Tracing.** OpenTelemetry spans for the HTTP request (named by route pattern, or `unmatched`), `scheduling.Book`, each insert attempt as a child `scheduling.insert_attempt` span (a conflict is a span event naming the constraint), `scheduling.Availability`, and database queries. Export is OTLP over HTTP. With the endpoint unset, the provider uses a no-op exporter. Jaeger 2.x serves its query API at `/api/v3/...`; the legacy `/api/traces` path returns 404.

**Suggested alerts**, documented rather than deployed: 5xx rate over 1% for five minutes, booking p99 over 500ms, constraint-conflict rate over 5 per second, and pool wait time over 100ms.

## 11. Testing

Tests are written before the code they cover.

**Unit tests** in `internal/scheduling`, no database, table-driven:

- Opening hours: fits, crosses into the next local day, ends exactly at close, closed day, buffer past closing (allowed), a window crossing the spring-forward gap, and a start time inside the repeated fall-back hour.
- Shifts: covered by one shift, covered only by two touching shifts merged, falls in a gap between two shifts, no shift that day.
- Time off: overlaps, and ends exactly when the appointment starts (allowed, because ranges are half-open).
- Ranking: fewer booked minutes wins; equal minutes break toward the smaller `id`; only the part of an appointment on D counts.
- Precedence: each code in section 6 is produced by a request that also violates every later step, proving the step order is the precedence order.
- Availability: slot grid, closed day, duration longer than the day, starts at or before `now` dropped, a buffer from an earlier appointment blocking the first slots.

The insert loop is unit-tested against an in-memory `Store` that returns scripted conflicts. It covers pointer advancement on technician and bay conflicts, a vehicle conflict stopping the loop, list exhaustion, the 10-attempt cap, and the step 9 recheck. That fake proves the loop logic only. It is not evidence that overlaps are prevented.

**Integration tests** run against PostgreSQL 16, one testcontainers container per test package started in `TestMain`, or `TEST_DATABASE_URL` when set. Tables are truncated between tests, and integration tests within a package do not run in parallel.

- In `internal/store`:
  - Each exclusion constraint rejects an overlap and allows a back-to-back booking. The bay constraint includes the buffer; the technician and vehicle constraints do not.
  - Cancelling releases the technician, the bay, and the vehicle.
  - Conflicts are mapped to the right typed conflict by constraint name.
- In `internal/scheduling`, as the external test package `scheduling_test`, using the real store:
  - Concurrency with 50 goroutines, one slot, and 50 distinct customers and vehicles. With one technician and one bay, exactly one booking succeeds and 49 return a 409 code, with no other error. With three technicians and three bays, exactly three succeed.
  - Two concurrent requests with one key produce one row, one `201`, and one `200` replay with the same appointment id.
  - A replay after the start time has passed, with the clock advanced, still returns the stored appointment.
  - Forced race: the race-retry path is triggered deterministically through a `beforeInsert` hook that runs after candidates are chosen and before the insert. The hook is an unexported field, nil in production. `export_test.go` in package `scheduling` exposes a setter that only test code in the same directory can use. The test lives in `scheduling_test` because a test in package `scheduling` importing `store` would be an import cycle.
  - Consistency: every slot returned by availability for a seeded fixture day can be booked, and a start time that availability omits is rejected.

**HTTP tests** in `internal/httpapi`:
- Handler tests use a stub `Service` to produce every error code. They check the status, the problem body, and validity against `api/openapi.yaml`.
- A smaller end-to-end set runs real handlers over the real store and checks the happy path of each route against the spec.

`make test` runs `go test ./... -race`. `make test-unit` adds `-short`, which skips every database test, so it needs no Docker. `make lint` runs `go vet` and golangci-lint. `.github/workflows/ci.yml` runs tests, lint, and a Docker build on push.

A tracing unit test installs an in-memory span recorder and asserts that each insert attempt is a child span of `scheduling.Book` and that a lost race appears as an `insert_conflict` event.

## 12. Repository layout

```
cmd/api/main.go
internal/config/
internal/httpapi/
internal/scheduling/
internal/store/
internal/testdb/            test-only database harness and fixtures
internal/observability/
migrations/                 goose SQL, embedded
seed/seed.sql
api/openapi.yaml            embedded by api/embed.go
scripts/demo.sh
requests.http
docs/system-design.md       assessment deliverable, derived from this spec
docs/superpowers/specs/2026-11-29-unified-service-scheduler-design.md
Dockerfile                  multi-stage, distroless, non-root
.dockerignore
compose.yaml                API host port is ${API_PORT:-8080}; postgres on 5433
Makefile
README.md
.github/workflows/ci.yml
.golangci.yml
deploy/prometheus.yml       scrape config for the observability profile
```

`docs/system-design.md` is the assessment's System Design Document: architecture diagram, component roles, data flow, technology justifications, observability, and a section on how generative AI was used during design. `README.md` covers build, run, test, the seed data, and the AI Collaboration Narrative. Both are written from this spec and from the record of the AI session, not invented after the fact.

`scripts/demo.sh` checks readiness, lists availability, books, repeats the booking with the same idempotency key, books a conflicting slot and prints the 409, cancels, and books the freed slot.

## 13. Version control

The workspace is not a git repository. Repository setup is intentionally out of scope for this spec, per the user's instruction to ignore git. The assessment deliverable requires a repository; creating one is a separate step the user has not asked for.
