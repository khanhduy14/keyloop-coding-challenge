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
  "start_at": "2027-01-15T10:00:00+07:00",
  "preferred_technician_id": "eeeeeeee-0000-4000-8000-000000000002",
  "notes": "optional, at most 1000 characters"
}
```

`start_at` must carry an offset and be in the future; the end time is
computed from the service type. The server assigns the technician (the preferred one if given and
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

| Package                                     | What the tests prove                                                                                                                                                                                                                                                                                           |
| ------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `internal/scheduling` (unit)                | Opening hours across DST, shift unions, time off, ranking, buffer, slot grid, request hash, error precedence for every code, the insert pointer walk and its 10-attempt cap, idempotency including the same-key race, trace spans per insert attempt. Uses an in-memory store, which proves control flow only. |
| `internal/scheduling` (integration)         | 50 concurrent bookings for 1 and for 3 technician/bay pairs produce **exactly** 1 and 3 appointments; 10 concurrent same-key requests produce one appointment and 9 replays; a forced race between candidate selection and insert is retried; every slot availability offers can be booked.                    |
| `internal/store`                            | Each exclusion constraint rejects overlap and allows back-to-back; the bay buffer; cancel releases all resources; idempotency key uniqueness; day loading; listing; not-found mapping.                                                                                                                         |
| `internal/httpapi`                          | Every error code's status and body; strict decoding; panic → 500; access log and metrics; **every response validated against** `api/openapi.yaml`; one end-to-end lifecycle over the real database.                                                                                                            |
| `internal/config`, `internal/observability` | Defaults, validation, metric exposition, JSON logs.                                                                                                                                                                                                                                                            |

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

I used an AI assistant in Cursor with a fixed workflow: spec → spec review →
prototype → plan → implementation. The AI supplied options, code, and
reviews. I made the decisions and required evidence for every claim.

**What I decided.** The scope (backend, Go + PostgreSQL), the booking
constraints, and the concurrency design. Of three options the AI proposed, I
chose PostgreSQL exclusion constraints, so the database, not the application,
guarantees there is no double-booking.

**Where the AI was wrong.** It claimed exclusion constraints needed no locks.
A 50-request concurrency test on the prototype disproved that: **1 success,
5 deadlocks, 44 timeouts**. Adding ordered row locks gave **3 successes and
47 clean 409s**. Spec reviews also caught idempotency, DST, and timezone bugs
before any code existed, and running the real stack caught drift between the
spec and the code that unit tests had missed.

**How quality was ensured.**

- Each of the 12 tasks was written by one AI subagent and reviewed against
  the spec by a separate one. Six failed their first review and were fixed.
  The AI could fix tests on its own; production changes needed my approval.
- Tests were shown to catch bugs by breaking the code on purpose. For
  example, removing the row locks makes the concurrency test fail.
- Concurrency is tested against real PostgreSQL with `-race`, and every HTTP
  response in the tests is validated against the OpenAPI contract.
- CI runs `go vet`, golangci-lint, and the full test suite on every push.

**What I would not delegate.** The scope, where the correctness guarantee
lives, and the bar: no claim without a test or a measured run behind it.
