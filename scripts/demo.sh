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
