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
