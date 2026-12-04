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
