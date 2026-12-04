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
