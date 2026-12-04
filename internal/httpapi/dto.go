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
