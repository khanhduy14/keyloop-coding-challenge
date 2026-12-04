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
		// The layout requires an offset or Z, so a bare local time fails
		// here instead of being guessed. An optional fractional second is
		// accepted (time.Parse allows one after the seconds field even for
		// time.RFC3339; Nano only makes that explicit).
		t, err := time.Parse(time.RFC3339Nano, *body.StartAt)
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
