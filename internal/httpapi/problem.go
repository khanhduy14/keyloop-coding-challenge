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
