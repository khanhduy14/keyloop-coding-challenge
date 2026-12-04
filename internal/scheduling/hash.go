package scheduling

import (
	"crypto/sha256"
	"strconv"
	"strings"
)

// RequestHash fingerprints the fields that define a booking so a reused
// Idempotency-Key with a different body can be detected. start_at is hashed as
// Unix nanoseconds so the same instant written with different offsets matches.
// Notes is last, so a newline inside it cannot shift another field.
func RequestHash(r BookingRequest) []byte {
	pref := ""
	if r.PreferredTechnicianID != nil {
		pref = r.PreferredTechnicianID.String()
	}
	notes := ""
	if r.Notes != nil {
		notes = *r.Notes
	}
	canonical := strings.Join([]string{
		r.DealershipID.String(),
		r.CustomerID.String(),
		r.VehicleID.String(),
		r.ServiceTypeID.String(),
		strconv.FormatInt(r.StartAt.UnixNano(), 10),
		pref,
		notes,
	}, "\n")
	sum := sha256.Sum256([]byte(canonical))
	return sum[:]
}
