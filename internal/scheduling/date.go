package scheduling

import (
	"fmt"
	"time"
)

// Date is a calendar date with no time or zone. Opening hours and shifts are
// interpreted on a Date in the dealership's location.
type Date struct {
	Year  int
	Month time.Month
	Day   int
}

// ParseDate parses YYYY-MM-DD and rejects impossible dates such as 2026-02-30.
func ParseDate(s string) (Date, error) {
	t, err := time.Parse(time.DateOnly, s)
	if err != nil {
		return Date{}, fmt.Errorf("date %q: must be YYYY-MM-DD", s)
	}
	return Date{Year: t.Year(), Month: t.Month(), Day: t.Day()}, nil
}

// DateOf returns the local calendar date of t in loc.
func DateOf(t time.Time, loc *time.Location) Date {
	y, m, d := t.In(loc).Date()
	return Date{Year: y, Month: m, Day: d}
}

func (d Date) String() string {
	return fmt.Sprintf("%04d-%02d-%02d", d.Year, d.Month, d.Day)
}

// Weekday uses Go's numbering, 0 = Sunday, which the schema also uses.
func (d Date) Weekday() time.Weekday {
	return time.Date(d.Year, d.Month, d.Day, 12, 0, 0, 0, time.UTC).Weekday()
}

// At returns the instant at wall-clock c on d in loc. Minutes beyond 23:59
// normalise forward, so At(loc, 1440) is the next local midnight. On a DST
// transition day Go resolves a skipped or repeated wall time to one valid
// instant; booking compares instants, so the result stays consistent.
func (d Date) At(loc *time.Location, c ClockTime) time.Time {
	return time.Date(d.Year, d.Month, d.Day, 0, int(c), 0, 0, loc)
}

// Bounds is the local day [midnight, next midnight) as instants. On a DST day
// it is 23 or 25 hours long.
func (d Date) Bounds(loc *time.Location) Interval {
	start := time.Date(d.Year, d.Month, d.Day, 0, 0, 0, 0, loc)
	end := time.Date(d.Year, d.Month, d.Day+1, 0, 0, 0, 0, loc)
	return Interval{Start: start, End: end}
}
