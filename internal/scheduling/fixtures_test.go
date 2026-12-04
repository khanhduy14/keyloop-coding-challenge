package scheduling

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

// Shared builders for the unit tests in this package.

func mustLoc(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Fatalf("load %s: %v", name, err)
	}
	return loc
}

func hm(h, m int) ClockTime { return ClockTime(h*60 + m) }

// at builds an instant from a local wall clock on d.
func at(d Date, loc *time.Location, h, m int) time.Time {
	return time.Date(d.Year, d.Month, d.Day, h, m, 0, 0, loc)
}

func idN(n byte) uuid.UUID {
	var u uuid.UUID
	u[15] = n
	return u
}

// baseDay is a Bangkok dealership open 08:00-18:00 with a 15-minute buffer and
// a 60-minute service. Tests add technicians and bays as needed.
func baseDay(t *testing.T) DaySnapshot {
	loc := mustLoc(t, "Asia/Bangkok")
	return DaySnapshot{
		Dealership:  Dealership{ID: idN(200), Name: "Test", Location: loc, BayBufferMinutes: 15},
		ServiceType: ServiceType{ID: idN(201), Code: "OIL_CHANGE", DurationMinutes: 60, RequiredBayTypeID: idN(202)},
		Date:        Date{Year: 2026, Month: time.December, Day: 1},
		Hours:       &OpeningHours{Open: hm(8, 0), Close: hm(18, 0)},
	}
}

func fullShift() []Shift { return []Shift{{Start: hm(8, 0), End: hm(18, 0)}} }

func window(d Date, loc *time.Location, h, m, minutes int) Interval {
	s := at(d, loc, h, m)
	return Interval{Start: s, End: s.Add(time.Duration(minutes) * time.Minute)}
}
