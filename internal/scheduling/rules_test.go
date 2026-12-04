package scheduling

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestParseDate(t *testing.T) {
	d, err := ParseDate("2026-12-01")
	if err != nil || d != (Date{2026, time.December, 1}) {
		t.Fatalf("got %v, %v", d, err)
	}
	for _, bad := range []string{"2026-02-30", "01/12/2026", ""} {
		if _, err := ParseDate(bad); err == nil {
			t.Errorf("ParseDate(%q) accepted an invalid date", bad)
		}
	}
}

func TestDateBoundsOnDSTDay(t *testing.T) {
	ny := mustLoc(t, "America/New_York")
	// 2026-03-08 is the US spring-forward day: 23 hours long.
	b := Date{2026, time.March, 8}.Bounds(ny)
	if got := b.End.Sub(b.Start); got != 23*time.Hour {
		t.Fatalf("spring-forward day length = %v, want 23h", got)
	}
}

func TestWithinOpeningHours(t *testing.T) {
	day := baseDay(t)
	loc := day.Dealership.Location
	d := day.Date
	closed := day
	closed.Hours = nil
	midnight := day
	midnight.Hours = &OpeningHours{Open: hm(20, 0), Close: hm(24, 0)}

	cases := []struct {
		name string
		day  DaySnapshot
		w    Interval
		want bool
	}{
		{"fits", day, window(d, loc, 9, 0, 60), true},
		{"starts at open", day, window(d, loc, 8, 0, 60), true},
		{"ends exactly at close", day, window(d, loc, 17, 0, 60), true},
		{"ends after close", day, window(d, loc, 17, 30, 60), false},
		{"starts before open", day, window(d, loc, 7, 30, 60), false},
		{"closed day", closed, window(d, loc, 9, 0, 60), false},
		{"ends exactly at a 24:00 close", midnight, window(d, loc, 23, 0, 60), true},
		{"crosses into the next local day", midnight, window(d, loc, 23, 30, 60), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := withinOpeningHours(c.day, c.w); got != c.want {
				t.Fatalf("got %v, want %v", got, c.want)
			}
		})
	}
}

func TestWithinOpeningHoursAcrossDST(t *testing.T) {
	ny := mustLoc(t, "America/New_York")
	// Spring forward 2026-03-08: 02:00 EST jumps to 03:00 EDT, so a 120-minute
	// job from 01:30 EST ends at 04:30 EDT (3h of wall time for 2h of real time).
	spring := Date{2026, time.March, 8}
	springStart := time.Date(2026, 3, 8, 6, 30, 0, 0, time.UTC)
	// Fall back 2026-11-01: 01:00-02:00 happens twice. The client's offset picks
	// the occurrence: the first 01:30 is EDT (-04:00), the second EST (-05:00).
	fall := Date{2026, time.November, 1}
	firstHalfPastOne := time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC)
	secondHalfPastOne := time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC)

	cases := []struct {
		name     string
		date     Date
		closeAt  ClockTime
		start    time.Time
		minutes  int
		wantWall string // the window on the local wall clock, guarding the setup
		want     bool
	}{
		{"crosses the spring-forward gap", spring, hm(6, 0), springStart, 120, "01:30 EST-04:30 EDT", true},
		// A wall-clock check computes 01:30 + 2h = 03:30 and wrongly accepts this.
		{"spring-forward window ends after close", spring, hm(4, 0), springStart, 120, "01:30 EST-04:30 EDT", false},
		{"spring-forward window ends exactly at close", spring, hm(4, 30), springStart, 120, "01:30 EST-04:30 EDT", true},
		{"inside the repeated fall-back hour", fall, hm(6, 0), secondHalfPastOne, 60, "01:30 EST-02:30 EST", true},
		// One real hour, but a wall-clock check computes 01:30 + 1h = 02:30 and
		// wrongly rejects it as ending after the 02:00 close.
		{"spans both fall-back 01:30s before a 02:00 close", fall, hm(2, 0), firstHalfPastOne, 60, "01:30 EDT-01:30 EST", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			day := baseDay(t)
			day.Dealership.Location = ny
			day.Date = c.date
			day.Hours = &OpeningHours{Open: hm(0, 0), Close: c.closeAt}
			w := Interval{Start: c.start, End: c.start.Add(time.Duration(c.minutes) * time.Minute)}
			if got := w.Start.In(ny).Format("15:04 MST") + "-" + w.End.In(ny).Format("15:04 MST"); got != c.wantWall {
				t.Fatalf("test setup: wall window = %s, want %s", got, c.wantWall)
			}
			if got := withinOpeningHours(day, w); got != c.want {
				t.Fatalf("got %v, want %v", got, c.want)
			}
		})
	}
}

func TestShiftCoverage(t *testing.T) {
	day := baseDay(t)
	loc, d := day.Dealership.Location, day.Date
	split := []Shift{{Start: hm(8, 0), End: hm(12, 0)}, {Start: hm(13, 0), End: hm(18, 0)}}
	touching := []Shift{{Start: hm(12, 0), End: hm(16, 0)}, {Start: hm(8, 0), End: hm(12, 0)}}

	cases := []struct {
		name   string
		shifts []Shift
		w      Interval
		want   bool
	}{
		{"inside one shift", split, window(d, loc, 9, 0, 60), true},
		{"falls in the lunch gap", split, window(d, loc, 11, 30, 60), false},
		{"covered only by two touching shifts", touching, window(d, loc, 11, 30, 60), true},
		{"no shift that day", nil, window(d, loc, 9, 0, 60), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := coveredByShifts(d, loc, c.shifts, c.w); got != c.want {
				t.Fatalf("got %v, want %v", got, c.want)
			}
		})
	}
}

func TestFreeTechnicians(t *testing.T) {
	day := baseDay(t)
	loc, d := day.Dealership.Location, day.Date
	w := window(d, loc, 10, 0, 60)

	onLeave := TechnicianDay{ID: idN(1), Shifts: fullShift(), TimeOff: []Interval{window(d, loc, 10, 30, 30)}}
	leaveEndsAtStart := TechnicianDay{ID: idN(2), Shifts: fullShift(), TimeOff: []Interval{window(d, loc, 9, 0, 60)}}
	booked := TechnicianDay{ID: idN(3), Shifts: fullShift(), Bookings: []Booking{{Start: at(d, loc, 10, 30), End: at(d, loc, 11, 30), BlockedUntil: at(d, loc, 11, 45)}}}
	idle := TechnicianDay{ID: idN(4), Shifts: fullShift()}
	// The bay buffer after a job is cleanup time for the bay, not the
	// technician, so they are free again from the job's End.
	inBayBuffer := TechnicianDay{ID: idN(5), Shifts: fullShift(), Bookings: []Booking{{Start: at(d, loc, 9, 0), End: at(d, loc, 10, 0), BlockedUntil: at(d, loc, 10, 15)}}}
	day.Technicians = []TechnicianDay{onLeave, leaveEndsAtStart, booked, idle, inBayBuffer}

	got := freeTechnicians(day, w, nil)
	want := []uuid.UUID{idN(2), idN(4), idN(5)}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}

	only := idN(4)
	if got := freeTechnicians(day, w, &only); len(got) != 1 || got[0] != only {
		t.Fatalf("preferred filter: got %v", got)
	}
	busyOnly := idN(3)
	if got := freeTechnicians(day, w, &busyOnly); len(got) != 0 {
		t.Fatalf("busy preferred technician returned: %v", got)
	}
}

func TestRankingPrefersLeastBookedThenID(t *testing.T) {
	day := baseDay(t)
	loc, d := day.Dealership.Location, day.Date
	w := window(d, loc, 15, 0, 60)
	twoHours := []Booking{{Start: at(d, loc, 8, 0), End: at(d, loc, 10, 0), BlockedUntil: at(d, loc, 10, 15)}}
	// A 3h booking from the previous day; only 1h falls on d. Clipped, tech 3
	// (1h) ranks ahead of tech 9 (2h); unclipped (3h) it would rank last.
	spillover := []Booking{{Start: at(d, loc, -2, 0), End: at(d, loc, 1, 0), BlockedUntil: at(d, loc, 1, 15)}}
	day.Technicians = []TechnicianDay{
		{ID: idN(9), Shifts: fullShift(), Bookings: twoHours},
		{ID: idN(7), Shifts: fullShift()},
		{ID: idN(5), Shifts: fullShift()},
		{ID: idN(3), Shifts: fullShift(), Bookings: spillover},
	}
	got := freeTechnicians(day, w, nil)
	want := []uuid.UUID{idN(5), idN(7), idN(3), idN(9)}
	if len(got) != len(want) {
		t.Fatalf("rank = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("rank = %v, want %v", got, want)
		}
	}
}

func TestFreeBaysIncludeBuffer(t *testing.T) {
	day := baseDay(t)
	loc, d := day.Dealership.Location, day.Date
	// Previous job ends 10:00 but the bay is blocked until 10:15.
	prev := Booking{Start: at(d, loc, 9, 0), End: at(d, loc, 10, 0), BlockedUntil: at(d, loc, 10, 15)}
	day.Bays = []BayDay{{ID: idN(1), Bookings: []Booking{prev}}}

	w := window(d, loc, 10, 0, 60)
	if got := freeBays(day, w, w.End.Add(15*time.Minute)); len(got) != 0 {
		t.Fatalf("bay offered during cleanup buffer: %v", got)
	}
	w = window(d, loc, 10, 15, 60)
	if got := freeBays(day, w, w.End.Add(15*time.Minute)); len(got) != 1 {
		t.Fatalf("bay not offered once buffer ends: %v", got)
	}
	// Our own buffer must not run into the next booking.
	next := Booking{Start: at(d, loc, 12, 0), End: at(d, loc, 13, 0), BlockedUntil: at(d, loc, 13, 15)}
	day.Bays = []BayDay{{ID: idN(1), Bookings: []Booking{next}}}
	w = window(d, loc, 10, 50, 60)
	if got := freeBays(day, w, w.End.Add(15*time.Minute)); len(got) != 0 {
		t.Fatalf("bay offered although our buffer overlaps the next job: %v", got)
	}
}

func TestComputeSlots(t *testing.T) {
	day := baseDay(t)
	loc, d := day.Dealership.Location, day.Date
	day.Hours = &OpeningHours{Open: hm(8, 0), Close: hm(10, 0)}
	day.Technicians = []TechnicianDay{{ID: idN(1), Shifts: fullShift()}}
	// An earlier job's buffer runs to 08:20, blocking the 08:00 and 08:15 starts.
	day.Bays = []BayDay{{ID: idN(2), Bookings: []Booking{{Start: at(d, loc, 7, 0), End: at(d, loc, 8, 5), BlockedUntil: at(d, loc, 8, 20)}}}}
	now := at(d, loc, 0, 0)

	got := computeSlots(day, now)
	var starts []string
	for _, s := range got {
		starts = append(starts, s.Start.In(loc).Format("15:04"))
	}
	want := []string{"08:30", "08:45", "09:00"}
	if len(starts) != len(want) {
		t.Fatalf("slots = %v, want %v", starts, want)
	}
	for i := range want {
		if starts[i] != want[i] {
			t.Fatalf("slots = %v, want %v", starts, want)
		}
	}

	if got := computeSlots(day, at(d, loc, 8, 45)); len(got) != 1 || got[0].Start.In(loc).Format("15:04") != "09:00" {
		t.Fatalf("slots at or before now not dropped: %v", got)
	}
	closed := day
	closed.Hours = nil
	if got := computeSlots(closed, now); len(got) != 0 {
		t.Fatalf("closed day produced slots: %v", got)
	}
	long := day
	long.ServiceType.DurationMinutes = 180
	if got := computeSlots(long, now); len(got) != 0 {
		t.Fatalf("service longer than the day produced slots: %v", got)
	}
}

// The grid must step in elapsed time from the opening instant. Stepping the
// wall clock instead revisits instants on a spring-forward day (Go resolves
// the missing 02:xx wall times to instants already on the grid) and skips the
// second pass through a fall-back hour.
func TestComputeSlotsOnDSTDays(t *testing.T) {
	ny := mustLoc(t, "America/New_York")
	cases := []struct {
		name  string
		date  Date
		hours OpeningHours
		want  []string
	}{
		{
			"spring forward", Date{2026, time.March, 8}, OpeningHours{Open: hm(1, 30), Close: hm(4, 0)},
			[]string{"01:30 EST", "01:45 EST", "03:00 EDT", "03:15 EDT", "03:30 EDT", "03:45 EDT"},
		},
		{
			"fall back", Date{2026, time.November, 1}, OpeningHours{Open: hm(1, 0), Close: hm(2, 0)},
			[]string{"01:00 EDT", "01:15 EDT", "01:30 EDT", "01:45 EDT", "01:00 EST", "01:15 EST", "01:30 EST", "01:45 EST"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			day := baseDay(t)
			day.Dealership.Location = ny
			day.Date = c.date
			day.Hours = &c.hours
			day.ServiceType.DurationMinutes = 15
			day.Technicians = []TechnicianDay{{ID: idN(1), Shifts: []Shift{{Start: hm(0, 0), End: hm(24, 0)}}}}
			day.Bays = []BayDay{{ID: idN(2)}}

			var starts []string
			for _, s := range computeSlots(day, c.date.Bounds(ny).Start) {
				starts = append(starts, s.Start.In(ny).Format("15:04 MST"))
			}
			if len(starts) != len(c.want) {
				t.Fatalf("slots = %v, want %v", starts, c.want)
			}
			for i := range c.want {
				if starts[i] != c.want[i] {
					t.Fatalf("slots = %v, want %v", starts, c.want)
				}
			}
		})
	}
}

func TestNearestSlots(t *testing.T) {
	base := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	mk := func(min int) Slot { return Slot{Start: base.Add(time.Duration(min) * time.Minute)} }
	slots := []Slot{mk(-60), mk(-15), mk(15), mk(30), mk(120)}
	got := nearestSlots(slots, base, 3)
	want := []time.Time{mk(-15).Start, mk(15).Start, mk(30).Start}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if !got[i].Start.Equal(want[i]) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

func TestRequestHash(t *testing.T) {
	bkk := mustLoc(t, "Asia/Bangkok")
	start := time.Date(2026, 12, 1, 9, 0, 0, 0, bkk)
	r := BookingRequest{DealershipID: idN(1), CustomerID: idN(2), VehicleID: idN(3), ServiceTypeID: idN(4), StartAt: start}
	sameInstantUTC := r
	sameInstantUTC.StartAt = start.UTC()
	if string(RequestHash(r)) != string(RequestHash(sameInstantUTC)) {
		t.Fatal("same instant with a different offset hashed differently")
	}
	empty := ""
	withEmptyNotes := r
	withEmptyNotes.Notes = &empty
	if string(RequestHash(r)) != string(RequestHash(withEmptyNotes)) {
		t.Fatal("absent and empty notes hashed differently")
	}

	// Each row changes exactly one hashed field, so a field dropped from the
	// canonical form cannot hide behind another one that still differs.
	pref := idN(20)
	notes := "customer waits on site"
	changes := []struct {
		name string
		edit func(*BookingRequest)
	}{
		{"dealership_id", func(b *BookingRequest) { b.DealershipID = idN(11) }},
		{"customer_id", func(b *BookingRequest) { b.CustomerID = idN(12) }},
		{"vehicle_id", func(b *BookingRequest) { b.VehicleID = idN(13) }},
		{"service_type_id", func(b *BookingRequest) { b.ServiceTypeID = idN(14) }},
		{"start_at", func(b *BookingRequest) { b.StartAt = start.Add(time.Minute) }},
		{"preferred_technician_id", func(b *BookingRequest) { b.PreferredTechnicianID = &pref }},
		{"notes", func(b *BookingRequest) { b.Notes = &notes }},
	}
	for _, c := range changes {
		t.Run(c.name, func(t *testing.T) {
			changed := r
			c.edit(&changed)
			if string(RequestHash(r)) == string(RequestHash(changed)) {
				t.Fatalf("changing %s did not change the hash", c.name)
			}
		})
	}
}
