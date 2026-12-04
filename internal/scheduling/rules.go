package scheduling

import (
	"bytes"
	"slices"
	"time"

	"github.com/google/uuid"
)

// withinOpeningHours applies booking step 3. It compares instants, not wall
// clocks, so a window crossing a DST change and a window ending at a 24:00
// close both work. The cleanup buffer is deliberately not checked.
func withinOpeningHours(day DaySnapshot, w Interval) bool {
	if day.Hours == nil {
		return false
	}
	loc := day.Dealership.Location
	open := Interval{Start: day.Date.At(loc, day.Hours.Open), End: day.Date.At(loc, day.Hours.Close)}
	return open.Contains(w)
}

// shiftCoverage merges a technician's shifts on date d into disjoint instants.
// Touching or overlapping shifts merge, so 08:00-12:00 plus 12:00-16:00 covers
// a window from 11:30 to 12:30.
func shiftCoverage(d Date, loc *time.Location, shifts []Shift) []Interval {
	ivs := make([]Interval, 0, len(shifts))
	for _, s := range shifts {
		ivs = append(ivs, Interval{Start: d.At(loc, s.Start), End: d.At(loc, s.End)})
	}
	slices.SortFunc(ivs, func(a, b Interval) int { return a.Start.Compare(b.Start) })
	var merged []Interval
	for _, iv := range ivs {
		if n := len(merged); n > 0 && !iv.Start.After(merged[n-1].End) {
			if iv.End.After(merged[n-1].End) {
				merged[n-1].End = iv.End
			}
			continue
		}
		merged = append(merged, iv)
	}
	return merged
}

func coveredByShifts(d Date, loc *time.Location, shifts []Shift, w Interval) bool {
	for _, iv := range shiftCoverage(d, loc, shifts) {
		if iv.Contains(w) {
			return true
		}
	}
	return false
}

func anyOverlap(ivs []Interval, w Interval) bool {
	for _, iv := range ivs {
		if iv.Overlaps(w) {
			return true
		}
	}
	return false
}

// bookedOn sums the part of each booking's working window [Start, End) that
// falls on the local day. The bay buffer is not counted as work.
func bookedOn(day Interval, bookings []Booking) time.Duration {
	var total time.Duration
	for _, b := range bookings {
		start, end := b.Start, b.End
		if start.Before(day.Start) {
			start = day.Start
		}
		if end.After(day.End) {
			end = day.End
		}
		if end.After(start) {
			total += end.Sub(start)
		}
	}
	return total
}

type ranked struct {
	id     uuid.UUID
	booked time.Duration
}

// rank orders by least booked time on the day, then by id so equal loads give
// the same answer on every run and every replica.
func rank(rs []ranked) []uuid.UUID {
	slices.SortFunc(rs, func(a, b ranked) int {
		if a.booked != b.booked {
			if a.booked < b.booked {
				return -1
			}
			return 1
		}
		return bytes.Compare(a.id[:], b.id[:])
	})
	ids := make([]uuid.UUID, len(rs))
	for i, r := range rs {
		ids[i] = r.id
	}
	return ids
}

// freeTechnicians applies booking step 6 and returns ranked ids. When only is
// set, it is the sole candidate considered.
func freeTechnicians(day DaySnapshot, w Interval, only *uuid.UUID) []uuid.UUID {
	loc := day.Dealership.Location
	dayBounds := day.Date.Bounds(loc)
	var rs []ranked
	for _, t := range day.Technicians {
		if only != nil && t.ID != *only {
			continue
		}
		if !coveredByShifts(day.Date, loc, t.Shifts, w) || anyOverlap(t.TimeOff, w) {
			continue
		}
		busy := false
		for _, b := range t.Bookings {
			if (Interval{Start: b.Start, End: b.End}).Overlaps(w) {
				busy = true
				break
			}
		}
		if !busy {
			rs = append(rs, ranked{id: t.ID, booked: bookedOn(dayBounds, t.Bookings)})
		}
	}
	return rank(rs)
}

// freeBays applies booking step 7. The bay must be free until blockedUntil,
// which is the requested end plus the cleanup buffer.
func freeBays(day DaySnapshot, w Interval, blockedUntil time.Time) []uuid.UUID {
	need := Interval{Start: w.Start, End: blockedUntil}
	dayBounds := day.Date.Bounds(day.Dealership.Location)
	var rs []ranked
	for _, b := range day.Bays {
		busy := false
		for _, bk := range b.Bookings {
			if (Interval{Start: bk.Start, End: bk.BlockedUntil}).Overlaps(need) {
				busy = true
				break
			}
		}
		if !busy {
			rs = append(rs, ranked{id: b.ID, booked: bookedOn(dayBounds, b.Bookings)})
		}
	}
	return rank(rs)
}

// SlotStep is the availability grid spacing.
const SlotStep = 15 * time.Minute

// computeSlots walks the grid from the opening instant in elapsed time, so a
// DST day yields correct instants, and evaluates each start with the same
// functions booking uses. Starts at or before now are dropped.
func computeSlots(day DaySnapshot, now time.Time) []Slot {
	if day.Hours == nil {
		return nil
	}
	loc := day.Dealership.Location
	open := day.Date.At(loc, day.Hours.Open)
	closeAt := day.Date.At(loc, day.Hours.Close)
	dur := time.Duration(day.ServiceType.DurationMinutes) * time.Minute
	buffer := time.Duration(day.Dealership.BayBufferMinutes) * time.Minute

	var slots []Slot
	for start := open; !start.Add(dur).After(closeAt); start = start.Add(SlotStep) {
		if !start.After(now) {
			continue
		}
		w := Interval{Start: start, End: start.Add(dur)}
		techs := freeTechnicians(day, w, nil)
		if len(techs) == 0 {
			continue
		}
		bays := freeBays(day, w, w.End.Add(buffer))
		if len(bays) == 0 {
			continue
		}
		slots = append(slots, Slot{Start: w.Start, End: w.End, AvailableTechnicians: len(techs), AvailableBays: len(bays)})
	}
	return slots
}

// nearestSlots returns up to n slots ordered by distance from target, ties
// broken by the earlier start.
func nearestSlots(slots []Slot, target time.Time, n int) []Slot {
	out := slices.Clone(slots)
	dist := func(s Slot) time.Duration {
		d := s.Start.Sub(target)
		if d < 0 {
			return -d
		}
		return d
	}
	slices.SortStableFunc(out, func(a, b Slot) int {
		if da, db := dist(a), dist(b); da != db {
			if da < db {
				return -1
			}
			return 1
		}
		return a.Start.Compare(b.Start)
	})
	if len(out) > n {
		out = out[:n]
	}
	return out
}
