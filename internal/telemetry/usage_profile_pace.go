package telemetry

import (
	"math"
	"time"
)

// WeightedTimeLeft returns the fraction (0..1) of the window's expected usage that
// is still ahead of now, given a window of windowHours ending at resetAt. With a
// flat profile it equals the linear time-left fraction.
func (p UsageProfile) WeightedTimeLeft(resetAt time.Time, windowHours float64, now time.Time) (float64, bool) {
	if windowHours <= 0 || resetAt.IsZero() {
		return 0, false
	}
	loc, err := time.LoadLocation(p.Timezone)
	if err != nil {
		return 0, false
	}
	start := resetAt.Add(-time.Duration(windowHours * float64(time.Hour)))
	total := p.integrate(start, resetAt, loc)
	if total <= 0 {
		return 0, false
	}
	if !now.After(start) {
		return 1, true
	}
	if !now.Before(resetAt) {
		return 0, true
	}
	return math.Max(0, math.Min(1, p.integrate(now, resetAt, loc)/total)), true
}

// integrate sums weight x hours over [from, to), stepping across hour boundaries
// in the profile timezone (partial hours are weighted by their length).
func (p UsageProfile) integrate(from, to time.Time, loc *time.Location) float64 {
	var sum float64
	for t := from; t.Before(to); {
		l := t.In(loc)
		next := time.Date(l.Year(), l.Month(), l.Day(), l.Hour(), 0, 0, 0, loc).Add(time.Hour)
		if next.After(to) {
			next = to
		}
		sum += p.Weights[l.Weekday()][l.Hour()] * next.Sub(t).Hours()
		t = next
	}
	return sum
}
