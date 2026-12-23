package auth

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/telemetry"
)

// Verdict kinds, most urgent first.
const (
	VerdictFloor   = "floor"   // at or under the reserve floor; routing skips it until reset
	VerdictAtRisk  = "at_risk" // current burn rate reaches the floor before reset
	VerdictUseNow  = "use_now" // usable quota will be forfeited at a near reset
	VerdictSaving  = "saving"  // on track to last until reset
	VerdictUnknown = "unknown" // no quota data yet
)

// Weekly quota is only called "use now" when its reset is this close; further out
// there is still time to spend it, and a 5-hour window refills too often to matter.
const verdictUseNowHorizon = 48 * time.Hour

// verdictUseNowMinForfeit is the projected forfeit (percentage points) worth calling out.
const verdictUseNowMinForfeit = 10.0

// QuotaWindowVerdict is the plain-language outcome for one quota window.
type QuotaWindowVerdict struct {
	Window             string     `json:"window"`
	Kind               string     `json:"kind"`
	Headline           string     `json:"headline"`
	RemainingPercent   float64    `json:"remaining_percent"`
	FloorPercent       float64    `json:"floor_percent"`
	ForfeitPercent     float64    `json:"forfeit_percent"`
	VelocityPctPerHour float64    `json:"velocity_pct_per_hour"`
	ETAToFloorSeconds  *int64     `json:"eta_to_floor_seconds,omitempty"`
	ResetAt            *time.Time `json:"reset_at,omitempty"`
}

// QuotaVerdict is the account-level verdict: the most urgent window wins.
type QuotaVerdict struct {
	Kind     string               `json:"kind"`
	Headline string               `json:"headline"`
	Window   string               `json:"window,omitempty"`
	Windows  []QuotaWindowVerdict `json:"windows,omitempty"`
}

var verdictRank = map[string]int{
	VerdictFloor:   4,
	VerdictAtRisk:  3,
	VerdictUseNow:  2,
	VerdictSaving:  1,
	VerdictUnknown: 0,
}

func isWeeklyWindow(window string) bool {
	w := strings.ToLower(window)
	return strings.Contains(w, "7d") || strings.Contains(w, "week")
}

// ClassifyQuotaWindow turns remaining quota, burn rate and reset time into a verdict.
// velocity is percentage points per hour (0 when unknown or idle).
func ClassifyQuotaWindow(window string, remaining, floor, velocity float64, resetAt, now time.Time) QuotaWindowVerdict {
	out := QuotaWindowVerdict{
		Window:             window,
		RemainingPercent:   math.Round(remaining*10) / 10,
		FloorPercent:       floor,
		VelocityPctPerHour: math.Round(velocity*100) / 100,
	}
	if !resetAt.IsZero() {
		r := resetAt.UTC()
		out.ResetAt = &r
	}
	usable := remaining - floor
	hoursLeft := -1.0
	if !resetAt.IsZero() && resetAt.After(now) {
		hoursLeft = resetAt.Sub(now).Hours()
	}
	resetText := "at reset"
	if hoursLeft >= 0 {
		resetText = "in " + formatVerdictDuration(time.Duration(hoursLeft*float64(time.Hour)))
	}

	if usable <= 0 {
		out.Kind = VerdictFloor
		out.Headline = fmt.Sprintf("Paused at %.0f%% floor, resets %s", floor, resetText)
		return out
	}
	if velocity > 0.05 {
		eta := int64(usable / velocity * 3600)
		out.ETAToFloorSeconds = &eta
		if hoursLeft >= 0 && float64(eta) < hoursLeft*3600 {
			out.Kind = VerdictAtRisk
			pace := "at this rate"
			if isWeeklyWindow(window) {
				pace = "at this week's pace"
			}
			out.Headline = fmt.Sprintf("Hits floor in %s %s, before reset", formatVerdictDuration(time.Duration(eta)*time.Second), pace)
			return out
		}
	}
	if hoursLeft >= 0 {
		forfeit := usable - velocity*hoursLeft
		if forfeit < 0 {
			forfeit = 0
		}
		out.ForfeitPercent = math.Round(forfeit*10) / 10
		if isWeeklyWindow(window) && hoursLeft <= verdictUseNowHorizon.Hours() && forfeit >= verdictUseNowMinForfeit {
			out.Kind = VerdictUseNow
			out.Headline = fmt.Sprintf("Use now: ~%.0f%% expires %s", forfeit, resetText)
			return out
		}
	}
	out.Kind = VerdictSaving
	out.Headline = "On track to last until reset"
	return out
}

// ComputeQuotaVerdict summarizes every quota window of a credential.
func ComputeQuotaVerdict(a *Auth, now time.Time) QuotaVerdict {
	snap := ComputeAuthPaceScore(a, "", now)
	if !snap.HasSignal || len(snap.Windows) == 0 {
		return QuotaVerdict{Kind: VerdictUnknown, Headline: "No quota data yet"}
	}
	sessionFloor, weeklyFloor, bypassed := EffectiveQuotaReserveForAuth(a, GlobalQuotaReservePolicy())
	if bypassed {
		sessionFloor, weeklyFloor = 0, 0
	}
	store := telemetry.DefaultStore()
	best := QuotaVerdict{Kind: VerdictUnknown}
	for _, w := range snap.Windows {
		floor := sessionFloor
		if isWeeklyWindow(w.Window) {
			floor = weeklyFloor
		}
		velocity := 0.0
		if store != nil {
			fc := store.ForecastBurnRate(a.ID, w.Window, w.RemainingPercent, floor, w.ResetAt, now)
			velocity = fc.VelocityPctPerHour
		}
		if isWeeklyWindow(w.Window) {
			velocity = weeklySustainedVelocity(w.RemainingPercent, w.ResetAt, now, velocity)
		}
		wv := ClassifyQuotaWindow(w.Window, w.RemainingPercent, floor, velocity, w.ResetAt, now)
		best.Windows = append(best.Windows, wv)
		if verdictRank[wv.Kind] > verdictRank[best.Kind] ||
			(wv.Kind == best.Kind && wv.Kind == VerdictUseNow && wv.ForfeitPercent > forfeitOf(best)) {
			best.Kind, best.Headline, best.Window = wv.Kind, wv.Headline, wv.Window
		}
	}
	return best
}

// weeklySustainedVelocity is the burn rate to project a weekly window with.
// The live EWMA rate measures a coding burst; nobody keeps that up for days, so
// projecting it over a week makes every busy account look doomed. The week's own
// average (used so far / time elapsed) already includes idle nights. Early in the
// week the usage so far is itself one burst, so it is spread over at least 12h.
func weeklySustainedVelocity(remaining float64, resetAt, now time.Time, live float64) float64 {
	if resetAt.IsZero() || !resetAt.After(now) {
		return live
	}
	elapsed := weeklyWindowDuration - resetAt.Sub(now)
	if elapsed < 12*time.Hour {
		elapsed = 12 * time.Hour
	}
	used := 100 - remaining
	if used <= 0 {
		return 0
	}
	return used / elapsed.Hours()
}

const weeklyWindowDuration = 7 * 24 * time.Hour

func forfeitOf(v QuotaVerdict) float64 {
	for _, w := range v.Windows {
		if w.Window == v.Window {
			return w.ForfeitPercent
		}
	}
	return 0
}

func formatVerdictDuration(d time.Duration) string {
	if d < time.Minute {
		return "<1m"
	}
	if d < time.Hour {
		return fmt.Sprintf("%dm", int(d.Minutes()))
	}
	if d < 48*time.Hour {
		h := int(d.Hours())
		m := int(d.Minutes()) % 60
		if m == 0 || h >= 10 {
			return fmt.Sprintf("%dh", h)
		}
		return fmt.Sprintf("%dh %dm", h, m)
	}
	return fmt.Sprintf("%dd %dh", int(d.Hours())/24, int(d.Hours())%24)
}
