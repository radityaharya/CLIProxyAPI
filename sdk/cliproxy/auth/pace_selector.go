package auth

import (
	"context"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

const (
	paceWindow5h     = 5 * time.Hour
	paceWindowDaily  = 24 * time.Hour
	paceWindowWeekly = 7 * 24 * time.Hour
	paceScoreTieEps  = 1.5 // percentage points within which candidates tie-break via round-robin
)

// AuthPaceWindow describes the observed pacing of a single quota window.
type AuthPaceWindow struct {
	Window           string    `json:"window"`
	RemainingPercent float64   `json:"remaining_percent"`
	IdealRemaining   float64   `json:"ideal_remaining_percent"`
	PaceSlack        float64   `json:"pace_slack"` // > 0 behind pace (prefer), < 0 ahead of pace (ease off)
	ResetAt          time.Time `json:"reset_at,omitempty"`
}

// AuthPaceSnapshot summarizes a credential's computed pacing score for routing and diagnostics.
type AuthPaceSnapshot struct {
	HasSignal bool             `json:"has_signal"`
	Score     float64          `json:"score"`
	Status    string           `json:"status"` // "behind", "on_pace", "ahead", "unknown"
	Windows   []AuthPaceWindow `json:"windows,omitempty"`
}

// PaceAwareSelector chooses the eligible credential with the healthiest quota pacing
// (preferring credentials behind pace / resetting soonest without wasting quota,
// easing off credentials burning ahead of pace). When wrapped by SessionAffinitySelector,
// existing sessions retain prompt-cache stickiness while new sessions and failovers
// select by pace.
type PaceAwareSelector struct {
	mu         sync.Mutex
	lastPicked map[string]string
}

// Pick selects the best-paced available credential for the provider and model.
func (s *PaceAwareSelector) Pick(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth) (*Auth, error) {
	if isAntigravityPromptCacheKeepalive(provider, auths, opts) {
		return nil, unboundKeepaliveError()
	}
	now := time.Now()
	available, err := getSelectorAvailableAuths(ctx, auths, provider, model, now)
	if err != nil {
		return nil, err
	}
	available = preferCodexWebsocketAuths(ctx, provider, available)
	if len(available) == 1 {
		s.recordPick(provider, model, available[0].ID)
		return available[0], nil
	}
	if pinned := pinnedAuthFor(provider, available, now); pinned != nil {
		s.recordPick(provider, model, pinned.ID)
		return pinned, nil
	}

	type scoredCandidate struct {
		auth  *Auth
		score float64
	}
	scored := make([]scoredCandidate, 0, len(available))
	bestScore := math.Inf(-1)
	for _, cand := range available {
		snap := ComputeAuthPaceScore(cand, model, now)
		scored = append(scored, scoredCandidate{auth: cand, score: snap.Score})
		if snap.Score > bestScore {
			bestScore = snap.Score
		}
	}

	// Collect candidates within the tie-break band of bestScore so similarly paced
	// accounts rotate smoothly instead of hammering a single credential.
	top := make([]*Auth, 0, len(scored))
	for _, item := range scored {
		if bestScore-item.score <= paceScoreTieEps {
			top = append(top, item.auth)
		}
	}
	if len(top) == 0 {
		top = available
	}
	sort.Slice(top, func(i, j int) bool {
		return top[i].ID < top[j].ID
	})

	chosen := s.pickNextInBand(provider, model, top)
	return chosen, nil
}

func (s *PaceAwareSelector) pickNextInBand(provider, model string, band []*Auth) *Auth {
	if len(band) == 0 {
		return nil
	}
	if len(band) == 1 {
		s.recordPick(provider, model, band[0].ID)
		return band[0]
	}
	key := strings.ToLower(strings.TrimSpace(provider)) + ":" + strings.ToLower(strings.TrimSpace(model))
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastPicked == nil {
		s.lastPicked = make(map[string]string)
	}
	lastID := s.lastPicked[key]
	selected := band[0]
	if lastID != "" {
		for i, cand := range band {
			if cand.ID == lastID {
				selected = band[(i+1)%len(band)]
				break
			}
		}
	}
	s.lastPicked[key] = selected.ID
	return selected
}

func (s *PaceAwareSelector) recordPick(provider, model, authID string) {
	if s == nil || authID == "" {
		return
	}
	key := strings.ToLower(strings.TrimSpace(provider)) + ":" + strings.ToLower(strings.TrimSpace(model))
	s.mu.Lock()
	if s.lastPicked == nil {
		s.lastPicked = make(map[string]string)
	}
	s.lastPicked[key] = authID
	s.mu.Unlock()
}

// ComputeAuthPaceScore computes the pacing score for a credential at now.
// Higher scores are more desirable to route to:
//   - Positive score: behind pace (surplus remaining quota relative to remaining window time).
//   - Zero score: neutral / unknown quota (cold-start credentials still receive traffic to populate signals).
//   - Negative score: ahead of pace (burning faster than linear; deprioritized behind better-paced peers).
func ComputeAuthPaceScore(auth *Auth, model string, now time.Time) AuthPaceSnapshot {
	if auth == nil || len(auth.Quota.Signals) == 0 {
		return AuthPaceSnapshot{Status: "unknown"}
	}
	if now.IsZero() {
		now = time.Now()
	}

	signals := make(map[string]string, len(auth.Quota.Signals))
	for k, v := range auth.Quota.Signals {
		signals[strings.ToLower(strings.TrimSpace(k))] = strings.TrimSpace(v)
	}
	observedAt := auth.Quota.ObservedAt
	provider := strings.ToLower(strings.TrimSpace(auth.Provider))
	sessionFloor, weeklyFloor, _ := EffectiveQuotaReserveForAuth(auth, GlobalQuotaReservePolicy())

	var windows []AuthPaceWindow
	addWindow := func(label string, remainingPct float64, resetAt time.Time, windowDur time.Duration, floor float64) {
		if math.IsNaN(remainingPct) || math.IsInf(remainingPct, 0) {
			return
		}
		if remainingPct < 0 {
			remainingPct = 0
		}
		if remainingPct > 100 {
			remainingPct = 100
		}
		// Ignore windows that have already reset.
		if !resetAt.IsZero() && !resetAt.After(now) {
			return
		}
		idealRemaining := 50.0
		expiryBonus := 0.0
		if !resetAt.IsZero() && windowDur > 0 {
			timeLeft := resetAt.Sub(now)
			if timeLeft > windowDur {
				timeLeft = windowDur
			}
			if timeLeft < 0 {
				timeLeft = 0
			}
			idealRemaining = (float64(timeLeft) / float64(windowDur)) * 100.0
			// Use-it-or-lose-it: quota above the floor that resets soon is worth
			// spending first. The bonus grows as the reset approaches, so an account
			// about to forfeit its weekly quota outranks one that resets in days.
			usable := remainingPct - floor
			horizon := windowDur / 3
			if windowDur >= paceWindowWeekly {
				horizon = 48 * time.Hour
			}
			if usable > 5 && timeLeft < horizon {
				urgency := 1.0 - float64(timeLeft)/float64(horizon)
				expiryBonus = math.Min(25.0, usable*(0.2+0.4*urgency))
			}
		} else {
			// No reset timestamp: fall back to headroom centered around 50%.
			idealRemaining = 50.0
		}
		slack := (remainingPct - idealRemaining) + expiryBonus
		windows = append(windows, AuthPaceWindow{
			Window:           label,
			RemainingPercent: math.Round(remainingPct*10) / 10,
			IdealRemaining:   math.Round(idealRemaining*10) / 10,
			PaceSlack:        math.Round(slack*10) / 10,
			ResetAt:          resetAt.UTC(),
		})
	}

	switch provider {
	case "claude":
		fallbackReset := parseUnixTimeSignal(signals["anthropic-ratelimit-unified-reset"])
		if u, ok := parseFloatSignal(signals["anthropic-ratelimit-unified-5h-utilization"]); ok {
			resetAt := parseUnixTimeSignal(signals["anthropic-ratelimit-unified-5h-reset"])
			if resetAt.IsZero() {
				resetAt = fallbackReset
			}
			addWindow("5h", (1.0-u)*100.0, resetAt, paceWindow5h, sessionFloor)
		}
		if u, ok := parseFloatSignal(signals["anthropic-ratelimit-unified-7d-utilization"]); ok {
			resetAt := parseUnixTimeSignal(signals["anthropic-ratelimit-unified-7d-reset"])
			if resetAt.IsZero() {
				resetAt = fallbackReset
			}
			addWindow("7d", (1.0-u)*100.0, resetAt, paceWindowWeekly, weeklyFloor)
		}
		lowerModel := strings.ToLower(strings.TrimSpace(model))
		if strings.Contains(lowerModel, "sonnet") {
			if u, ok := parseFloatSignal(signals["anthropic-ratelimit-unified-7d_sonnet-utilization"]); ok {
				resetAt := parseUnixTimeSignal(signals["anthropic-ratelimit-unified-7d_sonnet-reset"])
				if resetAt.IsZero() {
					resetAt = fallbackReset
				}
				addWindow("7d_sonnet", (1.0-u)*100.0, resetAt, paceWindowWeekly, weeklyFloor)
			}
		}
		if strings.Contains(lowerModel, "opus") {
			if u, ok := parseFloatSignal(signals["anthropic-ratelimit-unified-7d_opus-utilization"]); ok {
				resetAt := parseUnixTimeSignal(signals["anthropic-ratelimit-unified-7d_opus-reset"])
				if resetAt.IsZero() {
					resetAt = fallbackReset
				}
				addWindow("7d_opus", (1.0-u)*100.0, resetAt, paceWindowWeekly, weeklyFloor)
			}
		}

	case "codex":
		if used, ok := parseFloatSignal(signals["x-codex-primary-used-percent"]); ok {
			resetAt := parseCodexResetSignal(signals, "x-codex-primary-", observedAt)
			windowMinutes, _ := parseFloatSignal(signals["x-codex-primary-window-minutes"])
			dur := paceWindow5h
			label := "5h"
			floor := sessionFloor
			if windowMinutes >= 1440 {
				dur = time.Duration(windowMinutes) * time.Minute
				label = "weekly"
				floor = weeklyFloor
			} else if windowMinutes > 0 {
				dur = time.Duration(windowMinutes) * time.Minute
			}
			addWindow(label, 100.0-used, resetAt, dur, floor)
		}
		if used, ok := parseFloatSignal(signals["x-codex-secondary-used-percent"]); ok {
			resetAt := parseCodexResetSignal(signals, "x-codex-secondary-", observedAt)
			windowMinutes, _ := parseFloatSignal(signals["x-codex-secondary-window-minutes"])
			dur := paceWindowWeekly
			if windowMinutes > 0 {
				dur = time.Duration(windowMinutes) * time.Minute
			}
			addWindow("weekly", 100.0-used, resetAt, dur, weeklyFloor)
		}

	case "devin":
		if rem, ok := parsePercentSignal(signals["daily_quota_remaining_percent"]); ok {
			resetAt := parseRFC3339Signal(signals["daily_quota_reset_at"])
			addWindow("daily", rem, resetAt, paceWindowDaily, sessionFloor)
		}
		if rem, ok := parsePercentSignal(signals["weekly_quota_remaining_percent"]); ok {
			resetAt := parseRFC3339Signal(signals["weekly_quota_reset_at"])
			addWindow("weekly", rem, resetAt, paceWindowWeekly, weeklyFloor)
		}

	case "antigravity":
		if rem, resetAt, label, ok := findAntigravityQuotaSignal(signals, model); ok {
			addWindow(label, rem, resetAt, paceWindow5h, sessionFloor)
		}
	}

	if len(windows) == 0 {
		return AuthPaceSnapshot{Status: "unknown"}
	}

	// When a credential has a weekly window, that is the budget that can actually be
	// wasted: a 5h window refills on its own, and spending it still draws on the
	// weekly cap. Short windows then only count against an account (burning too
	// fast), never in favour of it (an idle 5h window about to roll over).
	hasWeekly := false
	for _, w := range windows {
		if isWeeklyWindow(w.Window) {
			hasWeekly = true
			break
		}
	}
	slackFor := func(w AuthPaceWindow) float64 {
		if hasWeekly && !isWeeklyWindow(w.Window) && w.PaceSlack > 0 {
			return 0
		}
		return w.PaceSlack
	}

	// Combine windows: weight the tightest (minimum slack) window at 65% and the average at 35%
	// so an account burning fast on weekly cannot hide behind a freshly reset 5h window.
	minSlack := slackFor(windows[0])
	sumSlack := 0.0
	for _, w := range windows {
		slack := slackFor(w)
		if slack < minSlack {
			minSlack = slack
		}
		sumSlack += slack
	}
	avgSlack := sumSlack / float64(len(windows))
	healthPenalty := DefaultAuthHealthTracker().SoftPenalty(auth.ID)
	score := math.Round((0.65*minSlack+0.35*avgSlack+healthPenalty)*10) / 10

	status := "on_pace"
	if score >= 5.0 {
		status = "behind"
	} else if score <= -5.0 {
		status = "ahead"
	}
	return AuthPaceSnapshot{
		HasSignal: true,
		Score:     score,
		Status:    status,
		Windows:   windows,
	}
}
