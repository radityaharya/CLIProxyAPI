package auth

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	MetadataKeyQuotaReserve5hPercent     = "quota_reserve_5h_percent"
	MetadataKeyQuotaReserveWeeklyPercent = "quota_reserve_weekly_percent"
	MetadataKeyQuotaReserveOverride      = "quota_reserve_override"

	quotaReserveEpsilon          = 1e-6
	quotaReserveFallbackDuration = 5 * time.Minute
)

// QuotaReservePolicy holds the global minimum remaining quota floors enforced across credentials.
type QuotaReservePolicy struct {
	Enabled                    bool    `json:"enabled"`
	SessionMinRemainingPercent float64 `json:"session_min_remaining_percent"`
	WeeklyMinRemainingPercent  float64 `json:"weekly_min_remaining_percent"`
}

// Normalize clamps percentages into [0, 99] and zeroes invalid floats.
func (p QuotaReservePolicy) Normalize() QuotaReservePolicy {
	p.SessionMinRemainingPercent = clampQuotaReservePercent(p.SessionMinRemainingPercent)
	p.WeeklyMinRemainingPercent = clampQuotaReservePercent(p.WeeklyMinRemainingPercent)
	return p
}

// QuotaReserveBlock describes an active reserve-floor stop for a credential.
type QuotaReserveBlock struct {
	Blocked          bool      `json:"blocked"`
	Window           string    `json:"window,omitempty"`
	RemainingPercent float64   `json:"remaining_percent,omitempty"`
	ThresholdPercent float64   `json:"threshold_percent,omitempty"`
	ResetAt          time.Time `json:"reset_at,omitempty"`
	Message          string    `json:"message,omitempty"`
}

// EffectiveQuotaReserveState describes the resolved reserve thresholds for one credential.
type EffectiveQuotaReserveState struct {
	SessionMinRemainingPercent float64            `json:"session_min_remaining_percent"`
	WeeklyMinRemainingPercent  float64            `json:"weekly_min_remaining_percent"`
	SessionOverride            *float64           `json:"session_override,omitempty"`
	WeeklyOverride             *float64           `json:"weekly_override,omitempty"`
	Bypassed                   bool               `json:"bypassed"`
	Block                      *QuotaReserveBlock `json:"block,omitempty"`
}

var globalQuotaReservePolicy atomic.Pointer[QuotaReservePolicy]

// SetGlobalQuotaReservePolicy updates the process-wide quota reserve policy.
func SetGlobalQuotaReservePolicy(policy QuotaReservePolicy) {
	normalized := policy.Normalize()
	globalQuotaReservePolicy.Store(&normalized)
}

// GlobalQuotaReservePolicy returns the active process-wide quota reserve policy.
func GlobalQuotaReservePolicy() QuotaReservePolicy {
	if current := globalQuotaReservePolicy.Load(); current != nil {
		return *current
	}
	return QuotaReservePolicy{}
}

func clampQuotaReservePercent(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return 0
	}
	if v > 99 {
		return 99
	}
	return math.Round(v*100) / 100
}

func parseMetadataFloat(raw any) (float64, bool) {
	switch v := raw.(type) {
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return 0, false
		}
		return v, true
	case float32:
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	case int:
		return float64(v), true
	case int64:
		return float64(v), true
	case int32:
		return float64(v), true
	case uint:
		return float64(v), true
	case uint64:
		return float64(v), true
	case json.Number:
		f, err := v.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	case string:
		trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(v), "%"))
		if trimmed == "" {
			return 0, false
		}
		f, err := strconv.ParseFloat(trimmed, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func parseMetadataBool(raw any) (bool, bool) {
	switch v := raw.(type) {
	case bool:
		return v, true
	case string:
		trimmed := strings.TrimSpace(strings.ToLower(v))
		if trimmed == "" {
			return false, false
		}
		if b, err := strconv.ParseBool(trimmed); err == nil {
			return b, true
		}
		return false, false
	default:
		return false, false
	}
}

// QuotaReserve5hOverride returns the per-credential 5-hour/session reserve override if configured.
func (a *Auth) QuotaReserve5hOverride() (float64, bool) {
	if a == nil || a.Metadata == nil {
		return 0, false
	}
	for _, key := range []string{MetadataKeyQuotaReserve5hPercent, "quota-reserve-5h-percent"} {
		if raw, ok := a.Metadata[key]; ok && raw != nil {
			if parsed, okNum := parseMetadataFloat(raw); okNum {
				return clampQuotaReservePercent(parsed), true
			}
		}
	}
	return 0, false
}

// QuotaReserveWeeklyOverride returns the per-credential weekly reserve override if configured.
func (a *Auth) QuotaReserveWeeklyOverride() (float64, bool) {
	if a == nil || a.Metadata == nil {
		return 0, false
	}
	for _, key := range []string{MetadataKeyQuotaReserveWeeklyPercent, "quota-reserve-weekly-percent"} {
		if raw, ok := a.Metadata[key]; ok && raw != nil {
			if parsed, okNum := parseMetadataFloat(raw); okNum {
				return clampQuotaReservePercent(parsed), true
			}
		}
	}
	return 0, false
}

// QuotaReserveBypass reports whether reserve enforcement is explicitly bypassed for this credential.
func (a *Auth) QuotaReserveBypass() bool {
	if a == nil || a.Metadata == nil {
		return false
	}
	for _, key := range []string{MetadataKeyQuotaReserveOverride, "quota-reserve-override"} {
		if raw, ok := a.Metadata[key]; ok && raw != nil {
			if parsed, okBool := parseMetadataBool(raw); okBool {
				return parsed
			}
		}
	}
	return false
}

// EffectiveQuotaReserveForAuth resolves the effective 5h/session and weekly reserve floors
// for a credential given a global policy.
func EffectiveQuotaReserveForAuth(auth *Auth, policy QuotaReservePolicy) (sessionMin float64, weeklyMin float64, bypassed bool) {
	policy = policy.Normalize()
	if auth != nil && auth.QuotaReserveBypass() {
		return 0, 0, true
	}
	if auth != nil {
		if v, ok := auth.QuotaReserve5hOverride(); ok {
			sessionMin = v
		} else if policy.Enabled {
			sessionMin = policy.SessionMinRemainingPercent
		}
		if v, ok := auth.QuotaReserveWeeklyOverride(); ok {
			weeklyMin = v
		} else if policy.Enabled {
			weeklyMin = policy.WeeklyMinRemainingPercent
		}
		return sessionMin, weeklyMin, false
	}
	if policy.Enabled {
		return policy.SessionMinRemainingPercent, policy.WeeklyMinRemainingPercent, false
	}
	return 0, 0, false
}

// QuotaReserveStateForAuth builds a management-friendly view of the effective reserve state.
func QuotaReserveStateForAuth(auth *Auth, now time.Time) EffectiveQuotaReserveState {
	policy := GlobalQuotaReservePolicy()
	sessionMin, weeklyMin, bypassed := EffectiveQuotaReserveForAuth(auth, policy)
	state := EffectiveQuotaReserveState{
		SessionMinRemainingPercent: sessionMin,
		WeeklyMinRemainingPercent:  weeklyMin,
		Bypassed:                   bypassed,
	}
	if auth != nil {
		if v, ok := auth.QuotaReserve5hOverride(); ok {
			vCopy := v
			state.SessionOverride = &vCopy
		}
		if v, ok := auth.QuotaReserveWeeklyOverride(); ok {
			vCopy := v
			state.WeeklyOverride = &vCopy
		}
		if block := EvaluateQuotaReserveWithPolicy(auth, "", now, policy); block.Blocked {
			blockCopy := block
			state.Block = &blockCopy
		}
	}
	return state
}

// EvaluateQuotaReserve checks whether a credential's observed quota has reached its reserve floor.
func EvaluateQuotaReserve(auth *Auth, model string, now time.Time) QuotaReserveBlock {
	return EvaluateQuotaReserveWithPolicy(auth, model, now, GlobalQuotaReservePolicy())
}

// EvaluateQuotaReserveWithPolicy evaluates reserve floor enforcement using an explicit policy.
func EvaluateQuotaReserveWithPolicy(auth *Auth, model string, now time.Time, policy QuotaReservePolicy) QuotaReserveBlock {
	if auth == nil {
		return QuotaReserveBlock{}
	}
	if now.IsZero() {
		now = time.Now()
	}
	sessionMin, weeklyMin, bypassed := EffectiveQuotaReserveForAuth(auth, policy)
	if bypassed || (sessionMin <= 0 && weeklyMin <= 0) {
		return QuotaReserveBlock{}
	}
	if len(auth.Quota.Signals) == 0 {
		return QuotaReserveBlock{}
	}

	signals := make(map[string]string, len(auth.Quota.Signals))
	for k, v := range auth.Quota.Signals {
		signals[strings.ToLower(strings.TrimSpace(k))] = strings.TrimSpace(v)
	}
	observedAt := auth.Quota.ObservedAt

	provider := strings.ToLower(strings.TrimSpace(auth.Provider))
	var best QuotaReserveBlock
	consider := func(windowLabel string, remainingPercent float64, floor float64, resetAt time.Time) {
		if floor <= 0 || math.IsNaN(remainingPercent) || math.IsInf(remainingPercent, 0) {
			return
		}
		if remainingPercent < 0 {
			remainingPercent = 0
		}
		if remainingPercent > 100 {
			remainingPercent = 100
		}
		if remainingPercent > floor+quotaReserveEpsilon {
			return
		}
		if !resetAt.IsZero() {
			if !resetAt.After(now) {
				// Window has already reset.
				return
			}
		} else if !observedAt.IsZero() {
			fallback := observedAt.Add(quotaReserveFallbackDuration)
			if !fallback.After(now) {
				// Stale reading with no reset timestamp.
				return
			}
			resetAt = fallback
		} else {
			return
		}

		candidate := QuotaReserveBlock{
			Blocked:          true,
			Window:           windowLabel,
			RemainingPercent: math.Round(remainingPercent*10) / 10,
			ThresholdPercent: floor,
			ResetAt:          resetAt.UTC(),
			Message: fmt.Sprintf(
				"quota reserve reached (%s: %.0f%% left <= %.0f%% floor)",
				windowLabel,
				math.Round(remainingPercent),
				floor,
			),
		}
		if !best.Blocked || candidate.ResetAt.After(best.ResetAt) {
			best = candidate
		}
	}

	switch provider {
	case "claude":
		fallbackReset := parseUnixTimeSignal(signals["anthropic-ratelimit-unified-reset"])
		if u, ok := parseFloatSignal(signals["anthropic-ratelimit-unified-5h-utilization"]); ok {
			resetAt := parseUnixTimeSignal(signals["anthropic-ratelimit-unified-5h-reset"])
			if resetAt.IsZero() {
				resetAt = fallbackReset
			}
			consider("5h", (1.0-u)*100.0, sessionMin, resetAt)
		}
		if u, ok := parseFloatSignal(signals["anthropic-ratelimit-unified-7d-utilization"]); ok {
			resetAt := parseUnixTimeSignal(signals["anthropic-ratelimit-unified-7d-reset"])
			if resetAt.IsZero() {
				resetAt = fallbackReset
			}
			consider("7d", (1.0-u)*100.0, weeklyMin, resetAt)
		}
		lowerModel := strings.ToLower(strings.TrimSpace(model))
		if lowerModel != "" {
			if strings.Contains(lowerModel, "sonnet") {
				if u, ok := parseFloatSignal(signals["anthropic-ratelimit-unified-7d_sonnet-utilization"]); ok {
					resetAt := parseUnixTimeSignal(signals["anthropic-ratelimit-unified-7d_sonnet-reset"])
					if resetAt.IsZero() {
						resetAt = fallbackReset
					}
					consider("7d_sonnet", (1.0-u)*100.0, weeklyMin, resetAt)
				}
			}
			if strings.Contains(lowerModel, "opus") {
				if u, ok := parseFloatSignal(signals["anthropic-ratelimit-unified-7d_opus-utilization"]); ok {
					resetAt := parseUnixTimeSignal(signals["anthropic-ratelimit-unified-7d_opus-reset"])
					if resetAt.IsZero() {
						resetAt = fallbackReset
					}
					consider("7d_opus", (1.0-u)*100.0, weeklyMin, resetAt)
				}
			}
		}

	case "codex":
		if used, ok := parseFloatSignal(signals["x-codex-primary-used-percent"]); ok {
			resetAt := parseCodexResetSignal(signals, "x-codex-primary-", observedAt)
			windowMinutes, _ := parseFloatSignal(signals["x-codex-primary-window-minutes"])
			if windowMinutes >= 1440 {
				consider("weekly", 100.0-used, weeklyMin, resetAt)
			} else {
				consider("5h", 100.0-used, sessionMin, resetAt)
			}
		}
		if used, ok := parseFloatSignal(signals["x-codex-secondary-used-percent"]); ok {
			resetAt := parseCodexResetSignal(signals, "x-codex-secondary-", observedAt)
			consider("weekly", 100.0-used, weeklyMin, resetAt)
		}

	case "devin":
		if rem, ok := parsePercentSignal(signals["daily_quota_remaining_percent"]); ok {
			resetAt := parseRFC3339Signal(signals["daily_quota_reset_at"])
			consider("daily", rem, sessionMin, resetAt)
		}
		if rem, ok := parsePercentSignal(signals["weekly_quota_remaining_percent"]); ok {
			resetAt := parseRFC3339Signal(signals["weekly_quota_reset_at"])
			consider("weekly", rem, weeklyMin, resetAt)
		}
	}

	return best
}

func parseFloatSignal(raw string) (float64, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	return v, true
}

func parsePercentSignal(raw string) (float64, bool) {
	return parseFloatSignal(strings.TrimSuffix(strings.TrimSpace(raw), "%"))
}

func parseUnixTimeSignal(raw string) time.Time {
	v, ok := parseFloatSignal(raw)
	if !ok || v <= 0 {
		return time.Time{}
	}
	sec := int64(v)
	return time.Unix(sec, 0).UTC()
}

func parseRFC3339Signal(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	if parsed, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return parsed.UTC()
	}
	if parsed, err := time.Parse(time.RFC3339, raw); err == nil {
		return parsed.UTC()
	}
	return time.Time{}
}

func parseCodexResetSignal(signals map[string]string, prefix string, observedAt time.Time) time.Time {
	if resetAt := parseUnixTimeSignal(signals[prefix+"reset-at"]); !resetAt.IsZero() {
		return resetAt
	}
	if afterSec, ok := parseFloatSignal(signals[prefix+"reset-after-seconds"]); ok && afterSec > 0 && !observedAt.IsZero() {
		return observedAt.Add(time.Duration(afterSec * float64(time.Second))).UTC()
	}
	return time.Time{}
}

// ParseUsageProbeQuotaSignals translates Claude /api/oauth/usage or Codex /backend-api/wham/usage
// responses fetched through Management APICall into standard quota signal headers so manual/dashboard
// quota refreshes also keep the proxy's reserve state current.
func ParseUsageProbeQuotaSignals(provider string, requestURL string, body []byte, respHeaders http.Header) http.Header {
	provider = strings.ToLower(strings.TrimSpace(provider))
	if !ProviderSupportsQuotaObservation(provider) {
		return nil
	}
	parsedURL, err := url.Parse(strings.TrimSpace(requestURL))
	if err != nil {
		return nil
	}
	path := strings.ToLower(parsedURL.Path)

	out := make(http.Header)
	switch provider {
	case "claude":
		if !strings.Contains(path, "/api/oauth/usage") {
			return nil
		}
		var payload map[string]struct {
			Utilization *float64 `json:"utilization"`
			ResetsAt    string   `json:"resets_at"`
		}
		if errUnmarshal := json.Unmarshal(body, &payload); errUnmarshal != nil {
			return nil
		}
		mapping := []struct {
			jsonKey   string
			headerKey string
		}{
			{"five_hour", "5h"},
			{"seven_day", "7d"},
			{"seven_day_sonnet", "7d_sonnet"},
			{"seven_day_opus", "7d_opus"},
		}
		for _, item := range mapping {
			win, ok := payload[item.jsonKey]
			if !ok || win.Utilization == nil {
				continue
			}
			util := *win.Utilization
			if math.IsNaN(util) || math.IsInf(util, 0) {
				continue
			}
			// /api/oauth/usage reports utilization as 0..100; response headers use 0..1.
			fraction := util / 100.0
			if fraction < 0 {
				fraction = 0
			}
			out.Set(claudeUnifiedWindowHeader(item.headerKey, "Utilization"), strconv.FormatFloat(fraction, 'f', 4, 64))
			if resetAt := parseRFC3339Signal(win.ResetsAt); !resetAt.IsZero() {
				out.Set(claudeUnifiedWindowHeader(item.headerKey, "Reset"), strconv.FormatInt(resetAt.Unix(), 10))
			}
		}

	case "codex":
		if !strings.Contains(path, "/wham/usage") {
			return nil
		}
		type codexWindow struct {
			UsedPercent        *float64 `json:"used_percent"`
			LimitWindowSeconds *float64 `json:"limit_window_seconds"`
			ResetAfterSeconds  *float64 `json:"reset_after_seconds"`
			ResetAt            *int64   `json:"reset_at"`
		}
		var payload struct {
			PlanType  string `json:"plan_type"`
			RateLimit *struct {
				Allowed         *bool        `json:"allowed"`
				LimitReached    *bool        `json:"limit_reached"`
				PrimaryWindow   *codexWindow `json:"primary_window"`
				SecondaryWindow *codexWindow `json:"secondary_window"`
			} `json:"rate_limit"`
		}
		if errUnmarshal := json.Unmarshal(body, &payload); errUnmarshal != nil || payload.RateLimit == nil {
			return nil
		}
		if strings.TrimSpace(payload.PlanType) != "" {
			out.Set("X-Codex-Plan-Type", strings.TrimSpace(payload.PlanType))
		}
		setWindow := func(prefix string, w *codexWindow) {
			if w == nil || w.UsedPercent == nil {
				return
			}
			out.Set(prefix+"Used-Percent", strconv.FormatFloat(*w.UsedPercent, 'f', -1, 64))
			if w.LimitWindowSeconds != nil && *w.LimitWindowSeconds > 0 {
				out.Set(prefix+"Window-Minutes", strconv.FormatFloat(*w.LimitWindowSeconds/60.0, 'f', -1, 64))
			}
			if w.ResetAt != nil && *w.ResetAt > 0 {
				out.Set(prefix+"Reset-At", strconv.FormatInt(*w.ResetAt, 10))
			}
			if w.ResetAfterSeconds != nil && *w.ResetAfterSeconds > 0 {
				out.Set(prefix+"Reset-After-Seconds", strconv.FormatFloat(*w.ResetAfterSeconds, 'f', -1, 64))
			}
		}
		setWindow("X-Codex-Primary-", payload.RateLimit.PrimaryWindow)
		setWindow("X-Codex-Secondary-", payload.RateLimit.SecondaryWindow)
	}

	if len(out) == 0 && len(respHeaders) > 0 {
		for k, vals := range respHeaders {
			if isQuotaSignalHeaderForProvider(provider, k) && len(vals) > 0 {
				out.Set(k, vals[len(vals)-1])
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
