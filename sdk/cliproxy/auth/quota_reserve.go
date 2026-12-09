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

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

const (
	MetadataKeyQuotaReserve5hPercent     = "quota_reserve_5h_percent"
	MetadataKeyQuotaReserveWeeklyPercent = "quota_reserve_weekly_percent"
	MetadataKeyQuotaReserveOverride      = "quota_reserve_override"
	MetadataKeyDraining                  = "draining"

	quotaReserveEpsilon          = 1e-6
	quotaReserveFallbackDuration = 5 * time.Minute
)

// QuotaReservePolicy holds the global minimum remaining quota floors enforced across credentials.
type QuotaReservePolicy struct {
	Enabled                     bool                                  `json:"enabled"`
	SessionMinRemainingPercent  float64                               `json:"session_min_remaining_percent"`
	WeeklyMinRemainingPercent   float64                               `json:"weekly_min_remaining_percent"`
	AutoRelaxBeforeResetMinutes int                                   `json:"auto_relax_before_reset_minutes,omitempty"`
	Schedules                   []internalconfig.QuotaReserveSchedule `json:"schedules,omitempty"`
}

// Equal reports whether two reserve policies have identical enforcement settings.
func (p QuotaReservePolicy) Equal(other QuotaReservePolicy) bool {
	if p.Enabled != other.Enabled ||
		p.SessionMinRemainingPercent != other.SessionMinRemainingPercent ||
		p.WeeklyMinRemainingPercent != other.WeeklyMinRemainingPercent ||
		p.AutoRelaxBeforeResetMinutes != other.AutoRelaxBeforeResetMinutes ||
		len(p.Schedules) != len(other.Schedules) {
		return false
	}
	for i := range p.Schedules {
		a, b := p.Schedules[i], other.Schedules[i]
		if a.Name != b.Name || a.Start != b.Start || a.End != b.End || a.Timezone != b.Timezone ||
			a.SessionMinRemainingPercent != b.SessionMinRemainingPercent ||
			a.WeeklyMinRemainingPercent != b.WeeklyMinRemainingPercent ||
			strings.Join(a.Days, ",") != strings.Join(b.Days, ",") {
			return false
		}
	}
	return true
}

// Normalize clamps percentages into [0, 99] and zeroes invalid floats.
func (p QuotaReservePolicy) Normalize() QuotaReservePolicy {
	p.SessionMinRemainingPercent = clampQuotaReservePercent(p.SessionMinRemainingPercent)
	p.WeeklyMinRemainingPercent = clampQuotaReservePercent(p.WeeklyMinRemainingPercent)
	if p.AutoRelaxBeforeResetMinutes < 0 {
		p.AutoRelaxBeforeResetMinutes = 0
	}
	if len(p.Schedules) > 0 {
		copied := make([]internalconfig.QuotaReserveSchedule, len(p.Schedules))
		for i, s := range p.Schedules {
			s.SessionMinRemainingPercent = clampQuotaReservePercent(s.SessionMinRemainingPercent)
			s.WeeklyMinRemainingPercent = clampQuotaReservePercent(s.WeeklyMinRemainingPercent)
			copied[i] = s
		}
		p.Schedules = copied
	}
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

// IsDraining reports whether this credential is in graceful drain mode (rejecting new sessions).
func (a *Auth) IsDraining() bool {
	if a == nil || a.Metadata == nil {
		return false
	}
	if raw, ok := a.Metadata[MetadataKeyDraining]; ok && raw != nil {
		if parsed, okBool := parseMetadataBool(raw); okBool {
			return parsed
		}
	}
	return false
}

// ActiveScheduleAt resolves the matching time-of-day reserve schedule rule at now, if any.
func (p QuotaReservePolicy) ActiveScheduleAt(now time.Time) (internalconfig.QuotaReserveSchedule, bool) {
	if !p.Enabled || len(p.Schedules) == 0 {
		return internalconfig.QuotaReserveSchedule{}, false
	}
	if now.IsZero() {
		now = time.Now()
	}
	for _, sched := range p.Schedules {
		loc := time.UTC
		if tz := strings.TrimSpace(sched.Timezone); tz != "" {
			if loaded, err := time.LoadLocation(tz); err == nil {
				loc = loaded
			}
		}
		localNow := now.In(loc)
		if len(sched.Days) > 0 {
			dayShort := strings.ToLower(localNow.Weekday().String()[:3])
			matchedDay := false
			for _, d := range sched.Days {
				dn := strings.ToLower(strings.TrimSpace(d))
				if dn == dayShort || dn == "*" || dn == "all" {
					matchedDay = true
					break
				}
			}
			if !matchedDay {
				continue
			}
		}
		startMin, okStart := parseHHMMMinutes(sched.Start)
		endMin, okEnd := parseHHMMMinutes(sched.End)
		if !okStart || !okEnd {
			continue
		}
		curMin := localNow.Hour()*60 + localNow.Minute()
		inRange := false
		if startMin <= endMin {
			inRange = curMin >= startMin && curMin < endMin
		} else {
			// Overnight wrap (e.g., 22:00 -> 07:00)
			inRange = curMin >= startMin || curMin < endMin
		}
		if inRange {
			return sched, true
		}
	}
	return internalconfig.QuotaReserveSchedule{}, false
}

func parseHHMMMinutes(raw string) (int, bool) {
	parts := strings.Split(strings.TrimSpace(raw), ":")
	if len(parts) != 2 {
		return 0, false
	}
	h, errH := strconv.Atoi(parts[0])
	m, errM := strconv.Atoi(parts[1])
	if errH != nil || errM != nil || h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, false
	}
	return h*60 + m, true
}

// EffectiveQuotaReserveForAuth resolves the effective 5h/session and weekly reserve floors
// for a credential given a global policy.
func EffectiveQuotaReserveForAuth(auth *Auth, policy QuotaReservePolicy) (sessionMin float64, weeklyMin float64, bypassed bool) {
	return EffectiveQuotaReserveForAuthAt(auth, policy, time.Now())
}

// EffectiveQuotaReserveForAuthAt resolves the effective floors at a specific timestamp (applying schedules).
func EffectiveQuotaReserveForAuthAt(auth *Auth, policy QuotaReservePolicy, now time.Time) (sessionMin float64, weeklyMin float64, bypassed bool) {
	policy = policy.Normalize()
	if auth != nil && auth.QuotaReserveBypass() {
		return 0, 0, true
	}
	baseSession := policy.SessionMinRemainingPercent
	baseWeekly := policy.WeeklyMinRemainingPercent
	if sched, okSched := policy.ActiveScheduleAt(now); okSched {
		baseSession = sched.SessionMinRemainingPercent
		baseWeekly = sched.WeeklyMinRemainingPercent
	}
	if auth != nil {
		if v, ok := auth.QuotaReserve5hOverride(); ok {
			sessionMin = v
		} else if policy.Enabled {
			sessionMin = baseSession
		}
		if v, ok := auth.QuotaReserveWeeklyOverride(); ok {
			weeklyMin = v
		} else if policy.Enabled {
			weeklyMin = baseWeekly
		}
		return sessionMin, weeklyMin, false
	}
	if policy.Enabled {
		return baseSession, baseWeekly, false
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
	sessionMin, weeklyMin, bypassed := EffectiveQuotaReserveForAuthAt(auth, policy, now)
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
	relaxWindow := time.Duration(policy.AutoRelaxBeforeResetMinutes) * time.Minute
	var best QuotaReserveBlock
	consider := func(windowLabel string, remainingPercent float64, floor float64, resetAt time.Time) {
		if floor <= 0 || math.IsNaN(remainingPercent) || math.IsInf(remainingPercent, 0) {
			return
		}
		if relaxWindow > 0 && !resetAt.IsZero() && resetAt.After(now) && resetAt.Sub(now) <= relaxWindow {
			// Pre-reset auto-relax: let expiring quota burn instead of going to waste.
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

	case "antigravity":
		if rem, resetAt, label, ok := findAntigravityQuotaSignal(signals, model); ok {
			consider(label, rem, sessionMin, resetAt)
		}
	}

	return best
}

// AntigravityQuotaEntry represents a single model's quota fraction and reset timestamp
// observed from Antigravity's fetchAvailableModels response.
type AntigravityQuotaEntry struct {
	RemainingFraction float64
	ResetTime         string
}

// BuildAntigravityQuotaHeaders encodes per-model Antigravity quota entries into canonical
// X-Antigravity-Quota-* headers suitable for Manager.ObserveQuotaSignals.
func BuildAntigravityQuotaHeaders(entries map[string]AntigravityQuotaEntry) http.Header {
	if len(entries) == 0 {
		return nil
	}
	out := make(http.Header)
	for rawModel, entry := range entries {
		norm := sanitizeAntigravityQuotaHeaderModel(rawModel)
		if norm == "" || math.IsNaN(entry.RemainingFraction) || math.IsInf(entry.RemainingFraction, 0) {
			continue
		}
		pct := entry.RemainingFraction
		if pct <= 1.0 && pct >= 0 {
			pct = pct * 100.0
		}
		if pct < 0 {
			pct = 0
		}
		if pct > 100 {
			pct = 100
		}
		out.Set("X-Antigravity-Quota-"+norm+"-Remaining", strconv.FormatFloat(math.Round(pct*10)/10, 'f', -1, 64))
		if resetAt := parseRFC3339Signal(entry.ResetTime); !resetAt.IsZero() {
			out.Set("X-Antigravity-Quota-"+norm+"-Reset", strconv.FormatInt(resetAt.Unix(), 10))
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func sanitizeAntigravityQuotaHeaderModel(model string) string {
	trimmed := strings.ToLower(strings.TrimSpace(model))
	if trimmed == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	for _, r := range trimmed {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func findAntigravityQuotaSignal(signals map[string]string, model string) (remainingPct float64, resetAt time.Time, label string, ok bool) {
	const prefix = "x-antigravity-quota-"
	const remSuffix = "-remaining"
	const resetSuffix = "-reset"

	type entry struct {
		modelKey  string
		remaining float64
		resetAt   time.Time
	}
	var entries []entry
	for k, v := range signals {
		if !strings.HasPrefix(k, prefix) || !strings.HasSuffix(k, remSuffix) {
			continue
		}
		rem, okNum := parsePercentSignal(v)
		if !okNum {
			continue
		}
		modelKey := strings.TrimSuffix(strings.TrimPrefix(k, prefix), remSuffix)
		if modelKey == "" {
			continue
		}
		rAt := parseUnixTimeSignal(signals[prefix+modelKey+resetSuffix])
		if rAt.IsZero() {
			rAt = parseRFC3339Signal(signals[prefix+modelKey+resetSuffix])
		}
		entries = append(entries, entry{modelKey: modelKey, remaining: rem, resetAt: rAt})
	}
	if len(entries) == 0 {
		return 0, time.Time{}, "", false
	}

	normModel := sanitizeAntigravityQuotaHeaderModel(model)
	if normModel != "" {
		// 1. Exact model match
		for _, e := range entries {
			if e.modelKey == normModel {
				return e.remaining, e.resetAt, "ag:" + e.modelKey, true
			}
		}
		// 2. Family prefix match (e.g. gemini-4-hydrogen-xhigh <-> gemini-4-hydrogen)
		var matched *entry
		for i := range entries {
			e := &entries[i]
			if strings.HasPrefix(normModel, e.modelKey) || strings.HasPrefix(e.modelKey, normModel) {
				if matched == nil || e.remaining < matched.remaining {
					matched = e
				}
			}
		}
		if matched != nil {
			return matched.remaining, matched.resetAt, "ag:" + matched.modelKey, true
		}
		return 0, time.Time{}, "", false
	}

	// Summary view (model == ""): pick the lowest remaining model so reserve status surfaces clearly.
	lowest := entries[0]
	for _, e := range entries[1:] {
		if e.remaining < lowest.remaining || (e.remaining == lowest.remaining && e.modelKey < lowest.modelKey) {
			lowest = e
		}
	}
	return lowest.remaining, lowest.resetAt, "ag:" + lowest.modelKey, true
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

// ParseUsageProbeQuotaSignals translates Claude /api/oauth/usage, Codex /backend-api/wham/usage,
// or Antigravity fetchAvailableModels responses fetched through Management APICall into standard
// quota signal headers so manual/dashboard quota refreshes also keep the proxy's reserve state current.
func ParseUsageProbeQuotaSignals(provider string, requestURL string, body []byte, respHeaders http.Header) http.Header {
	provider = strings.ToLower(strings.TrimSpace(provider))
	if !ProviderSupportsProbeQuotaObservation(provider) {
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
		// The usage payload mixes window objects with arrays, booleans and nulls
		// ("limits", "member_dashboard_available", ...). Decode each window on its
		// own so one non-object field cannot discard every window.
		type claudeUsageWindow struct {
			Utilization *float64 `json:"utilization"`
			ResetsAt    string   `json:"resets_at"`
		}
		var raw map[string]json.RawMessage
		if errUnmarshal := json.Unmarshal(body, &raw); errUnmarshal != nil {
			return nil
		}
		payload := make(map[string]claudeUsageWindow, 4)
		for key, value := range raw {
			var win claudeUsageWindow
			if json.Unmarshal(value, &win) == nil {
				payload[key] = win
			}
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

	case "antigravity":
		if !strings.Contains(path, "fetchavailablemodels") {
			return nil
		}
		var payload struct {
			Models map[string]struct {
				QuotaInfo *struct {
					RemainingFraction *float64 `json:"remainingFraction"`
					ResetTime         string   `json:"resetTime"`
				} `json:"quotaInfo"`
			} `json:"models"`
		}
		if errUnmarshal := json.Unmarshal(body, &payload); errUnmarshal != nil || len(payload.Models) == 0 {
			return nil
		}
		entries := make(map[string]AntigravityQuotaEntry)
		for modelID, info := range payload.Models {
			if info.QuotaInfo == nil || info.QuotaInfo.RemainingFraction == nil {
				continue
			}
			entries[modelID] = AntigravityQuotaEntry{
				RemainingFraction: *info.QuotaInfo.RemainingFraction,
				ResetTime:         info.QuotaInfo.ResetTime,
			}
		}
		if built := BuildAntigravityQuotaHeaders(entries); len(built) > 0 {
			out = built
		}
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
