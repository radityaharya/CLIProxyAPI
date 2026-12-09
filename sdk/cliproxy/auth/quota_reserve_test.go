package auth

import (
	"context"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func TestEvaluateQuotaReserve_ClaudeWindowsAndOverrides(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	reset5h := now.Add(2 * time.Hour)
	reset7d := now.Add(48 * time.Hour)

	policy := QuotaReservePolicy{
		Enabled:                    true,
		SessionMinRemainingPercent: 10,
		WeeklyMinRemainingPercent:  5,
	}

	makeClaudeAuth := func(u5h, u7d string, meta map[string]any) *Auth {
		signals := map[string]string{
			"Anthropic-Ratelimit-Unified-5h-Utilization": u5h,
			"Anthropic-Ratelimit-Unified-5h-Reset":       strconv.FormatInt(reset5h.Unix(), 10),
			"Anthropic-Ratelimit-Unified-7d-Utilization": u7d,
			"Anthropic-Ratelimit-Unified-7d-Reset":       strconv.FormatInt(reset7d.Unix(), 10),
		}
		return &Auth{
			ID:       "claude-a",
			Provider: "claude",
			Status:   StatusActive,
			Metadata: meta,
			Quota: QuotaState{
				ObservedAt: now.Add(-time.Minute),
				Signals:    signals,
			},
		}
	}

	// Above both floors (15% 5h left, 20% 7d left) -> allowed.
	if b := EvaluateQuotaReserveWithPolicy(makeClaudeAuth("0.85", "0.80", nil), "claude-sonnet-5-5", now, policy); b.Blocked {
		t.Fatalf("expected allowed above floor, got blocked: %+v", b)
	}

	// At exact 5h floor (10% left <= 10%) -> blocked until 5h reset.
	b := EvaluateQuotaReserveWithPolicy(makeClaudeAuth("0.90", "0.50", nil), "claude-sonnet-5-5", now, policy)
	if !b.Blocked || b.Window != "5h" || !b.ResetAt.Equal(reset5h) {
		t.Fatalf("expected 5h reserve block until %v, got %+v", reset5h, b)
	}

	// After 5h reset passes -> automatically unblocked.
	if after := EvaluateQuotaReserveWithPolicy(makeClaudeAuth("0.90", "0.50", nil), "claude-sonnet-5-5", reset5h.Add(time.Second), policy); after.Blocked {
		t.Fatalf("expected unblocked after 5h reset, got %+v", after)
	}

	// Weekly floor breached (4% left <= 5%) -> blocked until 7d reset.
	b = EvaluateQuotaReserveWithPolicy(makeClaudeAuth("0.20", "0.96", nil), "claude-sonnet-5-5", now, policy)
	if !b.Blocked || b.Window != "7d" || !b.ResetAt.Equal(reset7d) {
		t.Fatalf("expected 7d reserve block until %v, got %+v", reset7d, b)
	}

	// Per-account 5h override = 0 disables 5h reserve while keeping weekly global floor.
	authZero5h := makeClaudeAuth("0.95", "0.50", map[string]any{MetadataKeyQuotaReserve5hPercent: 0.0})
	if b := EvaluateQuotaReserveWithPolicy(authZero5h, "claude-sonnet-5-5", now, policy); b.Blocked {
		t.Fatalf("expected 5h override=0 to allow 5%% remaining, got %+v", b)
	}

	// Per-account 5h override = 25 stops earlier than global 10%.
	authHigh5h := makeClaudeAuth("0.80", "0.50", map[string]any{MetadataKeyQuotaReserve5hPercent: 25.0})
	if b := EvaluateQuotaReserveWithPolicy(authHigh5h, "claude-sonnet-5-5", now, policy); !b.Blocked || b.ThresholdPercent != 25 {
		t.Fatalf("expected 25%% override block at 20%% left, got %+v", b)
	}

	// Per-account bypass toggle overrides even custom floors without erasing them.
	authBypass := makeClaudeAuth("0.99", "0.99", map[string]any{
		MetadataKeyQuotaReserve5hPercent:     25.0,
		MetadataKeyQuotaReserveWeeklyPercent: 15.0,
		MetadataKeyQuotaReserveOverride:      true,
	})
	if b := EvaluateQuotaReserveWithPolicy(authBypass, "claude-sonnet-5-5", now, policy); b.Blocked {
		t.Fatalf("expected bypass toggle to allow draining, got %+v", b)
	}
	if v, ok := authBypass.QuotaReserve5hOverride(); !ok || v != 25 {
		t.Fatalf("expected saved 5h override 25 preserved, got %v %v", v, ok)
	}
}

func TestEvaluateQuotaReserve_CodexWindows(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	observed := now.Add(-30 * time.Second)
	policy := QuotaReservePolicy{
		Enabled:                    true,
		SessionMinRemainingPercent: 10,
		WeeklyMinRemainingPercent:  5,
	}

	auth := &Auth{
		ID:       "codex-a",
		Provider: "codex",
		Status:   StatusActive,
		Quota: QuotaState{
			ObservedAt: observed,
			Signals: map[string]string{
				"X-Codex-Primary-Used-Percent":        "91",
				"X-Codex-Primary-Window-Minutes":      "300",
				"X-Codex-Primary-Reset-After-Seconds": "3600",
				"X-Codex-Secondary-Used-Percent":      "40",
				"X-Codex-Secondary-Reset-At":          strconv.FormatInt(now.Add(72*time.Hour).Unix(), 10),
			},
		},
	}

	b := EvaluateQuotaReserveWithPolicy(auth, "gpt-6.2-sol", now, policy)
	wantReset := observed.Add(3600 * time.Second).UTC()
	if !b.Blocked || b.Window != "5h" || !b.ResetAt.Equal(wantReset) {
		t.Fatalf("expected codex primary block until %v, got %+v", wantReset, b)
	}

	// Free plan with weekly-only primary window (10080 min >= 1440) uses weekly floor (5%).
	authWeeklyPrimary := &Auth{
		ID:       "codex-free",
		Provider: "codex",
		Status:   StatusActive,
		Quota: QuotaState{
			ObservedAt: observed,
			Signals: map[string]string{
				"X-Codex-Primary-Used-Percent":   "92", // 8% left: > 5% weekly, < 10% 5h
				"X-Codex-Primary-Window-Minutes": "10080",
				"X-Codex-Primary-Reset-At":       strconv.FormatInt(now.Add(72*time.Hour).Unix(), 10),
			},
		},
	}
	if b := EvaluateQuotaReserveWithPolicy(authWeeklyPrimary, "gpt-6.2-sol", now, policy); b.Blocked {
		t.Fatalf("expected 10080m primary window to use weekly 5%% floor (8%% left allowed), got %+v", b)
	}
}

func TestParseUsageProbeQuotaSignals(t *testing.T) {
	claudeBody := []byte(`{"five_hour":{"utilization":92,"resets_at":"2026-12-08T13:10:00Z"},"seven_day":{"utilization":14,"resets_at":"2026-12-15T00:00:00Z"}}`)
	headers := ParseUsageProbeQuotaSignals("claude", "https://api.anthropic.com/api/oauth/usage", claudeBody, nil)
	if headers == nil {
		t.Fatal("expected parsed claude usage headers")
	}
	if got := headers.Get("Anthropic-Ratelimit-Unified-5h-Utilization"); got != "0.9200" {
		t.Fatalf("unexpected 5h utilization header: %q", got)
	}
	if got := headers.Get("Anthropic-Ratelimit-Unified-5h-Reset"); got == "" {
		t.Fatal("expected 5h reset header")
	}

	codexBody := []byte(`{"plan_type":"plus","rate_limit":{"primary_window":{"used_percent":95,"limit_window_seconds":18000,"reset_at":1796740000},"secondary_window":{"used_percent":20,"limit_window_seconds":604800,"reset_at":1797200000}}}`)
	codexHeaders := ParseUsageProbeQuotaSignals("codex", "https://chatgpt.com/backend-api/wham/usage", codexBody, nil)
	if codexHeaders == nil {
		t.Fatal("expected parsed codex usage headers")
	}
	if got := codexHeaders.Get("X-Codex-Primary-Used-Percent"); got != "95" {
		t.Fatalf("unexpected codex primary used percent: %q", got)
	}
	if got := codexHeaders.Get("X-Codex-Primary-Window-Minutes"); got != "300" {
		t.Fatalf("unexpected codex primary window minutes: %q", got)
	}
}

type quotaReserveTestExecutor struct{ provider string }

func (e quotaReserveTestExecutor) Identifier() string { return e.provider }
func (e quotaReserveTestExecutor) Execute(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return cliproxyexecutor.Response{}, nil
}
func (e quotaReserveTestExecutor) ExecuteStream(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	return nil, nil
}
func (e quotaReserveTestExecutor) Refresh(context.Context, *Auth) (*Auth, error) { return nil, nil }
func (e quotaReserveTestExecutor) CountTokens(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return cliproxyexecutor.Response{}, nil
}
func (e quotaReserveTestExecutor) HttpRequest(context.Context, *Auth, *http.Request) (*http.Response, error) {
	return nil, nil
}

func TestManager_QuotaReserveHardStopFailoverAndOverride(t *testing.T) {
	prev := GlobalQuotaReservePolicy()
	defer SetGlobalQuotaReservePolicy(prev)

	mgr := NewManager(nil, &RoundRobinSelector{}, nil)
	mgr.RegisterExecutor(quotaReserveTestExecutor{provider: "claude"})
	mgr.SetQuotaReservePolicy(QuotaReservePolicy{
		Enabled:                    true,
		SessionMinRemainingPercent: 10,
		WeeklyMinRemainingPercent:  5,
	})

	ctx := context.Background()
	reg := registry.GetGlobalRegistry()
	models := []*registry.ModelInfo{{ID: "claude-opus-5-5"}, {ID: "claude-sonnet-5-5"}}
	reg.RegisterClient("claude-a", "claude", models)
	reg.RegisterClient("claude-b", "claude", models)
	t.Cleanup(func() {
		reg.UnregisterClient("claude-a")
		reg.UnregisterClient("claude-b")
	})

	authA := &Auth{ID: "claude-a", Provider: "claude", Status: StatusActive}
	authB := &Auth{ID: "claude-b", Provider: "claude", Status: StatusActive}
	if _, err := mgr.Register(ctx, authA); err != nil {
		t.Fatalf("register A: %v", err)
	}
	if _, err := mgr.Register(ctx, authB); err != nil {
		t.Fatalf("register B: %v", err)
	}

	resetFuture := strconv.FormatInt(time.Now().Add(2*time.Hour).Unix(), 10)
	// Account A drops to 9% remaining (<= 10% floor).
	mgr.ObserveQuotaSignals(ctx, "claude-a", "claude", http.Header{
		"Anthropic-Ratelimit-Unified-5h-Utilization": []string{"0.91"},
		"Anthropic-Ratelimit-Unified-5h-Reset":       []string{resetFuture},
	}, time.Now())

	// Selection must fail over to Account B.
	picked, _, err := mgr.pickNext(ctx, "claude", "claude-opus-5-5", cliproxyexecutor.Options{}, nil)
	if err != nil {
		t.Fatalf("expected failover to B, got err: %v", err)
	}
	if picked == nil || picked.ID != "claude-b" {
		t.Fatalf("expected claude-b, got %+v", picked)
	}

	// Account B also drops to 8% remaining -> hard stop (429 modelCooldownError).
	mgr.ObserveQuotaSignals(ctx, "claude-b", "claude", http.Header{
		"Anthropic-Ratelimit-Unified-5h-Utilization": []string{"0.92"},
		"Anthropic-Ratelimit-Unified-5h-Reset":       []string{resetFuture},
	}, time.Now())

	picked, _, err = mgr.pickNext(ctx, "claude", "claude-opus-5-5", cliproxyexecutor.Options{}, nil)
	if err == nil || picked != nil {
		t.Fatalf("expected hard stop when all accounts hit reserve, got picked=%+v err=%v", picked, err)
	}
	if statusCodeFromError(err) != http.StatusTooManyRequests {
		t.Fatalf("expected 429 status from hard stop, got %d (%v)", statusCodeFromError(err), err)
	}

	// Enable per-account bypass override on Account A -> immediately selectable again!
	if _, committed, errMod := mgr.Modify(ctx, "claude-a", 0, func(current *Auth) error {
		if current.Metadata == nil {
			current.Metadata = map[string]any{}
		}
		current.Metadata[MetadataKeyQuotaReserveOverride] = true
		return nil
	}); errMod != nil || !committed {
		t.Fatalf("modify claude-a bypass failed: committed=%v err=%v", committed, errMod)
	}

	picked, _, err = mgr.pickNext(ctx, "claude", "claude-opus-5-5", cliproxyexecutor.Options{}, nil)
	if err != nil || picked == nil || picked.ID != "claude-a" {
		t.Fatalf("expected claude-a after bypass override, got picked=%+v err=%v", picked, err)
	}

	// Lowering global floor to 5% makes Account B (at 8% remaining) available too.
	mgr.SetQuotaReservePolicy(QuotaReservePolicy{
		Enabled:                    true,
		SessionMinRemainingPercent: 5,
		WeeklyMinRemainingPercent:  5,
	})
	blocked, _, _ := isAuthBlockedForModel(mgr.auths["claude-b"], "claude-opus-5-5", time.Now())
	if blocked {
		t.Fatal("expected claude-b (8% left) unblocked after lowering global floor to 5%")
	}
}

func TestParseUsageProbeQuotaSignalsClaudeToleratesNonWindowFields(t *testing.T) {
	body := []byte(`{
		"five_hour": {"utilization": 5.0, "resets_at": "2026-12-09T05:49:59.807853+00:00"},
		"seven_day": {"utilization": 24.0, "resets_at": "2026-12-14T23:59:59.807874+00:00"},
		"seven_day_opus": null,
		"limits": [{"kind": "session", "percent": 5}],
		"member_dashboard_available": false,
		"extra_usage": {"is_enabled": false}
	}`)
	got := ParseUsageProbeQuotaSignals("claude", "https://api.anthropic.com/api/oauth/usage", body, nil)
	if got.Get("Anthropic-Ratelimit-Unified-5h-Utilization") != "0.0500" {
		t.Fatalf("5h utilization = %q", got.Get("Anthropic-Ratelimit-Unified-5h-Utilization"))
	}
	if got.Get("Anthropic-Ratelimit-Unified-7d-Utilization") != "0.2400" {
		t.Fatalf("7d utilization = %q", got.Get("Anthropic-Ratelimit-Unified-7d-Utilization"))
	}
	if got.Get("Anthropic-Ratelimit-Unified-7d-Reset") == "" {
		t.Fatal("7d reset missing")
	}
}
