package auth

import (
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

func TestQuotaReserveSchedulesAndPreResetRelax(t *testing.T) {
	// Monday 14:00 UTC -> work schedule raises floor to 25%
	monAfternoon := time.Date(2026, 12, 7, 14, 0, 0, 0, time.UTC)
	policy := QuotaReservePolicy{
		Enabled:                     true,
		SessionMinRemainingPercent:  10,
		WeeklyMinRemainingPercent:   5,
		AutoRelaxBeforeResetMinutes: 30,
		Schedules: []internalconfig.QuotaReserveSchedule{{
			Name:                       "work-hours",
			Days:                       []string{"mon", "tue", "wed", "thu", "fri"},
			Start:                      "09:00",
			End:                        "18:00",
			Timezone:                   "UTC",
			SessionMinRemainingPercent: 25,
			WeeklyMinRemainingPercent:  15,
		}},
	}

	a := &Auth{
		ID:       "claude-work",
		Provider: "claude",
		Quota: QuotaState{
			ObservedAt: monAfternoon,
			Signals: map[string]string{
				"Anthropic-Ratelimit-Unified-5h-Utilization": "0.80", // 20% left
				"Anthropic-Ratelimit-Unified-5h-Reset":       formatUnix(monAfternoon.Add(2 * time.Hour)),
			},
		},
	}

	// Under work-hours (25% floor), 20% left IS blocked.
	if b := EvaluateQuotaReserveWithPolicy(a, "claude-opus-5-5", monAfternoon, policy); !b.Blocked {
		t.Fatalf("expected block under 25%% work-hours schedule, got %+v", b)
	}

	// Pre-reset auto-relax: 20 minutes left before reset (<= 30 min relax window) -> NOT blocked!
	a.Quota.Signals["Anthropic-Ratelimit-Unified-5h-Reset"] = formatUnix(monAfternoon.Add(20 * time.Minute))
	if b := EvaluateQuotaReserveWithPolicy(a, "claude-opus-5-5", monAfternoon, policy); b.Blocked {
		t.Fatalf("expected pre-reset auto-relax to unblock within 30m of reset, got %+v", b)
	}
}

func TestAuthHealthPenaltyAndScopedClientKeysAndVirtualModels(t *testing.T) {
	// 1. Health penalty slows down pace score
	tracker := DefaultAuthHealthTracker()
	for i := 0; i < 6; i++ {
		tracker.Observe("slow-auth", 10000, true, false)
	}
	if pen := tracker.SoftPenalty("slow-auth"); pen >= 0 {
		t.Fatalf("expected negative health penalty for slow/failing auth, got %v", pen)
	}

	// 2. Scoped client keys: model glob + provider filter + RPM
	cks := DefaultClientKeyPolicyStore()
	cks.Configure([]internalconfig.ClientKeyConfig{{
		ID:               "bot-1",
		Name:             "background-bot",
		Key:              "sk-bot-secret",
		AllowedModels:    []string{"gemini-*"},
		DeniedModels:     []string{"claude-*"},
		AllowedProviders: []string{"antigravity"},
		RPMLimit:         1,
	}})
	if ok, code, _ := cks.CheckAccess("sk-bot-secret", "claude-opus-5-5", time.Now().UTC()); ok || code != 403 {
		t.Fatalf("expected 403 for denied model, got ok=%v code=%d", ok, code)
	}
	if ok, code, _ := cks.CheckAccess("sk-bot-secret", "gemini-4-hydrogen-xhigh", time.Now().UTC()); !ok || code != 200 {
		t.Fatalf("expected 200 for allowed model, got ok=%v code=%d", ok, code)
	}
	if ok, code, _ := cks.CheckAccess("sk-bot-secret", "gemini-4-hydrogen-xhigh", time.Now().UTC()); ok || code != 429 {
		t.Fatalf("expected 429 on 2nd request within 1 RPM, got ok=%v code=%d", ok, code)
	}
	filtered := cks.FilterProvidersForKey("sk-bot-secret", []string{"claude", "antigravity"})
	if len(filtered) != 1 || filtered[0] != "antigravity" {
		t.Fatalf("unexpected filtered providers: %v", filtered)
	}

	// 3. Virtual models & context rules
	vms := DefaultVirtualModelStore()
	vms.Configure([]internalconfig.VirtualModelConfig{{
		ID:       "auto/sonnet",
		Strategy: "priority",
		Targets: []internalconfig.VirtualModelTarget{
			{Model: "claude-sonnet-5-5", Provider: "claude"},
			{Model: "gemini-4-hydrogen-xhigh", Provider: "antigravity"},
		},
		Rules: []internalconfig.VirtualModelRule{{
			Name:           "long-context",
			MinInputTokens: 100000,
			TargetModel:    "gemini-4-hydrogen-xhigh",
		}},
	}})
	resShort := vms.Resolve("auto/sonnet", VirtualModelContext{EstimatedInputTokens: 2000}, nil)
	if !resShort.Matched || resShort.TargetModel != "claude-sonnet-5-5" {
		t.Fatalf("unexpected short-context resolution: %+v", resShort)
	}
	resLong := vms.Resolve("auto/sonnet", VirtualModelContext{EstimatedInputTokens: 150000}, nil)
	if !resLong.Matched || resLong.TargetModel != "gemini-4-hydrogen-xhigh" || resLong.RuleName != "long-context" {
		t.Fatalf("unexpected long-context resolution: %+v", resLong)
	}
}
