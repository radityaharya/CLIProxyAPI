package auth

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func TestPaceAwareSelector_PrefersBehindPaceAndRotatesTies(t *testing.T) {
	now := time.Now().UTC()
	// Account A: 5h resets in 1h (ideal 20% left), actual 70% left -> +50 behind pace!
	authA := &Auth{
		ID:       "claude-a",
		Provider: "claude",
		Label:    "claude-a",
		Quota: QuotaState{
			ObservedAt: now,
			Signals: map[string]string{
				"Anthropic-Ratelimit-Unified-5h-Utilization": "0.30",
				"Anthropic-Ratelimit-Unified-5h-Reset":       formatUnix(now.Add(1 * time.Hour)),
				"Anthropic-Ratelimit-Unified-7d-Utilization": "0.20",
				"Anthropic-Ratelimit-Unified-7d-Reset":       formatUnix(now.Add(3 * 24 * time.Hour)),
			},
		},
	}
	// Account B: 5h resets in 4h (ideal 80% left), actual 30% left -> -50 ahead of pace!
	authB := &Auth{
		ID:       "claude-b",
		Provider: "claude",
		Label:    "claude-b",
		Quota: QuotaState{
			ObservedAt: now,
			Signals: map[string]string{
				"Anthropic-Ratelimit-Unified-5h-Utilization": "0.70",
				"Anthropic-Ratelimit-Unified-5h-Reset":       formatUnix(now.Add(4 * time.Hour)),
				"Anthropic-Ratelimit-Unified-7d-Utilization": "0.60",
				"Anthropic-Ratelimit-Unified-7d-Reset":       formatUnix(now.Add(5 * 24 * time.Hour)),
			},
		},
	}

	snapA := ComputeAuthPaceScore(authA, "claude-opus-5-5", now)
	snapB := ComputeAuthPaceScore(authB, "claude-opus-5-5", now)
	if !snapA.HasSignal || snapA.Status != "behind" || snapA.Score <= 0 {
		t.Fatalf("expected authA behind pace with positive score, got %+v", snapA)
	}
	if !snapB.HasSignal || snapB.Status != "ahead" || snapB.Score >= 0 {
		t.Fatalf("expected authB ahead of pace with negative score, got %+v", snapB)
	}

	sel := &PaceAwareSelector{}
	picked, err := sel.Pick(context.Background(), "claude", "claude-opus-5-5", cliproxyexecutor.Options{}, []*Auth{authB, authA})
	if err != nil {
		t.Fatalf("PaceAwareSelector.Pick failed: %v", err)
	}
	if picked.ID != "claude-a" {
		t.Fatalf("picked = %q, want claude-a (behind pace)", picked.ID)
	}

	// Tie-break rotation: two cold-start credentials with equal neutral score rotate.
	cold1 := &Auth{ID: "ag-1", Provider: "antigravity"}
	cold2 := &Auth{ID: "ag-2", Provider: "antigravity"}
	p1, err := sel.Pick(context.Background(), "antigravity", "gemini-4-hydrogen-xhigh", cliproxyexecutor.Options{}, []*Auth{cold1, cold2})
	if err != nil {
		t.Fatalf("pick 1 failed: %v", err)
	}
	p2, err := sel.Pick(context.Background(), "antigravity", "gemini-4-hydrogen-xhigh", cliproxyexecutor.Options{}, []*Auth{cold1, cold2})
	if err != nil {
		t.Fatalf("pick 2 failed: %v", err)
	}
	if p1.ID == p2.ID {
		t.Fatalf("expected tie-break rotation across equal-score credentials, got %q twice", p1.ID)
	}
}

func TestAntigravityQuotaReserve_ProbeSignalsAndHardStop(t *testing.T) {
	now := time.Now().UTC()
	reset := now.Add(2 * time.Hour).Format(time.RFC3339)
	body := []byte(`{
		"models": {
			"gemini-4-hydrogen-xhigh": {
				"quotaInfo": {"remainingFraction": 0.08, "resetTime": "` + reset + `"}
			},
			"gemini-3-flash": {
				"quotaInfo": {"remainingFraction": 0.85, "resetTime": "` + reset + `"}
			}
		}
	}`)
	headers := ParseUsageProbeQuotaSignals("antigravity", "https://daily-cloudcode-pa.googleapis.com/v1internal:fetchAvailableModels", body, nil)
	if len(headers) == 0 {
		t.Fatal("expected parsed Antigravity quota headers")
	}

	a := &Auth{ID: "ag-pro1", Provider: "antigravity"}
	if !a.Quota.ObserveProbeHeadersForProvider("antigravity", headers, now) {
		t.Fatal("ObserveProbeHeadersForProvider returned false for antigravity")
	}
	// Passive response header observation must NOT clear probe-observed Antigravity signals.
	a.Quota.ObserveResponseHeadersForProvider("antigravity", http.Header{"Content-Type": []string{"application/json"}}, now)
	if len(a.Quota.Signals) == 0 {
		t.Fatal("expected passive response observation to preserve Antigravity probe signals")
	}

	policy := QuotaReservePolicy{Enabled: true, SessionMinRemainingPercent: 10, WeeklyMinRemainingPercent: 5}
	block := EvaluateQuotaReserveWithPolicy(a, "gemini-4-hydrogen-xhigh", now, policy)
	if !block.Blocked {
		t.Fatalf("expected gemini-4-hydrogen-xhigh (8%% left <= 10%% floor) to be blocked, got %+v", block)
	}
	flashBlock := EvaluateQuotaReserveWithPolicy(a, "gemini-3-flash", now, policy)
	if flashBlock.Blocked {
		t.Fatalf("expected gemini-3-flash (85%% left) not to be blocked, got %+v", flashBlock)
	}
	// Summary (model == "") surfaces the lowest remaining model.
	summaryBlock := EvaluateQuotaReserveWithPolicy(a, "", now, policy)
	if !summaryBlock.Blocked || summaryBlock.Window != "ag:gemini-4-hydrogen-xhigh" {
		t.Fatalf("expected summary block on ag:gemini-4-hydrogen-xhigh, got %+v", summaryBlock)
	}
}

func TestRoutingTraceBuffer_RecordsAndFilters(t *testing.T) {
	buf := NewRoutingTraceBuffer(3)
	buf.Record(RoutingDecisionRecord{RequestedModel: "claude-opus-5-5", Outcome: "routed", SelectedLabel: "a"})
	buf.Record(RoutingDecisionRecord{RequestedModel: "gemini-4-hydrogen-xhigh", Outcome: "routed", SelectedLabel: "b"})
	buf.Record(RoutingDecisionRecord{RequestedModel: "claude-opus-5-5", Outcome: "fallback_routed", FallbackFrom: "claude-opus-5-5", EffectiveModel: "claude-sonnet-5-5"})
	buf.Record(RoutingDecisionRecord{RequestedModel: "claude-haiku-5-5", Outcome: "quota_reserve"})

	all := buf.List(10, "")
	if len(all) != 3 {
		t.Fatalf("expected ring buffer cap 3, got %d", len(all))
	}
	if all[0].RequestedModel != "claude-haiku-5-5" {
		t.Fatalf("expected newest first (claude-haiku-5-5), got %q", all[0].RequestedModel)
	}
	filtered := buf.List(10, "fallback_routed")
	if len(filtered) != 1 || filtered[0].EffectiveModel != "claude-sonnet-5-5" {
		t.Fatalf("unexpected filter results: %+v", filtered)
	}
	buf.Clear()
	if len(buf.List(10, "")) != 0 {
		t.Fatal("expected empty buffer after Clear()")
	}
}

func TestAlertDispatcher_WebhookAndDebounce(t *testing.T) {
	var hits atomic.Int32
	var lastTitle atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		body, _ := io.ReadAll(r.Body)
		var m map[string]any
		if json.Unmarshal(body, &m) == nil {
			if title, ok := m["title"].(string); ok {
				lastTitle.Store(title)
			}
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	d := NewAlertDispatcher()
	d.Configure(internalconfig.AlertsConfig{
		Enabled:         true,
		CooldownSeconds: 300,
		Events:          []string{AlertEventQuotaReserve},
		Webhooks: []internalconfig.AlertWebhook{{
			Name:    "test-generic",
			Type:    "generic",
			URL:     srv.URL,
			Enabled: true,
		}},
	})

	results := d.SendTest(context.Background())
	if len(results) != 1 || !results[0].Success {
		t.Fatalf("expected successful test delivery, got %+v", results)
	}
	if !d.Emit(AlertPayload{Event: AlertEventQuotaReserve, Title: "Reserve Hit", Message: "5h floor hit", Target: "acct-1"}) {
		t.Fatal("expected first Emit to succeed")
	}
	if d.Emit(AlertPayload{Event: AlertEventQuotaReserve, Title: "Reserve Hit", Message: "5h floor hit", Target: "acct-1"}) {
		t.Fatal("expected duplicate Emit within cooldown to be debounced")
	}
	// Wait briefly for async goroutine
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && hits.Load() < 2 {
		time.Sleep(10 * time.Millisecond)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected 2 webhook hits (1 test + 1 emit), got %d", hits.Load())
	}
}

func formatUnix(ts time.Time) string {
	return json.Number(time.Unix(ts.Unix(), 0).Format("2006")).String()[:0] + func() string {
		b, _ := json.Marshal(ts.Unix())
		return string(b)
	}()
}
