package telemetry

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestTelemetryStore_UsageAnalyticsBurnRateAndConfigHistory(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "telemetry.db")
	store, err := InitDefaultStore(dbPath, "")
	if err != nil {
		t.Fatalf("InitDefaultStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	now := time.Now().UTC()
	keyHash := HashAPIKey("sk-test-client-1")

	store.RecordUsage(UsageEvent{
		Timestamp:       now.Add(-10 * time.Minute),
		Provider:        "claude",
		Model:           "claude-opus-5-5",
		AuthID:          "claude-1",
		APIKeyHash:      keyHash,
		InputTokens:     10000,
		OutputTokens:    2000,
		CacheReadTokens: 8000,
		TTFTMs:          650,
		LatencyMs:       2400,
	})
	store.RecordUsage(UsageEvent{
		Timestamp:    now.Add(-5 * time.Minute),
		Provider:     "antigravity",
		Model:        "gemini-4-hydrogen-xhigh",
		AuthID:       "ag-1",
		APIKeyHash:   keyHash,
		InputTokens:  5000,
		OutputTokens: 1000,
		TTFTMs:       900,
		LatencyMs:    1800,
		Failed:       true,
	})

	analytics := store.QueryAnalytics("24h", now)
	if analytics.Summary.Requests != 2 || analytics.Summary.Errors != 1 {
		t.Fatalf("unexpected summary: %+v", analytics.Summary)
	}
	if analytics.Summary.CacheHitRatioPct <= 0 {
		t.Fatalf("expected positive cache hit ratio, got %+v", analytics.Summary)
	}
	if analytics.Summary.EstimatedUSDSaved <= 0 {
		t.Fatalf("expected positive estimated USD saved, got %+v", analytics.Summary)
	}
	if daily, weekly := store.GetClientKeyTokenUsage(keyHash, now); daily != 18000 || weekly != 18000 {
		t.Fatalf("client key token usage = (%d, %d), want (18000, 18000)", daily, weekly)
	}

	// Burn rate forecasting
	store.RecordQuotaSample("claude-1", "5h", 80, now.Add(-60*time.Minute))
	store.RecordQuotaSample("claude-1", "5h", 50, now)
	fc := store.ForecastBurnRate("claude-1", "5h", 50, 10, now.Add(3*time.Hour), now)
	if fc.VelocityPctPerHour < 25 || fc.VelocityPctPerHour > 35 {
		t.Fatalf("unexpected velocity: %+v", fc)
	}
	if fc.SurvivesToReset {
		t.Fatalf("expected survives_to_reset=false (40%% usable at 30%%/hr < 3h reset), got %+v", fc)
	}

	// Config revisions
	rev1, err := store.SaveConfigRevision("port: 8317\n", "test")
	if err != nil {
		t.Fatalf("SaveConfigRevision 1: %v", err)
	}
	_, err = store.SaveConfigRevision("port: 8318\n", "test")
	if err != nil {
		t.Fatalf("SaveConfigRevision 2: %v", err)
	}
	revs := store.ListConfigRevisions(false)
	if len(revs) != 2 {
		t.Fatalf("expected 2 config revisions, got %d", len(revs))
	}
	gotRev, ok := store.GetConfigRevision(rev1.ID)
	if !ok || !strings.Contains(gotRev.YAML, "8317") {
		t.Fatalf("GetConfigRevision mismatch: %+v", gotRev)
	}

	// Prometheus rendering
	prom := RenderPrometheus(PrometheusSnapshot{
		InFlightRequests: 2,
		ActiveSessions:   3,
		Analytics24h:     analytics,
	})
	if !strings.Contains(prom, "cpa_inflight_requests 2") || !strings.Contains(prom, "cpa_cache_hit_ratio_24h_percent") {
		t.Fatalf("unexpected prometheus output:\n%s", prom)
	}
}
