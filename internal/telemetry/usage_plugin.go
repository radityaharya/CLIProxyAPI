package telemetry

import (
	"context"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
)

// UsageObserverCallback is an optional hook invoked on every completed request record
// (used to feed live TTFT/error health into sdk/cliproxy/auth without import cycles).
type UsageObserverCallback func(authID string, ttftMs int64, failed bool, truncated bool)

// UsagePlugin bridges sdk/cliproxy/usage records into persistent telemetry and SSE.
type UsagePlugin struct {
	onHealth UsageObserverCallback
}

// NewUsagePlugin creates the persistent telemetry usage plugin.
func NewUsagePlugin(onHealth UsageObserverCallback) *UsagePlugin {
	return &UsagePlugin{onHealth: onHealth}
}

// HandleUsage records every completed upstream attempt into persistent rollups, health, and SSE.
func (p *UsagePlugin) HandleUsage(_ context.Context, rec usage.Record) {
	ts := rec.RequestedAt
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	ev := UsageEvent{
		Timestamp:           ts.UTC(),
		Provider:            strings.ToLower(strings.TrimSpace(rec.Provider)),
		Model:               strings.TrimSpace(rec.Model),
		AuthID:              strings.TrimSpace(rec.AuthID),
		APIKeyHash:          HashAPIKey(rec.APIKey),
		SessionID:           strings.TrimSpace(rec.SessionID),
		Stream:              rec.Stream,
		Failed:              rec.Failed,
		StatusCode:          rec.Fail.StatusCode,
		FailureCode:         strings.TrimSpace(rec.Fail.Code),
		InputTokens:         rec.Detail.InputTokens,
		OutputTokens:        rec.Detail.OutputTokens,
		ReasoningTokens:     rec.Detail.ReasoningTokens,
		CacheReadTokens:     max(rec.Detail.CacheReadTokens, rec.Detail.CachedTokens),
		CacheCreationTokens: rec.Detail.CacheCreationTokens,
		TotalTokens:         rec.Detail.TotalTokens,
		TTFTMs:              rec.TTFT.Milliseconds(),
		LatencyMs:           rec.Latency.Milliseconds(),
	}
	if store := DefaultStore(); store != nil {
		store.RecordUsage(ev)
	}
	if p != nil && p.onHealth != nil && ev.AuthID != "" {
		truncated := ev.FailureCode == usage.FailureStreamTruncatedCode
		p.onHealth(ev.AuthID, ev.TTFTMs, ev.Failed, truncated)
	}
	DefaultSSEHub().Publish("usage", ev)
}
