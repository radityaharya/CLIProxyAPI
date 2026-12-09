package auth

import (
	"context"
	"testing"
	"time"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// Mirrors the live case: a heavily used Pro account with days left versus an idle
// Team account whose weekly quota resets within a day.
func TestPaceAwareSelector_SpendsQuotaThatExpiresFirst(t *testing.T) {
	now := time.Now().UTC()
	pro := &Auth{ID: "claude-pro", Provider: "claude", Quota: QuotaState{ObservedAt: now, Signals: map[string]string{
		"Anthropic-Ratelimit-Unified-5h-Utilization": "0.05",
		"Anthropic-Ratelimit-Unified-5h-Reset":       formatUnix(now.Add(4 * time.Hour)),
		"Anthropic-Ratelimit-Unified-7d-Utilization": "0.23",
		"Anthropic-Ratelimit-Unified-7d-Reset":       formatUnix(now.Add(6 * 24 * time.Hour)),
	}}}
	team := &Auth{ID: "claude-team", Provider: "claude", Quota: QuotaState{ObservedAt: now, Signals: map[string]string{
		"Anthropic-Ratelimit-Unified-5h-Utilization": "0.00",
		"Anthropic-Ratelimit-Unified-5h-Reset":       formatUnix(now.Add(5 * time.Hour)),
		"Anthropic-Ratelimit-Unified-7d-Utilization": "0.65",
		"Anthropic-Ratelimit-Unified-7d-Reset":       formatUnix(now.Add(21 * time.Hour)),
	}}}

	// An idle 5h window that rolls over in minutes is not waste: its weekly quota
	// has four days left, so it must not outrank the expiring weekly quota.
	rolling := &Auth{ID: "claude-rolling", Provider: "claude", Quota: QuotaState{ObservedAt: now, Signals: map[string]string{
		"Anthropic-Ratelimit-Unified-5h-Utilization": "0.01",
		"Anthropic-Ratelimit-Unified-5h-Reset":       formatUnix(now.Add(5 * time.Minute)),
		"Anthropic-Ratelimit-Unified-7d-Utilization": "0.33",
		"Anthropic-Ratelimit-Unified-7d-Reset":       formatUnix(now.Add(103 * time.Hour)),
	}}}

	sel := &PaceAwareSelector{}
	picked, err := sel.Pick(context.Background(), "claude", "claude-sonnet-5-5", cliproxyexecutor.Options{}, []*Auth{pro, rolling, team})
	if err != nil {
		t.Fatal(err)
	}
	if picked.ID != "claude-team" {
		t.Fatalf("picked %s, want claude-team (its weekly quota expires in 21h)", picked.ID)
	}

	SetNextSessionPin("claude", "claude-pro", time.Minute)
	defer ClearNextSessionPin("claude")
	picked, err = sel.Pick(context.Background(), "claude", "claude-sonnet-5-5", cliproxyexecutor.Options{}, []*Auth{pro, team})
	if err != nil {
		t.Fatal(err)
	}
	if picked.ID != "claude-pro" {
		t.Fatalf("picked %s, want the pinned claude-pro", picked.ID)
	}

	ClearNextSessionPin("claude")
	SetNextSessionPin("claude", "claude-missing", time.Minute)
	picked, _ = sel.Pick(context.Background(), "claude", "claude-sonnet-5-5", cliproxyexecutor.Options{}, []*Auth{pro, team})
	if picked.ID != "claude-team" {
		t.Fatalf("an ineligible pin must fall back to pacing, got %s", picked.ID)
	}
}
