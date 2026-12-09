package auth

import (
	"testing"
	"time"
)

func TestClassifyQuotaWindow(t *testing.T) {
	now := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name     string
		window   string
		remain   float64
		floor    float64
		velocity float64
		reset    time.Duration
		want     string
	}{
		{"at floor", "7d", 4, 5, 0, 30 * time.Hour, VerdictFloor},
		{"burning out before reset", "7d", 40, 5, 2, 72 * time.Hour, VerdictAtRisk},
		{"idle weekly near reset wastes quota", "7d", 35, 5, 0, 21 * time.Hour, VerdictUseNow},
		{"weekly far from reset is fine", "7d", 77, 5, 0, 6 * 24 * time.Hour, VerdictSaving},
		{"5h window never use-now", "5h", 90, 10, 0, time.Hour, VerdictSaving},
		{"burn covers the remainder", "7d", 30, 5, 1.2, 20 * time.Hour, VerdictSaving},
	}
	for _, tc := range cases {
		got := ClassifyQuotaWindow(tc.window, tc.remain, tc.floor, tc.velocity, now.Add(tc.reset), now)
		if got.Kind != tc.want {
			t.Errorf("%s: kind = %s (%s), want %s", tc.name, got.Kind, got.Headline, tc.want)
		}
		if got.Headline == "" {
			t.Errorf("%s: empty headline", tc.name)
		}
	}
	got := ClassifyQuotaWindow("7d", 35, 5, 0, now.Add(21*time.Hour), now)
	if got.ForfeitPercent != 30 || got.Headline != "Use now: ~30% expires in 21h" {
		t.Fatalf("use-now detail = %v %q", got.ForfeitPercent, got.Headline)
	}
}
