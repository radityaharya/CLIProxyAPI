package telemetry

import (
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func meanOf(w [7][24]float64) float64 {
	var s float64
	for d := range w {
		for h := range w[d] {
			s += w[d][h]
		}
	}
	return s / 168
}

func TestParseSeedJSONL(t *testing.T) {
	in := "# comment\n\n" +
		`{"hour":"2026-11-02T10","tokens":100,"requests":2}` + "\n" +
		`{"ts":"2026-11-02T10:30:00+07:00","input_tokens":30,"output_tokens":20}` + "\n"
	rows, err := ParseSeedJSONL(strings.NewReader(in))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(rows) != 2 || rows[0].Hour != "2026-11-02T03" || rows[0].Tokens != 50 || rows[1].Tokens != 100 || rows[1].Requests != 2 {
		t.Fatalf("unexpected rows: %+v", rows)
	}
	if _, err := ParseSeedJSONL(strings.NewReader("{bad")); err == nil || !strings.Contains(err.Error(), "line 1") {
		t.Fatalf("expected line error, got %v", err)
	}
	if _, err := ParseSeedJSONL(strings.NewReader(`{"hour":"2026-11-02T10","tokens":-1}`)); err == nil {
		t.Fatal("expected negative error")
	}
}

func TestComputeUsageProfile_FlatWhenEmpty(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	p := computeUsageProfile(nil, nil, DefaultProfileSettings(), now)
	if p.Phase != "flat" || math.Abs(meanOf(p.Weights)-1) > 1e-9 {
		t.Fatalf("unexpected flat profile: phase=%s mean=%v", p.Phase, meanOf(p.Weights))
	}
	left, ok := p.WeightedTimeLeft(now.Add(84*time.Hour), 168, now)
	if !ok || math.Abs(left-0.5) > 1e-6 {
		t.Fatalf("flat weighted time left = %v ok=%v, want 0.5", left, ok)
	}
}

func TestComputeUsageProfile_SeedFollowsDataAndLiveTakesOver(t *testing.T) {
	loc, _ := time.LoadLocation("Asia/Jakarta")
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	seed := map[time.Time]float64{}
	live := map[time.Time]float64{}
	// Eight weeks of evenly used hours, every day identical.
	for t0 := now.Add(-56 * 24 * time.Hour).Truncate(time.Hour); t0.Before(now); t0 = t0.Add(time.Hour) {
		l := t0.In(loc).Hour()
		if l >= 9 && l < 18 {
			seed[t0] = 1000
		}
	}
	settings := DefaultProfileSettings()
	p := computeUsageProfile(nil, seed, settings, now)
	if p.Phase != "seed" {
		t.Fatalf("phase = %s", p.Phase)
	}
	if math.Abs(p.DayShare[time.Sunday]-p.DayShare[time.Wednesday]) > 0.01 {
		t.Fatalf("identical days should weigh equally: sunday %.3f vs wednesday %.3f", p.DayShare[time.Sunday], p.DayShare[time.Wednesday])
	}

	// Live data that uses weekends fully, for many weeks, should dominate the seed.
	for t0 := now.Add(-20 * 7 * 24 * time.Hour).Truncate(time.Hour); t0.Before(now); t0 = t0.Add(time.Hour) {
		l := t0.In(loc).Hour()
		if l >= 9 && l < 18 {
			live[t0] = 1000
		}
	}
	pl := computeUsageProfile(live, seed, settings, now)
	if pl.Phase != "live" {
		t.Fatalf("phase = %s, want live", pl.Phase)
	}
	if pl.SeedShare > 0.1 {
		t.Fatalf("seed share %.3f too high after 20 weeks", pl.SeedShare)
	}
	if pl.DayShare[time.Sunday] < pl.DayShare[time.Wednesday]*0.85 {
		t.Fatalf("live data should lift sunday: %.3f vs %.3f", pl.DayShare[time.Sunday], pl.DayShare[time.Wednesday])
	}
}

func TestWeightedTimeLeft_QuietWeekendLowersIdeal(t *testing.T) {
	loc, _ := time.LoadLocation("Asia/Jakarta")
	now := time.Date(2026, 12, 9, 5, 0, 0, 0, time.UTC) // Wed 12:00 Jakarta
	seed := map[time.Time]float64{}
	for t0 := now.Add(-56 * 24 * time.Hour).Truncate(time.Hour); t0.Before(now); t0 = t0.Add(time.Hour) {
		if wd := t0.In(loc).Weekday(); wd != time.Saturday && wd != time.Sunday {
			seed[t0] = 100
		}
	}
	p := computeUsageProfile(nil, seed, DefaultProfileSettings(), now)
	reset := time.Date(2026, 12, 14, 2, 0, 0, 0, time.UTC) // Mon 09:00 Jakarta
	weighted, ok := p.WeightedTimeLeft(reset, 168, now)
	if !ok {
		t.Fatal("expected weighted value")
	}
	linear := reset.Sub(now).Hours() / 168
	if weighted >= linear {
		t.Fatalf("weighted %.3f should be below linear %.3f when the data shows quiet weekends", weighted, linear)
	}
}

func TestStoreUsageProfile_ImportReplaceDeleteAndSettings(t *testing.T) {
	store, err := InitDefaultStore(filepath.Join(t.TempDir(), "telemetry.db"), "")
	if err != nil {
		t.Fatalf("init: %v", err)
	}
	defer func() { _ = store.Close() }()

	rows := []SeedHour{{Hour: "2026-11-02T03", Tokens: 100, Requests: 1}, {Hour: "2026-11-03T04", Tokens: 50, Requests: 1}}
	if _, err := store.ImportProfileSeed("bad name", rows); err == nil {
		t.Fatal("expected invalid source error")
	}
	if _, err := store.ImportProfileSeed("laptop", rows); err != nil {
		t.Fatalf("import: %v", err)
	}
	if _, err := store.ImportProfileSeed("laptop", rows[:1]); err != nil {
		t.Fatalf("re-import: %v", err)
	}
	p := store.UsageProfile(time.Now().UTC())
	if len(p.Sources) != 1 || p.Sources[0].Hours != 1 || p.SeedHours != 1 {
		t.Fatalf("re-import should replace: %+v", p.Sources)
	}

	seedWeeks := 5.0
	if _, err := store.UpdateProfileSettings(ProfileSettingsPatch{SeedWeeks: &seedWeeks}); err != nil {
		t.Fatalf("settings: %v", err)
	}
	bad := "Mars/Base"
	if _, err := store.UpdateProfileSettings(ProfileSettingsPatch{Timezone: &bad}); err == nil {
		t.Fatal("expected timezone error")
	}
	if got := store.ProfileSettings().SeedWeeks; got != 5 {
		t.Fatalf("seed_weeks not persisted: %v", got)
	}

	if n, err := store.DeleteProfileSeed(""); err != nil || n != 1 {
		t.Fatalf("delete all: n=%d err=%v", n, err)
	}
	if p := store.UsageProfile(time.Now().UTC().Add(time.Hour)); p.SeedHours != 0 || len(p.Sources) != 0 {
		t.Fatalf("seed not removed: %+v", p.Sources)
	}
}
