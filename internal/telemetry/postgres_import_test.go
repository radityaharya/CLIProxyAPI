package telemetry

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Runs only when TEST_POSTGRES_DSN points at a disposable database.
func TestPostgresProfileAndInsights(t *testing.T) {
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("TEST_POSTGRES_DSN not set")
	}
	pg, err := NewPostgresSink(dsn)
	if err != nil {
		t.Fatalf("sink: %v", err)
	}
	for _, q := range []string{`TRUNCATE cpa_usage_imports, cpa_profile_settings, cpa_meta, cpa_usage_records`} {
		if _, err := pg.pool.Exec(pgTestCtx(t), q); err != nil {
			t.Fatalf("truncate: %v", err)
		}
	}
	pg.Close()

	// legacy bbolt data that must migrate exactly once
	dbPath := filepath.Join(t.TempDir(), "telemetry.db")
	legacy, err := InitDefaultStore(dbPath, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.ImportProfileSeed("old-box", []SeedHour{{Hour: "2026-11-02T03", Tokens: 100, Requests: 1}}); err != nil {
		t.Fatal(err)
	}
	seedWeeks := 4.0
	if _, err := legacy.UpdateProfileSettings(ProfileSettingsPatch{SeedWeeks: &seedWeeks}); err != nil {
		t.Fatal(err)
	}
	legacy.RecordUsage(UsageEvent{Timestamp: time.Date(2026, 11, 5, 4, 0, 0, 0, time.UTC), Provider: "claude", Model: "claude-sonnet-5-5", AuthID: "a", InputTokens: 10, OutputTokens: 5})
	_ = legacy.Close()

	store, err := InitDefaultStore(dbPath, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	if got := store.ProfileSettings().SeedWeeks; got != 4 {
		t.Fatalf("settings not migrated: %v", got)
	}
	p := store.UsageProfile(time.Now().UTC())
	if len(p.Sources) != 1 || p.Sources[0].Name != "old-box" || p.SeedHours != 1 || p.LiveHours != 1 {
		t.Fatalf("migration result: sources=%+v seedHours=%d liveHours=%d", p.Sources, p.SeedHours, p.LiveHours)
	}

	// a second start must not duplicate the backfill
	_ = store.Close()
	store2, err := InitDefaultStore(dbPath, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store2.Close() }()
	if p := store2.UsageProfile(time.Now().UTC().Add(time.Hour)); p.LiveHours != 1 {
		t.Fatalf("rollups duplicated: live hours %d", p.LiveHours)
	}

	rows, err := ParseSeedJSONL(strings.NewReader(
		`{"hour":"2026-11-10T02","provider":"codex","model":"gpt-6-astra","tokens":300,"requests":2,"input_tokens":200,"output_tokens":100,"cache_read_tokens":50}` + "\n" +
			`{"hour":"2026-11-10T02","provider":"antigravity","model":"gemini-4-neon","tokens":700,"requests":3}` + "\n"))
	if err != nil || len(rows) != 2 {
		t.Fatalf("parse: %v %+v", err, rows)
	}
	if _, err := store2.ImportProfileSeed("live", rows); err == nil {
		t.Fatal("reserved source name must be rejected")
	}
	meta, err := store2.ImportProfileSeed("laptop", rows)
	if err != nil || meta.Hours != 1 || meta.Tokens != 1000 || meta.Requests != 5 {
		t.Fatalf("import: %v %+v", err, meta)
	}
	if _, err := store2.ImportProfileSeed("laptop", rows); err != nil {
		t.Fatalf("re-import must be idempotent: %v", err)
	}

	now := time.Now().UTC()
	all := store2.Insights(0, "all", now)
	if !all.Available || all.Totals.Tokens != 1115 || all.Totals.Requests != 7 {
		t.Fatalf("all totals: %+v reason=%q", all.Totals, all.Reason)
	}
	imported := store2.Insights(0, "imported", now)
	if imported.Totals.Tokens != 1100 { // old-box (100) + laptop (1000)
		t.Fatalf("imported totals: %+v", imported.Totals)
	}
	live := store2.Insights(0, "live", now)
	if live.Totals.Tokens != 15 {
		t.Fatalf("live totals: %+v", live.Totals)
	}
	if len(imported.ByModel) < 2 || imported.ByModel[0].Key != "gemini-4-neon" {
		t.Fatalf("by model: %+v", imported.ByModel)
	}
	if imported.Heatmap[2][9] != 1000 { // Tue 2026-11-10 02:00 UTC = 09:00 Jakarta
		t.Fatalf("heatmap should use the profile timezone: %+v", imported.Heatmap[2])
	}

	for _, days := range []int{0, 7, 30} {
		for _, filter := range []string{"all", "live", "imported"} {
			if r := store2.Insights(days, filter, now); !r.Available {
				t.Fatalf("insights days=%d filter=%s: %s", days, filter, r.Reason)
			}
		}
	}

	if n, err := store2.DeleteProfileSeed("laptop"); err != nil || n != 1 {
		t.Fatalf("delete: %d %v", n, err)
	}
}

func pgTestCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}
