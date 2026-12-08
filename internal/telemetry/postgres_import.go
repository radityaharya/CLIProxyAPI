package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

const pgOpTimeout = 20 * time.Second

func pgCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), pgOpTimeout)
}

func orUnknown(s string) string {
	if s == "" {
		return "unknown"
	}
	return s
}

func hourStart(s string) (time.Time, error) {
	return time.ParseInLocation(profileHourLayout, s, time.UTC)
}

var usageRecordColumns = []string{
	"ts", "provider", "model", "auth_id", "api_key_hash", "session_id", "stream", "failed", "status_code",
	"input_tokens", "output_tokens", "reasoning_tokens", "cache_read_tokens", "cache_creation_tokens",
	"total_tokens", "ttft_ms", "latency_ms", "estimated_usd", "requests", "errors", "source",
}

func importRecordRow(source string, r SeedHour) ([]any, error) {
	ts, err := hourStart(r.Hour)
	if err != nil {
		return nil, fmt.Errorf("hour %q: %w", r.Hour, err)
	}
	return []any{ts, orUnknown(r.Provider), orUnknown(r.Model), "import:" + source, "", "", false, false, 0,
		r.InputTokens, r.OutputTokens, r.ReasoningTokens, r.CacheReadTokens, r.CacheCreationTokens,
		r.Tokens, int64(0), int64(0), r.EstimatedUSD, r.Requests, int64(0), source}, nil
}

// ReplaceUsageImport atomically replaces every usage record previously imported
// under source. Imported rows live in the same table as live proxy traffic.
func (p *PostgresSink) ReplaceUsageImport(source string, rows []SeedHour) error {
	ctx, cancel := pgCtx()
	defer cancel()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := replaceImportTx(ctx, tx, source, rows, time.Now().UTC()); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func replaceImportTx(ctx context.Context, tx pgx.Tx, source string, rows []SeedHour, at time.Time) error {
	if _, err := tx.Exec(ctx, `DELETE FROM cpa_usage_records WHERE source = $1`, source); err != nil {
		return err
	}
	data := make([][]any, 0, len(rows))
	for _, r := range rows {
		row, err := importRecordRow(source, r)
		if err != nil {
			return err
		}
		data = append(data, row)
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"cpa_usage_records"}, usageRecordColumns, pgx.CopyFromRows(data)); err != nil {
		return err
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO cpa_usage_imports (source, imported_at) VALUES ($1, $2)
		 ON CONFLICT (source) DO UPDATE SET imported_at = EXCLUDED.imported_at`, source, at)
	return err
}

// DeleteUsageImports removes one imported source, or every imported source when
// source is empty. Live proxy records are never touched.
func (p *PostgresSink) DeleteUsageImports(source string) (int, error) {
	ctx, cancel := pgCtx()
	defer cancel()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var n int64
	if source == "" {
		if _, err := tx.Exec(ctx, `DELETE FROM cpa_usage_records WHERE source IN (SELECT source FROM cpa_usage_imports)`); err != nil {
			return 0, err
		}
		res, err := tx.Exec(ctx, `DELETE FROM cpa_usage_imports`)
		if err != nil {
			return 0, err
		}
		n = res.RowsAffected()
	} else {
		if _, err := tx.Exec(ctx, `DELETE FROM cpa_usage_records WHERE source = $1 AND source IN (SELECT source FROM cpa_usage_imports)`, source); err != nil {
			return 0, err
		}
		res, err := tx.Exec(ctx, `DELETE FROM cpa_usage_imports WHERE source = $1`, source)
		if err != nil {
			return 0, err
		}
		n = res.RowsAffected()
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return int(n), nil
}

// ImportedHours returns imported tokens per UTC hour plus one summary per source.
func (p *PostgresSink) ImportedHours() (map[time.Time]float64, []SeedSource, error) {
	ctx, cancel := pgCtx()
	defer cancel()
	hours := map[time.Time]float64{}
	rows, err := p.pool.Query(ctx, `
SELECT date_trunc('hour', ts), SUM(total_tokens)::float8
FROM cpa_usage_records WHERE source IN (SELECT source FROM cpa_usage_imports)
GROUP BY 1 HAVING SUM(total_tokens) > 0`)
	if err != nil {
		return nil, nil, err
	}
	for rows.Next() {
		var h time.Time
		var v float64
		if err := rows.Scan(&h, &v); err != nil {
			rows.Close()
			return nil, nil, err
		}
		hours[h.UTC()] = v
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}

	srcRows, err := p.pool.Query(ctx, `
SELECT i.source, COUNT(DISTINCT date_trunc('hour', u.ts)), COALESCE(SUM(u.total_tokens),0), COALESCE(SUM(u.requests),0),
       MIN(u.ts), MAX(u.ts), i.imported_at
FROM cpa_usage_imports i LEFT JOIN cpa_usage_records u ON u.source = i.source
GROUP BY i.source, i.imported_at ORDER BY i.source`)
	if err != nil {
		return nil, nil, err
	}
	defer srcRows.Close()
	sources := []SeedSource{}
	for srcRows.Next() {
		var s SeedSource
		var first, last *time.Time
		if err := srcRows.Scan(&s.Name, &s.Hours, &s.Tokens, &s.Requests, &first, &last, &s.ImportedAt); err != nil {
			return nil, nil, err
		}
		if first != nil {
			s.FirstHour = first.UTC().Format(profileHourLayout)
		}
		if last != nil {
			s.LastHour = last.UTC().Format(profileHourLayout)
		}
		sources = append(sources, s)
	}
	return hours, sources, srcRows.Err()
}

// LoadProfileSettings returns stored settings, or nil when none were saved yet.
func (p *PostgresSink) LoadProfileSettings() (*ProfileSettings, error) {
	ctx, cancel := pgCtx()
	defer cancel()
	var raw []byte
	err := p.pool.QueryRow(ctx, `SELECT settings FROM cpa_profile_settings WHERE id = 1`).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var s ProfileSettings
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

// SaveProfileSettings upserts the profile settings.
func (p *PostgresSink) SaveProfileSettings(s ProfileSettings) error {
	ctx, cancel := pgCtx()
	defer cancel()
	raw, _ := json.Marshal(s)
	_, err := p.pool.Exec(ctx,
		`INSERT INTO cpa_profile_settings (id, settings, updated_at) VALUES (1, $1, now())
		 ON CONFLICT (id) DO UPDATE SET settings = EXCLUDED.settings, updated_at = now()`, raw)
	return err
}

// MigrationReport summarises one bbolt -> Postgres migration.
type MigrationReport struct {
	Sources   int
	SeedHours int
	Rollups   int
	Settings  bool
}

// MigrateFromBolt copies legacy bbolt seeds, settings and hourly rollups into
// Postgres exactly once. Seeds become imported usage records; rollups become
// live records. It returns what was copied (all zero when already done).
func (p *PostgresSink) MigrateFromBolt(seeds map[string][]SeedHour, settings *ProfileSettings, rollups []UsageRollup) (MigrationReport, error) {
	var rep MigrationReport
	ctx, cancel := pgCtx()
	defer cancel()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return rep, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var done int
	if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM cpa_meta WHERE key = 'bolt_migrated_v3'`).Scan(&done); err != nil || done > 0 {
		return rep, err
	}
	now := time.Now().UTC()
	if err := foldLegacyT3Tables(ctx, tx, now); err != nil {
		return rep, err
	}
	for source, rows := range seeds {
		if len(rows) == 0 || !ValidSeedSource(source) {
			continue
		}
		var exists int
		if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM cpa_usage_imports WHERE source = $1`, source).Scan(&exists); err != nil {
			return rep, err
		}
		if exists > 0 {
			continue
		}
		if err := replaceImportTx(ctx, tx, source, rows, now); err != nil {
			return rep, err
		}
		rep.Sources++
		rep.SeedHours += len(rows)
	}
	if settings != nil {
		raw, _ := json.Marshal(settings)
		if _, err := tx.Exec(ctx,
			`INSERT INTO cpa_profile_settings (id, settings) VALUES (1, $1) ON CONFLICT (id) DO NOTHING`, raw); err != nil {
			return rep, err
		}
		rep.Settings = true
	}
	if len(rollups) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM cpa_usage_records WHERE source = $1`, backfillSource); err != nil {
			return rep, err
		}
		data := make([][]any, 0, len(rollups))
		for _, r := range rollups {
			ts, err := hourStart(r.Bucket)
			if err != nil {
				continue
			}
			var ttft int64
			if r.TTFTCount > 0 {
				ttft = r.TTFTSumMs / r.TTFTCount
			}
			data = append(data, []any{ts, orUnknown(r.Provider), orUnknown(r.Model), r.AuthID, r.APIKeyHash, "", false, false, 0,
				r.InputTokens, r.OutputTokens, r.ReasoningTokens, r.CacheReadTokens, r.CacheCreationTokens,
				r.TotalTokens, ttft, r.LatencySumMs, r.EstimatedUSD, r.Requests, r.Errors, backfillSource})
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"cpa_usage_records"}, usageRecordColumns, pgx.CopyFromRows(data)); err != nil {
			return rep, err
		}
		rep.Rollups = len(data)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO cpa_meta (key, value) VALUES ('bolt_migrated_v3', $1)`, now.Format(time.RFC3339)); err != nil {
		return rep, err
	}
	return rep, tx.Commit(ctx)
}

// foldLegacyT3Tables moves rows from the interim cpa_t3_* tables into the unified
// usage-record table, then drops them. It is a no-op when they do not exist.
func foldLegacyT3Tables(ctx context.Context, tx pgx.Tx, at time.Time) error {
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('public.cpa_t3_usage') IS NOT NULL`).Scan(&exists); err != nil || !exists {
		return err
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO cpa_usage_records (ts, provider, model, auth_id, total_tokens, requests, input_tokens, output_tokens,
                               reasoning_tokens, cache_read_tokens, cache_creation_tokens, source)
SELECT hour, CASE WHEN driver = '' THEN 'unknown' ELSE driver END, model, 'import:' || source, tokens, requests,
       input_tokens, output_tokens, reasoning_tokens, cached_tokens, cache_creation_tokens, source
FROM cpa_t3_usage u
WHERE NOT EXISTS (SELECT 1 FROM cpa_usage_imports i WHERE i.source = u.source)`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO cpa_usage_imports (source, imported_at)
SELECT source, imported_at FROM cpa_t3_sources ON CONFLICT (source) DO NOTHING`); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `DROP TABLE cpa_t3_usage, cpa_t3_sources`)
	return err
}
