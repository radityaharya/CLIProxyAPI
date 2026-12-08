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

func normModel(m string) string {
	if m == "" {
		return "unknown"
	}
	return m
}

func hourStart(s string) (time.Time, error) {
	return time.ParseInLocation(profileHourLayout, s, time.UTC)
}

// ReplaceT3Source atomically replaces every row stored for source.
func (p *PostgresSink) ReplaceT3Source(source string, rows []SeedHour) error {
	ctx, cancel := pgCtx()
	defer cancel()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := replaceT3SourceTx(ctx, tx, source, rows, time.Now().UTC()); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func replaceT3SourceTx(ctx context.Context, tx pgx.Tx, source string, rows []SeedHour, at time.Time) error {
	if _, err := tx.Exec(ctx, `DELETE FROM cpa_t3_usage WHERE source = $1`, source); err != nil {
		return err
	}
	data := make([][]any, 0, len(rows))
	for _, r := range rows {
		h, err := hourStart(r.Hour)
		if err != nil {
			return fmt.Errorf("hour %q: %w", r.Hour, err)
		}
		data = append(data, []any{source, h, r.Driver, normModel(r.Model), r.Requests, r.Tokens,
			r.InputTokens, r.OutputTokens, r.CachedTokens, r.CacheCreationTokens, r.ReasoningTokens})
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"cpa_t3_usage"},
		[]string{"source", "hour", "driver", "model", "requests", "tokens", "input_tokens", "output_tokens",
			"cached_tokens", "cache_creation_tokens", "reasoning_tokens"},
		pgx.CopyFromRows(data)); err != nil {
		return err
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO cpa_t3_sources (source, imported_at) VALUES ($1, $2)
		 ON CONFLICT (source) DO UPDATE SET imported_at = EXCLUDED.imported_at`, source, at)
	return err
}

// DeleteT3Sources removes one source, or all when source is empty.
func (p *PostgresSink) DeleteT3Sources(source string) (int, error) {
	ctx, cancel := pgCtx()
	defer cancel()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var tag int64
	if source == "" {
		if _, err := tx.Exec(ctx, `DELETE FROM cpa_t3_usage`); err != nil {
			return 0, err
		}
		res, err := tx.Exec(ctx, `DELETE FROM cpa_t3_sources`)
		if err != nil {
			return 0, err
		}
		tag = res.RowsAffected()
	} else {
		if _, err := tx.Exec(ctx, `DELETE FROM cpa_t3_usage WHERE source = $1`, source); err != nil {
			return 0, err
		}
		res, err := tx.Exec(ctx, `DELETE FROM cpa_t3_sources WHERE source = $1`, source)
		if err != nil {
			return 0, err
		}
		tag = res.RowsAffected()
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return int(tag), nil
}

// T3SeedHours returns total tokens per UTC hour across every source, plus source summaries.
func (p *PostgresSink) T3SeedHours() (map[time.Time]float64, []SeedSource, error) {
	ctx, cancel := pgCtx()
	defer cancel()
	hours := map[time.Time]float64{}
	rows, err := p.pool.Query(ctx, `SELECT hour, SUM(tokens)::float8 FROM cpa_t3_usage GROUP BY hour HAVING SUM(tokens) > 0`)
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
SELECT s.source, COUNT(DISTINCT u.hour), COALESCE(SUM(u.tokens),0), COALESCE(SUM(u.requests),0),
       MIN(u.hour), MAX(u.hour), s.imported_at
FROM cpa_t3_sources s LEFT JOIN cpa_t3_usage u ON u.source = s.source
GROUP BY s.source, s.imported_at ORDER BY s.source`)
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

func (p *PostgresSink) metaSet(ctx context.Context, tx pgx.Tx, key string) (done bool, err error) {
	var n int
	if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM cpa_meta WHERE key = $1`, key).Scan(&n); err != nil {
		return false, err
	}
	return n > 0, nil
}

// MigrateFromBolt copies legacy bbolt seeds, settings and hourly rollups into
// Postgres exactly once. It returns what it copied (all zero when already done).
func (p *PostgresSink) MigrateFromBolt(seeds map[string][]SeedHour, settings *ProfileSettings, rollups []UsageRollup) (migrated MigrationReport, err error) {
	ctx, cancel := pgCtx()
	defer cancel()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return migrated, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	done, err := p.metaSet(ctx, tx, "bolt_migrated_v1")
	if err != nil || done {
		return migrated, err
	}
	now := time.Now().UTC()
	for source, rows := range seeds {
		if len(rows) == 0 {
			continue
		}
		var exists int
		if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM cpa_t3_sources WHERE source = $1`, source).Scan(&exists); err != nil {
			return migrated, err
		}
		if exists > 0 {
			continue
		}
		if err := replaceT3SourceTx(ctx, tx, source, rows, now); err != nil {
			return migrated, err
		}
		migrated.Sources++
		migrated.SeedHours += len(rows)
	}
	if settings != nil {
		raw, _ := json.Marshal(settings)
		if _, err := tx.Exec(ctx,
			`INSERT INTO cpa_profile_settings (id, settings) VALUES (1, $1) ON CONFLICT (id) DO NOTHING`, raw); err != nil {
			return migrated, err
		}
		migrated.Settings = true
	}
	if len(rollups) > 0 {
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
			data = append(data, []any{ts, r.Provider, r.Model, r.AuthID, r.APIKeyHash, "", false, false, 0,
				r.InputTokens, r.OutputTokens, r.ReasoningTokens, r.CacheReadTokens, r.CacheCreationTokens,
				r.TotalTokens, ttft, r.LatencySumMs, r.EstimatedUSD, r.Requests, r.Errors, "bbolt-backfill"})
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"cpa_usage_records"},
			[]string{"ts", "provider", "model", "auth_id", "api_key_hash", "session_id", "stream", "failed", "status_code",
				"input_tokens", "output_tokens", "reasoning_tokens", "cache_read_tokens", "cache_creation_tokens",
				"total_tokens", "ttft_ms", "latency_ms", "estimated_usd", "requests", "errors", "source"},
			pgx.CopyFromRows(data)); err != nil {
			return migrated, err
		}
		migrated.Rollups = len(data)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO cpa_meta (key, value) VALUES ('bolt_migrated_v1', $1)`, now.Format(time.RFC3339)); err != nil {
		return migrated, err
	}
	return migrated, tx.Commit(ctx)
}

// MigrationReport summarises one bbolt -> Postgres migration.
type MigrationReport struct {
	Sources   int
	SeedHours int
	Rollups   int
	Settings  bool
}
