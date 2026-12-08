package telemetry

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	log "github.com/sirupsen/logrus"
)

// PostgresSink asynchronously mirrors telemetry records to PostgreSQL when configured.
type PostgresSink struct {
	pool *pgxpool.Pool
}

// NewPostgresSink connects to PostgreSQL and ensures telemetry tables exist.
func NewPostgresSink(dsn string) (*PostgresSink, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if errPing := pool.Ping(ctx); errPing != nil {
		pool.Close()
		return nil, errPing
	}
	schema := `
CREATE TABLE IF NOT EXISTS cpa_usage_records (
	id BIGSERIAL PRIMARY KEY,
	ts TIMESTAMPTZ NOT NULL,
	provider TEXT NOT NULL,
	model TEXT NOT NULL,
	auth_id TEXT NOT NULL,
	api_key_hash TEXT NOT NULL DEFAULT '',
	session_id TEXT NOT NULL DEFAULT '',
	stream BOOLEAN NOT NULL DEFAULT FALSE,
	failed BOOLEAN NOT NULL DEFAULT FALSE,
	status_code INT NOT NULL DEFAULT 0,
	input_tokens BIGINT NOT NULL DEFAULT 0,
	output_tokens BIGINT NOT NULL DEFAULT 0,
	reasoning_tokens BIGINT NOT NULL DEFAULT 0,
	cache_read_tokens BIGINT NOT NULL DEFAULT 0,
	cache_creation_tokens BIGINT NOT NULL DEFAULT 0,
	total_tokens BIGINT NOT NULL DEFAULT 0,
	ttft_ms BIGINT NOT NULL DEFAULT 0,
	latency_ms BIGINT NOT NULL DEFAULT 0,
	estimated_usd DOUBLE PRECISION NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_cpa_usage_ts ON cpa_usage_records (ts DESC);
CREATE TABLE IF NOT EXISTS cpa_quota_snapshots (
	id BIGSERIAL PRIMARY KEY,
	ts TIMESTAMPTZ NOT NULL,
	auth_id TEXT NOT NULL,
	window_name TEXT NOT NULL,
	remaining_pct DOUBLE PRECISION NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cpa_quota_auth_ts ON cpa_quota_snapshots (auth_id, ts DESC);
CREATE TABLE IF NOT EXISTS cpa_config_revisions (
	id TEXT PRIMARY KEY,
	ts TIMESTAMPTZ NOT NULL,
	actor TEXT NOT NULL,
	hash TEXT NOT NULL,
	yaml TEXT NOT NULL
);
ALTER TABLE cpa_usage_records ADD COLUMN IF NOT EXISTS requests BIGINT NOT NULL DEFAULT 1;
ALTER TABLE cpa_usage_records ADD COLUMN IF NOT EXISTS errors BIGINT NOT NULL DEFAULT 0;
ALTER TABLE cpa_usage_records ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'live';
CREATE TABLE IF NOT EXISTS cpa_t3_usage (
	source TEXT NOT NULL,
	hour TIMESTAMPTZ NOT NULL,
	driver TEXT NOT NULL DEFAULT '',
	model TEXT NOT NULL DEFAULT 'unknown',
	requests BIGINT NOT NULL DEFAULT 0,
	tokens BIGINT NOT NULL DEFAULT 0,
	input_tokens BIGINT NOT NULL DEFAULT 0,
	output_tokens BIGINT NOT NULL DEFAULT 0,
	cached_tokens BIGINT NOT NULL DEFAULT 0,
	cache_creation_tokens BIGINT NOT NULL DEFAULT 0,
	reasoning_tokens BIGINT NOT NULL DEFAULT 0,
	PRIMARY KEY (source, hour, driver, model)
);
CREATE INDEX IF NOT EXISTS idx_cpa_t3_usage_hour ON cpa_t3_usage (hour);
CREATE TABLE IF NOT EXISTS cpa_t3_sources (
	source TEXT PRIMARY KEY,
	imported_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS cpa_profile_settings (
	id INT PRIMARY KEY CHECK (id = 1),
	settings JSONB NOT NULL,
	updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS cpa_meta (
	key TEXT PRIMARY KEY,
	value TEXT NOT NULL,
	updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);`
	if _, errExec := pool.Exec(ctx, schema); errExec != nil {
		pool.Close()
		return nil, errExec
	}
	log.Info("telemetry: PostgreSQL sink connected and schema ensured")
	return &PostgresSink{pool: pool}, nil
}

// Close shuts down the PostgreSQL pool.
func (p *PostgresSink) Close() {
	if p != nil && p.pool != nil {
		p.pool.Close()
	}
}

// RecordUsageAsync inserts a usage record into Postgres in the background.
func (p *PostgresSink) RecordUsageAsync(ev UsageEvent) {
	if p == nil || p.pool == nil {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := p.pool.Exec(ctx,
			`INSERT INTO cpa_usage_records (ts, provider, model, auth_id, api_key_hash, session_id, stream, failed, status_code, input_tokens, output_tokens, reasoning_tokens, cache_read_tokens, cache_creation_tokens, total_tokens, ttft_ms, latency_ms, estimated_usd, errors)
			 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)`,
			ev.Timestamp, ev.Provider, ev.Model, ev.AuthID, ev.APIKeyHash, ev.SessionID, ev.Stream, ev.Failed, ev.StatusCode,
			ev.InputTokens, ev.OutputTokens, ev.ReasoningTokens, ev.CacheReadTokens, ev.CacheCreationTokens, ev.TotalTokens,
			ev.TTFTMs, ev.LatencyMs, ev.EstimatedUSD, failedCount(ev.Failed),
		)
		if err != nil {
			log.WithError(err).Debug("telemetry: postgres usage insert failed")
		}
	}()
}

// RecordQuotaSampleAsync inserts a quota snapshot into Postgres in the background.
func (p *PostgresSink) RecordQuotaSampleAsync(authID, window string, rem float64, at time.Time) {
	if p == nil || p.pool == nil {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = p.pool.Exec(ctx,
			`INSERT INTO cpa_quota_snapshots (ts, auth_id, window_name, remaining_pct) VALUES ($1,$2,$3,$4)`,
			at, authID, window, rem,
		)
	}()
}

// RecordConfigRevisionAsync inserts a config snapshot into Postgres in the background.
func (p *PostgresSink) RecordConfigRevisionAsync(rev ConfigRevision) {
	if p == nil || p.pool == nil {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = p.pool.Exec(ctx,
			`INSERT INTO cpa_config_revisions (id, ts, actor, hash, yaml) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (id) DO NOTHING`,
			rev.ID, rev.Timestamp, rev.Actor, rev.Hash, rev.YAML,
		)
	}()
}
