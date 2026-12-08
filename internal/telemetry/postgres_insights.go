package telemetry

import (
	"context"
	"time"
)

func failedCount(failed bool) int64 {
	if failed {
		return 1
	}
	return 0
}

// InsightRow is one grouped usage line (model, driver/provider or source).
type InsightRow struct {
	Key             string `json:"key"`
	Requests        int64  `json:"requests"`
	Tokens          int64  `json:"tokens"`
	InputTokens     int64  `json:"input_tokens"`
	OutputTokens    int64  `json:"output_tokens"`
	CachedTokens    int64  `json:"cached_tokens"`
	ReasoningTokens int64  `json:"reasoning_tokens"`
}

// InsightDay is one local-calendar day of usage.
type InsightDay struct {
	Day      string `json:"day"`
	Requests int64  `json:"requests"`
	Tokens   int64  `json:"tokens"`
}

// InsightSide is the usage breakdown for one data origin (T3 history or proxy traffic).
type InsightSide struct {
	Totals    InsightRow   `json:"totals"`
	ByModel   []InsightRow `json:"by_model"`
	ByGroup   []InsightRow `json:"by_group"`
	BySource  []InsightRow `json:"by_source"`
	Daily     []InsightDay `json:"daily"`
	Heatmap   [7][24]int64 `json:"heatmap"`
	FirstSeen string       `json:"first_seen,omitempty"`
	LastSeen  string       `json:"last_seen,omitempty"`
}

// InsightsResponse backs the Analytics page.
type InsightsResponse struct {
	Available   bool        `json:"available"`
	Reason      string      `json:"reason,omitempty"`
	Days        int         `json:"days"`
	Timezone    string      `json:"timezone"`
	GeneratedAt time.Time   `json:"generated_at"`
	T3          InsightSide `json:"t3"`
	Proxy       InsightSide `json:"proxy"`
}

// Insights summarises T3 history and live proxy usage from Postgres.
// days <= 0 means all time. The T3 window is anchored to the newest T3 hour so
// history imported from another machine is not cut off by its age.
func (s *Store) Insights(days int, now time.Time) InsightsResponse {
	settings := s.ProfileSettings()
	resp := InsightsResponse{Days: days, Timezone: settings.Timezone, GeneratedAt: now.UTC()}
	resp.T3 = emptySide()
	resp.Proxy = emptySide()
	pg := s.pgSink()
	if pg == nil {
		resp.Reason = "PostgreSQL is not configured"
		return resp
	}
	ctx, cancel := pgCtx()
	defer cancel()

	var t3Cutoff, proxyCutoff *time.Time
	if days > 0 {
		var newest *time.Time
		_ = pg.pool.QueryRow(ctx, `SELECT MAX(hour) FROM cpa_t3_usage`).Scan(&newest)
		anchor := now.UTC()
		if newest != nil && newest.Before(anchor) {
			anchor = *newest
		}
		c := anchor.Add(-time.Duration(days) * 24 * time.Hour)
		t3Cutoff = &c
		p := now.UTC().Add(-time.Duration(days) * 24 * time.Hour)
		proxyCutoff = &p
	}
	tz := settings.Timezone

	t3 := queryTable{
		table: "cpa_t3_usage", ts: "hour", model: "model", group: "driver", source: "source",
		requests: "requests", tokens: "tokens", in: "input_tokens", out: "output_tokens", cached: "cached_tokens", reasoning: "reasoning_tokens",
	}
	proxy := queryTable{
		table: "cpa_usage_records", ts: "ts", model: "model", group: "provider", source: "source",
		requests: "requests", tokens: "total_tokens", in: "input_tokens", out: "output_tokens", cached: "cache_read_tokens", reasoning: "reasoning_tokens",
	}
	if err := t3.fill(ctx, pg, &resp.T3, t3Cutoff, tz); err != nil {
		resp.Reason = "T3 query failed: " + err.Error()
	}
	if err := proxy.fill(ctx, pg, &resp.Proxy, proxyCutoff, tz); err != nil {
		resp.Reason = "proxy query failed: " + err.Error()
	}
	resp.Available = true
	return resp
}

func emptySide() InsightSide {
	return InsightSide{ByModel: []InsightRow{}, ByGroup: []InsightRow{}, BySource: []InsightRow{}, Daily: []InsightDay{}}
}

type queryTable struct {
	table, ts, model, group, source, requests, tokens, in, out, cached, reasoning string
}

func (q queryTable) sums() string {
	return "COALESCE(SUM(" + q.requests + "),0), COALESCE(SUM(" + q.tokens + "),0), COALESCE(SUM(" + q.in + "),0), COALESCE(SUM(" +
		q.out + "),0), COALESCE(SUM(" + q.cached + "),0), COALESCE(SUM(" + q.reasoning + "),0)"
}

func (q queryTable) fill(ctx context.Context, pg *PostgresSink, side *InsightSide, cutoff *time.Time, tz string) error {
	where := ""
	args := []any{tz}
	if cutoff != nil {
		where = " WHERE " + q.ts + " >= $2"
		args = append(args, *cutoff)
	}
	grouped := func(col string) ([]InsightRow, error) {
		rows, err := pg.pool.Query(ctx,
			"SELECT COALESCE(NULLIF("+col+",''),'unknown'), "+q.sums()+" FROM "+q.table+where+
				" GROUP BY 1 ORDER BY SUM("+q.tokens+") DESC, 1 LIMIT 200", args[1:]...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		out := []InsightRow{}
		for rows.Next() {
			var r InsightRow
			if err := rows.Scan(&r.Key, &r.Requests, &r.Tokens, &r.InputTokens, &r.OutputTokens, &r.CachedTokens, &r.ReasoningTokens); err != nil {
				return nil, err
			}
			out = append(out, r)
		}
		return out, rows.Err()
	}
	var err error
	if side.ByModel, err = grouped(q.model); err != nil {
		return err
	}
	if side.ByGroup, err = grouped(q.group); err != nil {
		return err
	}
	if side.BySource, err = grouped(q.source); err != nil {
		return err
	}
	side.Totals.Key = "total"
	for _, r := range side.ByGroup {
		side.Totals.Requests += r.Requests
		side.Totals.Tokens += r.Tokens
		side.Totals.InputTokens += r.InputTokens
		side.Totals.OutputTokens += r.OutputTokens
		side.Totals.CachedTokens += r.CachedTokens
		side.Totals.ReasoningTokens += r.ReasoningTokens
	}

	dayRows, err := pg.pool.Query(ctx,
		"SELECT to_char("+q.ts+" AT TIME ZONE $1, 'YYYY-MM-DD') d, COALESCE(SUM("+q.requests+"),0), COALESCE(SUM("+q.tokens+"),0) FROM "+
			q.table+where+" GROUP BY 1 ORDER BY 1", args...)
	if err != nil {
		return err
	}
	for dayRows.Next() {
		var d InsightDay
		if err := dayRows.Scan(&d.Day, &d.Requests, &d.Tokens); err != nil {
			dayRows.Close()
			return err
		}
		side.Daily = append(side.Daily, d)
	}
	dayRows.Close()
	if err := dayRows.Err(); err != nil {
		return err
	}
	if n := len(side.Daily); n > 0 {
		side.FirstSeen, side.LastSeen = side.Daily[0].Day, side.Daily[n-1].Day
	}

	heat, err := pg.pool.Query(ctx,
		"SELECT EXTRACT(DOW FROM "+q.ts+" AT TIME ZONE $1)::int, EXTRACT(HOUR FROM "+q.ts+" AT TIME ZONE $1)::int, COALESCE(SUM("+q.tokens+"),0) FROM "+
			q.table+where+" GROUP BY 1, 2", args...)
	if err != nil {
		return err
	}
	defer heat.Close()
	for heat.Next() {
		var d, h int
		var v int64
		if err := heat.Scan(&d, &h, &v); err != nil {
			return err
		}
		if d >= 0 && d < 7 && h >= 0 && h < 24 {
			side.Heatmap[d][h] = v
		}
	}
	return heat.Err()
}
