package telemetry

import (
	"strings"
	"time"
)

func failedCount(failed bool) int64 {
	if failed {
		return 1
	}
	return 0
}

// InsightRow is one grouped usage line (model, provider or source).
type InsightRow struct {
	Key                 string  `json:"key"`
	Requests            int64   `json:"requests"`
	Tokens              int64   `json:"tokens"`
	InputTokens         int64   `json:"input_tokens"`
	OutputTokens        int64   `json:"output_tokens"`
	ReasoningTokens     int64   `json:"reasoning_tokens"`
	CacheReadTokens     int64   `json:"cache_read_tokens"`
	CacheCreationTokens int64   `json:"cache_creation_tokens"`
	EstimatedUSD        float64 `json:"estimated_usd"`
}

// InsightDay is one local-calendar day of usage; Imported is the part that came
// from imported history rather than live proxy requests.
type InsightDay struct {
	Day      string `json:"day"`
	Requests int64  `json:"requests"`
	Tokens   int64  `json:"tokens"`
	Imported int64  `json:"imported_tokens"`
}

// InsightsResponse backs the Analytics page: one view over the proxy's usage
// records, whether they were recorded live or imported from agent history.
type InsightsResponse struct {
	Available   bool         `json:"available"`
	Reason      string       `json:"reason,omitempty"`
	Days        int          `json:"days"`
	Filter      string       `json:"filter"`
	Timezone    string       `json:"timezone"`
	GeneratedAt time.Time    `json:"generated_at"`
	Totals      InsightRow   `json:"totals"`
	ByModel     []InsightRow `json:"by_model"`
	ByProvider  []InsightRow `json:"by_provider"`
	BySource    []InsightRow `json:"by_source"`
	Daily       []InsightDay `json:"daily"`
	Heatmap     [7][24]int64 `json:"heatmap"`
	FirstSeen   string       `json:"first_seen,omitempty"`
	LastSeen    string       `json:"last_seen,omitempty"`
}

const importedPredicate = `source IN (SELECT source FROM cpa_usage_imports)`

// Insights summarises usage records from Postgres. days <= 0 means all time.
// filter is "all", "live" (proxy traffic) or "imported" (seeded history).
func (s *Store) Insights(days int, filter string, now time.Time) InsightsResponse {
	filter = strings.ToLower(strings.TrimSpace(filter))
	if filter != "live" && filter != "imported" {
		filter = "all"
	}
	settings := s.ProfileSettings()
	resp := InsightsResponse{
		Days: days, Filter: filter, Timezone: settings.Timezone, GeneratedAt: now.UTC(),
		ByModel: []InsightRow{}, ByProvider: []InsightRow{}, BySource: []InsightRow{}, Daily: []InsightDay{},
	}
	pg := s.pgSink()
	if pg == nil {
		resp.Reason = "PostgreSQL is not configured"
		return resp
	}
	ctx, cancel := pgCtx()
	defer cancel()

	// Two placeholder layouts: queries that need the timezone bind it as $1 and the
	// cutoff as $2; plain aggregates bind only the cutoff as $1.
	var plain, withTZ []string
	plainArgs := []any{}
	tzArgs := []any{settings.Timezone}
	if days > 0 {
		cutoff := now.UTC().Add(-time.Duration(days) * 24 * time.Hour)
		plainArgs = append(plainArgs, cutoff)
		tzArgs = append(tzArgs, cutoff)
		plain = append(plain, "ts >= $1")
		withTZ = append(withTZ, "ts >= $2")
	}
	switch filter {
	case "imported":
		plain = append(plain, importedPredicate)
		withTZ = append(withTZ, importedPredicate)
	case "live":
		plain = append(plain, "NOT ("+importedPredicate+")")
		withTZ = append(withTZ, "NOT ("+importedPredicate+")")
	}
	where, whereTZ := "", ""
	if len(plain) > 0 {
		where = " WHERE " + strings.Join(plain, " AND ")
		whereTZ = " WHERE " + strings.Join(withTZ, " AND ")
	}
	groupArgs, args := plainArgs, tzArgs
	const sums = `COALESCE(SUM(requests),0), COALESCE(SUM(total_tokens),0), COALESCE(SUM(input_tokens),0), COALESCE(SUM(output_tokens),0),
 COALESCE(SUM(reasoning_tokens),0), COALESCE(SUM(cache_read_tokens),0), COALESCE(SUM(cache_creation_tokens),0), COALESCE(SUM(estimated_usd),0)`

	scanRow := func(r interface{ Scan(...any) error }, r2 *InsightRow, withKey bool) error {
		dest := []any{&r2.Requests, &r2.Tokens, &r2.InputTokens, &r2.OutputTokens, &r2.ReasoningTokens, &r2.CacheReadTokens, &r2.CacheCreationTokens, &r2.EstimatedUSD}
		if withKey {
			dest = append([]any{&r2.Key}, dest...)
		}
		return r.Scan(dest...)
	}
	grouped := func(expr string) ([]InsightRow, error) {
		rows, err := pg.pool.Query(ctx,
			"SELECT "+expr+", "+sums+" FROM cpa_usage_records"+where+" GROUP BY 1 ORDER BY SUM(total_tokens) DESC, 1 LIMIT 200", groupArgs...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		out := []InsightRow{}
		for rows.Next() {
			var r InsightRow
			if err := scanRow(rows, &r, true); err != nil {
				return nil, err
			}
			out = append(out, r)
		}
		return out, rows.Err()
	}

	fail := func(err error) InsightsResponse {
		resp.Reason = "analytics query failed: " + err.Error()
		return resp
	}
	var err error
	if resp.ByModel, err = grouped(`COALESCE(NULLIF(model,''),'unknown')`); err != nil {
		return fail(err)
	}
	if resp.ByProvider, err = grouped(`COALESCE(NULLIF(provider,''),'unknown')`); err != nil {
		return fail(err)
	}
	if resp.BySource, err = grouped(`source`); err != nil {
		return fail(err)
	}
	resp.Totals.Key = "total"
	if err := scanRow(pg.pool.QueryRow(ctx, "SELECT "+sums+" FROM cpa_usage_records"+where, groupArgs...), &resp.Totals, false); err != nil {
		return fail(err)
	}

	dayRows, err := pg.pool.Query(ctx,
		`SELECT to_char(ts AT TIME ZONE $1, 'YYYY-MM-DD'), COALESCE(SUM(requests),0), COALESCE(SUM(total_tokens),0),
		        COALESCE(SUM(total_tokens) FILTER (WHERE `+importedPredicate+`),0)
		 FROM cpa_usage_records`+whereTZ+` GROUP BY 1 ORDER BY 1`, args...)
	if err != nil {
		return fail(err)
	}
	for dayRows.Next() {
		var d InsightDay
		if err := dayRows.Scan(&d.Day, &d.Requests, &d.Tokens, &d.Imported); err != nil {
			dayRows.Close()
			return fail(err)
		}
		resp.Daily = append(resp.Daily, d)
	}
	dayRows.Close()
	if n := len(resp.Daily); n > 0 {
		resp.FirstSeen, resp.LastSeen = resp.Daily[0].Day, resp.Daily[n-1].Day
	}

	heat, err := pg.pool.Query(ctx,
		`SELECT EXTRACT(DOW FROM ts AT TIME ZONE $1)::int, EXTRACT(HOUR FROM ts AT TIME ZONE $1)::int, COALESCE(SUM(total_tokens),0)
		 FROM cpa_usage_records`+whereTZ+` GROUP BY 1, 2`, args...)
	if err != nil {
		return fail(err)
	}
	defer heat.Close()
	for heat.Next() {
		var d, h int
		var v int64
		if err := heat.Scan(&d, &h, &v); err != nil {
			return fail(err)
		}
		if d >= 0 && d < 7 && h >= 0 && h < 24 {
			resp.Heatmap[d][h] = v
		}
	}
	if err := heat.Err(); err != nil {
		return fail(err)
	}
	resp.Available = true
	return resp
}
