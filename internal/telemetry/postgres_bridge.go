package telemetry

import (
	"encoding/json"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
	bolt "go.etcd.io/bbolt"
)

func (s *Store) pgSink() *PostgresSink {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pg
}

// migrateBoltToPostgres copies legacy bbolt seeds, settings and hourly rollups
// into Postgres once. bbolt is left untouched as a fallback.
func (s *Store) migrateBoltToPostgres() {
	pg := s.pgSink()
	db := s.boltDB()
	if pg == nil || db == nil {
		return
	}
	seeds := map[string][]SeedHour{}
	var settings *ProfileSettings
	var rollups []UsageRollup
	_ = db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketUsageProfile)
		c := b.Cursor()
		for k, v := c.Seek([]byte(seedKeyPrefix)); k != nil && strings.HasPrefix(string(k), seedKeyPrefix); k, v = c.Next() {
			rest := strings.TrimPrefix(string(k), seedKeyPrefix)
			idx := strings.IndexByte(rest, '|')
			if idx < 0 {
				continue
			}
			var h SeedHour
			if json.Unmarshal(v, &h) == nil {
				seeds[rest[:idx]] = append(seeds[rest[:idx]], h)
			}
		}
		if raw := b.Get([]byte(profileSettingsKey)); len(raw) > 0 {
			var st ProfileSettings
			if json.Unmarshal(raw, &st) == nil && st.Validate() == nil {
				settings = &st
			}
		}
		_ = tx.Bucket(bucketHourlyRollups).ForEach(func(_, v []byte) error {
			var r UsageRollup
			if json.Unmarshal(v, &r) == nil && r.Requests > 0 {
				rollups = append(rollups, r)
			}
			return nil
		})
		return nil
	})
	report, err := pg.MigrateFromBolt(seeds, settings, rollups)
	if err != nil {
		log.WithError(err).Warn("telemetry: bbolt -> postgres migration failed (will retry next start)")
		return
	}
	if report != (MigrationReport{}) {
		log.Infof("telemetry: migrated bbolt -> postgres (%d seed sources, %d seed hours, %d rollups, settings=%v)",
			report.Sources, report.SeedHours, report.Rollups, report.Settings)
	}
}

// liveHourlyTokens returns total proxy tokens per UTC hour, from Postgres when
// available (falling back to bbolt rollups).
func (s *Store) liveHourlyTokens() map[time.Time]float64 {
	if pg := s.pgSink(); pg != nil {
		ctx, cancel := pgCtx()
		defer cancel()
		rows, err := pg.pool.Query(ctx,
			`SELECT date_trunc('hour', ts), SUM(total_tokens)::float8 FROM cpa_usage_records WHERE NOT (`+importedPredicate+`) GROUP BY 1 HAVING SUM(total_tokens) > 0`)
		if err == nil {
			defer rows.Close()
			live := map[time.Time]float64{}
			for rows.Next() {
				var h time.Time
				var v float64
				if rows.Scan(&h, &v) == nil {
					live[h.UTC()] += v
				}
			}
			if rows.Err() == nil {
				return live
			}
		}
		log.WithError(err).Debug("telemetry: postgres live usage query failed, using bbolt")
	}
	live := map[time.Time]float64{}
	if db := s.boltDB(); db != nil {
		_ = db.View(func(tx *bolt.Tx) error {
			return tx.Bucket(bucketHourlyRollups).ForEach(func(k, v []byte) error {
				key := string(k)
				idx := strings.IndexByte(key, '|')
				if idx < 0 {
					return nil
				}
				hour, err := time.Parse(profileHourLayout, key[:idx])
				if err != nil {
					return nil
				}
				var r struct {
					TotalTokens int64 `json:"total_tokens"`
				}
				if json.Unmarshal(v, &r) == nil && r.TotalTokens > 0 {
					live[hour] += float64(r.TotalTokens)
				}
				return nil
			})
		})
	}
	return live
}
