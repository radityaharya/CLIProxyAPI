package telemetry

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
	bolt "go.etcd.io/bbolt"
)

var (
	bucketHourlyRollups  = []byte("usage_hourly")
	bucketDailyRollups   = []byte("usage_daily")
	bucketQuotaSamples   = []byte("quota_samples")
	bucketConfigHistory  = []byte("config_history")
	bucketPricingTable   = []byte("pricing_table")
	bucketKeyUsageDaily  = []byte("key_usage_daily")
	bucketKeyUsageWeekly = []byte("key_usage_weekly")
)

const (
	defaultDBPath         = "data/telemetry.db"
	maxRecentRequests     = 500
	maxQuotaSamplesPerKey = 96
	maxConfigRevisions    = 20
	maxTTFTReservoir      = 200
)

// ModelPrice holds USD per 1M tokens for API-equivalent ROI estimation.
type ModelPrice struct {
	InputPerM      float64 `json:"input_per_m"`
	OutputPerM     float64 `json:"output_per_m"`
	CacheReadPerM  float64 `json:"cache_read_per_m"`
	CacheWritePerM float64 `json:"cache_write_per_m"`
}

// DefaultModelPricing provides conservative reference API rates (USD per 1M tokens).
var DefaultModelPricing = map[string]ModelPrice{
	"claude-opus":    {InputPerM: 15.0, OutputPerM: 75.0, CacheReadPerM: 1.5, CacheWritePerM: 18.75},
	"claude-sonnet":  {InputPerM: 3.0, OutputPerM: 15.0, CacheReadPerM: 0.3, CacheWritePerM: 3.75},
	"claude-haiku":   {InputPerM: 0.8, OutputPerM: 4.0, CacheReadPerM: 0.08, CacheWritePerM: 1.0},
	"claude-fable":   {InputPerM: 15.0, OutputPerM: 75.0, CacheReadPerM: 1.5, CacheWritePerM: 18.75},
	"gemini-4":       {InputPerM: 2.5, OutputPerM: 15.0, CacheReadPerM: 0.25, CacheWritePerM: 2.5},
	"gemini-3":       {InputPerM: 0.5, OutputPerM: 3.0, CacheReadPerM: 0.05, CacheWritePerM: 0.5},
	"gemini-2.5-pro": {InputPerM: 1.25, OutputPerM: 10.0, CacheReadPerM: 0.31, CacheWritePerM: 1.25},
	"gemini-2.5":     {InputPerM: 0.15, OutputPerM: 0.6, CacheReadPerM: 0.04, CacheWritePerM: 0.15},
	"gpt-6":          {InputPerM: 5.0, OutputPerM: 20.0, CacheReadPerM: 0.5, CacheWritePerM: 5.0},
	"gpt-5":          {InputPerM: 2.5, OutputPerM: 10.0, CacheReadPerM: 0.25, CacheWritePerM: 2.5},
}

// UsageEvent is a persisted/aggregated record of one inference request.
type UsageEvent struct {
	Timestamp           time.Time `json:"timestamp"`
	Provider            string    `json:"provider"`
	Model               string    `json:"model"`
	AuthID              string    `json:"auth_id"`
	APIKeyHash          string    `json:"api_key_hash,omitempty"`
	SessionID           string    `json:"session_id,omitempty"`
	Stream              bool      `json:"stream"`
	Failed              bool      `json:"failed"`
	StatusCode          int       `json:"status_code,omitempty"`
	FailureCode         string    `json:"failure_code,omitempty"`
	InputTokens         int64     `json:"input_tokens"`
	OutputTokens        int64     `json:"output_tokens"`
	ReasoningTokens     int64     `json:"reasoning_tokens"`
	CacheReadTokens     int64     `json:"cache_read_tokens"`
	CacheCreationTokens int64     `json:"cache_creation_tokens"`
	TotalTokens         int64     `json:"total_tokens"`
	TTFTMs              int64     `json:"ttft_ms"`
	LatencyMs           int64     `json:"latency_ms"`
	EstimatedUSD        float64   `json:"estimated_usd"`
}

// UsageRollup aggregates metrics for one bucket key.
type UsageRollup struct {
	Bucket              string  `json:"bucket"`
	Provider            string  `json:"provider"`
	Model               string  `json:"model"`
	AuthID              string  `json:"auth_id"`
	APIKeyHash          string  `json:"api_key_hash,omitempty"`
	Requests            int64   `json:"requests"`
	Errors              int64   `json:"errors"`
	InputTokens         int64   `json:"input_tokens"`
	OutputTokens        int64   `json:"output_tokens"`
	ReasoningTokens     int64   `json:"reasoning_tokens"`
	CacheReadTokens     int64   `json:"cache_read_tokens"`
	CacheCreationTokens int64   `json:"cache_creation_tokens"`
	TotalTokens         int64   `json:"total_tokens"`
	TTFTSumMs           int64   `json:"ttft_sum_ms"`
	TTFTCount           int64   `json:"ttft_count"`
	TTFTSamples         []int64 `json:"ttft_samples,omitempty"`
	LatencySumMs        int64   `json:"latency_sum_ms"`
	EstimatedUSD        float64 `json:"estimated_usd"`
}

// QuotaSample captures one remaining-quota observation for burn-rate forecasting.
type QuotaSample struct {
	Timestamp        time.Time `json:"timestamp"`
	RemainingPercent float64   `json:"remaining_percent"`
}

// BurnRateForecast describes computed EWMA burn velocity and runway for one credential window.
type BurnRateForecast struct {
	AuthID              string        `json:"auth_id"`
	Window              string        `json:"window"`
	CurrentRemainingPct float64       `json:"current_remaining_percent"`
	FloorPercent        float64       `json:"floor_percent"`
	VelocityPctPerHour  float64       `json:"velocity_pct_per_hour"`
	ETAToReserveSeconds *int64        `json:"eta_to_reserve_seconds,omitempty"`
	ETAToZeroSeconds    *int64        `json:"eta_to_zero_seconds,omitempty"`
	ResetAt             *time.Time    `json:"reset_at,omitempty"`
	SurvivesToReset     bool          `json:"survives_to_reset"`
	Samples             []QuotaSample `json:"samples,omitempty"`
}

// ConfigRevision represents one saved snapshot of config.yaml.
type ConfigRevision struct {
	ID        string    `json:"id"`
	Timestamp time.Time `json:"timestamp"`
	Actor     string    `json:"actor"`
	Hash      string    `json:"hash"`
	YAML      string    `json:"yaml,omitempty"`
	SizeBytes int       `json:"size_bytes"`
}

// AnalyticsResponse is returned by GET /v8/management/observability/analytics.
type AnalyticsResponse struct {
	Window          string                 `json:"window"`
	StorageBackend  string                 `json:"storage_backend"`
	PostgresEnabled bool                   `json:"postgres_enabled"`
	Summary         AnalyticsSummary       `json:"summary"`
	TimeSeries      []AnalyticsBucketPoint `json:"time_series"`
	ByModel         []AnalyticsGroupRow    `json:"by_model"`
	ByProvider      []AnalyticsGroupRow    `json:"by_provider"`
	ByAccount       []AnalyticsGroupRow    `json:"by_account"`
	RecentRequests  []UsageEvent           `json:"recent_requests"`
	Pricing         map[string]ModelPrice  `json:"pricing"`
}

// AnalyticsSummary holds top-level KPI metrics for the requested window.
type AnalyticsSummary struct {
	Requests            int64   `json:"requests"`
	Errors              int64   `json:"errors"`
	SuccessRatePct      float64 `json:"success_rate_pct"`
	InputTokens         int64   `json:"input_tokens"`
	OutputTokens        int64   `json:"output_tokens"`
	ReasoningTokens     int64   `json:"reasoning_tokens"`
	CacheReadTokens     int64   `json:"cache_read_tokens"`
	CacheCreationTokens int64   `json:"cache_creation_tokens"`
	TotalTokens         int64   `json:"total_tokens"`
	CacheHitRatioPct    float64 `json:"cache_hit_ratio_pct"`
	TTFTP50Ms           int64   `json:"ttft_p50_ms"`
	TTFTP95Ms           int64   `json:"ttft_p95_ms"`
	AvgLatencyMs        int64   `json:"avg_latency_ms"`
	EstimatedUSDSaved   float64 `json:"estimated_usd_saved"`
}

// AnalyticsBucketPoint is one hourly/daily timeseries point.
type AnalyticsBucketPoint struct {
	Bucket           string  `json:"bucket"`
	Requests         int64   `json:"requests"`
	Errors           int64   `json:"errors"`
	TotalTokens      int64   `json:"total_tokens"`
	CacheReadTokens  int64   `json:"cache_read_tokens"`
	CacheHitRatioPct float64 `json:"cache_hit_ratio_pct"`
	TTFTP50Ms        int64   `json:"ttft_p50_ms"`
	EstimatedUSD     float64 `json:"estimated_usd"`
	// Accounts is requests per credential (auth id) in this bucket, so the UI can show where traffic landed.
	Accounts map[string]int64 `json:"accounts,omitempty"`
}

// AnalyticsGroupRow summarizes metrics for a single model, provider, or credential.
type AnalyticsGroupRow struct {
	Key              string  `json:"key"`
	Requests         int64   `json:"requests"`
	Errors           int64   `json:"errors"`
	InputTokens      int64   `json:"input_tokens"`
	OutputTokens     int64   `json:"output_tokens"`
	CacheReadTokens  int64   `json:"cache_read_tokens"`
	TotalTokens      int64   `json:"total_tokens"`
	CacheHitRatioPct float64 `json:"cache_hit_ratio_pct"`
	TTFTP50Ms        int64   `json:"ttft_p50_ms"`
	EstimatedUSD     float64 `json:"estimated_usd"`
}

// Store persists telemetry rollups, burn-rate samples, and config revisions in bbolt
// with optional asynchronous PostgreSQL dual-write.
type Store struct {
	mu      sync.RWMutex
	db      *bolt.DB
	dbPath  string
	pg      *PostgresSink
	pricing map[string]ModelPrice
	recent  []UsageEvent

	profMu       sync.Mutex
	profCache    *UsageProfile
	profCachedAt time.Time
}

var (
	defaultStoreMu sync.RWMutex
	defaultStore   *Store
)

// DefaultStore returns the process-wide telemetry store (nil until InitDefaultStore).
func DefaultStore() *Store {
	defaultStoreMu.RLock()
	defer defaultStoreMu.RUnlock()
	return defaultStore
}

// InitDefaultStore opens (or reconfigures) the persistent bbolt + optional Postgres telemetry store.
func InitDefaultStore(dbPath, postgresDSN string) (*Store, error) {
	if strings.TrimSpace(dbPath) == "" {
		dbPath = defaultDBPath
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, fmt.Errorf("telemetry mkdir: %w", err)
	}
	db, err := bolt.Open(dbPath, 0o600, &bolt.Options{Timeout: 3 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("telemetry open bbolt: %w", err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		for _, b := range [][]byte{
			bucketHourlyRollups,
			bucketDailyRollups,
			bucketQuotaSamples,
			bucketConfigHistory,
			bucketPricingTable,
			bucketKeyUsageDaily,
			bucketKeyUsageWeekly,
			bucketUsageProfile,
		} {
			if _, errCreate := tx.CreateBucketIfNotExists(b); errCreate != nil {
				return errCreate
			}
		}
		return nil
	})
	if err != nil {
		_ = db.Close()
		return nil, err
	}

	s := &Store{
		db:      db,
		dbPath:  dbPath,
		pricing: clonePricing(DefaultModelPricing),
		recent:  make([]UsageEvent, 0, maxRecentRequests),
	}
	s.loadCustomPricing()

	if strings.TrimSpace(postgresDSN) != "" {
		if pgSink, errPG := NewPostgresSink(postgresDSN); errPG == nil {
			s.pg = pgSink
			s.migrateBoltToPostgres()
		} else {
			log.WithError(errPG).Warn("telemetry: postgres unavailable, using bbolt only")
		}
	}

	defaultStoreMu.Lock()
	old := defaultStore
	defaultStore = s
	defaultStoreMu.Unlock()
	if old != nil {
		_ = old.Close()
	}
	return s, nil
}

// Close closes the underlying bbolt database and optional Postgres pool.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pg != nil {
		s.pg.Close()
		s.pg = nil
	}
	if s.db != nil {
		err := s.db.Close()
		s.db = nil
		return err
	}
	return nil
}

// HashAPIKey hashes a client API key into a stable non-reversible short hex ID.
func HashAPIKey(key string) string {
	trimmed := strings.TrimSpace(key)
	if trimmed == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(trimmed))
	return hex.EncodeToString(sum[:8])
}

func clonePricing(src map[string]ModelPrice) map[string]ModelPrice {
	out := make(map[string]ModelPrice, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func (s *Store) loadCustomPricing() {
	if s.db == nil {
		return
	}
	_ = s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketPricingTable)
		if b == nil {
			return nil
		}
		raw := b.Get([]byte("custom"))
		if len(raw) == 0 {
			return nil
		}
		var custom map[string]ModelPrice
		if json.Unmarshal(raw, &custom) == nil && len(custom) > 0 {
			for k, v := range custom {
				s.pricing[strings.ToLower(strings.TrimSpace(k))] = v
			}
		}
		return nil
	})
}

// UpdatePricing merges custom model pricing overrides and persists them.
func (s *Store) UpdatePricing(overrides map[string]ModelPrice) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	for k, v := range overrides {
		if norm := strings.ToLower(strings.TrimSpace(k)); norm != "" {
			s.pricing[norm] = v
		}
	}
	snapshot := clonePricing(s.pricing)
	db := s.db
	s.mu.Unlock()
	if db == nil {
		return nil
	}
	raw, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	return db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketPricingTable).Put([]byte("custom"), raw)
	})
}

// EstimateUSD computes API-equivalent USD cost for a request using prefix-matched pricing.
func (s *Store) EstimateUSD(model string, inTok, outTok, reasonTok, cacheRead, cacheCreate int64) float64 {
	s.mu.RLock()
	pricing := s.pricing
	s.mu.RUnlock()

	lower := strings.ToLower(strings.TrimSpace(model))
	var price ModelPrice
	bestLen := 0
	for prefix, p := range pricing {
		if strings.HasPrefix(lower, prefix) && len(prefix) > bestLen {
			price = p
			bestLen = len(prefix)
		}
	}
	if bestLen == 0 {
		price = ModelPrice{InputPerM: 2.0, OutputPerM: 8.0, CacheReadPerM: 0.2, CacheWritePerM: 2.0}
	}
	uncachedIn := inTok - cacheRead
	if uncachedIn < 0 {
		uncachedIn = 0
	}
	usd := (float64(uncachedIn)/1e6)*price.InputPerM +
		(float64(outTok+reasonTok)/1e6)*price.OutputPerM +
		(float64(cacheRead)/1e6)*price.CacheReadPerM +
		(float64(cacheCreate)/1e6)*price.CacheWritePerM
	return math.Round(usd*1e6) / 1e6
}

// RecordUsage persists a single request event into hourly/daily rollups, per-key budgets,
// the recent ring buffer, and optional Postgres.
func (s *Store) RecordUsage(ev UsageEvent) {
	if s == nil {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	} else {
		ev.Timestamp = ev.Timestamp.UTC()
	}
	if ev.TotalTokens == 0 {
		ev.TotalTokens = ev.InputTokens + ev.OutputTokens + ev.ReasoningTokens
	}
	if ev.EstimatedUSD == 0 {
		ev.EstimatedUSD = s.EstimateUSD(ev.Model, ev.InputTokens, ev.OutputTokens, ev.ReasoningTokens, ev.CacheReadTokens, ev.CacheCreationTokens)
	}

	s.mu.Lock()
	if len(s.recent) >= maxRecentRequests {
		copy(s.recent, s.recent[1:])
		s.recent[len(s.recent)-1] = ev
	} else {
		s.recent = append(s.recent, ev)
	}
	db := s.db
	pg := s.pg
	s.mu.Unlock()

	if db != nil {
		hourBucket := ev.Timestamp.Format("2006-01-02T15")
		dayBucket := ev.Timestamp.Format("2006-01-02")
		year, week := ev.Timestamp.ISOWeek()
		weekBucket := fmt.Sprintf("%04d-W%02d", year, week)

		rollupSuffix := fmt.Sprintf("|%s|%s|%s|%s", ev.Provider, ev.Model, ev.AuthID, ev.APIKeyHash)
		_ = db.Update(func(tx *bolt.Tx) error {
			updateRollupBucket(tx.Bucket(bucketHourlyRollups), hourBucket+rollupSuffix, hourBucket, ev)
			updateRollupBucket(tx.Bucket(bucketDailyRollups), dayBucket+rollupSuffix, dayBucket, ev)
			if ev.APIKeyHash != "" && ev.TotalTokens > 0 {
				addCounter(tx.Bucket(bucketKeyUsageDaily), dayBucket+"|"+ev.APIKeyHash, ev.TotalTokens)
				addCounter(tx.Bucket(bucketKeyUsageWeekly), weekBucket+"|"+ev.APIKeyHash, ev.TotalTokens)
			}
			return nil
		})
	}

	if pg != nil {
		pg.RecordUsageAsync(ev)
	}
}

func updateRollupBucket(b *bolt.Bucket, key, bucketTime string, ev UsageEvent) {
	if b == nil {
		return
	}
	var r UsageRollup
	if raw := b.Get([]byte(key)); len(raw) > 0 {
		_ = json.Unmarshal(raw, &r)
	} else {
		r = UsageRollup{
			Bucket:     bucketTime,
			Provider:   ev.Provider,
			Model:      ev.Model,
			AuthID:     ev.AuthID,
			APIKeyHash: ev.APIKeyHash,
		}
	}
	r.Requests++
	if ev.Failed {
		r.Errors++
	}
	r.InputTokens += ev.InputTokens
	r.OutputTokens += ev.OutputTokens
	r.ReasoningTokens += ev.ReasoningTokens
	r.CacheReadTokens += ev.CacheReadTokens
	r.CacheCreationTokens += ev.CacheCreationTokens
	r.TotalTokens += ev.TotalTokens
	r.LatencySumMs += ev.LatencyMs
	r.EstimatedUSD = math.Round((r.EstimatedUSD+ev.EstimatedUSD)*1e6) / 1e6
	if ev.TTFTMs > 0 {
		r.TTFTSumMs += ev.TTFTMs
		r.TTFTCount++
		if len(r.TTFTSamples) < maxTTFTReservoir {
			r.TTFTSamples = append(r.TTFTSamples, ev.TTFTMs)
		} else {
			r.TTFTSamples[int(r.TTFTCount)%maxTTFTReservoir] = ev.TTFTMs
		}
	}
	if encoded, err := json.Marshal(&r); err == nil {
		_ = b.Put([]byte(key), encoded)
	}
}

func addCounter(b *bolt.Bucket, key string, delta int64) {
	if b == nil {
		return
	}
	var current int64
	if raw := b.Get([]byte(key)); len(raw) > 0 {
		_ = json.Unmarshal(raw, &current)
	}
	current += delta
	if encoded, err := json.Marshal(current); err == nil {
		_ = b.Put([]byte(key), encoded)
	}
}

// GetClientKeyTokenUsage returns today's and this ISO week's consumed tokens for an API key hash.
func (s *Store) GetClientKeyTokenUsage(apiKeyHash string, now time.Time) (daily int64, weekly int64) {
	if s == nil || apiKeyHash == "" {
		return 0, 0
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	s.mu.RLock()
	db := s.db
	s.mu.RUnlock()
	if db == nil {
		return 0, 0
	}
	dayKey := now.Format("2006-01-02") + "|" + apiKeyHash
	year, week := now.ISOWeek()
	weekKey := fmt.Sprintf("%04d-W%02d|%s", year, week, apiKeyHash)
	_ = db.View(func(tx *bolt.Tx) error {
		if raw := tx.Bucket(bucketKeyUsageDaily).Get([]byte(dayKey)); len(raw) > 0 {
			_ = json.Unmarshal(raw, &daily)
		}
		if raw := tx.Bucket(bucketKeyUsageWeekly).Get([]byte(weekKey)); len(raw) > 0 {
			_ = json.Unmarshal(raw, &weekly)
		}
		return nil
	})
	return daily, weekly
}

// QueryAnalytics computes analytics rollups over "24h", "7d", or "30d".
func (s *Store) QueryAnalytics(window string, now time.Time) AnalyticsResponse {
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	window = strings.ToLower(strings.TrimSpace(window))
	useHourly := window == "24h" || window == "7d"
	var cutoff string
	switch window {
	case "24h":
		cutoff = now.Add(-24 * time.Hour).Format("2006-01-02T15")
	case "30d":
		cutoff = now.Add(-30 * 24 * time.Hour).Format("2006-01-02")
	default:
		window = "7d"
		cutoff = now.Add(-7 * 24 * time.Hour).Format("2006-01-02T15")
	}

	resp := AnalyticsResponse{
		Window:         window,
		StorageBackend: "bbolt",
		TimeSeries:     []AnalyticsBucketPoint{},
		ByModel:        []AnalyticsGroupRow{},
		ByProvider:     []AnalyticsGroupRow{},
		ByAccount:      []AnalyticsGroupRow{},
		RecentRequests: []UsageEvent{},
		Pricing:        clonePricing(DefaultModelPricing),
	}
	if s == nil {
		return resp
	}

	s.mu.RLock()
	db := s.db
	resp.PostgresEnabled = s.pg != nil
	resp.Pricing = clonePricing(s.pricing)
	recentCount := len(s.recent)
	if recentCount > 0 {
		limit := min(recentCount, 60)
		resp.RecentRequests = make([]UsageEvent, 0, limit)
		for i := recentCount - 1; i >= recentCount-limit; i-- {
			resp.RecentRequests = append(resp.RecentRequests, s.recent[i])
		}
	}
	s.mu.RUnlock()

	if db == nil {
		return resp
	}

	type acc struct {
		reqs, errs, inTok, outTok, reasonTok, cacheRead, cacheCreate, totalTok, latSum int64
		usd                                                                            float64
		ttfts                                                                          []int64
	}
	total := &acc{}
	byBucket := make(map[string]*acc)
	bucketAccounts := make(map[string]map[string]int64)
	byModel := make(map[string]*acc)
	byProvider := make(map[string]*acc)
	byAccount := make(map[string]*acc)

	addTo := func(m map[string]*acc, key string, r UsageRollup) {
		if key == "" {
			key = "unknown"
		}
		a := m[key]
		if a == nil {
			a = &acc{}
			m[key] = a
		}
		a.reqs += r.Requests
		a.errs += r.Errors
		a.inTok += r.InputTokens
		a.outTok += r.OutputTokens
		a.reasonTok += r.ReasoningTokens
		a.cacheRead += r.CacheReadTokens
		a.cacheCreate += r.CacheCreationTokens
		a.totalTok += r.TotalTokens
		a.latSum += r.LatencySumMs
		a.usd += r.EstimatedUSD
		if len(r.TTFTSamples) > 0 && len(a.ttfts) < 2000 {
			a.ttfts = append(a.ttfts, r.TTFTSamples...)
		}
	}

	bucketName := bucketDailyRollups
	if useHourly {
		bucketName = bucketHourlyRollups
	}
	_ = db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketName)
		if b == nil {
			return nil
		}
		return b.ForEach(func(_, v []byte) error {
			var r UsageRollup
			if json.Unmarshal(v, &r) != nil {
				return nil
			}
			if r.Bucket < cutoff {
				return nil
			}
			total.reqs += r.Requests
			total.errs += r.Errors
			total.inTok += r.InputTokens
			total.outTok += r.OutputTokens
			total.reasonTok += r.ReasoningTokens
			total.cacheRead += r.CacheReadTokens
			total.cacheCreate += r.CacheCreationTokens
			total.totalTok += r.TotalTokens
			total.latSum += r.LatencySumMs
			total.usd += r.EstimatedUSD
			if len(r.TTFTSamples) > 0 && len(total.ttfts) < 4000 {
				total.ttfts = append(total.ttfts, r.TTFTSamples...)
			}
			addTo(byBucket, r.Bucket, r)
			acctKey := r.AuthID
			if acctKey == "" {
				acctKey = "unknown"
			}
			if bucketAccounts[r.Bucket] == nil {
				bucketAccounts[r.Bucket] = make(map[string]int64)
			}
			bucketAccounts[r.Bucket][acctKey] += r.Requests
			addTo(byModel, r.Model, r)
			addTo(byProvider, r.Provider, r)
			addTo(byAccount, r.AuthID, r)
			return nil
		})
	})

	cacheRatio := func(cacheRead, inTok int64) float64 {
		denom := inTok
		if cacheRead > denom {
			denom = cacheRead + inTok
		}
		if denom <= 0 {
			return 0
		}
		return math.Round((float64(cacheRead)/float64(denom))*1000) / 10
	}

	resp.Summary = AnalyticsSummary{
		Requests:            total.reqs,
		Errors:              total.errs,
		InputTokens:         total.inTok,
		OutputTokens:        total.outTok,
		ReasoningTokens:     total.reasonTok,
		CacheReadTokens:     total.cacheRead,
		CacheCreationTokens: total.cacheCreate,
		TotalTokens:         total.totalTok,
		CacheHitRatioPct:    cacheRatio(total.cacheRead, total.inTok),
		TTFTP50Ms:           percentileInt64(total.ttfts, 50),
		TTFTP95Ms:           percentileInt64(total.ttfts, 95),
		EstimatedUSDSaved:   math.Round(total.usd*100) / 100,
	}
	if total.reqs > 0 {
		resp.Summary.SuccessRatePct = math.Round((float64(total.reqs-total.errs)/float64(total.reqs))*1000) / 10
		resp.Summary.AvgLatencyMs = total.latSum / total.reqs
	}

	bucketKeys := make([]string, 0, len(byBucket))
	for k := range byBucket {
		bucketKeys = append(bucketKeys, k)
	}
	sort.Strings(bucketKeys)
	for _, k := range bucketKeys {
		a := byBucket[k]
		resp.TimeSeries = append(resp.TimeSeries, AnalyticsBucketPoint{
			Bucket:           k,
			Requests:         a.reqs,
			Errors:           a.errs,
			TotalTokens:      a.totalTok,
			CacheReadTokens:  a.cacheRead,
			CacheHitRatioPct: cacheRatio(a.cacheRead, a.inTok),
			TTFTP50Ms:        percentileInt64(a.ttfts, 50),
			EstimatedUSD:     math.Round(a.usd*100) / 100,
			Accounts:         bucketAccounts[k],
		})
	}

	buildGroup := func(m map[string]*acc) []AnalyticsGroupRow {
		rows := make([]AnalyticsGroupRow, 0, len(m))
		for k, a := range m {
			rows = append(rows, AnalyticsGroupRow{
				Key:              k,
				Requests:         a.reqs,
				Errors:           a.errs,
				InputTokens:      a.inTok,
				OutputTokens:     a.outTok,
				CacheReadTokens:  a.cacheRead,
				TotalTokens:      a.totalTok,
				CacheHitRatioPct: cacheRatio(a.cacheRead, a.inTok),
				TTFTP50Ms:        percentileInt64(a.ttfts, 50),
				EstimatedUSD:     math.Round(a.usd*100) / 100,
			})
		}
		sort.Slice(rows, func(i, j int) bool {
			if rows[i].TotalTokens != rows[j].TotalTokens {
				return rows[i].TotalTokens > rows[j].TotalTokens
			}
			return rows[i].Requests > rows[j].Requests
		})
		return rows
	}

	resp.ByModel = buildGroup(byModel)
	resp.ByProvider = buildGroup(byProvider)
	resp.ByAccount = buildGroup(byAccount)
	return resp
}

func percentileInt64(samples []int64, p float64) int64 {
	if len(samples) == 0 {
		return 0
	}
	cp := make([]int64, len(samples))
	copy(cp, samples)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := int(math.Ceil((p/100.0)*float64(len(cp)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

// RecordQuotaSample stores a quota remaining snapshot for burn-rate forecasting.
func (s *Store) RecordQuotaSample(authID, window string, remainingPct float64, at time.Time) {
	if s == nil || strings.TrimSpace(authID) == "" || strings.TrimSpace(window) == "" {
		return
	}
	if at.IsZero() {
		at = time.Now().UTC()
	} else {
		at = at.UTC()
	}
	s.mu.RLock()
	db := s.db
	pg := s.pg
	s.mu.RUnlock()
	if db != nil {
		key := []byte(strings.TrimSpace(authID) + "|" + strings.ToLower(strings.TrimSpace(window)))
		_ = db.Update(func(tx *bolt.Tx) error {
			b := tx.Bucket(bucketQuotaSamples)
			if b == nil {
				return nil
			}
			var samples []QuotaSample
			if raw := b.Get(key); len(raw) > 0 {
				_ = json.Unmarshal(raw, &samples)
			}
			if len(samples) > 0 {
				last := samples[len(samples)-1]
				// Deduplicate noisy identical samples within 60s.
				if at.Sub(last.Timestamp) < 60*time.Second && math.Abs(last.RemainingPercent-remainingPct) < 0.05 {
					return nil
				}
				// Reset detected (jump upward by >15%): start fresh window series.
				if remainingPct-last.RemainingPercent > 15.0 {
					samples = samples[:0]
				}
			}
			samples = append(samples, QuotaSample{
				Timestamp:        at,
				RemainingPercent: math.Round(remainingPct*10) / 10,
			})
			if len(samples) > maxQuotaSamplesPerKey {
				samples = samples[len(samples)-maxQuotaSamplesPerKey:]
			}
			if encoded, err := json.Marshal(samples); err == nil {
				_ = b.Put(key, encoded)
			}
			return nil
		})
	}
	if pg != nil {
		pg.RecordQuotaSampleAsync(authID, window, remainingPct, at)
	}
}

// ForecastBurnRate computes EWMA burn velocity (%/hr) and ETA to reserve floor / 0%.
func (s *Store) ForecastBurnRate(authID, window string, currentRem, floorPct float64, resetAt time.Time, now time.Time) BurnRateForecast {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	out := BurnRateForecast{
		AuthID:              authID,
		Window:              window,
		CurrentRemainingPct: math.Round(currentRem*10) / 10,
		FloorPercent:        floorPct,
		SurvivesToReset:     true,
	}
	if !resetAt.IsZero() {
		r := resetAt.UTC()
		out.ResetAt = &r
	}
	if s == nil {
		return out
	}
	s.mu.RLock()
	db := s.db
	s.mu.RUnlock()
	if db == nil {
		return out
	}
	key := []byte(strings.TrimSpace(authID) + "|" + strings.ToLower(strings.TrimSpace(window)))
	var samples []QuotaSample
	_ = db.View(func(tx *bolt.Tx) error {
		if raw := tx.Bucket(bucketQuotaSamples).Get(key); len(raw) > 0 {
			_ = json.Unmarshal(raw, &samples)
		}
		return nil
	})
	out.Samples = samples
	if len(samples) < 2 {
		return out
	}

	// Compute EWMA burn rate (positive = burning down remaining %).
	ewma := 0.0
	haveRate := false
	const alpha = 0.35
	for i := 1; i < len(samples); i++ {
		dtHours := samples[i].Timestamp.Sub(samples[i-1].Timestamp).Hours()
		if dtHours < 1.0/120.0 { // ignore < 30s intervals
			continue
		}
		drop := samples[i-1].RemainingPercent - samples[i].RemainingPercent
		if drop < 0 {
			drop = 0
		}
		rate := drop / dtHours
		if !haveRate {
			ewma = rate
			haveRate = true
		} else {
			ewma = alpha*rate + (1-alpha)*ewma
		}
	}
	out.VelocityPctPerHour = math.Round(ewma*100) / 100
	if ewma <= 0.05 {
		return out
	}

	usable := currentRem - floorPct
	if usable < 0 {
		usable = 0
	}
	etaReserveSec := int64((usable / ewma) * 3600.0)
	etaZeroSec := int64((currentRem / ewma) * 3600.0)
	out.ETAToReserveSeconds = &etaReserveSec
	out.ETAToZeroSeconds = &etaZeroSec
	if !resetAt.IsZero() && resetAt.After(now) {
		secsUntilReset := int64(resetAt.Sub(now).Seconds())
		out.SurvivesToReset = etaReserveSec >= secsUntilReset
	}
	return out
}

// SaveConfigRevision persists a config.yaml snapshot (keeping last 20 revisions).
func (s *Store) SaveConfigRevision(yamlContent, actor string) (ConfigRevision, error) {
	if s == nil {
		return ConfigRevision{}, nil
	}
	now := time.Now().UTC()
	sum := sha256.Sum256([]byte(yamlContent))
	hashHex := hex.EncodeToString(sum[:8])
	rev := ConfigRevision{
		ID:        fmt.Sprintf("rev-%d", now.UnixNano()),
		Timestamp: now,
		Actor:     strings.TrimSpace(actor),
		Hash:      hashHex,
		YAML:      yamlContent,
		SizeBytes: len(yamlContent),
	}
	if rev.Actor == "" {
		rev.Actor = "management"
	}

	s.mu.RLock()
	db := s.db
	pg := s.pg
	s.mu.RUnlock()
	if db != nil {
		err := db.Update(func(tx *bolt.Tx) error {
			b := tx.Bucket(bucketConfigHistory)
			if b == nil {
				return nil
			}
			// Avoid duplicating identical consecutive snapshot.
			c := b.Cursor()
			if _, lastVal := c.Last(); len(lastVal) > 0 {
				var prev ConfigRevision
				if json.Unmarshal(lastVal, &prev) == nil && prev.Hash == rev.Hash {
					rev = prev
					return nil
				}
			}
			key := []byte(fmt.Sprintf("%020d", now.UnixNano()))
			encoded, errMarshal := json.Marshal(&rev)
			if errMarshal != nil {
				return errMarshal
			}
			if errPut := b.Put(key, encoded); errPut != nil {
				return errPut
			}
			// Prune older revisions beyond maxConfigRevisions.
			var keys [][]byte
			_ = b.ForEach(func(k, _ []byte) error {
				cp := make([]byte, len(k))
				copy(cp, k)
				keys = append(keys, cp)
				return nil
			})
			for len(keys) > maxConfigRevisions {
				_ = b.Delete(keys[0])
				keys = keys[1:]
			}
			return nil
		})
		if err != nil {
			return rev, err
		}
	}
	if pg != nil {
		pg.RecordConfigRevisionAsync(rev)
	}
	return rev, nil
}

// ListConfigRevisions returns saved config revisions newest-first.
func (s *Store) ListConfigRevisions(includeYAML bool) []ConfigRevision {
	if s == nil {
		return []ConfigRevision{}
	}
	s.mu.RLock()
	db := s.db
	s.mu.RUnlock()
	if db == nil {
		return []ConfigRevision{}
	}
	var all []ConfigRevision
	_ = db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketConfigHistory)
		if b == nil {
			return nil
		}
		return b.ForEach(func(_, v []byte) error {
			var rev ConfigRevision
			if json.Unmarshal(v, &rev) == nil {
				if !includeYAML {
					rev.YAML = ""
				}
				all = append(all, rev)
			}
			return nil
		})
	})
	// Reverse to newest-first
	for i, j := 0, len(all)-1; i < j; i, j = i+1, j-1 {
		all[i], all[j] = all[j], all[i]
	}
	return all
}

// GetConfigRevision fetches a specific revision including full YAML.
func (s *Store) GetConfigRevision(id string) (ConfigRevision, bool) {
	for _, rev := range s.ListConfigRevisions(true) {
		if rev.ID == id {
			return rev, true
		}
	}
	return ConfigRevision{}, false
}
