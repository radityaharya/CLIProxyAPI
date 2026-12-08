package telemetry

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"regexp"
	"sort"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
	bolt "go.etcd.io/bbolt"
)

var bucketUsageProfile = []byte("usage_profile")

const (
	liveSource     = "live"
	backfillSource = "bbolt-backfill"

	profileSettingsKey = "settings"
	seedKeyPrefix      = "seed|"
	seedMetaPrefix     = "meta|"
	profileCacheTTL    = 2 * time.Minute
	profileHourLayout  = "2006-01-02T15"
	// profileFloorWeight keeps every hour above 0.25x average so pacing never
	// treats a quiet hour as "free" budget.
	profileFloorWeight = 0.25
	// profileBurstQuantile caps individual hourly totals before aggregation so one
	// marathon session cannot dominate the shape.
	profileBurstQuantile = 0.90
	maxSeedLineBytes     = 1 << 20
)

var seedSourcePattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// ProfileSettings control how the usage profile is built.
type ProfileSettings struct {
	Timezone string `json:"timezone"`
	// SeedWeeks is the seed's initial weight, in pseudo-weeks of observed data.
	SeedWeeks float64 `json:"seed_weeks"`
	// HalfLifeWeeks is how fast the seed's weight halves as live weeks accumulate.
	HalfLifeWeeks float64 `json:"half_life_weeks"`
}

// ProfileSettingsPatch is a partial update; nil fields keep their value.
type ProfileSettingsPatch struct {
	Timezone      *string  `json:"timezone"`
	SeedWeeks     *float64 `json:"seed_weeks"`
	HalfLifeWeeks *float64 `json:"half_life_weeks"`
}

// DefaultProfileSettings returns the shipped defaults.
func DefaultProfileSettings() ProfileSettings {
	return ProfileSettings{
		Timezone:      "Asia/Jakarta",
		SeedWeeks:     3,
		HalfLifeWeeks: 6,
	}
}

// Validate reports the first invalid setting.
func (p ProfileSettings) Validate() error {
	if _, err := time.LoadLocation(p.Timezone); err != nil {
		return fmt.Errorf("invalid timezone %q", p.Timezone)
	}
	if math.IsNaN(p.SeedWeeks) || p.SeedWeeks < 0 || p.SeedWeeks > 26 {
		return fmt.Errorf("seed_weeks must be within 0..26")
	}
	if math.IsNaN(p.HalfLifeWeeks) || p.HalfLifeWeeks < 1 || p.HalfLifeWeeks > 52 {
		return fmt.Errorf("half_life_weeks must be within 1..52")
	}
	return nil
}

// SeedHour is one imported hour of usage in the proxy's native record shape: the
// same provider/model/token fields live requests are stored with, pre-aggregated
// per UTC hour ("YYYY-MM-DDTHH"). Provider and Model are optional.
type SeedHour struct {
	Hour                string  `json:"hour"`
	Provider            string  `json:"provider,omitempty"`
	Model               string  `json:"model,omitempty"`
	Tokens              int64   `json:"tokens"`
	Requests            int64   `json:"requests"`
	InputTokens         int64   `json:"input_tokens,omitempty"`
	OutputTokens        int64   `json:"output_tokens,omitempty"`
	ReasoningTokens     int64   `json:"reasoning_tokens,omitempty"`
	CacheReadTokens     int64   `json:"cache_read_tokens,omitempty"`
	CacheCreationTokens int64   `json:"cache_creation_tokens,omitempty"`
	EstimatedUSD        float64 `json:"estimated_usd,omitempty"`
}

func (h SeedHour) attribution() string { return h.Hour + "|" + h.Provider + "|" + h.Model }

// SeedSource summarises one imported dataset (usually one machine).
type SeedSource struct {
	Name       string    `json:"name"`
	Hours      int       `json:"hours"`
	Tokens     int64     `json:"tokens"`
	Requests   int64     `json:"requests"`
	FirstHour  string    `json:"first_hour"`
	LastHour   string    `json:"last_hour"`
	ImportedAt time.Time `json:"imported_at"`
}

// UsageProfile is a weekday x hour weighting (mean 1.0) in the profile timezone.
type UsageProfile struct {
	Timezone         string          `json:"timezone"`
	UTCOffsetMinutes int             `json:"utc_offset_minutes"`
	Weights          [7][24]float64  `json:"weights"`
	SeedShape        *[7][24]float64 `json:"seed_shape,omitempty"`
	LiveShape        *[7][24]float64 `json:"live_shape,omitempty"`
	DayShare         [7]float64      `json:"day_share"`
	Phase            string          `json:"phase"`
	SeedShare        float64         `json:"seed_share"`
	LiveWeeks        float64         `json:"live_weeks"`
	LiveHours        int             `json:"live_hours"`
	SeedHours        int             `json:"seed_hours"`
	Settings         ProfileSettings `json:"settings"`
	Sources          []SeedSource    `json:"sources"`
	GeneratedAt      time.Time       `json:"generated_at"`
}

// ParseSeedJSONL reads JSON lines of {"hour"|"ts", "tokens", "requests"} and
// aggregates them per UTC hour, provider and model. "ts" (RFC3339) rows are bucketed;
// rows lacking "tokens" fall back to input_tokens+output_tokens. Optional fields use
// the proxy's usage-record names: provider, model, reasoning_tokens,
// cache_read_tokens, cache_creation_tokens.
// Blank and '#' lines are skipped.
func ParseSeedJSONL(r io.Reader) ([]SeedHour, error) {
	type row struct {
		Hour                string `json:"hour"`
		TS                  string `json:"ts"`
		Provider            string `json:"provider"`
		Model               string `json:"model"`
		Tokens              int64  `json:"tokens"`
		Requests            *int64 `json:"requests"`
		InputTokens         int64  `json:"input_tokens"`
		OutputTokens        int64  `json:"output_tokens"`
		ReasoningTokens     int64  `json:"reasoning_tokens"`
		CacheReadTokens     int64  `json:"cache_read_tokens"`
		CacheCreationTokens int64  `json:"cache_creation_tokens"`
	}
	agg := map[string]*SeedHour{}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), maxSeedLineBytes)
	line := 0
	for sc.Scan() {
		line++
		text := strings.TrimSpace(sc.Text())
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		var rw row
		if err := json.Unmarshal([]byte(text), &rw); err != nil {
			return nil, fmt.Errorf("line %d: invalid JSON", line)
		}
		var hour time.Time
		var err error
		switch {
		case rw.Hour != "":
			hour, err = time.Parse(profileHourLayout, rw.Hour)
		case rw.TS != "":
			hour, err = time.Parse(time.RFC3339, rw.TS)
		default:
			err = fmt.Errorf("missing hour or ts")
		}
		if err != nil {
			return nil, fmt.Errorf("line %d: %v", line, err)
		}
		tokens := rw.Tokens
		if tokens == 0 {
			tokens = rw.InputTokens + rw.OutputTokens
		}
		requests := int64(1)
		if rw.Requests != nil {
			requests = *rw.Requests
		}
		if tokens < 0 || requests < 0 || rw.InputTokens < 0 || rw.OutputTokens < 0 ||
			rw.CacheReadTokens < 0 || rw.CacheCreationTokens < 0 || rw.ReasoningTokens < 0 {
			return nil, fmt.Errorf("line %d: negative values are not allowed", line)
		}
		key := SeedHour{
			Hour:     hour.UTC().Format(profileHourLayout),
			Provider: clipLabel(rw.Provider),
			Model:    clipLabel(rw.Model),
		}
		cur := agg[key.attribution()]
		if cur == nil {
			cur = &key
			agg[key.attribution()] = cur
		}
		cur.Tokens += tokens
		cur.Requests += requests
		cur.InputTokens += rw.InputTokens
		cur.OutputTokens += rw.OutputTokens
		cur.CacheReadTokens += rw.CacheReadTokens
		cur.CacheCreationTokens += rw.CacheCreationTokens
		cur.ReasoningTokens += rw.ReasoningTokens
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read: %v", err)
	}
	out := make([]SeedHour, 0, len(agg))
	for _, v := range agg {
		out = append(out, *v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].attribution() < out[j].attribution() })
	return out, nil
}

func clipLabel(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 128 {
		s = s[:128]
	}
	return s
}

// collapseSeedHours sums attributed rows into one row per hour (the bbolt layout).
func collapseSeedHours(rows []SeedHour) []SeedHour {
	byHour := map[string]*SeedHour{}
	for _, r := range rows {
		cur := byHour[r.Hour]
		if cur == nil {
			cur = &SeedHour{Hour: r.Hour}
			byHour[r.Hour] = cur
		}
		cur.Tokens += r.Tokens
		cur.Requests += r.Requests
	}
	out := make([]SeedHour, 0, len(byHour))
	for _, v := range byHour {
		out = append(out, *v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Hour < out[j].Hour })
	return out
}

// ValidSeedSource reports whether name is a legal seed source identifier.
func ValidSeedSource(name string) bool {
	switch strings.ToLower(name) {
	case liveSource, backfillSource:
		return false
	}
	return seedSourcePattern.MatchString(name)
}

// ProfileSettings returns the stored settings merged over defaults.
func (s *Store) ProfileSettings() ProfileSettings {
	settings := DefaultProfileSettings()
	if pg := s.pgSink(); pg != nil {
		if stored, err := pg.LoadProfileSettings(); err == nil {
			if stored != nil && stored.Validate() == nil {
				return *stored
			}
			return settings
		}
	}
	db := s.boltDB()
	if db == nil {
		return settings
	}
	_ = db.View(func(tx *bolt.Tx) error {
		if raw := tx.Bucket(bucketUsageProfile).Get([]byte(profileSettingsKey)); len(raw) > 0 {
			_ = json.Unmarshal(raw, &settings)
		}
		return nil
	})
	if settings.Validate() != nil {
		return DefaultProfileSettings()
	}
	return settings
}

// UpdateProfileSettings validates and stores a partial settings update.
func (s *Store) UpdateProfileSettings(patch ProfileSettingsPatch) (ProfileSettings, error) {
	cur := s.ProfileSettings()
	if patch.Timezone != nil {
		cur.Timezone = strings.TrimSpace(*patch.Timezone)
	}
	if patch.SeedWeeks != nil {
		cur.SeedWeeks = *patch.SeedWeeks
	}
	if patch.HalfLifeWeeks != nil {
		cur.HalfLifeWeeks = *patch.HalfLifeWeeks
	}
	if err := cur.Validate(); err != nil {
		return cur, err
	}
	if pg := s.pgSink(); pg != nil {
		if err := pg.SaveProfileSettings(cur); err != nil {
			return cur, err
		}
		s.invalidateProfile()
		return cur, nil
	}
	db := s.boltDB()
	if db == nil {
		return cur, fmt.Errorf("telemetry store unavailable")
	}
	raw, _ := json.Marshal(cur)
	if err := db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketUsageProfile).Put([]byte(profileSettingsKey), raw)
	}); err != nil {
		return cur, err
	}
	s.invalidateProfile()
	return cur, nil
}

// ImportProfileSeed replaces every hour previously imported under source.
func (s *Store) ImportProfileSeed(source string, rows []SeedHour) (SeedSource, error) {
	meta := SeedSource{Name: source, ImportedAt: time.Now().UTC()}
	if !ValidSeedSource(source) {
		return meta, fmt.Errorf("source must match [A-Za-z0-9._-]{1,64}")
	}
	if len(rows) == 0 {
		return meta, fmt.Errorf("no usable rows")
	}
	pg := s.pgSink()
	db := s.boltDB()
	if db == nil && pg == nil {
		return meta, fmt.Errorf("telemetry store unavailable")
	}
	hourly := collapseSeedHours(rows)
	meta.Hours = len(hourly)
	meta.FirstHour, meta.LastHour = hourly[0].Hour, hourly[0].Hour
	for _, r := range hourly {
		meta.Tokens += r.Tokens
		meta.Requests += r.Requests
		if r.Hour < meta.FirstHour {
			meta.FirstHour = r.Hour
		}
		if r.Hour > meta.LastHour {
			meta.LastHour = r.Hour
		}
	}
	if pg != nil {
		for i := range rows {
			r := &rows[i]
			r.EstimatedUSD = s.EstimateUSD(r.Model, r.InputTokens, r.OutputTokens, r.ReasoningTokens, r.CacheReadTokens, r.CacheCreationTokens)
		}
		if err := pg.ReplaceUsageImport(source, rows); err != nil {
			return meta, err
		}
		s.invalidateProfile()
		return meta, nil
	}
	rows = hourly
	err := db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketUsageProfile)
		if err := deletePrefix(b, seedKeyPrefix+source+"|"); err != nil {
			return err
		}
		for _, r := range rows {
			raw, _ := json.Marshal(r)
			if err := b.Put([]byte(seedKeyPrefix+source+"|"+r.Hour), raw); err != nil {
				return err
			}
		}
		raw, _ := json.Marshal(meta)
		return b.Put([]byte(seedMetaPrefix+source), raw)
	})
	if err != nil {
		return meta, err
	}
	s.invalidateProfile()
	return meta, nil
}

// DeleteProfileSeed removes one source, or every source when source is empty.
// It returns the number of sources removed.
func (s *Store) DeleteProfileSeed(source string) (int, error) {
	if pg := s.pgSink(); pg != nil {
		removed, err := pg.DeleteUsageImports(source)
		if err == nil && removed > 0 {
			s.invalidateProfile()
		}
		return removed, err
	}
	db := s.boltDB()
	if db == nil {
		return 0, fmt.Errorf("telemetry store unavailable")
	}
	removed := 0
	err := db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketUsageProfile)
		names := []string{source}
		if source == "" {
			names = names[:0]
			c := b.Cursor()
			for k, _ := c.Seek([]byte(seedMetaPrefix)); k != nil && strings.HasPrefix(string(k), seedMetaPrefix); k, _ = c.Next() {
				names = append(names, strings.TrimPrefix(string(k), seedMetaPrefix))
			}
		}
		for _, name := range names {
			if b.Get([]byte(seedMetaPrefix+name)) == nil {
				continue
			}
			if err := deletePrefix(b, seedKeyPrefix+name+"|"); err != nil {
				return err
			}
			if err := b.Delete([]byte(seedMetaPrefix + name)); err != nil {
				return err
			}
			removed++
		}
		return nil
	})
	if err == nil && removed > 0 {
		s.invalidateProfile()
	}
	return removed, err
}

// UsageProfile returns the cached blended profile, rebuilding it when stale.
func (s *Store) UsageProfile(now time.Time) UsageProfile {
	s.profMu.Lock()
	defer s.profMu.Unlock()
	if s.profCache != nil && now.Sub(s.profCachedAt) < profileCacheTTL && now.After(s.profCachedAt) {
		return *s.profCache
	}
	p := s.buildUsageProfile(now)
	s.profCache, s.profCachedAt = &p, now
	return p
}

func (s *Store) invalidateProfile() {
	s.profMu.Lock()
	s.profCache = nil
	s.profMu.Unlock()
}

func (s *Store) boltDB() *bolt.DB {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.db
}

func (s *Store) buildUsageProfile(now time.Time) UsageProfile {
	settings := s.ProfileSettings()
	var live map[time.Time]float64
	seed := map[time.Time]float64{}
	var sources []SeedSource

	live = s.liveHourlyTokens()
	if pg := s.pgSink(); pg != nil {
		if hours, srcs, err := pg.ImportedHours(); err == nil {
			seed, sources = hours, srcs
		} else {
			log.WithError(err).Warn("telemetry: postgres seed read failed")
		}
	} else if db := s.boltDB(); db != nil {
		_ = db.View(func(tx *bolt.Tx) error {
			b := tx.Bucket(bucketUsageProfile)
			c := b.Cursor()
			for k, v := c.Seek([]byte(seedKeyPrefix)); k != nil && strings.HasPrefix(string(k), seedKeyPrefix); k, v = c.Next() {
				var h SeedHour
				if json.Unmarshal(v, &h) != nil {
					continue
				}
				if hour, err := time.Parse(profileHourLayout, h.Hour); err == nil && h.Tokens > 0 {
					seed[hour] += float64(h.Tokens)
				}
			}
			for k, v := c.Seek([]byte(seedMetaPrefix)); k != nil && strings.HasPrefix(string(k), seedMetaPrefix); k, v = c.Next() {
				var m SeedSource
				if json.Unmarshal(v, &m) == nil {
					sources = append(sources, m)
				}
			}
			return nil
		})
	}
	p := computeUsageProfile(live, seed, settings, now)
	p.Sources = sources
	if p.Sources == nil {
		p.Sources = []SeedSource{}
	}
	return p
}

// computeUsageProfile is the pure core: it blends seed and live hourly totals
// (keyed by UTC hour start) into a weekday x hour weight matrix with mean 1.
func computeUsageProfile(live, seed map[time.Time]float64, settings ProfileSettings, now time.Time) UsageProfile {
	loc, err := time.LoadLocation(settings.Timezone)
	if err != nil {
		loc = time.FixedZone("UTC+7", 7*3600)
	}
	_, offset := now.In(loc).Zone()
	p := UsageProfile{
		Timezone:         settings.Timezone,
		UTCOffsetMinutes: offset / 60,
		Settings:         settings,
		GeneratedAt:      now.UTC(),
		Phase:            "flat",
		LiveHours:        len(live),
		SeedHours:        len(seed),
	}

	var seedShape, liveShape *[7][24]float64
	var liveWeeks float64
	if start, end, ok := hourSpan(seed); ok {
		if shape, ok := shapeFromHours(seed, start, end, loc); ok {
			seedShape = &shape
		}
	}
	if start, _, ok := hourSpan(live); ok {
		liveWeeks = math.Max(0, now.Sub(start).Hours()/168)
		if shape, ok := shapeFromHours(live, start, now, loc); ok {
			liveShape = &shape
		}
	}
	p.LiveWeeks = liveWeeks
	p.SeedShape, p.LiveShape = seedShape, liveShape

	var blended [7][24]float64
	switch {
	case seedShape != nil && liveShape != nil:
		k := settings.SeedWeeks * math.Pow(2, -liveWeeks/settings.HalfLifeWeeks)
		share := 0.0
		if k+liveWeeks > 0 {
			share = k / (k + liveWeeks)
		}
		p.SeedShare = share
		for d := 0; d < 7; d++ {
			for h := 0; h < 24; h++ {
				blended[d][h] = share*seedShape[d][h] + (1-share)*liveShape[d][h]
			}
		}
		p.Phase = "blended"
		if share < 0.1 {
			p.Phase = "live"
		}
	case liveShape != nil:
		blended, p.Phase = *liveShape, "live"
	case seedShape != nil:
		blended, p.Phase, p.SeedShare = *seedShape, "seed", 1
	default:
		for d := range blended {
			for h := range blended[d] {
				blended[d][h] = 1
			}
		}
	}

	for d := 0; d < 7; d++ {
		for h := 0; h < 24; h++ {
			p.Weights[d][h] = (1-profileFloorWeight)*blended[d][h] + profileFloorWeight
			p.DayShare[d] += p.Weights[d][h] / 168
		}
	}
	return p
}

func hourSpan(m map[time.Time]float64) (start, end time.Time, ok bool) {
	for t := range m {
		if !ok || t.Before(start) {
			start = t
		}
		if !ok || t.After(end) {
			end = t
		}
		ok = true
	}
	return
}

// shapeFromHours turns hourly totals into a smoothed, mean-1 weekday x hour shape.
// Each cell is a per-occurrence rate across [start, end], so a span that covers
// some weekdays more often than others does not bias the result.
func shapeFromHours(hours map[time.Time]float64, start, end time.Time, loc *time.Location) ([7][24]float64, bool) {
	var shape [7][24]float64
	if len(hours) == 0 {
		return shape, false
	}
	vals := make([]float64, 0, len(hours))
	for _, v := range hours {
		vals = append(vals, v)
	}
	sort.Float64s(vals)
	limit := vals[len(vals)-1]
	if len(vals) >= 10 {
		limit = vals[int(profileBurstQuantile*float64(len(vals)-1))]
	}

	var sum, occ [7][24]float64
	for t, v := range hours {
		l := t.In(loc)
		sum[l.Weekday()][l.Hour()] += math.Min(v, limit)
	}
	for t := start.Truncate(time.Hour); !t.After(end); t = t.Add(time.Hour) {
		l := t.In(loc)
		occ[l.Weekday()][l.Hour()]++
	}
	var rate [7][24]float64
	for d := 0; d < 7; d++ {
		for h := 0; h < 24; h++ {
			if occ[d][h] > 0 {
				rate[d][h] = sum[d][h] / occ[d][h]
			}
		}
	}
	if !normalizeMean(&rate) {
		return shape, false
	}

	// Shrink thin per-cell estimates toward a weekday x hour factor model.
	var dayRate [7]float64
	var hourRate [24]float64
	for d := 0; d < 7; d++ {
		for h := 0; h < 24; h++ {
			dayRate[d] += rate[d][h] / 24
			hourRate[h] += rate[d][h] / 7
		}
	}
	weeks := end.Sub(start).Hours() / 168
	smooth := 1 / (1 + math.Max(weeks, 0)/4)
	for d := 0; d < 7; d++ {
		for h := 0; h < 24; h++ {
			shape[d][h] = (1-smooth)*rate[d][h] + smooth*dayRate[d]*hourRate[h]
		}
	}
	return shape, normalizeMean(&shape)
}

func normalizeMean(m *[7][24]float64) bool {
	var total float64
	for d := range m {
		for h := range m[d] {
			total += m[d][h]
		}
	}
	mean := total / 168
	if mean <= 0 || math.IsNaN(mean) || math.IsInf(mean, 0) {
		return false
	}
	for d := range m {
		for h := range m[d] {
			m[d][h] /= mean
		}
	}
	return true
}

func deletePrefix(b *bolt.Bucket, prefix string) error {
	c := b.Cursor()
	var keys [][]byte
	for k, _ := c.Seek([]byte(prefix)); k != nil && strings.HasPrefix(string(k), prefix); k, _ = c.Next() {
		keys = append(keys, append([]byte(nil), k...))
	}
	for _, k := range keys {
		if err := b.Delete(k); err != nil {
			return err
		}
	}
	return nil
}
