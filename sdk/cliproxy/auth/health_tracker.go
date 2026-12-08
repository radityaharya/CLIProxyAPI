package auth

import (
	"math"
	"sync"
	"time"
)

// AuthHealthSnapshot summarizes rolling TTFT and failure health for one credential.
type AuthHealthSnapshot struct {
	AuthID          string    `json:"auth_id"`
	EWMATTFTMs      float64   `json:"ewma_ttft_ms"`
	ErrorRate       float64   `json:"error_rate"`
	TruncationCount int64     `json:"truncation_count"`
	SampleCount     int64     `json:"sample_count"`
	SoftPenalty     float64   `json:"soft_penalty"`
	UpdatedAt       time.Time `json:"updated_at,omitempty"`
}

// AuthHealthTracker tracks per-credential EWMA TTFT and recent error/truncation rates
// so PaceAwareSelector can shed load from slow/flapping credentials smoothly.
type AuthHealthTracker struct {
	mu      sync.RWMutex
	entries map[string]*AuthHealthSnapshot
}

// NewAuthHealthTracker creates an empty tracker.
func NewAuthHealthTracker() *AuthHealthTracker {
	return &AuthHealthTracker{entries: make(map[string]*AuthHealthSnapshot)}
}

var defaultAuthHealthTracker = NewAuthHealthTracker()

// DefaultAuthHealthTracker returns the process-wide credential health tracker.
func DefaultAuthHealthTracker() *AuthHealthTracker {
	return defaultAuthHealthTracker
}

// Observe records one completed upstream request's TTFT and outcome.
func (t *AuthHealthTracker) Observe(authID string, ttftMs int64, failed, truncated bool) {
	if t == nil || authID == "" {
		return
	}
	const alpha = 0.25
	now := time.Now().UTC()
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.entries[authID]
	if st == nil {
		st = &AuthHealthSnapshot{AuthID: authID}
		t.entries[authID] = st
	}
	st.SampleCount++
	if ttftMs > 0 {
		if st.EWMATTFTMs == 0 {
			st.EWMATTFTMs = float64(ttftMs)
		} else {
			st.EWMATTFTMs = alpha*float64(ttftMs) + (1-alpha)*st.EWMATTFTMs
		}
	}
	errVal := 0.0
	if failed || truncated {
		errVal = 1.0
	}
	if truncated {
		st.TruncationCount++
	}
	if st.SampleCount == 1 {
		st.ErrorRate = errVal
	} else {
		st.ErrorRate = alpha*errVal + (1-alpha)*st.ErrorRate
	}
	st.SoftPenalty = computeSoftHealthPenalty(st.EWMATTFTMs, st.ErrorRate)
	st.UpdatedAt = now
}

// Get returns a copy of the health snapshot for authID.
func (t *AuthHealthTracker) Get(authID string) (AuthHealthSnapshot, bool) {
	if t == nil || authID == "" {
		return AuthHealthSnapshot{}, false
	}
	t.mu.RLock()
	st := t.entries[authID]
	if st == nil {
		t.mu.RUnlock()
		return AuthHealthSnapshot{}, false
	}
	cp := *st
	t.mu.RUnlock()
	cp.EWMATTFTMs = math.Round(cp.EWMATTFTMs*10) / 10
	cp.ErrorRate = math.Round(cp.ErrorRate*1000) / 1000
	return cp, true
}

// SoftPenalty returns a negative score adjustment (0 down to -25) for slow/flapping credentials.
func (t *AuthHealthTracker) SoftPenalty(authID string) float64 {
	st, ok := t.Get(authID)
	if !ok {
		return 0
	}
	return st.SoftPenalty
}

func computeSoftHealthPenalty(ewmaTTFTMs, errorRate float64) float64 {
	penalty := 0.0
	// Penalize slow TTFT above 4 seconds up to -12 points (at >= 16s).
	if ewmaTTFTMs > 4000 {
		penalty -= math.Min(12.0, ((ewmaTTFTMs-4000)/1000.0)*1.0)
	}
	// Penalize elevated rolling error/truncation rate above 15% up to -13 points.
	if errorRate > 0.15 {
		penalty -= math.Min(13.0, (errorRate-0.15)*25.0)
	}
	return math.Round(penalty*10) / 10
}
