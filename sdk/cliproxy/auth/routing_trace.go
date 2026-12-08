package auth

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/telemetry"
)

const defaultRoutingTraceCapacity = 250

// RoutingCandidateDecision explains why a candidate credential was picked or skipped.
type RoutingCandidateDecision struct {
	AuthID    string    `json:"auth_id"`
	Label     string    `json:"label,omitempty"`
	Provider  string    `json:"provider,omitempty"`
	Status    string    `json:"status"` // "selected" | "skipped"
	Reason    string    `json:"reason,omitempty"`
	Detail    string    `json:"detail,omitempty"`
	PaceScore *float64  `json:"pace_score,omitempty"`
	ResetAt   time.Time `json:"reset_at,omitempty"`
}

// RoutingDecisionRecord captures one routing evaluation in the live ring buffer.
type RoutingDecisionRecord struct {
	ID             string                     `json:"id"`
	Timestamp      time.Time                  `json:"timestamp"`
	RequestedModel string                     `json:"requested_model"`
	EffectiveModel string                     `json:"effective_model"`
	FallbackFrom   string                     `json:"fallback_from,omitempty"`
	FallbackReason string                     `json:"fallback_reason,omitempty"`
	Provider       string                     `json:"provider,omitempty"`
	Strategy       string                     `json:"strategy,omitempty"`
	SelectedAuthID string                     `json:"selected_auth_id,omitempty"`
	SelectedLabel  string                     `json:"selected_label,omitempty"`
	PaceScore      *float64                   `json:"pace_score,omitempty"`
	Outcome        string                     `json:"outcome"` // "routed" | "fallback_routed" | "quota_reserve" | "cooldown" | "no_auth" | "error"
	Error          string                     `json:"error,omitempty"`
	Candidates     []RoutingCandidateDecision `json:"candidates,omitempty"`
}

// RoutingTraceBuffer is a bounded in-memory ring buffer of recent routing decisions.
type RoutingTraceBuffer struct {
	mu      sync.RWMutex
	entries []RoutingDecisionRecord
	head    int
	count   int
	cap     int
	seq     atomic.Uint64
}

// NewRoutingTraceBuffer constructs a bounded routing decision ring buffer.
func NewRoutingTraceBuffer(capacity int) *RoutingTraceBuffer {
	if capacity <= 0 {
		capacity = defaultRoutingTraceCapacity
	}
	return &RoutingTraceBuffer{
		entries: make([]RoutingDecisionRecord, capacity),
		cap:     capacity,
	}
}

// Record appends a decision record to the ring buffer.
func (b *RoutingTraceBuffer) Record(rec RoutingDecisionRecord) {
	if b == nil {
		return
	}
	if rec.Timestamp.IsZero() {
		rec.Timestamp = time.Now().UTC()
	} else {
		rec.Timestamp = rec.Timestamp.UTC()
	}
	if rec.ID == "" {
		rec.ID = fmt.Sprintf("rt-%d", b.seq.Add(1))
	}
	if rec.EffectiveModel == "" {
		rec.EffectiveModel = rec.RequestedModel
	}
	if len(rec.Candidates) > 0 {
		copied := make([]RoutingCandidateDecision, len(rec.Candidates))
		copy(copied, rec.Candidates)
		rec.Candidates = copied
	}

	b.mu.Lock()
	b.entries[b.head] = rec
	b.head = (b.head + 1) % b.cap
	if b.count < b.cap {
		b.count++
	}
	b.mu.Unlock()
	telemetry.DefaultSSEHub().Publish("routing_decision", rec)
}

// List returns records in reverse chronological order (newest first).
func (b *RoutingTraceBuffer) List(limit int, modelFilter string) []RoutingDecisionRecord {
	if b == nil {
		return nil
	}
	filter := strings.ToLower(strings.TrimSpace(modelFilter))
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.count == 0 {
		return []RoutingDecisionRecord{}
	}
	if limit <= 0 || limit > b.count {
		limit = b.count
	}
	out := make([]RoutingDecisionRecord, 0, limit)
	for i := 0; i < b.count && len(out) < limit; i++ {
		idx := (b.head - 1 - i + b.cap) % b.cap
		rec := b.entries[idx]
		if filter != "" {
			if !strings.Contains(strings.ToLower(rec.RequestedModel), filter) &&
				!strings.Contains(strings.ToLower(rec.EffectiveModel), filter) &&
				!strings.Contains(strings.ToLower(rec.Provider), filter) &&
				!strings.Contains(strings.ToLower(rec.SelectedLabel), filter) &&
				!strings.Contains(strings.ToLower(rec.Outcome), filter) {
				continue
			}
		}
		out = append(out, rec)
	}
	return out
}

// Clear empties the ring buffer.
func (b *RoutingTraceBuffer) Clear() {
	if b == nil {
		return
	}
	b.mu.Lock()
	clear(b.entries)
	b.head = 0
	b.count = 0
	b.mu.Unlock()
}

var defaultRoutingTraceBuffer = NewRoutingTraceBuffer(defaultRoutingTraceCapacity)

// DefaultRoutingTraceBuffer returns the process-wide routing decision ring buffer.
func DefaultRoutingTraceBuffer() *RoutingTraceBuffer {
	return defaultRoutingTraceBuffer
}

// RecordRoutingDecision records a routing decision on the manager (or default global buffer).
func (m *Manager) RecordRoutingDecision(rec RoutingDecisionRecord) {
	defaultRoutingTraceBuffer.Record(rec)
}

// ListRoutingDecisions returns recent routing decisions newest-first.
func (m *Manager) ListRoutingDecisions(limit int, filter string) []RoutingDecisionRecord {
	return defaultRoutingTraceBuffer.List(limit, filter)
}

// ClearRoutingDecisions clears the routing decision ring buffer.
func (m *Manager) ClearRoutingDecisions() {
	defaultRoutingTraceBuffer.Clear()
}

// DescribeSelectorStrategy returns a human-readable strategy name for diagnostics.
func DescribeSelectorStrategy(selector Selector) string {
	if selector == nil {
		return "round-robin"
	}
	if affinity, ok := selector.(*SessionAffinitySelector); ok && affinity != nil {
		return "session-affinity+" + DescribeSelectorStrategy(affinity.fallback)
	}
	switch selector.(type) {
	case *PaceAwareSelector:
		return "pace-aware"
	case *WeightedRoundRobinSelector:
		return "weighted-round-robin"
	case *FillFirstSelector:
		return "fill-first"
	case *RoundRobinSelector:
		return "round-robin"
	default:
		return "custom"
	}
}

// BuildCandidateDecisions inspects a set of candidate auths and classifies why each was selected or skipped.
func BuildCandidateDecisions(candidates []*Auth, selected *Auth, model string, tried map[string]struct{}, now time.Time) []RoutingCandidateDecision {
	if len(candidates) == 0 {
		return nil
	}
	if now.IsZero() {
		now = time.Now()
	}
	selectedID := ""
	if selected != nil {
		selectedID = selected.ID
	}
	out := make([]RoutingCandidateDecision, 0, len(candidates))
	for _, a := range candidates {
		if a == nil {
			continue
		}
		label := strings.TrimSpace(a.Label)
		if label == "" {
			label = a.ID
		}
		paceSnap := ComputeAuthPaceScore(a, model, now)
		var pacePtr *float64
		if paceSnap.HasSignal {
			v := paceSnap.Score
			pacePtr = &v
		}
		dec := RoutingCandidateDecision{
			AuthID:    a.ID,
			Label:     label,
			Provider:  a.Provider,
			PaceScore: pacePtr,
		}
		if selectedID != "" && a.ID == selectedID {
			dec.Status = "selected"
			if paceSnap.HasSignal {
				dec.Detail = fmt.Sprintf("pace %s (score %.1f)", paceSnap.Status, paceSnap.Score)
			}
			out = append(out, dec)
			continue
		}
		dec.Status = "skipped"
		if _, wasTried := tried[a.ID]; wasTried {
			dec.Reason = "tried"
			dec.Detail = "already attempted in this request"
			out = append(out, dec)
			continue
		}
		if a.Disabled || a.Status == StatusDisabled {
			dec.Reason = "disabled"
			dec.Detail = "credential disabled"
			out = append(out, dec)
			continue
		}
		if a.IsDraining() {
			dec.Reason = "draining"
			dec.Detail = "graceful drain active (new sessions blocked)"
			out = append(out, dec)
			continue
		}
		if hasUnauthorizedAuthFailure(a) {
			dec.Reason = "auth_error"
			dec.Detail = "unauthorized / requires re-login"
			out = append(out, dec)
			continue
		}
		if reserve := EvaluateQuotaReserve(a, model, now); reserve.Blocked {
			dec.Reason = "quota_reserve"
			dec.Detail = reserve.Message
			dec.ResetAt = reserve.ResetAt
			out = append(out, dec)
			continue
		}
		blocked, reason, nextAt := isAuthBlockedForModel(a, model, now)
		if blocked {
			switch reason {
			case blockReasonCooldown:
				dec.Reason = "cooldown"
				if a.Quota.Reason != "" {
					dec.Detail = a.Quota.Reason
				} else {
					dec.Detail = "rate-limit / cooldown active"
				}
				dec.ResetAt = nextAt.UTC()
			case blockReasonDisabled:
				dec.Reason = "disabled"
			default:
				dec.Reason = "unavailable"
				if a.StatusMessage != "" {
					dec.Detail = a.StatusMessage
				}
			}
			out = append(out, dec)
			continue
		}
		dec.Reason = "not_selected"
		if paceSnap.HasSignal {
			dec.Detail = fmt.Sprintf("eligible (pace %s, score %.1f)", paceSnap.Status, paceSnap.Score)
		} else {
			dec.Detail = "eligible"
		}
		out = append(out, dec)
	}
	return out
}
