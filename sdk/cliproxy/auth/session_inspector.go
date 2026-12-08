package auth

import (
	"sort"
	"strings"
	"time"
)

// ActiveSessionSnapshot describes one live sticky session binding for observability.
type ActiveSessionSnapshot struct {
	SessionID           string    `json:"session_id"`
	AuthID              string    `json:"auth_id"`
	AuthLabel           string    `json:"auth_label,omitempty"`
	Provider            string    `json:"provider"`
	ExpiresAt           time.Time `json:"expires_at"`
	TTLRemainingSeconds int64     `json:"ttl_remaining_seconds"`
	CrossAccount        bool      `json:"cross_account"`
	AliasCount          int       `json:"alias_count"`
}

// SnapshotActiveSessions returns all unexpired sticky session bindings.
func (c *SessionCache) SnapshotActiveSessions() []ActiveSessionSnapshot {
	if c == nil {
		return []ActiveSessionSnapshot{}
	}
	now := time.Now()
	if c.nowFunc != nil {
		now = c.nowFunc()
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]ActiveSessionSnapshot, 0, len(c.entries))
	for _, entry := range c.entries {
		if !entry.expiresAt.After(now) {
			continue
		}
		sid := strings.TrimSpace(entry.binding.sessionID)
		if sid == "" {
			continue
		}
		ttlSec := int64(entry.expiresAt.Sub(now).Seconds())
		if ttlSec < 0 {
			ttlSec = 0
		}
		out = append(out, ActiveSessionSnapshot{
			SessionID:           sid,
			AuthID:              entry.authID,
			Provider:            entry.binding.provider,
			ExpiresAt:           entry.expiresAt.UTC(),
			TTLRemainingSeconds: ttlSec,
			CrossAccount:        entry.crossAccount,
			AliasCount:          len(entry.aliases),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].TTLRemainingSeconds != out[j].TTLRemainingSeconds {
			return out[i].TTLRemainingSeconds > out[j].TTLRemainingSeconds
		}
		return out[i].SessionID < out[j].SessionID
	})
	return out
}

// ListActiveSessions returns all live sticky sessions enriched with credential labels.
func (m *Manager) ListActiveSessions() []ActiveSessionSnapshot {
	if m == nil {
		return []ActiveSessionSnapshot{}
	}
	m.mu.RLock()
	sel := m.selector
	labels := make(map[string]string, len(m.auths))
	for id, a := range m.auths {
		if a == nil {
			continue
		}
		lbl := strings.TrimSpace(a.Label)
		if lbl == "" {
			lbl = a.FileName
		}
		if lbl == "" {
			lbl = id
		}
		labels[id] = lbl
	}
	m.mu.RUnlock()

	affinity, ok := sel.(*SessionAffinitySelector)
	if !ok || affinity == nil || affinity.cache == nil {
		return []ActiveSessionSnapshot{}
	}
	sessions := affinity.cache.SnapshotActiveSessions()
	for i := range sessions {
		if lbl, okLbl := labels[sessions[i].AuthID]; okLbl {
			sessions[i].AuthLabel = lbl
		}
	}
	return sessions
}

// ActiveSessionCountsByAuth returns a map of authID -> active sticky session count.
func (m *Manager) ActiveSessionCountsByAuth() map[string]int {
	sessions := m.ListActiveSessions()
	counts := make(map[string]int, len(sessions))
	for _, s := range sessions {
		counts[s.AuthID]++
	}
	return counts
}

// InFlightCount returns the current number of active in-flight upstream requests.
func (m *Manager) InFlightCount() int {
	if m == nil {
		return 0
	}
	return int(m.InFlightSnapshot().InFlight)
}
