package auth

import (
	"sort"
	"strings"
	"time"
)

// RoutingSimulationResult returns a read-only dry-run trace of what routing would do right now.
type RoutingSimulationResult struct {
	RequestedModel    string                     `json:"requested_model"`
	EffectiveModel    string                     `json:"effective_model"`
	VirtualModelRule  string                     `json:"virtual_model_rule,omitempty"`
	Strategy          string                     `json:"strategy"`
	SessionBoundAuth  string                     `json:"session_bound_auth,omitempty"`
	WouldSelectAuthID string                     `json:"would_select_auth_id,omitempty"`
	WouldSelectLabel  string                     `json:"would_select_label,omitempty"`
	WouldFallbackTo   string                     `json:"would_fallback_to,omitempty"`
	Outcome           string                     `json:"outcome"`
	Candidates        []RoutingCandidateDecision `json:"candidates"`
}

// SimulateRouting evaluates live credential eligibility, quota reserve, pace score, TTFT health,
// session affinity, and fallback chains without mutating any state or making upstream calls.
func (m *Manager) SimulateRouting(providers []string, model, sessionID string) RoutingSimulationResult {
	now := time.Now().UTC()
	res := RoutingSimulationResult{
		RequestedModel: model,
		EffectiveModel: model,
		Candidates:     []RoutingCandidateDecision{},
	}
	if m == nil {
		res.Outcome = "no_manager"
		return res
	}

	// Check virtual model resolution first
	if vmRes := DefaultVirtualModelStore().Resolve(model, VirtualModelContext{}, m); vmRes.Matched {
		res.EffectiveModel = vmRes.TargetModel
		res.VirtualModelRule = vmRes.RuleName
		if vmRes.Provider != "" && len(providers) == 0 {
			providers = []string{vmRes.Provider}
		}
	}

	providerSet := make(map[string]struct{}, len(providers))
	for _, p := range providers {
		if norm := canonicalSchedulingProvider(p); norm != "" {
			providerSet[norm] = struct{}{}
		}
	}

	m.mu.RLock()
	selector := m.selector
	all := make([]*Auth, 0, len(m.auths))
	for _, a := range m.auths {
		if a == nil {
			continue
		}
		if len(providerSet) > 0 {
			if _, ok := providerSet[canonicalSchedulingProvider(executorKeyFromAuth(a))]; !ok {
				continue
			}
		}
		all = append(all, a.Clone())
	}
	m.mu.RUnlock()

	res.Strategy = DescribeSelectorStrategy(selector)

	// Check active sticky session match if sessionID supplied
	if sid := strings.TrimSpace(sessionID); sid != "" {
		for _, sess := range m.ListActiveSessions() {
			if sess.SessionID == sid {
				res.SessionBoundAuth = sess.AuthID
				break
			}
		}
	}

	// Partition into eligible vs blocked
	var eligible []*Auth
	for _, a := range all {
		if a.Disabled || a.Status == StatusDisabled {
			continue
		}
		if a.IsDraining() && (res.SessionBoundAuth == "" || res.SessionBoundAuth != a.ID) {
			continue
		}
		if blocked, _, _ := isAuthBlockedForModel(a, res.EffectiveModel, now); blocked {
			continue
		}
		eligible = append(eligible, a)
	}

	var picked *Auth
	if len(eligible) > 0 {
		// Honor session pin if eligible
		if res.SessionBoundAuth != "" {
			for _, a := range eligible {
				if a.ID == res.SessionBoundAuth {
					picked = a
					break
				}
			}
		}
		if picked == nil && strings.Contains(res.Strategy, "pace-aware") {
			for _, p := range providers {
				if pinned := pinnedAuthFor(p, eligible, now); pinned != nil {
					picked = pinned
					break
				}
			}
		}
		if picked == nil {
			if strings.Contains(res.Strategy, "pace-aware") {
				sort.Slice(eligible, func(i, j int) bool {
					si := ComputeAuthPaceScore(eligible[i], res.EffectiveModel, now).Score
					sj := ComputeAuthPaceScore(eligible[j], res.EffectiveModel, now).Score
					if si != sj {
						return si > sj
					}
					return eligible[i].ID < eligible[j].ID
				})
			} else {
				sort.Slice(eligible, func(i, j int) bool { return eligible[i].ID < eligible[j].ID })
			}
			picked = eligible[0]
		}
	}

	res.Candidates = BuildCandidateDecisions(all, picked, res.EffectiveModel, nil, now)
	if picked != nil {
		res.WouldSelectAuthID = picked.ID
		res.WouldSelectLabel = strings.TrimSpace(picked.Label)
		if res.WouldSelectLabel == "" {
			res.WouldSelectLabel = picked.ID
		}
		res.Outcome = "routed"
		return res
	}

	// Check if fallback chain would rescue the request
	policy := GlobalFallbackChainsPolicy()
	if policy.Enabled {
		for k, targets := range policy.Chains {
			if strings.EqualFold(strings.TrimSpace(k), strings.TrimSpace(res.EffectiveModel)) && len(targets) > 0 {
				res.WouldFallbackTo = targets[0]
				res.Outcome = "would_fallback"
				return res
			}
		}
	}

	hasReserve := false
	for _, c := range res.Candidates {
		if c.Reason == "quota_reserve" {
			hasReserve = true
			break
		}
	}
	if hasReserve {
		res.Outcome = "quota_reserve"
	} else if len(all) == 0 {
		res.Outcome = "no_auth"
	} else {
		res.Outcome = "cooldown"
	}
	return res
}
