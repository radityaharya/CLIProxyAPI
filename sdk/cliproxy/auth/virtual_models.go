package auth

import (
	"strings"
	"sync"
	"sync/atomic"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

// VirtualModelContext carries request attributes for context-aware routing rule matching.
type VirtualModelContext struct {
	EstimatedInputTokens int
	Stream               bool
	HasThinking          bool
	ClientKeyName        string
}

// VirtualModelResolution describes the resolved concrete target model and optional forced provider.
type VirtualModelResolution struct {
	Matched     bool
	VirtualID   string
	TargetModel string
	Provider    string
	RuleName    string
	Strategy    string
}

// VirtualModelStore stores configured cross-provider virtual models and resolves requests.
type VirtualModelStore struct {
	mu      sync.RWMutex
	models  map[string]internalconfig.VirtualModelConfig
	ordered []internalconfig.VirtualModelConfig
	rrSeq   atomic.Uint64
}

var defaultVirtualModelStore = &VirtualModelStore{
	models: make(map[string]internalconfig.VirtualModelConfig),
}

// DefaultVirtualModelStore returns the process-wide virtual model store.
func DefaultVirtualModelStore() *VirtualModelStore {
	return defaultVirtualModelStore
}

// Configure replaces the active virtual model definitions.
func (s *VirtualModelStore) Configure(items []internalconfig.VirtualModelConfig) {
	if s == nil {
		return
	}
	nextMap := make(map[string]internalconfig.VirtualModelConfig, len(items))
	nextList := make([]internalconfig.VirtualModelConfig, 0, len(items))
	for _, item := range items {
		id := strings.TrimSpace(item.ID)
		if id == "" {
			continue
		}
		item.ID = id
		if item.Strategy == "" {
			item.Strategy = "pace-aware"
		}
		nextMap[strings.ToLower(id)] = item
		nextList = append(nextList, item)
	}
	s.mu.Lock()
	s.models = nextMap
	s.ordered = nextList
	s.mu.Unlock()
}

// List returns all configured virtual models.
func (s *VirtualModelStore) List() []internalconfig.VirtualModelConfig {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]internalconfig.VirtualModelConfig, len(s.ordered))
	copy(out, s.ordered)
	return out
}

// Resolve maps a virtual model name to a concrete target model using rules and pool strategy.
func (s *VirtualModelStore) Resolve(modelName string, rctx VirtualModelContext, manager *Manager) VirtualModelResolution {
	if s == nil {
		return VirtualModelResolution{}
	}
	key := strings.ToLower(strings.TrimSpace(modelName))
	if key == "" {
		return VirtualModelResolution{}
	}
	s.mu.RLock()
	vm, ok := s.models[key]
	s.mu.RUnlock()
	if !ok {
		return VirtualModelResolution{}
	}

	// 1. Evaluate context-aware rules first (first matching rule wins).
	for _, rule := range vm.Rules {
		if strings.TrimSpace(rule.TargetModel) == "" {
			continue
		}
		if rule.MinInputTokens > 0 && rctx.EstimatedInputTokens < rule.MinInputTokens {
			continue
		}
		if rule.RequireStream != nil && *rule.RequireStream != rctx.Stream {
			continue
		}
		if rule.RequireThink != nil && *rule.RequireThink != rctx.HasThinking {
			continue
		}
		if ck := strings.TrimSpace(rule.ClientKeyName); ck != "" && !strings.EqualFold(ck, strings.TrimSpace(rctx.ClientKeyName)) {
			continue
		}
		return VirtualModelResolution{
			Matched:     true,
			VirtualID:   vm.ID,
			TargetModel: strings.TrimSpace(rule.TargetModel),
			RuleName:    rule.Name,
			Strategy:    "rule",
		}
	}

	if len(vm.Targets) == 0 {
		return VirtualModelResolution{}
	}

	// 2. Pick from target pool according to strategy.
	switch strings.ToLower(strings.TrimSpace(vm.Strategy)) {
	case "priority":
		t := vm.Targets[0]
		return VirtualModelResolution{
			Matched:     true,
			VirtualID:   vm.ID,
			TargetModel: strings.TrimSpace(t.Model),
			Provider:    strings.TrimSpace(t.Provider),
			Strategy:    "priority",
		}
	case "round-robin":
		idx := int(s.rrSeq.Add(1)-1) % len(vm.Targets)
		t := vm.Targets[idx]
		return VirtualModelResolution{
			Matched:     true,
			VirtualID:   vm.ID,
			TargetModel: strings.TrimSpace(t.Model),
			Provider:    strings.TrimSpace(t.Provider),
			Strategy:    "round-robin",
		}
	default:
		// pace-aware: prefer the target whose provider has the highest best-credential pace score.
		bestIdx := 0
		bestScore := -1e9
		if manager != nil {
			auths := manager.List()
			for i, tgt := range vm.Targets {
				prov := strings.ToLower(strings.TrimSpace(tgt.Provider))
				score := -100.0
				for _, a := range auths {
					if a == nil || a.Disabled || a.Status == StatusDisabled || a.IsDraining() {
						continue
					}
					if prov != "" && !strings.EqualFold(strings.TrimSpace(a.Provider), prov) {
						continue
					}
					if EvaluateQuotaReserve(a, tgt.Model, timeNowUTC()).Blocked {
						continue
					}
					snap := ComputeAuthPaceScore(a, tgt.Model, timeNowUTC())
					if snap.Score > score {
						score = snap.Score
					}
				}
				if tgt.Weight > 1 {
					score += float64(tgt.Weight) * 2.0
				}
				if score > bestScore {
					bestScore = score
					bestIdx = i
				}
			}
		}
		t := vm.Targets[bestIdx]
		return VirtualModelResolution{
			Matched:     true,
			VirtualID:   vm.ID,
			TargetModel: strings.TrimSpace(t.Model),
			Provider:    strings.TrimSpace(t.Provider),
			Strategy:    "pace-aware",
		}
	}
}
