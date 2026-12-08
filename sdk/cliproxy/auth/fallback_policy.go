package auth

import (
	"strings"
	"sync/atomic"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

// FallbackChainsPolicy holds the active model fallback chains configuration.
type FallbackChainsPolicy struct {
	Enabled       bool
	OnReserveOnly bool
	Chains        map[string][]string
}

// Clone returns a deep copy of the policy.
func (p FallbackChainsPolicy) Clone() FallbackChainsPolicy {
	if len(p.Chains) == 0 {
		return FallbackChainsPolicy{
			Enabled:       p.Enabled,
			OnReserveOnly: p.OnReserveOnly,
		}
	}
	copied := make(map[string][]string, len(p.Chains))
	for k, list := range p.Chains {
		key := strings.TrimSpace(k)
		if key == "" {
			continue
		}
		targets := make([]string, 0, len(list))
		for _, t := range list {
			if trimmed := strings.TrimSpace(t); trimmed != "" {
				targets = append(targets, trimmed)
			}
		}
		if len(targets) > 0 {
			copied[key] = targets
		}
	}
	return FallbackChainsPolicy{
		Enabled:       p.Enabled,
		OnReserveOnly: p.OnReserveOnly,
		Chains:        copied,
	}
}

var globalFallbackChainsPolicy atomic.Pointer[FallbackChainsPolicy]

// SetGlobalFallbackChainsPolicy updates the process-wide model fallback chains policy.
func SetGlobalFallbackChainsPolicy(cfg internalconfig.FallbackChainsConfig) {
	p := FallbackChainsPolicy{
		Enabled:       cfg.Enabled,
		OnReserveOnly: cfg.OnReserveOnly,
		Chains:        cfg.Chains,
	}.Clone()
	globalFallbackChainsPolicy.Store(&p)
}

// GlobalFallbackChainsPolicy returns the active model fallback chains policy.
func GlobalFallbackChainsPolicy() FallbackChainsPolicy {
	if current := globalFallbackChainsPolicy.Load(); current != nil {
		return current.Clone()
	}
	return FallbackChainsPolicy{}
}
