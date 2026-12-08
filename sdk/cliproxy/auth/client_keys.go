package auth

import (
	"fmt"
	"path"
	"strings"
	"sync"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/telemetry"
)

type keyWindowCounter struct {
	windowStart time.Time
	requests    int
	tokens      int64
}

// ClientKeyPolicyStore manages structured scoped client API keys, rate limits, and token budgets.
type ClientKeyPolicyStore struct {
	mu       sync.RWMutex
	byKey    map[string]internalconfig.ClientKeyConfig
	ordered  []internalconfig.ClientKeyConfig
	counters map[string]*keyWindowCounter
}

var defaultClientKeyPolicyStore = &ClientKeyPolicyStore{
	byKey:    make(map[string]internalconfig.ClientKeyConfig),
	counters: make(map[string]*keyWindowCounter),
}

// DefaultClientKeyPolicyStore returns the process-wide scoped client key policy store.
func DefaultClientKeyPolicyStore() *ClientKeyPolicyStore {
	return defaultClientKeyPolicyStore
}

// Configure updates all structured client key policies.
func (s *ClientKeyPolicyStore) Configure(keys []internalconfig.ClientKeyConfig) {
	if s == nil {
		return
	}
	nextMap := make(map[string]internalconfig.ClientKeyConfig, len(keys))
	nextList := make([]internalconfig.ClientKeyConfig, 0, len(keys))
	for i, k := range keys {
		raw := strings.TrimSpace(k.Key)
		if raw == "" {
			continue
		}
		k.Key = raw
		if strings.TrimSpace(k.ID) == "" {
			k.ID = fmt.Sprintf("ck-%d-%s", i+1, telemetry.HashAPIKey(raw)[:6])
		}
		if strings.TrimSpace(k.Name) == "" {
			k.Name = k.ID
		}
		nextMap[raw] = k
		nextList = append(nextList, k)
	}
	s.mu.Lock()
	s.byKey = nextMap
	s.ordered = nextList
	s.mu.Unlock()
}

// Lookup returns the policy for a raw client API key if it is a structured scoped key.
func (s *ClientKeyPolicyStore) Lookup(rawKey string) (internalconfig.ClientKeyConfig, bool) {
	if s == nil || strings.TrimSpace(rawKey) == "" {
		return internalconfig.ClientKeyConfig{}, false
	}
	s.mu.RLock()
	cfg, ok := s.byKey[strings.TrimSpace(rawKey)]
	s.mu.RUnlock()
	return cfg, ok
}

// List returns all configured scoped client keys.
func (s *ClientKeyPolicyStore) List() []internalconfig.ClientKeyConfig {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]internalconfig.ClientKeyConfig, len(s.ordered))
	copy(out, s.ordered)
	return out
}

// ActiveRawKeys returns all enabled, unexpired structured keys for registration in config_access.
func (s *ClientKeyPolicyStore) ActiveRawKeys(now time.Time) []string {
	if s == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]string, 0, len(s.ordered))
	for _, k := range s.ordered {
		if k.Disabled {
			continue
		}
		if exp := parseRFC3339Signal(k.ExpiresAt); !exp.IsZero() && !exp.After(now) {
			continue
		}
		out = append(out, k.Key)
	}
	return out
}

// CheckAccess validates expiration, disabled status, RPM, TPM, and daily/weekly token budgets.
// Returns (allowed, httpStatus, message).
func (s *ClientKeyPolicyStore) CheckAccess(rawKey string, model string, now time.Time) (bool, int, string) {
	cfg, ok := s.Lookup(rawKey)
	if !ok {
		return true, 200, ""
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if cfg.Disabled {
		return false, 403, "client API key is disabled"
	}
	if exp := parseRFC3339Signal(cfg.ExpiresAt); !exp.IsZero() && !exp.After(now) {
		return false, 403, "client API key has expired"
	}
	if model != "" && !clientKeyAllowsModel(cfg, model) {
		return false, 403, fmt.Sprintf("model %q is not permitted for key %q", model, cfg.Name)
	}

	// Check daily/weekly persistent token budgets
	if cfg.DailyTokenBudget > 0 || cfg.WeeklyTokenBudget > 0 {
		if store := telemetry.DefaultStore(); store != nil {
			daily, weekly := store.GetClientKeyTokenUsage(telemetry.HashAPIKey(rawKey), now)
			if cfg.DailyTokenBudget > 0 && daily >= cfg.DailyTokenBudget {
				return false, 429, fmt.Sprintf("daily token budget exceeded (%d/%d)", daily, cfg.DailyTokenBudget)
			}
			if cfg.WeeklyTokenBudget > 0 && weekly >= cfg.WeeklyTokenBudget {
				return false, 429, fmt.Sprintf("weekly token budget exceeded (%d/%d)", weekly, cfg.WeeklyTokenBudget)
			}
		}
	}

	// Check per-minute RPM/TPM window
	if cfg.RPMLimit > 0 || cfg.TPMLimit > 0 {
		s.mu.Lock()
		c := s.counters[cfg.Key]
		if c == nil || now.Sub(c.windowStart) >= time.Minute {
			c = &keyWindowCounter{windowStart: now}
			s.counters[cfg.Key] = c
		}
		if cfg.RPMLimit > 0 && c.requests >= cfg.RPMLimit {
			s.mu.Unlock()
			return false, 429, fmt.Sprintf("rate limit exceeded (%d rpm)", cfg.RPMLimit)
		}
		if cfg.TPMLimit > 0 && c.tokens >= cfg.TPMLimit {
			s.mu.Unlock()
			return false, 429, fmt.Sprintf("token rate limit exceeded (%d tpm)", cfg.TPMLimit)
		}
		c.requests++
		s.mu.Unlock()
	}
	return true, 200, ""
}

// ObserveClientKeyTokens adds consumed tokens to the key's per-minute TPM counter.
func (s *ClientKeyPolicyStore) ObserveClientKeyTokens(rawKey string, tokens int64) {
	if s == nil || rawKey == "" || tokens <= 0 {
		return
	}
	now := time.Now().UTC()
	s.mu.Lock()
	c := s.counters[rawKey]
	if c == nil || now.Sub(c.windowStart) >= time.Minute {
		c = &keyWindowCounter{windowStart: now}
		s.counters[rawKey] = c
	}
	c.tokens += tokens
	s.mu.Unlock()
}

// FilterProvidersForKey restricts execution providers when AllowedProviders is configured on a key.
func (s *ClientKeyPolicyStore) FilterProvidersForKey(rawKey string, providers []string) []string {
	cfg, ok := s.Lookup(rawKey)
	if !ok || len(cfg.AllowedProviders) == 0 {
		return providers
	}
	allowed := make(map[string]struct{}, len(cfg.AllowedProviders))
	for _, p := range cfg.AllowedProviders {
		if norm := strings.ToLower(strings.TrimSpace(p)); norm != "" {
			allowed[norm] = struct{}{}
		}
	}
	filtered := make([]string, 0, len(providers))
	for _, p := range providers {
		if _, okAllow := allowed[strings.ToLower(strings.TrimSpace(p))]; okAllow {
			filtered = append(filtered, p)
		}
	}
	return filtered
}

func clientKeyAllowsModel(cfg internalconfig.ClientKeyConfig, model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	for _, pat := range cfg.DeniedModels {
		if globMatch(strings.ToLower(strings.TrimSpace(pat)), m) {
			return false
		}
	}
	if len(cfg.AllowedModels) == 0 {
		return true
	}
	for _, pat := range cfg.AllowedModels {
		if globMatch(strings.ToLower(strings.TrimSpace(pat)), m) {
			return true
		}
	}
	return false
}

func globMatch(pattern, value string) bool {
	if pattern == "" {
		return false
	}
	if pattern == "*" || pattern == value {
		return true
	}
	if matched, err := path.Match(pattern, value); err == nil && matched {
		return true
	}
	if strings.HasSuffix(pattern, "*") {
		return strings.HasPrefix(value, strings.TrimSuffix(pattern, "*"))
	}
	return false
}
