package handlers

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func (h *BaseAPIHandler) fallbackTargetsForModel(modelName string, providers []string, execErr error, visited map[string]struct{}) ([]string, string) {
	if h == nil || execErr == nil {
		return nil, ""
	}
	policy := coreauth.GlobalFallbackChainsPolicy()
	if !policy.Enabled || len(policy.Chains) == 0 {
		return nil, ""
	}
	if !isFallbackEligibleError(execErr) {
		return nil, ""
	}
	hasReserveBlock := h.AuthManager != nil && h.AuthManager.HasQuotaReserveBlockForModel(providers, modelName)
	if policy.OnReserveOnly && !hasReserveBlock {
		return nil, ""
	}

	reason := "pool_exhausted"
	if hasReserveBlock {
		reason = "quota_reserve"
	}

	rawTargets := lookupFallbackChainTargets(policy.Chains, modelName)
	if len(rawTargets) == 0 {
		return nil, ""
	}

	out := make([]string, 0, len(rawTargets))
	for _, target := range rawTargets {
		trimmed := strings.TrimSpace(target)
		if trimmed == "" {
			continue
		}
		key := strings.ToLower(trimmed)
		if key == strings.ToLower(strings.TrimSpace(modelName)) {
			continue
		}
		if _, seen := visited[key]; seen {
			continue
		}
		out = append(out, trimmed)
	}
	return out, reason
}

func lookupFallbackChainTargets(chains map[string][]string, modelName string) []string {
	if len(chains) == 0 {
		return nil
	}
	candidates := []string{
		strings.TrimSpace(modelName),
	}
	base := strings.TrimSpace(thinking.ParseSuffix(modelName).ModelName)
	if base != "" && !strings.EqualFold(base, candidates[0]) {
		candidates = append(candidates, base)
	}
	for _, cand := range candidates {
		if cand == "" {
			continue
		}
		if targets, ok := chains[cand]; ok && len(targets) > 0 {
			return targets
		}
		for k, targets := range chains {
			if strings.EqualFold(strings.TrimSpace(k), cand) && len(targets) > 0 {
				return targets
			}
		}
	}
	return nil
}

func isFallbackEligibleError(err error) bool {
	if err == nil {
		return false
	}
	type cooldownChecker interface {
		IsModelCooldown() bool
	}
	if cc, ok := err.(cooldownChecker); ok && cc.IsModelCooldown() {
		return true
	}
	type statusChecker interface {
		StatusCode() int
	}
	if sc, ok := err.(statusChecker); ok {
		code := sc.StatusCode()
		if code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable {
			return true
		}
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "model_cooldown") ||
		strings.Contains(lower, "cooling down") ||
		strings.Contains(lower, "quota reserve") ||
		strings.Contains(lower, "auth_unavailable") ||
		strings.Contains(lower, "no auth available")
}

func nextFallbackExecOptions(base modelExecutionOptions, fromModel, reason string) modelExecutionOptions {
	next := base
	visited := make(map[string]struct{}, len(base.FallbackVisited)+1)
	for k := range base.FallbackVisited {
		visited[k] = struct{}{}
	}
	if trimmed := strings.ToLower(strings.TrimSpace(fromModel)); trimmed != "" {
		visited[trimmed] = struct{}{}
	}
	next.FallbackVisited = visited
	if next.FallbackFrom == "" {
		next.FallbackFrom = fromModel
	}
	next.FallbackReason = reason
	next.ForcedProvider = ""
	next.AuthSelectionModel = ""
	next.homeLocalExecutor = nil
	return next
}

func applyFallbackResponseHeaders(headers http.Header, fromModel, effectiveModel string) http.Header {
	if strings.TrimSpace(fromModel) == "" || strings.EqualFold(strings.TrimSpace(fromModel), strings.TrimSpace(effectiveModel)) {
		return headers
	}
	if headers == nil {
		headers = make(http.Header)
	}
	headers.Set("X-CPA-Fallback-From", fromModel)
	headers.Set("X-CPA-Fallback-Model", effectiveModel)
	return headers
}

func emitFallbackTriggeredAlert(fromModel, toModel, reason string) {
	coreauth.DefaultAlertDispatcher().Emit(coreauth.AlertPayload{
		Event:    coreauth.AlertEventFallbackTriggered,
		Severity: "warning",
		Title:    fmt.Sprintf("Model fallback: %s -> %s", fromModel, toModel),
		Message:  fmt.Sprintf("Requests for %s fell back to %s (%s).", fromModel, toModel, reason),
		Target:   fromModel + "->" + toModel,
		Details: map[string]any{
			"from_model": fromModel,
			"to_model":   toModel,
			"reason":     reason,
		},
	})
}
