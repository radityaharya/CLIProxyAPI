package management

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/telemetry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// GetObservabilityAnalytics returns persistent usage rollups, prompt-cache hit ratios,
// TTFT percentiles, API-equivalent USD savings, and recent requests.
func (h *Handler) GetObservabilityAnalytics(c *gin.Context) {
	window := strings.TrimSpace(c.Query("window"))
	if window == "" {
		window = "7d"
	}
	store := telemetry.DefaultStore()
	if store == nil {
		c.JSON(http.StatusOK, telemetry.AnalyticsResponse{
			Window:         window,
			StorageBackend: "disabled",
			TimeSeries:     []telemetry.AnalyticsBucketPoint{},
			ByModel:        []telemetry.AnalyticsGroupRow{},
			ByProvider:     []telemetry.AnalyticsGroupRow{},
			ByAccount:      []telemetry.AnalyticsGroupRow{},
			RecentRequests: []telemetry.UsageEvent{},
			Pricing:        telemetry.DefaultModelPricing,
		})
		return
	}
	c.JSON(http.StatusOK, store.QueryAnalytics(window, time.Now().UTC()))
}

// PutObservabilityPricing updates custom model pricing overrides used for USD-saved estimates.
func (h *Handler) PutObservabilityPricing(c *gin.Context) {
	var body struct {
		Pricing map[string]telemetry.ModelPrice `json:"pricing"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || len(body.Pricing) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "pricing map is required"})
		return
	}
	store := telemetry.DefaultStore()
	if store == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "telemetry store disabled"})
		return
	}
	if err := store.UpdatePricing(body.Pricing); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// GetBurnRateForecasts returns EWMA burn velocity and runway ETA for all observed credentials.
func (h *Handler) GetBurnRateForecasts(c *gin.Context) {
	now := time.Now().UTC()
	store := telemetry.DefaultStore()
	policy := coreauth.GlobalQuotaReservePolicy()
	forecasts := make([]telemetry.BurnRateForecast, 0)
	if h.authManager != nil && store != nil {
		for _, a := range h.authManager.List() {
			if a == nil || a.Disabled {
				continue
			}
			pace := coreauth.ComputeAuthPaceScore(a, "", now)
			if !pace.HasSignal {
				continue
			}
			sessionFloor, weeklyFloor, _ := coreauth.EffectiveQuotaReserveForAuthAt(a, policy, now)
			for _, w := range pace.Windows {
				floor := sessionFloor
				if strings.Contains(w.Window, "7d") || strings.Contains(w.Window, "week") {
					floor = weeklyFloor
				}
				forecasts = append(forecasts, store.ForecastBurnRate(a.ID, w.Window, w.RemainingPercent, floor, w.ResetAt, now))
			}
		}
	}
	lastPoll, okCount, errCount := coreauth.DefaultQuotaPollerState().Summary()
	c.JSON(http.StatusOK, gin.H{
		"forecasts":     forecasts,
		"last_poll_at":  lastPoll,
		"last_poll_ok":  okCount,
		"last_poll_err": errCount,
	})
}

// PostQuotaPollAll triggers an immediate server-side quota poll across all enabled accounts.
func (h *Handler) PostQuotaPollAll(c *gin.Context) {
	if h.authManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "auth manager unavailable"})
		return
	}
	okCount, errCount := h.authManager.PollAllQuotasOnce(c.Request.Context())
	lastPoll, _, _ := coreauth.DefaultQuotaPollerState().Summary()
	c.JSON(http.StatusOK, gin.H{
		"status":       "ok",
		"polled_ok":    okCount,
		"polled_error": errCount,
		"polled_at":    lastPoll,
	})
}

// GetProxyHealth returns latest upstream proxy health statuses from the watchdog.
func (h *Handler) GetProxyHealth(c *gin.Context) {
	list := coreauth.DefaultQuotaPollerState().ProxyHealthList()
	if list == nil {
		list = []coreauth.ProxyHealthStatus{}
	}
	c.JSON(http.StatusOK, gin.H{"proxies": list, "count": len(list)})
}

// PostProxyHealthCheck triggers an immediate proxy TCP reachability scan.
func (h *Handler) PostProxyHealthCheck(c *gin.Context) {
	if h.authManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "auth manager unavailable"})
		return
	}
	results := h.authManager.RunProxyWatchdogOnce(c.Request.Context())
	c.JSON(http.StatusOK, gin.H{"proxies": results, "count": len(results)})
}

// PostRoutingSimulate runs a read-only dry-run of routing selection, pace, reserve, affinity, and fallbacks.
func (h *Handler) PostRoutingSimulate(c *gin.Context) {
	if h.authManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "auth manager unavailable"})
		return
	}
	var body struct {
		Model     string   `json:"model"`
		Providers []string `json:"providers"`
		SessionID string   `json:"session_id"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || strings.TrimSpace(body.Model) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "model is required"})
		return
	}
	model := strings.TrimSpace(body.Model)
	providers := body.Providers
	if len(providers) == 0 {
		providers = registry.GetGlobalRegistry().GetModelProviders(model)
	}
	result := h.authManager.SimulateRouting(providers, model, body.SessionID)
	c.JSON(http.StatusOK, result)
}

// PostRequestSmokeTest fires a minimal 1-token chat completion against the local proxy listener
// and returns TTFT, HTTP status, effective model, fallback headers, and response snippet.
func (h *Handler) PostRequestSmokeTest(c *gin.Context) {
	var body struct {
		Model  string `json:"model"`
		Prompt string `json:"prompt"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || strings.TrimSpace(body.Model) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "model is required"})
		return
	}
	prompt := strings.TrimSpace(body.Prompt)
	if prompt == "" {
		prompt = "Reply with only OK"
	}

	h.mu.Lock()
	port := h.cfg.Port
	if port <= 0 {
		port = 8317
	}
	apiKey := ""
	if len(h.cfg.APIKeys) > 0 {
		apiKey = h.cfg.APIKeys[0]
	} else if len(h.cfg.Routing.ClientKeys) > 0 {
		apiKey = h.cfg.Routing.ClientKeys[0].Key
	}
	h.mu.Unlock()

	payload, _ := json.Marshal(map[string]any{
		"model":      strings.TrimSpace(body.Model),
		"messages":   []map[string]string{{"role": "user", "content": prompt}},
		"max_tokens": 16,
		"stream":     false,
	})
	reqURL := fmt.Sprintf("http://127.0.0.1:%d/v1/chat/completions", port)
	ctx, cancel := context.WithTimeout(c.Request.Context(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, reqURL, bytes.NewReader(payload))
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	start := time.Now()
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	latencyMs := time.Since(start).Milliseconds()
	if err != nil {
		c.JSON(http.StatusOK, gin.H{
			"ok":         false,
			"latency_ms": latencyMs,
			"error":      err.Error(),
		})
		return
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	snippet := string(raw)
	effectiveModel := strings.TrimSpace(body.Model)
	var parsed map[string]any
	if json.Unmarshal(raw, &parsed) == nil {
		if m, ok := parsed["model"].(string); ok && m != "" {
			effectiveModel = m
		}
		if choices, ok := parsed["choices"].([]any); ok && len(choices) > 0 {
			if ch, ok := choices[0].(map[string]any); ok {
				if msg, ok := ch["message"].(map[string]any); ok {
					if content, ok := msg["content"].(string); ok {
						snippet = content
					}
				}
			}
		} else if errObj, ok := parsed["error"].(map[string]any); ok {
			if msg, ok := errObj["message"].(string); ok {
				snippet = msg
			}
		}
	}
	if len(snippet) > 300 {
		snippet = snippet[:300]
	}
	c.JSON(http.StatusOK, gin.H{
		"ok":              resp.StatusCode >= 200 && resp.StatusCode < 300,
		"status_code":     resp.StatusCode,
		"latency_ms":      latencyMs,
		"requested_model": strings.TrimSpace(body.Model),
		"effective_model": effectiveModel,
		"fallback_from":   resp.Header.Get("X-CPA-Fallback-From"),
		"fallback_model":  resp.Header.Get("X-CPA-Fallback-Model"),
		"snippet":         snippet,
	})
}

// GetVirtualModels returns configured cross-provider virtual models and context rules.
func (h *Handler) GetVirtualModels(c *gin.Context) {
	h.mu.Lock()
	list := h.cfg.Routing.VirtualModels
	h.mu.Unlock()
	if list == nil {
		list = []config.VirtualModelConfig{}
	}
	c.JSON(http.StatusOK, gin.H{"virtual_models": list})
}

// PutVirtualModels replaces configured virtual models and persists config.yaml.
func (h *Handler) PutVirtualModels(c *gin.Context) {
	var body struct {
		VirtualModels []config.VirtualModelConfig `json:"virtual_models"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.cfg.Routing.VirtualModels = body.VirtualModels
	coreauth.DefaultVirtualModelStore().Configure(body.VirtualModels)
	h.persistLocked(c)
}

// GetClientKeys returns structured scoped client API keys enriched with live daily/weekly token usage.
func (h *Handler) GetClientKeys(c *gin.Context) {
	h.mu.Lock()
	keys := make([]config.ClientKeyConfig, len(h.cfg.Routing.ClientKeys))
	copy(keys, h.cfg.Routing.ClientKeys)
	h.mu.Unlock()

	now := time.Now().UTC()
	store := telemetry.DefaultStore()
	type enrichedKey struct {
		config.ClientKeyConfig
		DailyTokensUsed  int64 `json:"daily_tokens_used"`
		WeeklyTokensUsed int64 `json:"weekly_tokens_used"`
	}
	out := make([]enrichedKey, 0, len(keys))
	for _, k := range keys {
		var daily, weekly int64
		if store != nil {
			daily, weekly = store.GetClientKeyTokenUsage(telemetry.HashAPIKey(k.Key), now)
		}
		out = append(out, enrichedKey{
			ClientKeyConfig:  k,
			DailyTokensUsed:  daily,
			WeeklyTokensUsed: weekly,
		})
	}
	c.JSON(http.StatusOK, gin.H{"client_keys": out})
}

// PutClientKeys updates structured scoped client API keys and persists config.yaml.
func (h *Handler) PutClientKeys(c *gin.Context) {
	var body struct {
		ClientKeys []config.ClientKeyConfig `json:"client_keys"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.cfg.Routing.ClientKeys = body.ClientKeys
	coreauth.DefaultClientKeyPolicyStore().Configure(body.ClientKeys)
	h.persistLocked(c)
}

// GetPrometheusMetrics serves Prometheus text format 0.0.4 metrics for Grafana/Uptime Kuma.
func (h *Handler) GetPrometheusMetrics(c *gin.Context) {
	now := time.Now().UTC()
	snap := telemetry.PrometheusSnapshot{}
	if store := telemetry.DefaultStore(); store != nil {
		snap.Analytics24h = store.QueryAnalytics("24h", now)
	}
	if h.authManager != nil {
		sessionCounts := h.authManager.ActiveSessionCountsByAuth()
		totalSessions := 0
		for _, n := range sessionCounts {
			totalSessions += n
		}
		snap.ActiveSessions = totalSessions
		snap.InFlightRequests = h.authManager.InFlightCount()
		for _, a := range h.authManager.List() {
			if a == nil {
				continue
			}
			lbl := strings.TrimSpace(a.Label)
			if lbl == "" {
				lbl = a.ID
			}
			m := telemetry.PrometheusAuthMetric{
				AuthID:         a.ID,
				Label:          lbl,
				Provider:       a.Provider,
				Disabled:       a.Disabled || a.Status == coreauth.StatusDisabled,
				Draining:       a.IsDraining(),
				ReserveBlocked: coreauth.EvaluateQuotaReserve(a, "", now).Blocked,
				CooldownActive: a.Quota.Exceeded && a.Quota.NextRecoverAt.After(now),
				ActiveSessions: sessionCounts[a.ID],
			}
			if pace := coreauth.ComputeAuthPaceScore(a, "", now); pace.HasSignal {
				s := pace.Score
				m.PaceScore = &s
				if len(pace.Windows) > 0 {
					rem := pace.Windows[0].RemainingPercent
					m.RemainingPct = &rem
				}
			}
			if hs, okH := coreauth.DefaultAuthHealthTracker().Get(a.ID); okH {
				m.EWMATTFTMs = hs.EWMATTFTMs
				m.ErrorRate = hs.ErrorRate
			}
			snap.Auths = append(snap.Auths, m)
		}
	}
	for _, p := range coreauth.DefaultQuotaPollerState().ProxyHealthList() {
		snap.Proxies = append(snap.Proxies, telemetry.PrometheusProxyMetric{
			ProxyLabel: p.ProxyLabel,
			Healthy:    p.Healthy,
			LatencyMs:  p.LatencyMs,
		})
	}
	c.Data(http.StatusOK, "text/plain; version=0.0.4; charset=utf-8", []byte(telemetry.RenderPrometheus(snap)))
}

// GetManagementEventsSSE streams real-time routing, usage, quota, and alert events via SSE.
func (h *Handler) GetManagementEventsSSE(c *gin.Context) {
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	c.Header("X-Accel-Buffering", "no")

	ch, unsub := telemetry.DefaultSSEHub().Subscribe()
	defer unsub()

	flusher, okFlusher := c.Writer.(http.Flusher)
	if okFlusher {
		_, _ = c.Writer.Write([]byte("event: connected\ndata: {\"status\":\"ok\"}\n\n"))
		flusher.Flush()
	}

	heartbeat := time.NewTicker(20 * time.Second)
	defer heartbeat.Stop()

	ctx := c.Request.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case payload, ok := <-ch:
			if !ok {
				return
			}
			_, _ = c.Writer.Write([]byte("event: message\ndata: "))
			_, _ = c.Writer.Write(payload)
			_, _ = c.Writer.Write([]byte("\n\n"))
			if okFlusher {
				flusher.Flush()
			}
		case <-heartbeat.C:
			inflight := 0
			if h.authManager != nil {
				inflight = h.authManager.InFlightCount()
			}
			_, _ = fmt.Fprintf(c.Writer, "event: heartbeat\ndata: {\"inflight\":%d,\"ts\":%d}\n\n", inflight, time.Now().Unix())
			if okFlusher {
				flusher.Flush()
			}
		}
	}
}

// GetConfigHistory lists recent validated config.yaml snapshots for diff & rollback.
func (h *Handler) GetConfigHistory(c *gin.Context) {
	includeYAML := strings.EqualFold(c.Query("include_yaml"), "true")
	store := telemetry.DefaultStore()
	if store == nil {
		c.JSON(http.StatusOK, gin.H{"revisions": []telemetry.ConfigRevision{}})
		return
	}
	revs := store.ListConfigRevisions(includeYAML)
	c.JSON(http.StatusOK, gin.H{"revisions": revs, "count": len(revs)})
}

// PostConfigRollback restores a previously saved config.yaml snapshot and reloads runtime config.
func (h *Handler) PostConfigRollback(c *gin.Context) {
	var body struct {
		RevisionID string `json:"revision_id"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || strings.TrimSpace(body.RevisionID) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "revision_id is required"})
		return
	}
	store := telemetry.DefaultStore()
	if store == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "telemetry store unavailable"})
		return
	}
	rev, ok := store.GetConfigRevision(strings.TrimSpace(body.RevisionID))
	if !ok || strings.TrimSpace(rev.YAML) == "" {
		c.JSON(http.StatusNotFound, gin.H{"error": "revision not found"})
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.configFilePath == "" {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "config file path unavailable"})
		return
	}
	// Save current config before rolling back so rollback itself is reversible.
	if curBytes, errRead := os.ReadFile(h.configFilePath); errRead == nil && len(curBytes) > 0 {
		_, _ = store.SaveConfigRevision(string(curBytes), "pre-rollback")
	}
	nextCfg, errLoad := config.LoadConfigOptional(h.configFilePath, false)
	if errLoad != nil {
		nextCfg = h.cfg
	}
	if errWrite := os.WriteFile(h.configFilePath, []byte(rev.YAML), 0o600); errWrite != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": errWrite.Error()})
		return
	}
	if reloaded, errReload := config.LoadConfigOptional(h.configFilePath, false); errReload == nil && reloaded != nil {
		nextCfg = reloaded
	}
	h.cfg = nextCfg
	if h.authManager != nil && nextCfg != nil {
		h.authManager.SetConfig(nextCfg)
	}
	c.JSON(http.StatusOK, gin.H{"status": "ok", "restored_revision_id": rev.ID})
}

func snapshotConfigFileIfAvailable(configPath, actor string) {
	if store := telemetry.DefaultStore(); store != nil && strings.TrimSpace(configPath) != "" {
		if raw, err := os.ReadFile(configPath); err == nil && len(raw) > 0 {
			_, _ = store.SaveConfigRevision(string(raw), actor)
		}
	}
}
