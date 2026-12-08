package management

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// GetRoutingDecisions returns recent routing selection decisions from the in-memory ring buffer.
func (h *Handler) GetRoutingDecisions(c *gin.Context) {
	limit := 100
	if rawLimit := strings.TrimSpace(c.Query("limit")); rawLimit != "" {
		if parsed, err := strconv.Atoi(rawLimit); err == nil && parsed > 0 {
			if parsed > 250 {
				parsed = 250
			}
			limit = parsed
		}
	}
	filter := strings.TrimSpace(c.Query("q"))
	decisions := coreauth.DefaultRoutingTraceBuffer().List(limit, filter)
	c.JSON(http.StatusOK, gin.H{
		"decisions": decisions,
		"count":     len(decisions),
	})
}

// ClearRoutingDecisions empties the live routing decision ring buffer.
func (h *Handler) ClearRoutingDecisions(c *gin.Context) {
	coreauth.DefaultRoutingTraceBuffer().Clear()
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// GetRoutingFallbackChains returns the configured model fallback chains.
func (h *Handler) GetRoutingFallbackChains(c *gin.Context) {
	h.mu.Lock()
	fc := h.cfg.Routing.FallbackChains
	h.mu.Unlock()
	chains := fc.Chains
	if chains == nil {
		chains = map[string][]string{}
	}
	c.JSON(http.StatusOK, gin.H{
		"enabled":         fc.Enabled,
		"on-reserve-only": fc.OnReserveOnly,
		"chains":          chains,
	})
}

// PutRoutingFallbackChains updates model fallback chain settings and persists config.yaml.
func (h *Handler) PutRoutingFallbackChains(c *gin.Context) {
	var body struct {
		Enabled       *bool               `json:"enabled"`
		OnReserveOnly *bool               `json:"on-reserve-only"`
		OnReserveAlt  *bool               `json:"on_reserve_only"`
		Chains        map[string][]string `json:"chains"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	onReservePtr := body.OnReserveOnly
	if onReservePtr == nil {
		onReservePtr = body.OnReserveAlt
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if body.Enabled != nil {
		h.cfg.Routing.FallbackChains.Enabled = *body.Enabled
	}
	if onReservePtr != nil {
		h.cfg.Routing.FallbackChains.OnReserveOnly = *onReservePtr
	}
	if body.Chains != nil {
		cleaned := make(map[string][]string, len(body.Chains))
		for rawModel, rawTargets := range body.Chains {
			modelKey := strings.TrimSpace(rawModel)
			if modelKey == "" {
				continue
			}
			targets := make([]string, 0, len(rawTargets))
			for _, t := range rawTargets {
				trimmed := strings.TrimSpace(t)
				if trimmed != "" && !strings.EqualFold(trimmed, modelKey) {
					targets = append(targets, trimmed)
				}
			}
			if len(targets) > 0 {
				cleaned[modelKey] = targets
			}
		}
		h.cfg.Routing.FallbackChains.Chains = cleaned
	}
	coreauth.SetGlobalFallbackChainsPolicy(h.cfg.Routing.FallbackChains)
	h.persistLocked(c)
}

// GetAlertsConfig returns webhook/push alert configuration and recent delivery history.
func (h *Handler) GetAlertsConfig(c *gin.Context) {
	h.mu.Lock()
	ac := h.cfg.Routing.Alerts
	h.mu.Unlock()
	events := ac.Events
	if events == nil {
		events = []string{}
	}
	webhooks := ac.Webhooks
	if webhooks == nil {
		webhooks = []config.AlertWebhook{}
	}
	cooldown := ac.CooldownSeconds
	if cooldown <= 0 {
		cooldown = 1800
	}
	c.JSON(http.StatusOK, gin.H{
		"enabled":          ac.Enabled,
		"cooldown-seconds": cooldown,
		"events":           events,
		"webhooks":         webhooks,
		"history":          coreauth.DefaultAlertDispatcher().History(),
	})
}

// PutAlertsConfig updates webhook/push alert configuration, reloads the dispatcher, and persists config.yaml.
func (h *Handler) PutAlertsConfig(c *gin.Context) {
	var body struct {
		Enabled         *bool                 `json:"enabled"`
		CooldownSeconds *int                  `json:"cooldown-seconds"`
		CooldownAlt     *int                  `json:"cooldown_seconds"`
		Events          []string              `json:"events"`
		Webhooks        []config.AlertWebhook `json:"webhooks"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	cooldownPtr := body.CooldownSeconds
	if cooldownPtr == nil {
		cooldownPtr = body.CooldownAlt
	}
	if cooldownPtr != nil && (*cooldownPtr < 0 || *cooldownPtr > 86400*7) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "cooldown-seconds must be between 0 and 604800"})
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if body.Enabled != nil {
		h.cfg.Routing.Alerts.Enabled = *body.Enabled
	}
	if cooldownPtr != nil {
		h.cfg.Routing.Alerts.CooldownSeconds = *cooldownPtr
	}
	if body.Events != nil {
		cleaned := make([]string, 0, len(body.Events))
		for _, e := range body.Events {
			if trimmed := strings.TrimSpace(e); trimmed != "" {
				cleaned = append(cleaned, trimmed)
			}
		}
		h.cfg.Routing.Alerts.Events = cleaned
	}
	if body.Webhooks != nil {
		cleaned := make([]config.AlertWebhook, 0, len(body.Webhooks))
		for _, wh := range body.Webhooks {
			wh.Name = strings.TrimSpace(wh.Name)
			wh.Type = strings.ToLower(strings.TrimSpace(wh.Type))
			if wh.Type == "" {
				wh.Type = "generic"
			}
			wh.URL = strings.TrimSpace(wh.URL)
			wh.Token = strings.TrimSpace(wh.Token)
			wh.ChatID = strings.TrimSpace(wh.ChatID)
			wh.Topic = strings.TrimSpace(wh.Topic)
			if wh.URL == "" && wh.Type != "telegram" {
				continue
			}
			if wh.Type == "telegram" && wh.URL == "" {
				wh.URL = "https://api.telegram.org"
			}
			cleaned = append(cleaned, wh)
		}
		h.cfg.Routing.Alerts.Webhooks = cleaned
	}
	coreauth.DefaultAlertDispatcher().Configure(h.cfg.Routing.Alerts)
	h.persistLocked(c)
}

// PostAlertsTest sends a test notification to all enabled webhooks and returns delivery results.
func (h *Handler) PostAlertsTest(c *gin.Context) {
	h.mu.Lock()
	ac := h.cfg.Routing.Alerts
	h.mu.Unlock()
	coreauth.DefaultAlertDispatcher().Configure(ac)
	results := coreauth.DefaultAlertDispatcher().SendTest(c.Request.Context())
	c.JSON(http.StatusOK, gin.H{
		"results": results,
		"sent":    len(results),
	})
}

// GetAlertsHistory returns recent webhook delivery records.
func (h *Handler) GetAlertsHistory(c *gin.Context) {
	history := coreauth.DefaultAlertDispatcher().History()
	c.JSON(http.StatusOK, gin.H{
		"history": history,
		"count":   len(history),
	})
}
