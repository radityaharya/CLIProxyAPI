package managementv8

import (
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// quotaPlanProviders are the providers whose quota the proxy polls and paces.
var quotaPlanProviders = []string{"claude", "codex", "antigravity"}

type planAccount struct {
	AuthID         string                `json:"auth_id"`
	Label          string                `json:"label"`
	Provider       string                `json:"provider"`
	Disabled       bool                  `json:"disabled"`
	Verdict        coreauth.QuotaVerdict `json:"verdict"`
	ActiveSessions int                   `json:"active_sessions"`
	Pinned         bool                  `json:"pinned"`
}

type planNext struct {
	Provider string `json:"provider"`
	Model    string `json:"model,omitempty"`
	AuthID   string `json:"auth_id,omitempty"`
	Label    string `json:"label,omitempty"`
	Reason   string `json:"reason"`
	Pinned   bool   `json:"pinned"`
}

// GetRoutingPlan answers "where does my next session go, and why": one plain
// verdict per account plus the pick a new session would get per provider.
func (h *Handler) GetRoutingPlan(c *gin.Context) {
	if h == nil || h.authManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "core auth manager unavailable"})
		return
	}
	now := time.Now().UTC()
	pins := coreauth.NextSessionPins(now)
	pinned := make(map[string]string, len(pins))
	for _, p := range pins {
		pinned[p.Provider] = p.AuthID
	}
	sessions := h.authManager.ActiveSessionCountsByAuth()

	accounts := []planAccount{}
	byID := map[string]planAccount{}
	present := map[string]bool{}
	for _, a := range h.authManager.List() {
		if a == nil {
			continue
		}
		provider := strings.ToLower(strings.TrimSpace(a.Provider))
		if !isQuotaPlanProvider(provider) {
			continue
		}
		label := strings.TrimSpace(a.Label)
		if label == "" {
			label = a.ID
		}
		acc := planAccount{
			AuthID:         a.ID,
			Label:          label,
			Provider:       provider,
			Disabled:       a.Disabled || a.Status == coreauth.StatusDisabled,
			Verdict:        coreauth.ComputeQuotaVerdict(a, now),
			ActiveSessions: sessions[a.ID],
			Pinned:         pinned[provider] == a.ID,
		}
		accounts = append(accounts, acc)
		byID[a.ID] = acc
		if !acc.Disabled {
			present[provider] = true
		}
	}
	sort.SliceStable(accounts, func(i, j int) bool {
		if accounts[i].Provider != accounts[j].Provider {
			return accounts[i].Provider < accounts[j].Provider
		}
		return accounts[i].Label < accounts[j].Label
	})

	recentModel := recentModelsByProvider()
	next := []planNext{}
	for _, provider := range quotaPlanProviders {
		if !present[provider] {
			continue
		}
		model := recentModel[provider]
		sim := h.authManager.SimulateRouting([]string{provider}, model, "")
		item := planNext{Provider: provider, Model: model, AuthID: sim.WouldSelectAuthID, Label: sim.WouldSelectLabel}
		if sim.WouldSelectAuthID == "" {
			item.Reason = "No account is available: all are at their floor, cooling down or disabled"
		} else {
			item.Pinned = pinned[provider] == sim.WouldSelectAuthID
			item.Reason = planReason(byID[sim.WouldSelectAuthID], item.Pinned)
		}
		next = append(next, item)
	}

	c.JSON(http.StatusOK, gin.H{
		"generated_at": now,
		"next":         next,
		"accounts":     accounts,
		"pins":         pins,
	})
}

func planReason(acc planAccount, pinned bool) string {
	if pinned {
		return "Pinned by you"
	}
	switch acc.Verdict.Kind {
	case coreauth.VerdictUseNow:
		return acc.Verdict.Headline
	case coreauth.VerdictUnknown:
		return "No quota data yet, so it is tried to learn its pace"
	case coreauth.VerdictAtRisk:
		return "Best of the remaining accounts, though it is burning fast"
	default:
		return "Most headroom against its reset"
	}
}

// PutNextSessionPin pins new sessions of a provider to one credential.
func (h *Handler) PutNextSessionPin(c *gin.Context) {
	if h == nil || h.authManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "core auth manager unavailable"})
		return
	}
	var body struct {
		AuthID     string `json:"auth_id"`
		TTLMinutes int    `json:"ttl_minutes"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || strings.TrimSpace(body.AuthID) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "auth_id is required"})
		return
	}
	auth, ok := h.authManager.GetByID(strings.TrimSpace(body.AuthID))
	if !ok || auth == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "auth not found"})
		return
	}
	if body.TTLMinutes < 0 || body.TTLMinutes > 24*60 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "ttl_minutes must be between 1 and 1440"})
		return
	}
	pin := coreauth.SetNextSessionPin(auth.Provider, auth.ID, time.Duration(body.TTLMinutes)*time.Minute)
	c.JSON(http.StatusOK, gin.H{"status": "ok", "pin": pin})
}

// DeleteNextSessionPin clears the pin for ?provider=.
func (h *Handler) DeleteNextSessionPin(c *gin.Context) {
	provider := strings.TrimSpace(c.Query("provider"))
	if provider == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "provider is required"})
		return
	}
	coreauth.ClearNextSessionPin(provider)
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

func isQuotaPlanProvider(provider string) bool {
	for _, p := range quotaPlanProviders {
		if p == provider {
			return true
		}
	}
	return false
}

func recentModelsByProvider() map[string]string {
	out := map[string]string{}
	for _, d := range coreauth.DefaultRoutingTraceBuffer().List(100, "") {
		provider := strings.ToLower(strings.TrimSpace(d.Provider))
		if provider == "" || out[provider] != "" {
			continue
		}
		out[provider] = d.EffectiveModel
	}
	return out
}
