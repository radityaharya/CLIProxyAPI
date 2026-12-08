package management

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestManagementRoutingFeatures_PaceStrategyFallbacksDecisionsAndAlerts(t *testing.T) {
	gin.SetMode(gin.TestMode)
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	if err := os.WriteFile(cfgPath, []byte("config-version: 8\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	cfg := &config.Config{AuthDir: tmpDir}
	if err := config.SaveConfigPreserveComments(cfgPath, cfg); err != nil {
		t.Fatalf("SaveConfigPreserveComments: %v", err)
	}
	h := NewHandler(cfg, cfgPath, nil)

	// 1. PUT routing strategy -> pace-aware
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPut, "/v0/management/routing/strategy", strings.NewReader(`{"value":"pace-aware"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	h.PutRoutingStrategy(c)
	if w.Code != http.StatusOK {
		t.Fatalf("PutRoutingStrategy(pace-aware) status = %d body=%s", w.Code, w.Body.String())
	}
	if h.cfg.Routing.Strategy != "pace-aware" {
		t.Fatalf("strategy = %q, want pace-aware", h.cfg.Routing.Strategy)
	}

	// 2. PUT + GET fallback chains
	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPut, "/v0/management/routing/fallback-chains", strings.NewReader(`{"enabled":true,"on-reserve-only":true,"chains":{"claude-opus-5-5":["claude-sonnet-5-5","gemini-4-hydrogen-xhigh"]}}`))
	c.Request.Header.Set("Content-Type", "application/json")
	h.PutRoutingFallbackChains(c)
	if w.Code != http.StatusOK {
		t.Fatalf("PutRoutingFallbackChains status = %d body=%s", w.Code, w.Body.String())
	}

	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodGet, "/v0/management/routing/fallback-chains", nil)
	h.GetRoutingFallbackChains(c)
	if w.Code != http.StatusOK {
		t.Fatalf("GetRoutingFallbackChains status = %d", w.Code)
	}
	var fcResp struct {
		Enabled       bool                `json:"enabled"`
		OnReserveOnly bool                `json:"on-reserve-only"`
		Chains        map[string][]string `json:"chains"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &fcResp); err != nil {
		t.Fatalf("unmarshal fallback chains: %v", err)
	}
	if !fcResp.Enabled || !fcResp.OnReserveOnly || len(fcResp.Chains["claude-opus-5-5"]) != 2 {
		t.Fatalf("unexpected fallback chains response: %+v", fcResp)
	}

	// 3. Routing decisions GET + DELETE
	coreauth.DefaultRoutingTraceBuffer().Clear()
	coreauth.DefaultRoutingTraceBuffer().Record(coreauth.RoutingDecisionRecord{
		RequestedModel: "claude-opus-5-5",
		EffectiveModel: "claude-opus-5-5",
		Provider:       "claude",
		Strategy:       "pace-aware",
		SelectedLabel:  "acct-1",
		Outcome:        "routed",
	})
	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodGet, "/v0/management/routing/decisions?limit=10", nil)
	h.GetRoutingDecisions(c)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "claude-opus-5-5") {
		t.Fatalf("GetRoutingDecisions unexpected: code=%d body=%s", w.Code, w.Body.String())
	}

	// 4. Alerts PUT + POST test
	hookSrv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.WriteHeader(http.StatusOK)
	}))
	defer hookSrv.Close()

	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPut, "/v0/management/alerts", strings.NewReader(`{"enabled":true,"cooldown-seconds":600,"events":["quota_reserve","pool_exhausted"],"webhooks":[{"name":"local","type":"generic","url":"`+hookSrv.URL+`","enabled":true}]}`))
	c.Request.Header.Set("Content-Type", "application/json")
	h.PutAlertsConfig(c)
	if w.Code != http.StatusOK {
		t.Fatalf("PutAlertsConfig status = %d body=%s", w.Code, w.Body.String())
	}

	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v0/management/alerts/test", nil)
	h.PostAlertsTest(c)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"success":true`) {
		t.Fatalf("PostAlertsTest unexpected: code=%d body=%s", w.Code, w.Body.String())
	}
}
