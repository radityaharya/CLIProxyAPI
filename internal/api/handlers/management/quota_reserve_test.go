package management

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestRoutingQuotaReserve_GetPutAndPatchAuthFileFields(t *testing.T) {
	gin.SetMode(gin.TestMode)
	prev := coreauth.GlobalQuotaReservePolicy()
	defer coreauth.SetGlobalQuotaReservePolicy(prev)

	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	if err := os.WriteFile(cfgPath, []byte("config-version: 8\nrouting:\n  strategy: round-robin\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	authPath := filepath.Join(tmpDir, "claude-test.json")
	if err := os.WriteFile(authPath, []byte(`{"type":"claude","email":"test@example.com"}`), 0o600); err != nil {
		t.Fatalf("write auth file: %v", err)
	}

	mgr := coreauth.NewManager(nil, nil, nil)
	resetFuture := strconv.FormatInt(time.Now().Add(2*time.Hour).Unix(), 10)
	auth := &coreauth.Auth{
		ID:         "claude-test.json",
		FileName:   "claude-test.json",
		Provider:   "claude",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"path": authPath},
		Metadata:   map[string]any{"type": "claude", "email": "test@example.com"},
		Quota: coreauth.QuotaState{
			ObservedAt: time.Now(),
			Signals: map[string]string{
				"Anthropic-Ratelimit-Unified-5h-Utilization": "0.92",
				"Anthropic-Ratelimit-Unified-5h-Reset":       resetFuture,
				"Anthropic-Ratelimit-Unified-7d-Utilization": "0.20",
				"Anthropic-Ratelimit-Unified-7d-Reset":       resetFuture,
			},
		},
	}
	if _, err := mgr.Register(context.Background(), auth); err != nil {
		t.Fatalf("register auth: %v", err)
	}

	cfg := &config.Config{AuthDir: tmpDir}
	h := NewHandler(cfg, cfgPath, mgr)

	// PUT global quota reserve (10% 5h, 5% weekly).
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPut, "/v0/management/routing/quota-reserve", strings.NewReader(`{"enabled":true,"session-min-remaining-percent":10,"weekly-min-remaining-percent":5}`))
	c.Request.Header.Set("Content-Type", "application/json")
	h.PutRoutingQuotaReserve(c)
	if rec.Code != http.StatusOK {
		t.Fatalf("PutRoutingQuotaReserve status=%d body=%s", rec.Code, rec.Body.String())
	}

	// GET global quota reserve returns updated values.
	rec = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodGet, "/v0/management/routing/quota-reserve", nil)
	h.GetRoutingQuotaReserve(c)
	if rec.Code != http.StatusOK {
		t.Fatalf("GetRoutingQuotaReserve status=%d body=%s", rec.Code, rec.Body.String())
	}
	var qrResp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &qrResp); err != nil {
		t.Fatalf("decode GetRoutingQuotaReserve: %v", err)
	}
	if qrResp["enabled"] != true || qrResp["session-min-remaining-percent"] != float64(10) || qrResp["weekly-min-remaining-percent"] != float64(5) {
		t.Fatalf("unexpected quota reserve response: %#v", qrResp)
	}

	// ListAuthFiles reports credential as unavailable with quota_reserve block & cooldown.
	rec = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodGet, "/v0/management/auth-files", nil)
	h.ListAuthFiles(c)
	if rec.Code != http.StatusOK {
		t.Fatalf("ListAuthFiles status=%d body=%s", rec.Code, rec.Body.String())
	}
	var listResp struct {
		Files []map[string]any `json:"files"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode ListAuthFiles: %v", err)
	}
	if len(listResp.Files) != 1 {
		t.Fatalf("expected 1 file, got %d", len(listResp.Files))
	}
	fileEntry := listResp.Files[0]
	if fileEntry["unavailable"] != true {
		t.Fatalf("expected unavailable=true when reserve breached, got %#v", fileEntry["unavailable"])
	}
	qrState, _ := fileEntry["quota_reserve"].(map[string]any)
	if qrState == nil || qrState["block"] == nil {
		t.Fatalf("expected quota_reserve.block, got %#v", fileEntry["quota_reserve"])
	}

	// Patch per-account override to bypass reserve -> immediately available again.
	rec = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPatch, "/v0/management/auth-files/fields", strings.NewReader(`{"name":"claude-test.json","quota_reserve_5h_percent":20,"quota_reserve_override":true}`))
	c.Request.Header.Set("Content-Type", "application/json")
	h.PatchAuthFileFields(c)
	if rec.Code != http.StatusOK {
		t.Fatalf("PatchAuthFileFields status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodGet, "/v0/management/auth-files", nil)
	h.ListAuthFiles(c)
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode ListAuthFiles after override: %v", err)
	}
	fileEntry = listResp.Files[0]
	if fileEntry["unavailable"] != false {
		t.Fatalf("expected unavailable=false after bypass override, got %#v", fileEntry["unavailable"])
	}
	if fileEntry["quota_reserve_5h_percent"] != float64(20) || fileEntry["quota_reserve_override"] != true {
		t.Fatalf("expected saved override fields on entry, got 5h=%#v override=%#v", fileEntry["quota_reserve_5h_percent"], fileEntry["quota_reserve_override"])
	}

	// Invalid out-of-range value rejected with 400.
	rec = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPatch, "/v0/management/auth-files/fields", strings.NewReader(`{"name":"claude-test.json","quota_reserve_5h_percent":120}`))
	c.Request.Header.Set("Content-Type", "application/json")
	h.PatchAuthFileFields(c)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for out-of-range reserve, got %d body=%s", rec.Code, rec.Body.String())
	}
}
