package auth

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/telemetry"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/proxyutil"
	log "github.com/sirupsen/logrus"
)

const (
	AlertEventPoolRecovered       = "pool_recovered"
	AlertEventProjectedExhaustion = "projected_exhaustion"
	AlertEventProxyDown           = "proxy_down"
	AlertEventQuotaExpiring       = "quota_expiring"
)

// ProxyHealthStatus holds the latest health check result for one upstream proxy URL.
type ProxyHealthStatus struct {
	ProxyLabel  string    `json:"proxy_label"`
	Healthy     bool      `json:"healthy"`
	LatencyMs   int64     `json:"latency_ms"`
	LastChecked time.Time `json:"last_checked"`
	Error       string    `json:"error,omitempty"`
}

// QuotaPollerState tracks live background quota polling, burn-rate forecasting, and proxy health.
type QuotaPollerState struct {
	mu           sync.RWMutex
	lastPollAt   time.Time
	lastPollOK   int
	lastPollErr  int
	proxyHealth  map[string]ProxyHealthStatus
	wasReserved  map[string]bool
	resetWatched map[string]time.Time
}

var defaultQuotaPollerState = &QuotaPollerState{
	proxyHealth:  make(map[string]ProxyHealthStatus),
	wasReserved:  make(map[string]bool),
	resetWatched: make(map[string]time.Time),
}

// DefaultQuotaPollerState returns the global poller & proxy watchdog state.
func DefaultQuotaPollerState() *QuotaPollerState {
	return defaultQuotaPollerState
}

// ProxyHealthList returns all latest proxy health statuses.
func (p *QuotaPollerState) ProxyHealthList() []ProxyHealthStatus {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]ProxyHealthStatus, 0, len(p.proxyHealth))
	for _, st := range p.proxyHealth {
		out = append(out, st)
	}
	return out
}

// Summary returns the last poll timestamp and counters.
func (p *QuotaPollerState) Summary() (lastPoll time.Time, okCount int, errCount int) {
	if p == nil {
		return time.Time{}, 0, 0
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.lastPollAt, p.lastPollOK, p.lastPollErr
}

// StartBackgroundQuotaPoller runs the jittered quota poller, reset watcher, drain reaper, and proxy watchdog.
func (m *Manager) StartBackgroundQuotaPoller(ctx context.Context) {
	if m == nil {
		return
	}
	go func() {
		// Brief startup delay so auths load first.
		select {
		case <-ctx.Done():
			return
		case <-time.After(12 * time.Second):
		}

		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		var lastPoll time.Time
		var lastWatchdog time.Time

		for {
			func() {
				defer func() {
					if r := recover(); r != nil {
						log.Errorf("background quota poller tick recovered from panic: %v", r)
					}
				}()
				cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
				now := time.Now().UTC()

				// Always reap draining credentials that reached 0 active sessions.
				m.reapDrainedCredentials(ctx)

				// Poll quotas on configured interval (default 180s when enabled; default enabled if unset).
				pollerEnabled := true
				intervalSec := 180
				watchdogSec := 120
				if cfg != nil {
					if cfg.Routing.QuotaPoller.IntervalSeconds > 0 {
						intervalSec = cfg.Routing.QuotaPoller.IntervalSeconds
					}
					if cfg.Routing.QuotaPoller.WatchdogIntervalSec > 0 {
						watchdogSec = cfg.Routing.QuotaPoller.WatchdogIntervalSec
					}
					// Respect explicit enabled=false only if user configured poller block with interval > 0 and enabled=false.
					if cfg.Routing.QuotaPoller.IntervalSeconds > 0 && !cfg.Routing.QuotaPoller.Enabled {
						pollerEnabled = false
					}
				}

				if pollerEnabled && (lastPoll.IsZero() || now.Sub(lastPoll) >= time.Duration(intervalSec)*time.Second) {
					lastPoll = now
					m.PollAllQuotasOnce(ctx)
				}

				// Targeted reset watcher: if any credential's reset timestamp passed 15s+ ago, re-poll it promptly.
				m.checkPassedResets(ctx, now)

				// Proxy health watchdog.
				if lastWatchdog.IsZero() || now.Sub(lastWatchdog) >= time.Duration(watchdogSec)*time.Second {
					lastWatchdog = now
					m.RunProxyWatchdogOnce(ctx)
				}
			}()

			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

func (m *Manager) reapDrainedCredentials(ctx context.Context) {
	if m == nil {
		return
	}
	counts := m.ActiveSessionCountsByAuth()
	for _, a := range m.List() {
		if a == nil || a.Disabled || a.Status == StatusDisabled || !a.IsDraining() {
			continue
		}
		if counts[a.ID] == 0 {
			m.mu.Lock()
			if live := m.auths[a.ID]; live != nil && live.IsDraining() {
				live.Disabled = true
				live.Status = StatusDisabled
				if live.Metadata != nil {
					delete(live.Metadata, MetadataKeyDraining)
				}
				live.Generation++
				live.UpdatedAt = time.Now().UTC()
				_ = m.persistLocked(ctx, live)
				if m.scheduler != nil {
					m.scheduler.upsertAuthResult(live.Clone(), nil, true)
				}
				log.Infof("drain complete: auto-disabled credential %s", live.ID)
			}
			m.mu.Unlock()
		}
	}
}

func (m *Manager) checkPassedResets(ctx context.Context, now time.Time) {
	st := defaultQuotaPollerState
	var dueIDs []string
	st.mu.Lock()
	for id, resetAt := range st.resetWatched {
		if now.After(resetAt.Add(15 * time.Second)) {
			dueIDs = append(dueIDs, id)
			delete(st.resetWatched, id)
		}
	}
	st.mu.Unlock()
	for _, id := range dueIDs {
		if auth, ok := m.GetByID(id); ok && auth != nil && !auth.Disabled {
			_ = m.pollSingleAuthQuota(ctx, auth)
		}
	}
}

// PollAllQuotasOnce probes all enabled Claude, Codex, and Antigravity credentials once.
func (m *Manager) PollAllQuotasOnce(ctx context.Context) (okCount int, errCount int) {
	if m == nil {
		return 0, 0
	}
	auths := m.List()
	for _, a := range auths {
		if a == nil || a.Disabled || a.Status == StatusDisabled {
			continue
		}
		prov := strings.ToLower(strings.TrimSpace(a.Provider))
		if prov != "claude" && prov != "codex" && prov != "antigravity" {
			continue
		}
		err := m.pollSingleAuthQuota(ctx, a)
		logQuotaPollOutcome(a, err)
		if err != nil {
			errCount++
		} else {
			okCount++
		}
	}
	st := defaultQuotaPollerState
	st.mu.Lock()
	st.lastPollAt = time.Now().UTC()
	st.lastPollOK = okCount
	st.lastPollErr = errCount
	st.mu.Unlock()
	return okCount, errCount
}

func (m *Manager) pollSingleAuthQuota(ctx context.Context, a *Auth) error {
	if a == nil || a.Metadata == nil {
		return fmt.Errorf("missing metadata")
	}
	token, _ := a.Metadata["access_token"].(string)
	token = strings.TrimSpace(token)
	if token == "" {
		return fmt.Errorf("missing access token")
	}
	prov := strings.ToLower(strings.TrimSpace(a.Provider))
	var reqURL, method string
	var bodyBytes []byte
	headers := make(http.Header)
	headers.Set("Authorization", "Bearer "+token)

	switch prov {
	case "claude":
		reqURL = "https://api.anthropic.com/api/oauth/usage"
		method = http.MethodGet
		headers.Set("anthropic-beta", "oauth-2025-04-20")
		headers.Set("Accept", "application/json")
	case "codex":
		reqURL = "https://chatgpt.com/backend-api/wham/usage"
		method = http.MethodGet
		headers.Set("Accept", "application/json")
	case "antigravity":
		reqURL = "https://daily-cloudcode-pa.googleapis.com/v1internal:fetchAvailableModels"
		method = http.MethodPost
		proj, _ := a.Metadata["project_id"].(string)
		if strings.TrimSpace(proj) != "" {
			bodyBytes = []byte(fmt.Sprintf(`{"project":%q}`, strings.TrimSpace(proj)))
		} else {
			bodyBytes = []byte(`{}`)
		}
		headers.Set("Content-Type", "application/json")
		headers.Set("User-Agent", "antigravity/1.104.0 linux/amd64")
	default:
		return fmt.Errorf("unsupported provider %s", prov)
	}

	probeCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	var bodyReader io.Reader
	if len(bodyBytes) > 0 {
		bodyReader = bytes.NewReader(bodyBytes)
	}
	req, err := http.NewRequestWithContext(probeCtx, method, reqURL, bodyReader)
	if err != nil {
		return err
	}
	req.Header = headers

	client := &http.Client{Timeout: 12 * time.Second}
	if strings.TrimSpace(a.ProxyURL) != "" {
		if tr, _, errTr := proxyutil.BuildHTTPTransport(strings.TrimSpace(a.ProxyURL)); errTr == nil && tr != nil {
			client.Transport = tr
			defer tr.CloseIdleConnections()
		}
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	data, errRead := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if errRead != nil {
		return errRead
	}
	signals := ParseUsageProbeQuotaSignals(prov, reqURL, data, resp.Header)
	if len(signals) == 0 {
		if prov == "claude" || prov == "codex" {
			return fmt.Errorf("usage probe returned no quota windows")
		}
		return nil
	}
	now := time.Now().UTC()
	wasBlocked := EvaluateQuotaReserve(a, "", now).Blocked
	m.ObserveQuotaSignals(ctx, a.ID, prov, signals, now)

	updated, okUpdated := m.GetByID(a.ID)
	if !okUpdated || updated == nil {
		return nil
	}
	afterBlock := EvaluateQuotaReserve(updated, "", now)
	if wasBlocked && !afterBlock.Blocked {
		label := strings.TrimSpace(updated.Label)
		if label == "" {
			label = updated.ID
		}
		DefaultAlertDispatcher().Emit(AlertPayload{
			Event:    AlertEventPoolRecovered,
			Severity: "info",
			Title:    fmt.Sprintf("Credential recovered: %s", label),
			Message:  fmt.Sprintf("Provider %s credential %s cleared quota reserve and resumed routing.", updated.Provider, label),
			Target:   updated.ID,
		})
	}
	if afterBlock.Blocked && !afterBlock.ResetAt.IsZero() {
		defaultQuotaPollerState.mu.Lock()
		defaultQuotaPollerState.resetWatched[updated.ID] = afterBlock.ResetAt
		defaultQuotaPollerState.mu.Unlock()
	}

	// Record burn-rate samples and evaluate projected exhaustion.
	recordBurnSamplesAndAlert(updated, now)
	telemetry.DefaultSSEHub().Publish("quota_update", map[string]any{
		"auth_id":  updated.ID,
		"provider": updated.Provider,
		"blocked":  afterBlock.Blocked,
	})
	return nil
}

func recordBurnSamplesAndAlert(a *Auth, now time.Time) {
	store := telemetry.DefaultStore()
	if store == nil || a == nil {
		return
	}
	snap := ComputeAuthPaceScore(a, "", now)
	if !snap.HasSignal {
		return
	}
	sessionFloor, weeklyFloor, _ := EffectiveQuotaReserveForAuth(a, GlobalQuotaReservePolicy())
	for _, w := range snap.Windows {
		store.RecordQuotaSample(a.ID, w.Window, w.RemainingPercent, now)
		floor := sessionFloor
		if strings.Contains(w.Window, "7d") || strings.Contains(w.Window, "week") {
			floor = weeklyFloor
		}
		fc := store.ForecastBurnRate(a.ID, w.Window, w.RemainingPercent, floor, w.ResetAt, now)
		verdictVelocity := fc.VelocityPctPerHour
		if isWeeklyWindow(w.Window) {
			verdictVelocity = weeklySustainedVelocity(w.RemainingPercent, w.ResetAt, now, verdictVelocity)
		}
		if wv := ClassifyQuotaWindow(w.Window, w.RemainingPercent, floor, verdictVelocity, w.ResetAt, now); wv.Kind == VerdictUseNow && !a.Disabled {
			label := strings.TrimSpace(a.Label)
			if label == "" {
				label = a.ID
			}
			DefaultAlertDispatcher().Emit(AlertPayload{
				Event:    AlertEventQuotaExpiring,
				Severity: "info",
				Title:    fmt.Sprintf("Quota expiring: %s", label),
				Message:  fmt.Sprintf("%s (%s window): %s. New sessions are being steered there.", label, w.Window, wv.Headline),
				Target:   a.ID + ":" + w.Window + ":expiring",
			})
		}
		if !fc.SurvivesToReset && fc.ETAToReserveSeconds != nil && *fc.ETAToReserveSeconds > 0 && *fc.ETAToReserveSeconds < 7200 {
			label := strings.TrimSpace(a.Label)
			if label == "" {
				label = a.ID
			}
			DefaultAlertDispatcher().Emit(AlertPayload{
				Event:    AlertEventProjectedExhaustion,
				Severity: "warning",
				Title:    fmt.Sprintf("Projected reserve hit: %s (%s)", label, w.Window),
				Message:  fmt.Sprintf("At %.1f%%/hr burn rate, %s will hit %.0f%% reserve in ~%dm (before reset).", fc.VelocityPctPerHour, label, floor, *fc.ETAToReserveSeconds/60),
				Target:   a.ID + ":" + w.Window,
			})
		}
	}
}

// RunProxyWatchdogOnce checks TCP reachability for all unique configured proxy URLs.
func (m *Manager) RunProxyWatchdogOnce(ctx context.Context) []ProxyHealthStatus {
	if m == nil {
		return nil
	}
	unique := make(map[string]struct{})
	if cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config); cfg != nil && strings.TrimSpace(cfg.ProxyURL) != "" {
		unique[strings.TrimSpace(cfg.ProxyURL)] = struct{}{}
	}
	for _, a := range m.List() {
		if a != nil && strings.TrimSpace(a.ProxyURL) != "" {
			unique[strings.TrimSpace(a.ProxyURL)] = struct{}{}
		}
	}
	results := make([]ProxyHealthStatus, 0, len(unique))
	for raw := range unique {
		parsed, err := url.Parse(raw)
		if err != nil || parsed.Host == "" {
			continue
		}
		host := parsed.Host
		if !strings.Contains(host, ":") {
			switch strings.ToLower(parsed.Scheme) {
			case "https":
				host += ":443"
			case "socks5", "socks5h":
				host += ":1080"
			default:
				host += ":80"
			}
		}
		label := fmt.Sprintf("%s://%s", parsed.Scheme, parsed.Host)
		start := time.Now()
		d := net.Dialer{Timeout: 4 * time.Second}
		conn, errDial := d.DialContext(ctx, "tcp", host)
		latency := time.Since(start).Milliseconds()
		status := ProxyHealthStatus{
			ProxyLabel:  label,
			Healthy:     errDial == nil,
			LatencyMs:   latency,
			LastChecked: time.Now().UTC(),
		}
		if errDial != nil {
			status.Error = errDial.Error()
			DefaultAlertDispatcher().Emit(AlertPayload{
				Event:    AlertEventProxyDown,
				Severity: "error",
				Title:    fmt.Sprintf("Proxy unreachable: %s", label),
				Message:  fmt.Sprintf("TCP health probe to %s failed: %s", label, errDial.Error()),
				Target:   label,
			})
		} else {
			_ = conn.Close()
		}
		defaultQuotaPollerState.mu.Lock()
		defaultQuotaPollerState.proxyHealth[label] = status
		defaultQuotaPollerState.mu.Unlock()
		results = append(results, status)
	}
	return results
}

func timeNowUTC() time.Time {
	return time.Now().UTC()
}

var quotaPollLastError sync.Map // auth ID -> last error string

// logQuotaPollOutcome logs a poll failure when it first appears or changes, and
// a recovery once, so a broken probe is visible without flooding the log.
func logQuotaPollOutcome(a *Auth, err error) {
	if a == nil {
		return
	}
	if err == nil {
		if _, had := quotaPollLastError.LoadAndDelete(a.ID); had {
			log.Infof("quota poll recovered for %s", a.ID)
		}
		return
	}
	msg := err.Error()
	if prev, ok := quotaPollLastError.Load(a.ID); ok && prev.(string) == msg {
		return
	}
	quotaPollLastError.Store(a.ID, msg)
	log.Warnf("quota poll failed for %s: %s", a.ID, msg)
}
