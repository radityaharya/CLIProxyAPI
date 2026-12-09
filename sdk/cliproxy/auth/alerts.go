package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

const (
	AlertEventQuotaReserve      = "quota_reserve"
	AlertEventAuthError         = "auth_error"
	AlertEventPoolExhausted     = "pool_exhausted"
	AlertEventFallbackTriggered = "fallback_triggered"
	AlertEventTest              = "test"

	defaultAlertCooldownSeconds = 1800
	defaultAlertHistoryCap      = 50
	alertDispatchTimeout        = 8 * time.Second
)

// AlertPayload describes a single operational notification event.
type AlertPayload struct {
	Event     string         `json:"event"`
	Severity  string         `json:"severity"` // "info" | "warning" | "error"
	Title     string         `json:"title"`
	Message   string         `json:"message"`
	Target    string         `json:"target,omitempty"`
	Timestamp time.Time      `json:"timestamp"`
	Details   map[string]any `json:"details,omitempty"`
}

// AlertDeliveryRecord records the result of a webhook delivery attempt.
type AlertDeliveryRecord struct {
	Timestamp   time.Time `json:"timestamp"`
	Event       string    `json:"event"`
	WebhookName string    `json:"webhook_name"`
	WebhookType string    `json:"webhook_type"`
	Title       string    `json:"title"`
	Message     string    `json:"message"`
	Success     bool      `json:"success"`
	StatusCode  int       `json:"status_code,omitempty"`
	Error       string    `json:"error,omitempty"`
}

// AlertDispatcher sends debounced async webhook notifications and tracks recent delivery history.
type AlertDispatcher struct {
	mu       sync.RWMutex
	cfg      internalconfig.AlertsConfig
	lastSent map[string]time.Time
	history  []AlertDeliveryRecord
	client   *http.Client
}

// NewAlertDispatcher constructs a new alert dispatcher.
func NewAlertDispatcher() *AlertDispatcher {
	return &AlertDispatcher{
		lastSent: make(map[string]time.Time),
		history:  make([]AlertDeliveryRecord, 0, defaultAlertHistoryCap),
		client:   &http.Client{Timeout: alertDispatchTimeout},
	}
}

var defaultAlertDispatcher = NewAlertDispatcher()

// DefaultAlertDispatcher returns the process-wide alert dispatcher.
func DefaultAlertDispatcher() *AlertDispatcher {
	return defaultAlertDispatcher
}

// Configure updates the active alerts configuration.
func (d *AlertDispatcher) Configure(cfg internalconfig.AlertsConfig) {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.cfg = cfg
	d.mu.Unlock()
}

// History returns recent alert delivery records newest-first.
func (d *AlertDispatcher) History() []AlertDeliveryRecord {
	if d == nil {
		return nil
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]AlertDeliveryRecord, len(d.history))
	for i := range d.history {
		out[i] = d.history[len(d.history)-1-i]
	}
	return out
}

func (d *AlertDispatcher) recordDelivery(rec AlertDeliveryRecord) {
	d.mu.Lock()
	if len(d.history) >= defaultAlertHistoryCap {
		copy(d.history, d.history[1:])
		d.history[len(d.history)-1] = rec
	} else {
		d.history = append(d.history, rec)
	}
	d.mu.Unlock()
}

func normalizeAlertEventName(raw string) string {
	norm := strings.ToLower(strings.TrimSpace(raw))
	norm = strings.ReplaceAll(norm, "-", "_")
	return norm
}

func (d *AlertDispatcher) isEventAllowedLocked(event string) bool {
	if event == AlertEventTest {
		return true
	}
	if !d.cfg.Enabled {
		return false
	}
	if len(d.cfg.Events) == 0 {
		return true
	}
	target := normalizeAlertEventName(event)
	for _, allowed := range d.cfg.Events {
		if normalizeAlertEventName(allowed) == target || strings.TrimSpace(allowed) == "*" {
			return true
		}
	}
	return false
}

// Emit asynchronously sends an alert if enabled, subscribed, and outside its debounce cooldown window.
func (d *AlertDispatcher) Emit(payload AlertPayload) bool {
	if d == nil {
		return false
	}
	now := time.Now().UTC()
	if payload.Timestamp.IsZero() {
		payload.Timestamp = now
	}
	if payload.Severity == "" {
		payload.Severity = "warning"
	}

	d.mu.Lock()
	if !d.isEventAllowedLocked(payload.Event) {
		d.mu.Unlock()
		return false
	}
	webhooks := make([]internalconfig.AlertWebhook, 0, len(d.cfg.Webhooks))
	for _, wh := range d.cfg.Webhooks {
		if wh.Enabled && strings.TrimSpace(wh.URL) != "" {
			webhooks = append(webhooks, wh)
		}
	}
	if len(webhooks) == 0 {
		d.mu.Unlock()
		return false
	}
	cooldownSec := d.cfg.CooldownSeconds
	if cooldownSec <= 0 {
		cooldownSec = defaultAlertCooldownSeconds
	}
	// Expiring quota stays true for up to two days; one nudge per half day is enough.
	if payload.Event == AlertEventQuotaExpiring && cooldownSec < 12*3600 {
		cooldownSec = 12 * 3600
	}
	dedupeKey := normalizeAlertEventName(payload.Event) + ":" + strings.ToLower(strings.TrimSpace(payload.Target))
	if payload.Event != AlertEventTest {
		if last, ok := d.lastSent[dedupeKey]; ok && now.Sub(last) < time.Duration(cooldownSec)*time.Second {
			d.mu.Unlock()
			return false
		}
		d.lastSent[dedupeKey] = now
	}
	client := d.client
	d.mu.Unlock()

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), alertDispatchTimeout)
		defer cancel()
		for _, wh := range webhooks {
			d.deliverOne(ctx, client, wh, payload)
		}
	}()
	return true
}

// SendTest synchronously sends a test alert to all enabled webhooks and returns the delivery results.
func (d *AlertDispatcher) SendTest(ctx context.Context) []AlertDeliveryRecord {
	if d == nil {
		return nil
	}
	d.mu.RLock()
	webhooks := make([]internalconfig.AlertWebhook, 0, len(d.cfg.Webhooks))
	for _, wh := range d.cfg.Webhooks {
		if wh.Enabled && strings.TrimSpace(wh.URL) != "" {
			webhooks = append(webhooks, wh)
		}
	}
	client := d.client
	d.mu.RUnlock()

	payload := AlertPayload{
		Event:     AlertEventTest,
		Severity:  "info",
		Title:     "CLIProxyAPI Test Alert",
		Message:   "Webhook delivery verified from CLIProxyAPI Management Center.",
		Target:    "test",
		Timestamp: time.Now().UTC(),
	}
	results := make([]AlertDeliveryRecord, 0, len(webhooks))
	for _, wh := range webhooks {
		results = append(results, d.deliverOne(ctx, client, wh, payload))
	}
	return results
}

func (d *AlertDispatcher) deliverOne(ctx context.Context, client *http.Client, wh internalconfig.AlertWebhook, payload AlertPayload) AlertDeliveryRecord {
	whType := strings.ToLower(strings.TrimSpace(wh.Type))
	if whType == "" {
		whType = "generic"
	}
	whName := strings.TrimSpace(wh.Name)
	if whName == "" {
		whName = whType
	}
	rec := AlertDeliveryRecord{
		Timestamp:   time.Now().UTC(),
		Event:       payload.Event,
		WebhookName: whName,
		WebhookType: whType,
		Title:       payload.Title,
		Message:     payload.Message,
	}

	req, errReq := buildAlertHTTPRequest(ctx, wh, whType, payload)
	if errReq != nil {
		rec.Error = errReq.Error()
		d.recordDelivery(rec)
		return rec
	}
	for k, v := range wh.Headers {
		if strings.TrimSpace(k) != "" {
			req.Header.Set(k, v)
		}
	}
	resp, errDo := client.Do(req)
	if errDo != nil {
		rec.Error = errDo.Error()
		d.recordDelivery(rec)
		return rec
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	rec.StatusCode = resp.StatusCode
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		rec.Success = true
	} else {
		rec.Error = fmt.Sprintf("HTTP %d", resp.StatusCode)
	}
	d.recordDelivery(rec)
	return rec
}

func emitQuotaReserveAlert(auth *Auth, block QuotaReserveBlock) {
	if auth == nil || !block.Blocked {
		return
	}
	label := strings.TrimSpace(auth.Label)
	if label == "" {
		label = auth.ID
	}
	DefaultAlertDispatcher().Emit(AlertPayload{
		Event:    AlertEventQuotaReserve,
		Severity: "warning",
		Title:    fmt.Sprintf("Quota reserve hit: %s", label),
		Message:  fmt.Sprintf("Provider %s credential %s stopped routing: %s (resets %s).", auth.Provider, label, block.Message, block.ResetAt.Format(time.RFC3339)),
		Target:   auth.ID + ":" + block.Window,
		Details: map[string]any{
			"auth_id":           auth.ID,
			"provider":          auth.Provider,
			"window":            block.Window,
			"remaining_percent": block.RemainingPercent,
			"threshold_percent": block.ThresholdPercent,
			"reset_at":          block.ResetAt.Format(time.RFC3339),
		},
	})
}

func buildAlertHTTPRequest(ctx context.Context, wh internalconfig.AlertWebhook, whType string, payload AlertPayload) (*http.Request, error) {
	rawURL := strings.TrimSpace(wh.URL)
	switch whType {
	case "ntfy":
		targetURL := rawURL
		if topic := strings.Trim(strings.TrimSpace(wh.Topic), "/"); topic != "" && !strings.HasSuffix(strings.TrimRight(targetURL, "/"), "/"+topic) {
			targetURL = strings.TrimRight(targetURL, "/") + "/" + topic
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, strings.NewReader(payload.Message))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Title", payload.Title)
		if payload.Severity == "error" {
			req.Header.Set("Priority", "4")
		} else {
			req.Header.Set("Priority", "3")
		}
		req.Header.Set("Tags", payload.Event)
		if tok := strings.TrimSpace(wh.Token); tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		return req, nil

	case "gotify":
		targetURL := strings.TrimRight(rawURL, "/")
		if !strings.Contains(targetURL, "/message") {
			targetURL += "/message"
		}
		if tok := strings.TrimSpace(wh.Token); tok != "" {
			sep := "?"
			if strings.Contains(targetURL, "?") {
				sep = "&"
			}
			targetURL += sep + "token=" + url.QueryEscape(tok)
		}
		priority := 5
		if payload.Severity == "error" {
			priority = 8
		}
		body, _ := json.Marshal(map[string]any{
			"title":    payload.Title,
			"message":  payload.Message,
			"priority": priority,
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		return req, nil

	case "discord":
		color := 0xF59E0B // amber
		if payload.Severity == "error" {
			color = 0xEF4444 // red
		} else if payload.Severity == "info" {
			color = 0x10B981 // green
		}
		body, _ := json.Marshal(map[string]any{
			"embeds": []map[string]any{{
				"title":       payload.Title,
				"description": payload.Message,
				"color":       color,
				"timestamp":   payload.Timestamp.UTC().Format(time.RFC3339),
			}},
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, rawURL, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		return req, nil

	case "telegram":
		targetURL := rawURL
		if !strings.Contains(targetURL, "/sendMessage") && strings.TrimSpace(wh.Token) != "" {
			base := strings.TrimRight(targetURL, "/")
			if base == "" || strings.EqualFold(base, "https://api.telegram.org") {
				targetURL = fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", strings.TrimSpace(wh.Token))
			} else {
				targetURL = base + "/sendMessage"
			}
		}
		text := fmt.Sprintf("*%s*\n%s", payload.Title, payload.Message)
		body, _ := json.Marshal(map[string]any{
			"chat_id":    strings.TrimSpace(wh.ChatID),
			"text":       text,
			"parse_mode": "Markdown",
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		return req, nil

	default:
		body, _ := json.Marshal(payload)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, rawURL, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		if tok := strings.TrimSpace(wh.Token); tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		return req, nil
	}
}
