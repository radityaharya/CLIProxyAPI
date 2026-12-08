package telemetry

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// PrometheusAuthMetric captures a single credential's live metrics for /metrics exposition.
type PrometheusAuthMetric struct {
	AuthID          string
	Label           string
	Provider        string
	Disabled        bool
	Draining        bool
	ReserveBlocked  bool
	CooldownActive  bool
	RemainingPct    *float64
	PaceScore       *float64
	EWMATTFTMs      float64
	ErrorRate       float64
	ActiveSessions  int
}

// PrometheusProxyMetric captures one upstream proxy's health status.
type PrometheusProxyMetric struct {
	ProxyLabel string
	Healthy    bool
	LatencyMs  int64
}

// PrometheusSnapshot holds all live runtime gauges for text exposition.
type PrometheusSnapshot struct {
	InFlightRequests int
	ActiveSessions   int
	Auths            []PrometheusAuthMetric
	Proxies          []PrometheusProxyMetric
	Analytics24h     AnalyticsResponse
}

func promEscape(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, `"`, `\"`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	return v
}

// RenderPrometheus formats metrics in standard Prometheus text exposition format 0.0.4.
func RenderPrometheus(snap PrometheusSnapshot) string {
	var b strings.Builder
	b.Grow(4096)

	fmt.Fprintf(&b, "# HELP cpa_up CLIProxyAPI server availability\n# TYPE cpa_up gauge\ncpa_up 1\n")
	fmt.Fprintf(&b, "# HELP cpa_inflight_requests Current in-flight upstream requests\n# TYPE cpa_inflight_requests gauge\ncpa_inflight_requests %d\n", snap.InFlightRequests)
	fmt.Fprintf(&b, "# HELP cpa_active_sessions Current active sticky sessions\n# TYPE cpa_active_sessions gauge\ncpa_active_sessions %d\n", snap.ActiveSessions)

	s := snap.Analytics24h.Summary
	fmt.Fprintf(&b, "# HELP cpa_requests_24h_total Requests processed in trailing 24h\n# TYPE cpa_requests_24h_total gauge\ncpa_requests_24h_total %d\n", s.Requests)
	fmt.Fprintf(&b, "# HELP cpa_errors_24h_total Failed requests in trailing 24h\n# TYPE cpa_errors_24h_total gauge\ncpa_errors_24h_total %d\n", s.Errors)
	fmt.Fprintf(&b, "# HELP cpa_tokens_24h_total Total tokens in trailing 24h\n# TYPE cpa_tokens_24h_total gauge\ncpa_tokens_24h_total %d\n", s.TotalTokens)
	fmt.Fprintf(&b, "# HELP cpa_cache_hit_ratio_24h_percent Prompt cache hit ratio percent in trailing 24h\n# TYPE cpa_cache_hit_ratio_24h_percent gauge\ncpa_cache_hit_ratio_24h_percent %.2f\n", s.CacheHitRatioPct)
	fmt.Fprintf(&b, "# HELP cpa_ttft_p50_24h_ms Median TTFT milliseconds in trailing 24h\n# TYPE cpa_ttft_p50_24h_ms gauge\ncpa_ttft_p50_24h_ms %d\n", s.TTFTP50Ms)
	fmt.Fprintf(&b, "# HELP cpa_ttft_p95_24h_ms P95 TTFT milliseconds in trailing 24h\n# TYPE cpa_ttft_p95_24h_ms gauge\ncpa_ttft_p95_24h_ms %d\n", s.TTFTP95Ms)
	fmt.Fprintf(&b, "# HELP cpa_estimated_usd_saved_24h Estimated API-equivalent USD saved in trailing 24h\n# TYPE cpa_estimated_usd_saved_24h gauge\ncpa_estimated_usd_saved_24h %.4f\n", s.EstimatedUSDSaved)

	sort.Slice(snap.Auths, func(i, j int) bool { return snap.Auths[i].AuthID < snap.Auths[j].AuthID })
	if len(snap.Auths) > 0 {
		b.WriteString("# HELP cpa_credential_reserve_blocked 1 if credential is stopped by quota reserve floor\n# TYPE cpa_credential_reserve_blocked gauge\n")
		for _, a := range snap.Auths {
			val := 0
			if a.ReserveBlocked {
				val = 1
			}
			fmt.Fprintf(&b, "cpa_credential_reserve_blocked{auth_id=%q,label=%q,provider=%q} %d\n", promEscape(a.AuthID), promEscape(a.Label), promEscape(a.Provider), val)
		}
		b.WriteString("# HELP cpa_credential_quota_remaining_percent Observed remaining quota percent\n# TYPE cpa_credential_quota_remaining_percent gauge\n")
		for _, a := range snap.Auths {
			if a.RemainingPct != nil {
				fmt.Fprintf(&b, "cpa_credential_quota_remaining_percent{auth_id=%q,label=%q,provider=%q} %.2f\n", promEscape(a.AuthID), promEscape(a.Label), promEscape(a.Provider), *a.RemainingPct)
			}
		}
		b.WriteString("# HELP cpa_credential_ttft_ewma_ms Rolling EWMA TTFT in milliseconds\n# TYPE cpa_credential_ttft_ewma_ms gauge\n")
		for _, a := range snap.Auths {
			if a.EWMATTFTMs > 0 {
				fmt.Fprintf(&b, "cpa_credential_ttft_ewma_ms{auth_id=%q,label=%q,provider=%q} %.1f\n", promEscape(a.AuthID), promEscape(a.Label), promEscape(a.Provider), a.EWMATTFTMs)
			}
		}
		b.WriteString("# HELP cpa_credential_active_sessions Active sticky sessions bound to credential\n# TYPE cpa_credential_active_sessions gauge\n")
		for _, a := range snap.Auths {
			fmt.Fprintf(&b, "cpa_credential_active_sessions{auth_id=%q,label=%q,provider=%q} %d\n", promEscape(a.AuthID), promEscape(a.Label), promEscape(a.Provider), a.ActiveSessions)
		}
	}

	if len(snap.Proxies) > 0 {
		b.WriteString("# HELP cpa_proxy_healthy 1 if upstream proxy dial succeeded\n# TYPE cpa_proxy_healthy gauge\n")
		for _, p := range snap.Proxies {
			v := 0
			if p.Healthy {
				v = 1
			}
			fmt.Fprintf(&b, "cpa_proxy_healthy{proxy=%q} %d\n", promEscape(p.ProxyLabel), v)
		}
	}

	fmt.Fprintf(&b, "# HELP cpa_metrics_generated_timestamp_seconds Timestamp of metrics snapshot\n# TYPE cpa_metrics_generated_timestamp_seconds gauge\ncpa_metrics_generated_timestamp_seconds %d\n", time.Now().Unix())
	return b.String()
}
