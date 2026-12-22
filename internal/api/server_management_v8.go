package api

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/api/handlers/management"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/api/handlers/managementv8"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// registerManagementV8Routes defines the v8 contract independently of v0.
// Configuration paths mirror the v8 YAML tree; operational routes use its groups.
func (s *Server) registerManagementV8Routes() {
	const prefix = "/v8/management"
	s.engine.GET(prefix+"/oauth/callback", s.managementAvailabilityMiddleware(), s.mgmt.GetOAuthCallbackV8)
	s.engine.POST(prefix+"/oauth/callback", s.managementAvailabilityMiddleware(), s.mgmt.PostOAuthCallbackV8)

	v8 := s.engine.Group(prefix)
	v8.Use(s.managementAvailabilityMiddleware(), s.mgmt.Middleware(), func(c *gin.Context) {
		c.Set(management.ConfigV8ContextKey, true)
	})
	v8.GET("/config", s.mgmt.ConfigV8)
	v8.PUT("/config", s.mgmt.ConfigV8)
	v8.PATCH("/config", s.mgmt.ConfigV8)
	v8.GET("/config.yaml", s.mgmt.ConfigV8)
	v8.PUT("/config.yaml", s.mgmt.ConfigV8)
	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		v8.Handle(method, "/config/*path", s.mgmt.ConfigV8)
	}

	v8.GET("/server/server-id", s.mgmt.GetServerID)
	v8.GET("/server/latest-version", s.mgmt.GetLatestVersion)
	v8.POST("/requests/api-call", s.mgmt.APICall)
	v8.POST("/routing/cooldown/reset", s.mgmt.ResetQuota)
	mgmtV8 := s.mgmtV8
	if mgmtV8 == nil {
		var authMgr *coreauth.Manager
		if s.handlers != nil {
			authMgr = s.handlers.AuthManager
		}
		mgmtV8 = managementv8.NewHandler(authMgr)
	}
	v8.GET("/routing/session-affinity", mgmtV8.GetSessionAffinity)
	v8.DELETE("/routing/session-affinity", mgmtV8.DeleteSessionAffinity)
	v8.GET("/routing/plan", mgmtV8.GetRoutingPlan)
	v8.PUT("/routing/next-session", mgmtV8.PutNextSessionPin)
	v8.DELETE("/routing/next-session", mgmtV8.DeleteNextSessionPin)
	v8.GET("/routing/decisions", s.mgmt.GetRoutingDecisions)
	v8.DELETE("/routing/decisions", s.mgmt.ClearRoutingDecisions)
	v8.POST("/routing/simulate", s.mgmt.PostRoutingSimulate)
	v8.GET("/routing/fallback-chains", s.mgmt.GetRoutingFallbackChains)
	v8.PUT("/routing/fallback-chains", s.mgmt.PutRoutingFallbackChains)
	v8.PATCH("/routing/fallback-chains", s.mgmt.PutRoutingFallbackChains)
	v8.GET("/routing/virtual-models", s.mgmt.GetVirtualModels)
	v8.PUT("/routing/virtual-models", s.mgmt.PutVirtualModels)
	v8.GET("/access/client-keys", s.mgmt.GetClientKeys)
	v8.PUT("/access/client-keys", s.mgmt.PutClientKeys)
	v8.GET("/alerts", s.mgmt.GetAlertsConfig)
	v8.PUT("/alerts", s.mgmt.PutAlertsConfig)
	v8.PATCH("/alerts", s.mgmt.PutAlertsConfig)
	v8.POST("/alerts/test", s.mgmt.PostAlertsTest)
	v8.GET("/alerts/history", s.mgmt.GetAlertsHistory)
	v8.GET("/observability/analytics", s.mgmt.GetObservabilityAnalytics)
	v8.PUT("/observability/pricing", s.mgmt.PutObservabilityPricing)
	v8.GET("/observability/burn-rate", s.mgmt.GetBurnRateForecasts)
	v8.GET("/observability/usage-profile", s.mgmt.GetUsageProfile)
	v8.GET("/observability/insights", s.mgmt.GetUsageInsights)
	v8.PUT("/observability/usage-profile", s.mgmt.PutUsageProfile)
	v8.POST("/observability/usage-profile/import", s.mgmt.PostUsageProfileImport)
	v8.DELETE("/observability/usage-profile/seed", s.mgmt.DeleteUsageProfileSeed)
	v8.GET("/observability/proxies", s.mgmt.GetProxyHealth)
	v8.POST("/observability/proxies/check", s.mgmt.PostProxyHealthCheck)
	v8.POST("/quota/poll", s.mgmt.PostQuotaPollAll)
	v8.POST("/requests/smoke-test", s.mgmt.PostRequestSmokeTest)
	v8.GET("/metrics", s.mgmt.GetPrometheusMetrics)
	v8.GET("/events", s.mgmt.GetManagementEventsSSE)
	v8.GET("/config-history", s.mgmt.GetConfigHistory)
	v8.POST("/config-rollback", s.mgmt.PostConfigRollback)
	v8.GET("/routing/model-definitions/:channel", s.mgmt.GetStaticModelDefinitions)
	v8.POST("/routing/model-definitions/refresh", s.mgmt.RefreshModelDefinitions)
	v8.POST("/models/refresh", s.mgmt.RefreshModelDefinitions)

	v8.GET("/observability/logs", s.mgmt.GetLogs)
	v8.DELETE("/observability/logs", s.mgmt.DeleteLogs)
	v8.GET("/observability/logs/errors", s.mgmt.GetRequestErrorLogs)
	v8.GET("/observability/logs/errors/:name", s.mgmt.DownloadRequestErrorLog)
	v8.GET("/observability/logs/requests/:id", s.mgmt.GetRequestLogByID)
	v8.GET("/observability/usage/api-keys", s.mgmt.GetAPIKeyUsage)
	v8.GET("/observability/usage/queue", s.mgmt.GetUsageQueue)
	v8.GET("/observability/requests/in-flight", s.mgmt.GetInFlightRequests)

	v8.GET("/credentials", s.mgmt.ListAuthFiles)
	v8.POST("/credentials", s.mgmt.UploadAuthFileV8)
	v8.DELETE("/credentials", s.mgmt.DeleteAuthFileV8)
	v8.GET("/credentials/models", s.mgmt.GetAuthFileModels)
	v8.GET("/credentials/download", s.mgmt.DownloadAuthFile)
	v8.PATCH("/credentials/status", s.mgmt.PatchAuthFileStatus)
	v8.PATCH("/credentials/fields", s.mgmt.PatchAuthFileFields)
	v8.POST("/credentials/refresh", s.mgmt.RefreshAuthFiles)
	v8.POST("/credentials/verify", s.mgmt.VerifyAuthFileV8)
	v8.POST("/oauth/import", s.mgmt.ImportOAuthV8)
	v8.GET("/oauth/auth-url", s.mgmt.StartOAuthV8)
	v8.POST("/oauth/auth-url", s.mgmt.StartOAuthV8)
	v8.POST("/oauth/siwc/bind", s.mgmt.StartSIWCBind)
	v8.GET("/oauth/siwc/status", s.mgmt.GetSIWCStatus)
	v8.GET("/credentials/siwc/status", s.mgmt.GetSIWCStatus)
	v8.GET("/oauth/status", s.mgmt.GetAuthStatus)
	v8.DELETE("/oauth/session", s.mgmt.CancelAuthSession)

	v8.GET("/plugins", s.mgmt.ListPlugins)
	v8.DELETE("/plugins/:id", s.mgmt.DeletePlugin)
	v8.GET("/plugins/store", s.mgmt.ListPluginStore)
	v8.POST("/plugins/store/:id/install", s.mgmt.InstallPluginFromStore)
	v8.GET("/plugins/:id/quota", s.mgmt.GetPluginQuota)
	v8.POST("/plugins/:id/quota", s.mgmt.FetchPluginQuota)
	v8.DELETE("/plugins/:id/quota", s.mgmt.ResetPluginQuota)
	for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead} {
		v8.Handle(method, "/plugin-routes/:id/*subpath", s.mgmt.InvokePluginManagementRoute)
	}
}
