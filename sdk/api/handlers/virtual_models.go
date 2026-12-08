package handlers

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/interfaces"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"golang.org/x/net/context"
)

func extractClientAPIKeyFromContext(ctx context.Context, headers http.Header) string {
	if ginCtx, ok := ctx.Value("gin").(*gin.Context); ok && ginCtx != nil {
		if raw, exists := ginCtx.Get("apiKey"); exists {
			if s, okStr := raw.(string); okStr && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	if headers != nil {
		if auth := strings.TrimSpace(headers.Get("Authorization")); strings.HasPrefix(strings.ToLower(auth), "bearer ") {
			return strings.TrimSpace(auth[7:])
		}
		if k := strings.TrimSpace(headers.Get("X-Api-Key")); k != "" {
			return k
		}
		if k := strings.TrimSpace(headers.Get("X-Goog-Api-Key")); k != "" {
			return k
		}
	}
	return ""
}

// resolveVirtualModelAndKeyPolicy applies scoped client-key checks and virtual model rules.
func (h *BaseAPIHandler) resolveVirtualModelAndKeyPolicy(
	ctx context.Context,
	modelName string,
	rawJSON []byte,
	stream bool,
	execOptions *modelExecutionOptions,
) (resolvedModel string, clientKey string, errMsg *interfaces.ErrorMessage) {
	resolvedModel = modelName
	clientKey = extractClientAPIKeyFromContext(ctx, execOptions.Headers)

	if clientKey != "" {
		allowed, statusCode, reason := coreauth.DefaultClientKeyPolicyStore().CheckAccess(clientKey, modelName, time.Now().UTC())
		if !allowed {
			return modelName, clientKey, &interfaces.ErrorMessage{
				StatusCode: statusCode,
				Error:      fmt.Errorf("%s", reason),
			}
		}
	}

	clientKeyName := ""
	if clientKey != "" {
		if ck, ok := coreauth.DefaultClientKeyPolicyStore().Lookup(clientKey); ok {
			clientKeyName = ck.Name
		}
	}

	estTokens := len(rawJSON) / 4
	hasThinking := strings.Contains(strings.ToLower(string(rawJSON)), `"thinking"`) ||
		strings.Contains(strings.ToLower(string(rawJSON)), `"reasoning_effort"`)
	vmRes := coreauth.DefaultVirtualModelStore().Resolve(modelName, coreauth.VirtualModelContext{
		EstimatedInputTokens: estTokens,
		Stream:               stream,
		HasThinking:          hasThinking,
		ClientKeyName:        clientKeyName,
	}, h.AuthManager)
	if vmRes.Matched && vmRes.TargetModel != "" {
		resolvedModel = vmRes.TargetModel
		if vmRes.Provider != "" && execOptions.ForcedProvider == "" {
			execOptions.ForcedProvider = vmRes.Provider
		}
	}

	return resolvedModel, clientKey, nil
}
