package management

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/telemetry"
)

const maxProfileImportBytes = 32 << 20

// GetUsageProfile returns the blended weekday x hour usage profile.
func (h *Handler) GetUsageProfile(c *gin.Context) {
	store := telemetry.DefaultStore()
	if store == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "telemetry store unavailable"})
		return
	}
	c.JSON(http.StatusOK, store.UsageProfile(time.Now().UTC()))
}

// PutUsageProfile updates profile settings (timezone, seed decay).
func (h *Handler) PutUsageProfile(c *gin.Context) {
	store := telemetry.DefaultStore()
	if store == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "telemetry store unavailable"})
		return
	}
	var patch telemetry.ProfileSettingsPatch
	if err := c.ShouldBindJSON(&patch); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON body"})
		return
	}
	if _, err := store.UpdateProfileSettings(patch); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, store.UsageProfile(time.Now().UTC()))
}

// PostUsageProfileImport replaces one seed source with uploaded hourly usage (JSONL body).
// Query: source=<name> (default "upload").
func (h *Handler) PostUsageProfileImport(c *gin.Context) {
	store := telemetry.DefaultStore()
	if store == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "telemetry store unavailable"})
		return
	}
	source := strings.TrimSpace(c.Query("source"))
	if source == "" {
		source = "upload"
	}
	if !telemetry.ValidSeedSource(source) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "source must match [A-Za-z0-9._-]{1,64}"})
		return
	}
	body := http.MaxBytesReader(c.Writer, c.Request.Body, maxProfileImportBytes)
	rows, err := telemetry.ParseSeedJSONL(body)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if strings.EqualFold(c.Query("dry_run"), "true") {
		var tokens int64
		for _, r := range rows {
			tokens += r.Tokens
		}
		c.JSON(http.StatusOK, gin.H{"dry_run": true, "source": source, "hours": len(rows), "tokens": tokens})
		return
	}
	meta, err := store.ImportProfileSeed(source, rows)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"imported": meta, "profile": store.UsageProfile(time.Now().UTC())})
}

// DeleteUsageProfileSeed removes one seed source (?source=) or all of them.
func (h *Handler) DeleteUsageProfileSeed(c *gin.Context) {
	store := telemetry.DefaultStore()
	if store == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "telemetry store unavailable"})
		return
	}
	source := strings.TrimSpace(c.Query("source"))
	if source != "" && !telemetry.ValidSeedSource(source) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid source"})
		return
	}
	removed, err := store.DeleteProfileSeed(source)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"removed": removed, "profile": store.UsageProfile(time.Now().UTC())})
}

// GetUsageInsights returns usage breakdowns from the proxy usage records (?days=, 0 = all time;
// ?filter=all|live|imported).
func (h *Handler) GetUsageInsights(c *gin.Context) {
	store := telemetry.DefaultStore()
	if store == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "telemetry store unavailable"})
		return
	}
	days := 30
	if raw := strings.TrimSpace(c.Query("days")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 || n > 3650 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "days must be an integer within 0..3650"})
			return
		}
		days = n
	}
	c.JSON(http.StatusOK, store.Insights(days, c.Query("filter"), time.Now().UTC()))
}
