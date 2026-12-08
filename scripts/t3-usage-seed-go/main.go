// t3-usage-seed converts T3 Code history into CLIProxyAPI usage records.
//
// It reads only timestamps, model names and token counts from a T3 statev2.sqlite
// (never message content), aggregates per UTC hour, provider and model, and either
// writes JSONL or uploads it. Dry run unless -apply is given.
//
//	go run . -db ~/.t3/userdata/statev2.sqlite -source appdev
//	CLIPROXY_MANAGEMENT_KEY=... go run . -db ... -source appdev -url https://cliproxy.example.com -apply
package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const query = `
SELECT t.started_at,
       t.payload_json,
       json_extract(r.payload_json, '$.modelSelection.model'),
       COALESCE(r.provider_instance_id, a.provider_instance_id, pt.driver, t.node_id)
FROM orchestration_v2_projection_provider_turns t
LEFT JOIN orchestration_v2_projection_run_attempts a ON a.attempt_id = t.run_attempt_id
LEFT JOIN orchestration_v2_projection_runs r ON r.run_id = a.run_id
LEFT JOIN orchestration_v2_projection_provider_threads pt ON pt.provider_thread_id = t.provider_thread_id
WHERE t.started_at IS NOT NULL
  AND t.status IN ('completed', 'failed', 'interrupted', 'cancelled')`

var providerByDriver = map[string]string{"claudeAgent": "claude", "codex": "codex", "antigravity": "antigravity"}

type row struct {
	Hour                string `json:"hour"`
	Provider            string `json:"provider"`
	Model               string `json:"model"`
	Tokens              int64  `json:"tokens"`
	Requests            int64  `json:"requests"`
	InputTokens         int64  `json:"input_tokens,omitempty"`
	OutputTokens        int64  `json:"output_tokens,omitempty"`
	ReasoningTokens     int64  `json:"reasoning_tokens,omitempty"`
	CacheReadTokens     int64  `json:"cache_read_tokens,omitempty"`
	CacheCreationTokens int64  `json:"cache_creation_tokens,omitempty"`
}

type usage struct {
	TurnTokenUsage struct {
		InputTokens         int64 `json:"inputTokens"`
		OutputTokens        int64 `json:"outputTokens"`
		CachedInputTokens   int64 `json:"cachedInputTokens"`
		CacheCreationTokens int64 `json:"cacheCreationTokens"`
		ReasoningTokens     int64 `json:"reasoningTokens"`
	} `json:"turnTokenUsage"`
}

// nativeNames maps a T3 driver/model pair onto the provider and model names the proxy records.
func nativeNames(driver, model string) (string, string) {
	if model == "" {
		model = "unknown"
	}
	if p, ok := providerByDriver[driver]; ok {
		return p, model
	}
	if prefix, rest, ok := strings.Cut(model, "/"); ok { // opencode: "cliproxy/claude-sonnet-5-5"
		return prefix, rest
	}
	if driver == "" {
		driver = "unknown"
	}
	return driver, model
}

func nonNeg(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}

func copyIfExists(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer out.Close()
	_, err = io.Copy(out, in)
	return err
}

func export(dbPath string) ([]row, error) {
	tmp, err := os.MkdirTemp("", "t3seed-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)
	// Copy so WAL contents are visible and the live T3 database is never touched.
	for _, suffix := range []string{"", "-wal", "-shm"} {
		if err := copyIfExists(dbPath+suffix, filepath.Join(tmp, "db.sqlite"+suffix)); err != nil {
			return nil, fmt.Errorf("copy %s: %w", dbPath+suffix, err)
		}
	}
	db, err := sql.Open("sqlite", "file:"+filepath.Join(tmp, "db.sqlite")+"?mode=ro")
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := db.Query(query)
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}
	defer rows.Close()

	agg := map[[3]string]*row{}
	for rows.Next() {
		var startedAt, payload string
		var model, driver sql.NullString
		if err := rows.Scan(&startedAt, &payload, &model, &driver); err != nil {
			return nil, err
		}
		ts, err := time.Parse(time.RFC3339, startedAt)
		if err != nil {
			continue
		}
		var u usage
		if json.Unmarshal([]byte(payload), &u) != nil {
			continue
		}
		in, out := nonNeg(u.TurnTokenUsage.InputTokens), nonNeg(u.TurnTokenUsage.OutputTokens)
		if in+out == 0 {
			continue
		}
		d := driver.String
		if strings.HasPrefix(d, "node:") {
			d = ""
		}
		provider, m := nativeNames(d, model.String)
		hour := ts.UTC().Format("2006-01-02T15")
		key := [3]string{hour, provider, m}
		r := agg[key]
		if r == nil {
			r = &row{Hour: hour, Provider: provider, Model: m}
			agg[key] = r
		}
		r.Tokens += in + out
		r.Requests++
		r.InputTokens += in
		r.OutputTokens += out
		r.CacheReadTokens += nonNeg(u.TurnTokenUsage.CachedInputTokens)
		r.CacheCreationTokens += nonNeg(u.TurnTokenUsage.CacheCreationTokens)
		r.ReasoningTokens += nonNeg(u.TurnTokenUsage.ReasoningTokens)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]row, 0, len(agg))
	for _, r := range agg {
		out = append(out, *r)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Hour != b.Hour {
			return a.Hour < b.Hour
		}
		if a.Provider != b.Provider {
			return a.Provider < b.Provider
		}
		return a.Model < b.Model
	})
	return out, nil
}

func summarize(rows []row) string {
	var tokens int64
	models := map[string]bool{}
	first, last := "", ""
	for _, r := range rows {
		tokens += r.Tokens
		models[r.Model] = true
		if first == "" || r.Hour < first {
			first = r.Hour
		}
		if r.Hour > last {
			last = r.Hour
		}
	}
	return fmt.Sprintf("%d rows, %d models, %d tokens, %s .. %s", len(rows), len(models), tokens, first, last)
}

func upload(url, key, source string, rows []row) error {
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	for _, r := range rows {
		if err := enc.Encode(r); err != nil {
			return err
		}
	}
	endpoint := fmt.Sprintf("%s/v8/management/observability/usage-profile/import?source=%s", strings.TrimRight(url, "/"), source)
	req, err := http.NewRequest(http.MethodPost, endpoint, &body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/x-ndjson")
	// Cloudflare in front of the proxy blocks Go's default User-Agent (error 1010).
	req.Header.Set("User-Agent", "curl/8.5.0")
	resp, err := (&http.Client{Timeout: 60 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		msg := string(raw)
		if len(msg) > 300 {
			msg = msg[:300]
		}
		return fmt.Errorf("upload failed: HTTP %d %s", resp.StatusCode, msg)
	}
	var res struct {
		Imported struct {
			Hours    int   `json:"hours"`
			Tokens   int64 `json:"tokens"`
			Requests int64 `json:"requests"`
		} `json:"imported"`
	}
	_ = json.Unmarshal(raw, &res)
	fmt.Printf("uploaded: %d hours, %d tokens, %d requests\n", res.Imported.Hours, res.Imported.Tokens, res.Imported.Requests)
	return nil
}

func main() {
	home, _ := os.UserHomeDir()
	dbPath := flag.String("db", filepath.Join(home, ".t3", "userdata", "statev2.sqlite"), "path to T3 statev2.sqlite")
	source := flag.String("source", "", "source name for this machine (letters, digits, . _ -)")
	url := flag.String("url", os.Getenv("CLIPROXY_URL"), "proxy base URL (or CLIPROXY_URL)")
	out := flag.String("out", "", "also write the rows to this JSONL file")
	apply := flag.Bool("apply", false, "upload instead of dry run")
	flag.Parse()

	if *source == "" {
		host, _ := os.Hostname()
		*source = strings.SplitN(host, ".", 2)[0]
	}
	rows, err := export(*dbPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	if len(rows) == 0 {
		fmt.Fprintln(os.Stderr, "error: no usable rows found")
		os.Exit(1)
	}
	fmt.Printf("source %s: %s\n", *source, summarize(rows))

	if *out != "" {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		for _, r := range rows {
			_ = enc.Encode(r)
		}
		if err := os.WriteFile(*out, buf.Bytes(), 0o600); err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}
		fmt.Println("wrote", *out)
	}
	if !*apply {
		fmt.Println("dry run: nothing uploaded (pass -apply with -url to upload)")
		return
	}
	key := os.Getenv("CLIPROXY_MANAGEMENT_KEY")
	if *url == "" || key == "" {
		fmt.Fprintln(os.Stderr, "error: -apply needs -url (or CLIPROXY_URL) and CLIPROXY_MANAGEMENT_KEY in the environment")
		os.Exit(1)
	}
	if err := upload(*url, key, *source, rows); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
