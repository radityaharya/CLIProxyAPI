#!/usr/bin/env python3
"""Export T3 Code usage as hourly seed rows for the CLIProxyAPI usage profile.

Converts T3 Code history into CLIProxyAPI's own usage-record shape (provider,
model, input/output/reasoning/cache_read/cache_creation tokens) aggregated per UTC
hour, then writes JSONL or uploads it so the proxy stores it next to its live
traffic. Reads only timestamps, model names and token counts from a T3
statev2.sqlite, never message content. Dry run by default.

  # inspect what would be sent
  t3-usage-seed.py --db ~/.t3/userdata/statev2.sqlite

  # write a portable seed file (copy it to another machine, or upload it later)
  t3-usage-seed.py --db ~/.t3/userdata/statev2.sqlite --out t3-seed.jsonl

  # upload (key from env, never from argv)
  CLIPROXY_MANAGEMENT_KEY=... t3-usage-seed.py --db ... --source laptop \
      --url https://cliproxy.example.com --apply

  # upload an existing JSONL (e.g. exported on another machine)
  CLIPROXY_MANAGEMENT_KEY=... t3-usage-seed.py --jsonl t3-seed.jsonl --source desktop \
      --url https://cliproxy.example.com --apply

Re-uploading the same --source replaces that source, so reseeding is idempotent.
"""
import argparse
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import urllib.error
import urllib.request
from collections import defaultdict
from datetime import datetime, timezone

QUERY = """
SELECT t.started_at,
       t.payload_json,
       json_extract(r.payload_json, '$.modelSelection.model'),
       COALESCE(r.provider_instance_id, a.provider_instance_id, pt.driver, t.node_id)
FROM orchestration_v2_projection_provider_turns t
LEFT JOIN orchestration_v2_projection_run_attempts a ON a.attempt_id = t.run_attempt_id
LEFT JOIN orchestration_v2_projection_runs r ON r.run_id = a.run_id
LEFT JOIN orchestration_v2_projection_provider_threads pt ON pt.provider_thread_id = t.provider_thread_id
WHERE t.started_at IS NOT NULL
  AND t.status IN ('completed', 'failed', 'interrupted', 'cancelled')
"""


def parse_ts(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


PROVIDER_BY_DRIVER = {"claudeAgent": "claude", "codex": "codex", "antigravity": "antigravity"}


def native_names(driver, model):
    """Map a T3 driver/model pair onto the provider and model names the proxy records."""
    model = model or "unknown"
    driver = driver or ""
    if driver in PROVIDER_BY_DRIVER:
        return PROVIDER_BY_DRIVER[driver], model
    if "/" in model:  # opencode models look like "cliproxy/claude-sonnet-5-5"
        prefix, _, rest = model.partition("/")
        return prefix, rest
    return driver or "unknown", model


def num(usage, key):
    try:
        return max(0, int(usage.get(key) or 0))
    except (TypeError, ValueError):
        return 0


def export_hours(db_path):
    tmp = tempfile.mkdtemp(prefix="t3seed-")
    try:
        # Copy so WAL contents are visible and the live T3 database is never touched.
        for suffix in ("", "-wal", "-shm"):
            src = db_path + suffix
            if os.path.exists(src):
                shutil.copy2(src, os.path.join(tmp, "db.sqlite" + suffix))
        con = sqlite3.connect("file:%s?mode=ro" % os.path.join(tmp, "db.sqlite"), uri=True)
        agg = defaultdict(lambda: defaultdict(int))
        for started_at, payload, model, driver in con.execute(QUERY):
            try:
                usage = (json.loads(payload) or {}).get("turnTokenUsage") or {}
                ts = parse_ts(started_at)
            except (ValueError, TypeError):
                continue
            inp, out = num(usage, "inputTokens"), num(usage, "outputTokens")
            if inp + out == 0:
                continue
            # T3 driver ids can look like "codex" or "node:..." when the thread row is missing.
            driver = driver if driver and not str(driver).startswith("node:") else ""
            provider, model = native_names(driver, model)
            key = (ts.strftime("%Y-%m-%dT%H"), provider, model)
            row = agg[key]
            row["tokens"] += inp + out
            row["requests"] += 1
            row["input_tokens"] += inp
            row["output_tokens"] += out
            row["cache_read_tokens"] += num(usage, "cachedInputTokens")
            row["cache_creation_tokens"] += num(usage, "cacheCreationTokens")
            row["reasoning_tokens"] += num(usage, "reasoningTokens")
        con.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    rows = []
    for (hour, provider, model), v in sorted(agg.items()):
        rows.append({"hour": hour, "provider": provider, "model": model, **{k: x for k, x in v.items() if x}})
    return rows


def read_jsonl(path):
    rows = []
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line and not line.startswith("#"):
                rows.append(json.loads(line))
    return rows


def summarize(rows):
    tokens = sum(int(r.get("tokens") or 0) for r in rows)
    first = min((r.get("hour") or r.get("ts") or "" for r in rows), default="")
    last = max((r.get("hour") or r.get("ts") or "" for r in rows), default="")
    models = len({r.get("model") for r in rows if r.get("model")})
    return "%d rows, %d models, %d tokens, %s .. %s" % (len(rows), models, tokens, first, last)


def upload(url, key, source, rows):
    body = "\n".join(json.dumps(r) for r in rows).encode()
    endpoint = "%s/v8/management/observability/usage-profile/import?source=%s" % (url.rstrip("/"), source)
    req = urllib.request.Request(
        endpoint,
        data=body,
        method="POST",
        headers={
            "Authorization": "Bearer " + key,
            "Content-Type": "application/x-ndjson",
            # Cloudflare in front of the proxy blocks urllib's default User-Agent (error 1010).
            "User-Agent": "t3-usage-seed/1.0 (curl-compatible)",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return json.load(resp)
    except urllib.error.HTTPError as err:
        sys.exit("upload failed: HTTP %d %s" % (err.code, err.read().decode(errors="replace")[:300]))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--db", help="path to T3 statev2.sqlite")
    src.add_argument("--jsonl", help="existing seed JSONL to upload")
    ap.add_argument("--out", help="write the seed rows to this JSONL file")
    ap.add_argument("--source", default=os.uname().nodename.split(".")[0] or "t3", help="seed source name (default: hostname)")
    ap.add_argument("--url", default=os.environ.get("CLIPROXY_URL", ""), help="proxy base URL (or CLIPROXY_URL)")
    ap.add_argument("--apply", action="store_true", help="upload instead of dry run")
    args = ap.parse_args()

    rows = export_hours(os.path.expanduser(args.db)) if args.db else read_jsonl(os.path.expanduser(args.jsonl))
    if not rows:
        sys.exit("no usable rows found")
    print("source %s: %s" % (args.source, summarize(rows)))

    if args.out:
        with open(os.path.expanduser(args.out), "w", encoding="utf-8") as fh:
            for r in rows:
                fh.write(json.dumps(r) + "\n")
        print("wrote %s" % args.out)

    if not args.apply:
        print("dry run: nothing uploaded (pass --apply with --url to upload)")
        return
    key = os.environ.get("CLIPROXY_MANAGEMENT_KEY", "")
    if not args.url or not key:
        sys.exit("--apply needs --url (or CLIPROXY_URL) and CLIPROXY_MANAGEMENT_KEY in the environment")
    result = upload(args.url, key, args.source, rows)
    imported = result.get("imported", {})
    print("uploaded: %s hours, %s tokens, %s requests" % (imported.get("hours"), imported.get("tokens"), imported.get("requests")))


if __name__ == "__main__":
    main()
