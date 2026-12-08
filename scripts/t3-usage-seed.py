#!/usr/bin/env python3
"""Export T3 Code usage as hourly seed rows for the CLIProxyAPI usage profile.

Reads only per-turn timestamps and token counts from a T3 statev2.sqlite (never
message content), aggregates them per UTC hour, and either writes JSONL or
uploads it to the proxy. Dry run by default.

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
SELECT started_at, payload_json
FROM orchestration_v2_projection_provider_turns
WHERE started_at IS NOT NULL
  AND status IN ('completed', 'failed', 'interrupted', 'cancelled')
"""


def parse_ts(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def export_hours(db_path):
    tmp = tempfile.mkdtemp(prefix="t3seed-")
    try:
        # Copy so WAL contents are visible and the live T3 database is never touched.
        for suffix in ("", "-wal", "-shm"):
            src = db_path + suffix
            if os.path.exists(src):
                shutil.copy2(src, os.path.join(tmp, "db.sqlite" + suffix))
        con = sqlite3.connect("file:%s?mode=ro" % os.path.join(tmp, "db.sqlite"), uri=True)
        hours = defaultdict(lambda: [0, 0])
        for started_at, payload in con.execute(QUERY):
            try:
                usage = (json.loads(payload) or {}).get("turnTokenUsage") or {}
                ts = parse_ts(started_at)
            except (ValueError, TypeError):
                continue
            tokens = int(usage.get("inputTokens") or 0) + int(usage.get("outputTokens") or 0)
            key = ts.strftime("%Y-%m-%dT%H")
            hours[key][0] += tokens
            hours[key][1] += 1
        con.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return [
        {"hour": k, "tokens": v[0], "requests": v[1]}
        for k, v in sorted(hours.items())
        if v[0] > 0
    ]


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
    return "%d hours, %d tokens, %s .. %s" % (len(rows), tokens, first, last)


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
    print("uploaded: %s hours, %s tokens" % (imported.get("hours"), imported.get("tokens")))


if __name__ == "__main__":
    main()
