#!/usr/bin/env python3
"""Make placeholder copies of a live run's text evidence, for qa to pick from (nothing is committed here).

    python3 -I redact.py <run folder> --app-url "$APP_URL" --run R1=<id> --run R2=<id> --run R3=<id>

Writes <run folder>/<row>/redacted/<file> for each .yml, .json, .jsonl, .txt and .log file, with
the app host -> {app_url}, each run id -> {R1}.. , e-mail addresses -> {email}, other
* Databricks* / *.azuredatabricks* / *.cloud.databricks* hosts -> {workspace_host}, workspace ids in
?o=<digits> and 15-16 digit numbers -> {workspace_id}, and 127.0.0.1:<port> -> {proxy}. Then lists
anything left that still looks like a host or address, so qa reads those by hand before committing.
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path
from urllib.parse import urlsplit

EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
HOST = re.compile(r"\b[a-z0-9-]+(?:\.[a-z0-9-]+)*\.(?:databricks(?:apps)?\.com|azuredatabricks\.net|gcp\.databricks\.com|databricksapps\.com)\b", re.I)
WSID = re.compile(r"(?<=[?&]o=)\d+|\b\d{15,16}\b")
PROXY = re.compile(r"127\.0\.0\.1:\d+")
LEFT = re.compile(r"https?://(?!\{)[^\s\"')]+|[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("dir")
    ap.add_argument("--app-url", required=True)
    ap.add_argument("--run", action="append", default=[])
    a = ap.parse_args()
    host = urlsplit(a.app_url).netloc
    runs = [kv.split("=", 1) for kv in a.run if "=" in kv and kv.split("=", 1)[1]]
    left = []
    for row in sorted(p for p in Path(a.dir).iterdir() if p.is_dir()):
        outd = row / "redacted"
        outd.mkdir(exist_ok=True)
        for f in sorted(row.iterdir()):
            if not f.is_file() or f.suffix not in (".yml", ".json", ".jsonl", ".txt", ".log"):
                continue
            t = f.read_text(errors="replace")
            if host:
                t = t.replace(host, "{app_url}")
            for name, rid in runs:
                t = t.replace(rid, "{" + name + "}").replace(rid[:8], "{" + name + "[:8]}")
            t = EMAIL.sub("{email}", t)
            t = HOST.sub("{workspace_host}", t)
            t = WSID.sub("{workspace_id}", t)
            t = PROXY.sub("{proxy}", t)
            (outd / f.name).write_text(t)
            left += [f"{outd.name}/{f.name}: {m}" for m in sorted(set(LEFT.findall(t)))][:5]
    print(f"redact: copies under */redacted/; {len(left)} host-like strings left for a read by hand")
    for x in left[:40]:
        print("redact: left:", x[:160])
    return 0


if __name__ == "__main__":
    sys.exit(main())
