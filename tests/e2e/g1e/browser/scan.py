#!/usr/bin/env python3
"""Fail when a token appears in any file under the given folders (playwright-cli-notes).

    python3 -I scan.py --real <folder>...                 # token from databricks auth token --profile <dev-profile>
    python3 -I scan.py --token-file <fake> <folder>...    # self-test with a planted fake token

Searches every file (zip entries too) for the token raw, base64 (standard and URL-safe, at all three
alignments, so it is found inside a longer encoded blob too), and URL-encoded. Prints paths only, never
the token or the matching text. Exit 0: no hit. Exit 1: a hit. Exit 2: bad use or no token to scan for.
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import subprocess
import sys
import zipfile
from pathlib import Path
from urllib.parse import quote

PROFILE = "<dev-profile>"


def needles(token: str) -> list[bytes]:
    raw = token.encode()
    out = {raw, quote(token, safe="").encode()}
    for pad in range(3):
        for enc in (base64.b64encode, base64.urlsafe_b64encode):
            e = enc(b"\0" * pad + raw).rstrip(b"=")
            # drop the characters that mix in the leading bytes, and the last two, which can mix
            # with whatever follows the token in a longer encoded blob
            start = (pad * 4 + 2) // 3
            body = e[start:-2]
            if len(body) >= 16:
                out.add(body)
    return sorted(out, key=len, reverse=True)


def blobs(path: Path):
    try:
        data = path.read_bytes()
    except OSError:
        return
    yield str(path), data
    if zipfile.is_zipfile(path):
        try:
            with zipfile.ZipFile(path) as z:
                for name in z.namelist():
                    try:
                        yield f"{path}!{name}", z.read(name)
                    except (OSError, zipfile.BadZipFile, RuntimeError):
                        yield f"{path}!{name} (unreadable)", b""
        except (OSError, zipfile.BadZipFile):
            pass


def real_token() -> str:
    env = {k: v for k, v in os.environ.items() if not k.startswith("DATABRICKS_TOKEN")}
    out = subprocess.run(["databricks", "auth", "token", "--profile", PROFILE, "--output", "json"],
                         capture_output=True, text=True, timeout=60, env=env)
    if out.returncode != 0:
        print(f"scan: databricks auth token --profile {PROFILE} exited {out.returncode}", file=sys.stderr)
        sys.exit(2)
    return json.loads(out.stdout)["access_token"]


def main() -> int:
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--real", action="store_true")
    g.add_argument("--token-file")
    ap.add_argument("folders", nargs="+")
    a = ap.parse_args()
    token = real_token() if a.real else Path(a.token_file).read_text().strip()
    if len(token) < 16:
        print("scan: token too short to scan for", file=sys.stderr)
        return 2
    ns = needles(token)
    hits, files = [], 0
    for folder in a.folders:
        root = Path(folder)
        if not root.exists():
            print(f"scan: {folder} does not exist (nothing to scan there)")
            continue
        paths = [root] if root.is_file() else [p for p in root.rglob("*") if p.is_file()]
        for p in paths:
            if a.token_file and p.resolve() == Path(a.token_file).resolve():
                continue
            files += 1
            for name, data in blobs(p):
                if any(n in data for n in ns):
                    hits.append(name)
    for h in hits:
        print(f"scan: TOKEN FOUND in {os.path.relpath(h) if not h.startswith('..') else h}")
    print(f"scan: {files} files scanned, {len(hits)} hits -> {'FAIL' if hits else 'PASS'}")
    return 1 if hits else 0


if __name__ == "__main__":
    sys.exit(main())
