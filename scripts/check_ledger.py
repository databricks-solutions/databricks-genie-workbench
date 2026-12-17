#!/usr/bin/env python3
"""The check ledger: which input hashes had every scripts/check.sh step green, and at which commit (stdlib only).

The input hash covers the tracked files a check reads: everything `git ls-files` lists under backend/, packages/,
frontend/, tests/ and scripts/ (any extension, frontend/dist and node_modules left out), the root conftest.py,
pyproject.toml, uv.lock, the package.json and package-lock.json files, and contracts/. Each file's content is the
working tree's, so an uncommitted edit counts. Docs and other files outside those are not inputs, so a commit of only
those keeps the hash.

    check_ledger.py hash                   the input hash of this tree
    check_ledger.py record-green HASH SHA  append: a green run of HASH at commit SHA
    check_ledger.py lookup HASH            print the SHA of a green run of HASH (the latest); exit 1 if none

The ledger is g1e-check-ledger.tsv in the git common dir, so every worktree of the repo shares it and it is never in
a working tree.
"""

from __future__ import annotations

import argparse
import hashlib
import re
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

ROOTS = ("backend/", "packages/", "frontend/", "tests/", "scripts/")
TREES = ("contracts/",)
FILES = ("conftest.py", "pyproject.toml", "uv.lock", "package.json", "package-lock.json", "frontend/package.json",
         "frontend/package-lock.json")
LEFT_OUT = ("frontend/dist/",)
LEDGER = "g1e-check-ledger.tsv"
_HASH = re.compile(r"[0-9a-f]{64}")
_SHA = re.compile(r"[0-9a-f]{7,40}")


def in_scope(path: str) -> bool:
    if path in FILES or path.startswith(TREES):
        return True
    if not path.startswith(ROOTS) or path.startswith(LEFT_OUT):
        return False
    return "node_modules" not in path.split("/")


def input_files(root: Path) -> list[str]:
    out = subprocess.run(["git", "ls-files", "-z"], cwd=root, check=True, capture_output=True).stdout
    return sorted(p for p in (q.decode() for q in out.split(b"\0")) if p and in_scope(p))


def hash_inputs(root: Path) -> str:
    h = hashlib.sha256()
    for rel in input_files(root):
        f = root / rel
        if not f.exists():
            digest = "deleted"
        elif f.is_file():
            digest = hashlib.sha256(f.read_bytes()).hexdigest()
        else:
            digest = "not-a-file"
        h.update(f"{rel}\0{digest}\n".encode())
    return h.hexdigest()


def ledger_path(root: Path) -> Path:
    common = subprocess.run(["git", "rev-parse", "--git-common-dir"], cwd=root, check=True,
                            capture_output=True, text=True).stdout.strip()
    common_dir = Path(common)
    return (common_dir if common_dir.is_absolute() else root / common_dir) / LEDGER


def record_green(root: Path, input_hash: str, sha: str) -> None:
    if not _HASH.fullmatch(input_hash) or not _SHA.fullmatch(sha):
        raise ValueError("record-green takes a 64-hex input hash and a hex commit sha")
    stamp = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    with ledger_path(root).open("a") as f:
        f.write(f"{input_hash}\t{sha}\t{stamp}\n")


def lookup(root: Path, input_hash: str) -> str | None:
    path = ledger_path(root)
    if not path.exists():
        return None
    found = None
    for line in path.read_text().splitlines():
        fields = line.split("\t")
        if len(fields) == 3 and fields[0] == input_hash:
            found = fields[1]
    return found


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("hash")
    rec = sub.add_parser("record-green")
    rec.add_argument("input_hash")
    rec.add_argument("sha")
    look = sub.add_parser("lookup")
    look.add_argument("input_hash")
    a = ap.parse_args(argv)
    root = Path(__file__).resolve().parent.parent
    if a.cmd == "hash":
        print(hash_inputs(root))
        return 0
    if a.cmd == "record-green":
        record_green(root, a.input_hash, a.sha)
        return 0
    sha = lookup(root, a.input_hash)
    if sha is None:
        return 1
    print(sha)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
