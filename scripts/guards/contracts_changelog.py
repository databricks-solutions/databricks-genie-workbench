#!/usr/bin/env python3
"""The contracts CHANGELOG is whole: every version has its entry, it has no fewer
entries than at the main branch's merge base and HEAD (so a script that empties it
fails before its commit), and no entry heading reads vX.next (a placeholder).

    python3 -I scripts/guards/contracts_changelog.py [--root DIR]

Fails (exit 1, one line each) when:
  (a) a contract file's `version:` (api/, package/, uc/, serving/ under `contracts`, on disk) has no
      `## <file> v<version> (` entry in the CHANGELOG;
  (b) the CHANGELOG on disk has fewer `## ` entries than it had at a floor: the merge base with the main branch
      (`main`, else `origin/main`), and HEAD;
  (c) an entry heading still reads `vX.next`.
  (d) the tree has no `contracts/` folder.
Reads only the files on disk and the CHANGELOG's own history (`git show <ref>:<path>`); no network. Exit 0 when whole;
2 when git can't be read.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

CONTRACTS = Path("contracts")
CHANGELOG = CONTRACTS / "CHANGELOG.md"
DIRS = ("api", "package", "uc", "serving")
# A contract's version: a top-level `version:`, or OpenAPI's `info:` `version:` two spaces in, the first one.
_VERSION = re.compile(r'^(?: {2})?version:\s*["\']?([^"\'\s#]+)', re.M)
_ENTRY = re.compile(r"^## ", re.M)
_HEADING = re.compile(r"^## (\S+) v(\S+) \(", re.M)
_UNNUMBERED = re.compile(r"^## .*\bvX\.next\b.*$", re.M)
MAIN_REFS = ("main", "origin/main")


def _git(root: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True, check=False)


def versions(root: Path) -> list[tuple[str, str]]:
    """(file relative to contracts, its version) for every contract on disk, sorted."""
    out = []
    for folder in DIRS:
        for path in sorted((root / CONTRACTS / folder).glob("*.yaml")):
            match = _VERSION.search(path.read_text(encoding="utf-8"))
            if match:
                out.append((path.relative_to(root / CONTRACTS).as_posix(), match.group(1)))
    return out


def entries(text: str) -> int:
    return len(_ENTRY.findall(text))


def floors(root: Path) -> list[tuple[str, int]]:
    """(what, entries) at each floor ref whose CHANGELOG exists: main's merge base, then HEAD."""
    out = []
    for ref in MAIN_REFS:
        if _git(root, "rev-parse", "--verify", "-q", ref).returncode == 0:
            base = _git(root, "merge-base", "HEAD", ref)
            if base.returncode == 0:
                shown = _git(root, "show", f"{base.stdout.strip()}:{CHANGELOG.as_posix()}")
                if shown.returncode == 0:
                    out.append(("main's merge base", entries(shown.stdout)))
            break
    shown = _git(root, "show", f"HEAD:{CHANGELOG.as_posix()}")
    if shown.returncode == 0:
        out.append(("HEAD", entries(shown.stdout)))
    return out


def findings(root: Path) -> list[str]:
    if not (root / CONTRACTS).is_dir():
        return [f"{CONTRACTS.as_posix()}/ is missing: the tests and this guard read it"]
    path = root / CHANGELOG
    text = path.read_text(encoding="utf-8") if path.is_file() else ""
    out = []
    have = set(_HEADING.findall(text))
    for name, version in versions(root):
        if (name, version) not in have:
            out.append(f"{name} v{version}: no entry ## {name} v{version} (")
    count = entries(text)
    for what, floor in floors(root):
        if count < floor:
            out.append(f"CHANGELOG has {count} entries, fewer than the {floor} at {what}")
    out += [f"unnumbered heading: {line}" for line in _UNNUMBERED.findall(text)]
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", default=str(Path(__file__).resolve().parents[2]))
    args = parser.parse_args(argv)
    try:
        found = findings(Path(args.root))
    except (OSError, UnicodeDecodeError) as exc:
        print(f"contracts changelog: can't read the tree ({type(exc).__name__})", file=sys.stderr)
        return 2
    for line in found:
        print(line)
    if found:
        print(f"contracts changelog: {len(found)} problem(s); restore the entries before committing", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
