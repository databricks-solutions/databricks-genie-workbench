#!/usr/bin/env python3
"""No committed merge-conflict marker (api/openapi.yaml held one at feature 3fc5a4015, and only js-yaml
noticed).

    python3 -I scripts/guards/conflict_markers.py [--root DIR]

Reads every file git tracks under DIR (the working tree's copy) and exits 1 naming each line, as ``path:line: text``,
that starts with ``<<<<<<< ``, ``>>>>>>> ``, or is ``=======`` alone; 0 when there is none; 2 when it can't list the
tree. Markdown may quote markers: inside a fenced code block nothing counts, and ``=======`` alone (a setext heading's
underline) never counts there. A file that isn't UTF-8 text (an image, a font) is passed over. Untracked files are never
read. The markers are built from parts, so this file holds none.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

OPEN, CLOSE, MID = "<" * 7 + " ", ">" * 7 + " ", "=" * 7
MARKDOWN = (".md", ".mdx", ".markdown")
FENCES = ("```", "~~~")


def marker(line: str, *, markdown: bool) -> bool:
    """A conflict marker line; in markdown, ``=======`` alone is a heading underline, not one."""
    if line.startswith((OPEN, CLOSE)):
        return True
    return line == MID and not markdown


def file_findings(name: str, text: str) -> list[str]:
    """Each marker line of one file, as ``name:line: text``."""
    markdown = name.lower().endswith(MARKDOWN)
    fenced = False
    out = []
    for number, raw in enumerate(text.splitlines(), start=1):
        line = raw.rstrip("\r")
        if markdown and line.lstrip().startswith(FENCES):
            fenced = not fenced
            continue
        if fenced:
            continue
        if marker(line, markdown=markdown):
            out.append(f"{name}:{number}: {line}")
    return out


def tracked(root: Path) -> list[str]:
    listed = subprocess.run(["git", "-C", str(root), "ls-files", "-z"], capture_output=True, check=True)
    return [p for p in listed.stdout.decode("utf-8", "surrogateescape").split("\0") if p]


def findings(root: Path) -> list[str]:
    out: list[str] = []
    for name in tracked(root):
        path = root / name
        if not path.is_file() or path.is_symlink():
            continue
        try:
            text = path.read_bytes().decode("utf-8")
        except UnicodeDecodeError:
            continue  # binary: an image or a font
        if "\0" in text:
            continue
        out += file_findings(name, text)
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", default=str(Path(__file__).resolve().parents[2]))
    args = parser.parse_args(argv)
    try:
        found = findings(Path(args.root))
    except (OSError, subprocess.CalledProcessError) as exc:
        print(f"conflict markers: can't list the tree ({type(exc).__name__})", file=sys.stderr)
        return 2
    for line in found:
        print(line)
    if found:
        print(f"conflict markers: {len(found)} line(s); resolve the merge before committing", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
