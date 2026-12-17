"""Scrub recorded Genie One MCP fixtures so they're safe to commit to a public repo (ADR-019).

Replaces:
- every URL host with https://workspace.example.com (reserved example.* domains are kept);
- workspace IDs (``?o=<id>`` and any other 16-digit number) with 1234567890123456;
- 32-hex and UUID identifiers (conversation, response, agent, snippet IDs) with
  stable fakes, the same fake for the same ID everywhere in a file;
- email addresses, ``/Users/<name>`` paths and user fields with ``eval-sp``;
- names listed in a private names file (personal names, workspace-specific
  catalog and schema names) with their replacement.

The names file lives outside the repo; its path comes from ``--names`` or the
``G1E_FIXTURE_NAMES_FILE`` environment variable. One name per line, optionally
``name=replacement`` (default replacement ``eval-sp``); ``#`` starts a comment.
No name list is committed.

Scrubbing an already scrubbed fixture changes nothing.

Usage:
    python packages/genie-one-eval/tests/fixtures/scrub.py FILE.json [...] [--names PATH] [--check]
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path

HOST = "https://workspace.example.com"
WORKSPACE_ID = "1234567890123456"
USER = "eval-sp"
NAMES_ENV = "G1E_FIXTURE_NAMES_FILE"

_URL_HOST = re.compile(r"\b(https?)://([A-Za-z0-9.-]+(?::\d+)?)")
_RESERVED = re.compile(r"^(?:[a-z0-9-]+\.)*example\.(?:com|org|net)$", re.I)
_BARE_DATABRICKS_HOST = re.compile(
    r"\b(?:[a-z0-9-]+\.)+(?:cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com|databricks\.net)\b", re.I
)
_O_PARAM = re.compile(r"([?&]o=)(\d+)")
_SIXTEEN = re.compile(r"(?<!\d)\d{16}(?!\d)")
_HEX32 = re.compile(r"(?<![0-9A-Fa-f])[0-9a-fA-F]{32}(?![0-9A-Fa-f])")
_UUID = re.compile(r"(?<![0-9A-Fa-f])[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}(?![0-9A-Fa-f])")
_ID = re.compile(f"{_UUID.pattern}|{_HEX32.pattern}")
_FAKE_HEX32 =re.compile(r"^0{24}([0-9a-f]{8})$")
_FAKE_UUID = re.compile(r"^00000000-0000-4000-8000-([0-9a-f]{12})$")
_EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_USER_PATH = re.compile(r"(/Users/)([^/\s\"'?#)]+)")
USER_KEYS = {"user_name", "userName", "owner", "created_by", "creator", "run_as", "triggered_by", "email"}


def load_names(path: str | os.PathLike | None) -> list[tuple[str, str]]:
    """(name, replacement) pairs from a names file; empty when there's no file."""
    if not path:
        return []
    pairs = []
    for line in Path(path).read_text().splitlines():
        line = line.split("#", 1)[0].strip()
        if not line:
            continue
        name, _, replacement = line.partition("=")
        if len(name.strip()) >= 3:
            pairs.append((name.strip(), replacement.strip() or USER))
    return sorted(pairs, key=lambda p: -len(p[0]))  # longest first, so "jo smith" beats "jo"


def name_pattern(name: str) -> re.Pattern:
    """A name, case-insensitive, not inside a longer word (underscores and dots separate)."""
    return re.compile(r"(?<![A-Za-z])" + re.escape(name) + r"(?![A-Za-z])", re.I)


class _Ids:
    """Stable fakes for 32-hex and UUID identifiers; fakes already in the document are kept."""

    def __init__(self, texts: list[str]):
        used = [0]
        for text in texts:
            for m in _HEX32.findall(text):
                if f := _FAKE_HEX32.match(m):
                    used.append(int(f.group(1), 16))
            for m in _UUID.findall(text):
                if f := _FAKE_UUID.match(m):
                    used.append(int(f.group(1), 16))
        self.next = max(used) + 1
        self.map: dict[str, int] = {}

    def _n(self, real: str) -> int:
        key = real.lower().replace("-", "")
        if key not in self.map:
            self.map[key] = self.next
            self.next += 1
        return self.map[key]

    def hex32(self, m: re.Match) -> str:
        v = m.group(0)
        return v if _FAKE_HEX32.match(v) else f"{self._n(v):032x}"

    def uuid(self, m: re.Match) -> str:
        v = m.group(0)
        return v if _FAKE_UUID.match(v) else f"00000000-0000-4000-8000-{self._n(v):012x}"


def _host(m: re.Match) -> str:
    return m.group(0) if (m.group(2).lower() == "workspace.example.com" or _RESERVED.match(m.group(2))) else HOST


def scrub_text(text: str, ids: _Ids, names: list[tuple[str, str]] = ()) -> str:
    text = _URL_HOST.sub(_host, text)
    text = _BARE_DATABRICKS_HOST.sub("workspace.example.com", text)
    text = _ID.sub(lambda m: ids.uuid(m) if "-" in m.group(0) else ids.hex32(m), text)  # one pass: fakes follow appearance
    text = _O_PARAM.sub(lambda m: m.group(1) + WORKSPACE_ID, text)
    text = _SIXTEEN.sub(WORKSPACE_ID, text)
    text = _EMAIL.sub(USER, text)
    text = _USER_PATH.sub(lambda m: m.group(1) + USER, text)
    for name, replacement in names:
        text = name_pattern(name).sub(replacement, text)
    return text


def _strings(obj):
    if isinstance(obj, str):
        yield obj
    elif isinstance(obj, dict):
        for v in obj.values():
            yield from _strings(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from _strings(v)


def scrub(obj, names: list[tuple[str, str]] = ()):
    """A scrubbed copy of a parsed fixture."""
    ids = _Ids(list(_strings(obj)))

    def walk(value, key=None):
        if isinstance(value, str):
            if key in USER_KEYS and value:
                return USER
            return scrub_text(value, ids, names)
        if isinstance(value, dict):
            return {k: walk(v, k) for k, v in value.items()}
        if isinstance(value, list):
            return [walk(v) for v in value]
        if isinstance(value, int) and not isinstance(value, bool) and len(str(abs(value))) == 16:
            return int(WORKSPACE_ID)
        return value

    return walk(obj)


def dumps(obj) -> str:
    """The committed fixture format."""
    return json.dumps(obj, indent=1, ensure_ascii=False) + "\n"


def scrub_file(path: Path, names: list[tuple[str, str]] = (), *, check: bool = False) -> bool:
    """Scrub one file in place (or only report, with ``check``). Returns True when it changed."""
    before = path.read_text()
    after = dumps(scrub(json.loads(before), names))
    if after != before and not check:
        path.write_text(after)
    return after != before


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("files", nargs="+", type=Path)
    ap.add_argument("--names", default=os.environ.get(NAMES_ENV), help=f"names file (default: ${NAMES_ENV})")
    ap.add_argument("--check", action="store_true", help="report files that would change; write nothing")
    args = ap.parse_args(argv)
    names = load_names(args.names)
    if not names:
        print(f"note: no names file ({NAMES_ENV} unset); personal names are not scrubbed", file=sys.stderr)
    changed = [p for p in args.files if scrub_file(p, names, check=args.check)]
    for p in changed:
        print(("would change: " if args.check else "scrubbed: ") + str(p))
    return 1 if (args.check and changed) else 0


if __name__ == "__main__":
    sys.exit(main())
