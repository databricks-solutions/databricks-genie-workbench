"""The display guard for the walk: the TS rule's Python port.

The patterns are not copied here. They are read from `frontend/src/lib/genie-one-eval-display.fixture.json`, the file
the TS table generates and a TS test keeps equal to `genie-one-eval-display.ts`; the Python tests pin this port to the
fixture's cases. So the walk and the quality gate apply one set of patterns, and only the regex engine differs: JS's
`\\w` and `\\b` are ASCII, so the port compiles with `re.ASCII`, and the fixture's flags are `i` or none.

    from display_rules import display_problems
    display_problems(text)  -> ["a UUID: 0000...", "a three-part path: main.demo.orders", ...]
"""

from __future__ import annotations

import json
import re
from pathlib import Path

FIXTURE = Path(__file__).resolve().parents[4] / "frontend" / "src" / "lib" / "genie-one-eval-display.fixture.json"
CONTRADICTION = "contradictory copy"


def load(path: Path = FIXTURE) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def rules(fixture: dict | None = None) -> list[tuple[str, re.Pattern]]:
    """Each rule's name and its compiled pattern, in the table's order."""
    fx = fixture if fixture is not None else load()
    out = []
    for rule in fx["rules"]:
        flags = re.ASCII | (re.IGNORECASE if "i" in rule["flags"] else 0)
        out.append((rule["name"], re.compile(rule["pattern"], flags)))
    return out


def display_problems(text: str, fixture: dict | None = None) -> list[str]:
    """What a person must never read in `text`: each rule's every match, as "rule: what was found", then each
    contradictory copy pair both of whose texts are in `text`. Each once, in order."""
    fx = fixture if fixture is not None else load()
    compiled = rules(fx)
    found: dict[str, None] = {}
    for line in text.split("\n"):
        for name, pattern in compiled:
            for hit in pattern.finditer(line):
                found[f"{name}: {hit.group(0)}"] = None
    for a, b in fx["pairs"]:
        if a in text and b in text:
            found[f"{CONTRADICTION}: {a} / {b}"] = None
    return list(found)


def display_rule_names(text: str, fixture: dict | None = None) -> list[str]:
    """The names of the rules `text` breaks, each once: what the fixture pins."""
    names: dict[str, None] = {}
    for problem in display_problems(text, fixture):
        names[problem[: problem.index(": ")]] = None
    return list(names)
