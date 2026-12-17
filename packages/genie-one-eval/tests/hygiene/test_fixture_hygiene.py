"""Fixture hygiene lint (validation plan "Fixture lint test").

Every committed fixture must hold no host other than the placeholder, no email
address, no 16-digit number other than the placeholder workspace ID, no real
32-hex or UUID identifier, and no listed personal or workspace name. Names come
from a file outside the repo named by ``G1E_FIXTURE_NAMES_FILE``; without it the
name check is skipped with its reason and the other checks still run.

The lint is written independently of ``fixtures/scrub.py`` so one catches the other's misses.
"""

import json
import os
import re
from pathlib import Path

import pytest

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
README = FIXTURES / "mcp" / "README.md"
NAMES_ENV = "G1E_FIXTURE_NAMES_FILE"
PLACEHOLDER_ID = "1234567890123456"
ALLOWED_HOSTS = re.compile(r"^(?:workspace\.example\.com|(?:[a-z0-9-]+\.)*example\.(?:com|org|net))$", re.I)

_URL = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*://([^/\s\"'<>()\[\]\\?#]+)")
_BARE_HOST = re.compile(r"\b(?:[a-z0-9-]+\.)+(?:databricks\.com|databricks\.net|azuredatabricks\.net)\b", re.I)
_EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}")
_DIGITS16 = re.compile(r"(?<!\d)\d{16}(?!\d)")
_HEX32 = re.compile(r"(?<![0-9A-Fa-f])[0-9A-Fa-f]{32}(?![0-9A-Fa-f])")
_UUID = re.compile(r"(?<![0-9A-Fa-f])[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}(?![0-9A-Fa-f])")


def lint(text: str, names=None) -> list[str]:
    """Problems in one fixture's text. ``names`` None means the name check didn't run."""
    problems = []
    for host in _URL.findall(text):
        if not ALLOWED_HOSTS.match(host.split(":")[0]):
            problems.append(f"host: {host}")
    problems += [f"host: {h}" for h in _BARE_HOST.findall(text) if not ALLOWED_HOSTS.match(h)]
    problems += [f"email: {e}" for e in _EMAIL.findall(text)]
    problems += [f"16-digit number: {d}" for d in _DIGITS16.findall(text) if d != PLACEHOLDER_ID]
    problems += [f"identifier: {h}" for h in _HEX32.findall(text) if not h.startswith("0" * 24)]
    problems += [f"identifier: {u}" for u in _UUID.findall(text) if not u.lower().startswith("00000000-0000-4000-8000-")]
    for name in names or ():
        if re.search(r"(?<![A-Za-z])" + re.escape(name) + r"(?![A-Za-z])", text, re.I):
            problems.append(f"name: {name}")
    return problems


def _names_from(path) -> list[str]:
    out = []
    for line in Path(path).read_text().splitlines():
        name = line.split("#", 1)[0].partition("=")[0].strip()
        if len(name) >= 3:
            out.append(name)
    return out


def _committed():
    return sorted(FIXTURES.rglob("*.json"))


@pytest.fixture(scope="module")
def names():
    path = os.environ.get(NAMES_ENV)
    if not path:
        pytest.skip(f"name check skipped: {NAMES_ENV} is not set (the names file lives outside the repo)")
    if not Path(path).is_file():
        pytest.fail(f"{NAMES_ENV} points at {path}, which isn't a file")
    return _names_from(path)


# --- committed fixtures -------------------------------------------------------


def test_fixture_hygiene_there_are_fixtures_to_lint():
    assert len(_committed()) >= 20


@pytest.mark.parametrize("path", _committed(), ids=lambda p: p.name)
def test_fixture_hygiene_committed_fixture_is_clean(path):
    text = path.read_text()
    json.loads(text)
    assert lint(text) == []


@pytest.mark.parametrize("path", _committed(), ids=lambda p: p.name)
def test_fixture_hygiene_committed_fixture_has_no_listed_name(path, names):
    assert [p for p in lint(path.read_text(), names) if p.startswith("name:")] == []


# --- planted fixtures ---------------------------------------------------------

PLANTED = {
    "host": "https://adb-1234567890123456.7.azuredatabricks.net/one/chat/threads/x",
    "bare host": "see dbc-a1b2c3d4-e5f6.cloud.databricks.com for details",
    "email": "asked by first.last@corp.example-mail.io today",
    "16-digit number": "https://workspace.example.com/?o=9876543210987654",
    "identifier": "/genie/rooms/01f0a1b2c3d4e5f60718293a4b5c6d7e",
}


@pytest.mark.parametrize("kind", sorted(PLANTED))
def test_fixture_hygiene_fails_on_a_planted_fixture(kind, tmp_path):
    clean = json.loads((FIXTURES / "mcp" / "q13.json").read_text())
    clean["exchanges"][-1]["response"]["result"]["content"][0]["text"] += " " + PLANTED[kind]
    planted = tmp_path / "planted.json"
    planted.write_text(json.dumps(clean, indent=1, ensure_ascii=False))
    problems = lint(planted.read_text())
    assert problems, kind
    assert all(p.split(":")[0] in ("host", "email", "16-digit number", "identifier") for p in problems)


def test_fixture_hygiene_fails_on_a_listed_name(tmp_path):
    names_file = tmp_path / "names.txt"  # written at test time; no name list is committed
    names_file.write_text("# private\nZorvath Quillon\nzq_sandbox=demo_catalog\n")
    names = _names_from(names_file)
    assert names == ["Zorvath Quillon", "zq_sandbox"]
    assert lint("Owner: zorvath quillon", names) == ["name: Zorvath Quillon"]
    assert lint("FROM zq_sandbox.sales.orders", names) == ["name: zq_sandbox"]
    assert lint("FROM demo_catalog.sales.orders", names) == []


def test_fixture_hygiene_placeholders_and_example_hosts_pass():
    ok = (
        "https://workspace.example.com/genie/rooms/00000000000000000000000000000008?o=1234567890123456 "
        "#snippet-00000000-0000-4000-8000-00000000000e https://docs.example.org/x eval-sp 0.1234567890123456"
    )
    assert lint(ok) == []


# --- the fixtures README (qa slice-000 pre-verify F-3, F-4) --------------------


def test_fixture_hygiene_readme_states_the_error_file_shape_and_points_at_the_scrubber():
    text = README.read_text()
    assert "`fail-bogus-poll.json` has no `polls` key" in text
    assert "`is_error: true`" in text
    pointer = "packages/genie-one-eval/tests/fixtures/scrub.py"
    assert pointer in text and (FIXTURES / "scrub.py").is_file()
    assert "to be built" not in text.lower()
    bad = json.loads((FIXTURES / "mcp" / "fail-bogus-poll.json").read_text())
    assert "polls" not in bad and bad["is_error"] is True
