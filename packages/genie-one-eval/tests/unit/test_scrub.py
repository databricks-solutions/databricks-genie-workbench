"""The fixture scrubber, tests/fixtures/scrub.py (validation plan "Scrubbing")."""

import importlib.util
import json
import sys
from pathlib import Path

import pytest

from .helpers import FIXTURE_DIR, fixture_names, load_fixture

_SCRUB_PATH = FIXTURE_DIR.parent / "scrub.py"
_spec = importlib.util.spec_from_file_location("g1e_fixture_scrub", _SCRUB_PATH)
scrub_mod = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = scrub_mod
_spec.loader.exec_module(scrub_mod)

RAW = {
    "question": "Who owns the revenue table?",
    "conversation_id": "01f0aa11bb22cc33dd44ee55ff667788",
    "response_id": "01f0aa11bb22cc33dd44ee55ff667799",
    "owner": "someone.real@corp.example-mail.io",
    "exchanges": [
        {
            "response": {
                "result": {
                    "structuredContent": {
                        "conversation_id": "01f0aa11bb22cc33dd44ee55ff667788",
                        "deep_link": "https://adb-9876543210987654.7.azuredatabricks.net/one/chat/threads/01f0aa11bb22cc33dd44ee55ff667788?o=9876543210987654",
                        "final_answer": (
                            "[Sales](https://dbc-1a2b3c4d-5e6f.cloud.databricks.com/genie/rooms/01f0bb11bb22cc33dd44ee55ff667700?o=987654321098765) "
                            "[Note](#snippet-3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b) "
                            "[t](https://adb-9876543210987654.7.azuredatabricks.net/explore/data/zq_sandbox/sales/orders) "
                            "notebook /Users/someone.real@corp.example-mail.io/x, asked by Zorvath Quillon. "
                            "[Ref](https://docs.example.org/page)"
                        ),
                        "workspace_id": 9876543210987654,
                    }
                }
            }
        }
    ],
}
NAMES = [("zq_sandbox", "demo_catalog"), ("Zorvath Quillon", "eval-sp")]


def test_scrub_replaces_hosts_ids_users_and_names():
    out = scrub_mod.scrub(json.loads(json.dumps(RAW)), NAMES)
    text = json.dumps(out)
    sc = out["exchanges"][0]["response"]["result"]["structuredContent"]
    assert "azuredatabricks" not in text and "cloud.databricks.com" not in text
    assert sc["deep_link"].startswith("https://workspace.example.com/one/chat/threads/")
    assert "o=1234567890123456" in sc["deep_link"] and "9876543210987654" not in text
    assert "o=987654321098765" not in text  # a 15-digit workspace ID in ?o= too
    assert sc["workspace_id"] == 1234567890123456
    # Stable fakes: the same real ID maps to the same fake everywhere, distinct IDs stay distinct.
    assert out["conversation_id"] == sc["conversation_id"] == "00000000000000000000000000000001"
    assert out["response_id"] == "00000000000000000000000000000002"
    assert "/genie/rooms/00000000000000000000000000000003" in sc["final_answer"]
    assert "#snippet-00000000-0000-4000-8000-000000000004" in sc["final_answer"]
    assert out["owner"] == "eval-sp" and "@" not in text and "/Users/eval-sp/x" in text
    assert "demo_catalog/sales/orders" in text and "zq_sandbox" not in text and "Quillon" not in text
    assert "https://docs.example.org/page" in text  # reserved documentation hosts are kept


def test_scrub_twice_changes_nothing():
    once = scrub_mod.scrub(json.loads(json.dumps(RAW)), NAMES)
    assert scrub_mod.scrub(json.loads(json.dumps(once)), NAMES) == once


def test_scrub_keeps_existing_fakes_and_numbers_new_ones_after_them():
    doc = {"a": "00000000000000000000000000000025", "b": "01f0aa11bb22cc33dd44ee55ff667788"}
    assert scrub_mod.scrub(doc) == {"a": "00000000000000000000000000000025", "b": "00000000000000000000000000000026"}


@pytest.mark.parametrize("name", fixture_names())
def test_scrub_committed_fixture_is_already_scrubbed(name, tmp_path):
    path = tmp_path / f"{name}.json"
    original = (FIXTURE_DIR / f"{name}.json").read_text()
    path.write_text(original)
    assert scrub_mod.scrub_file(path) is False
    assert path.read_text() == original
    assert scrub_mod.scrub(load_fixture(name)) == load_fixture(name)


def test_scrub_cli_check_mode_reports_and_writes_nothing(tmp_path, monkeypatch, capsys):
    dirty = tmp_path / "dirty.json"
    dirty.write_text(scrub_mod.dumps(RAW))
    names = tmp_path / "names.txt"
    names.write_text("zq_sandbox=demo_catalog\nZorvath Quillon\n")
    monkeypatch.setenv(scrub_mod.NAMES_ENV, str(names))
    assert scrub_mod.main([str(dirty), "--check"]) == 1
    assert dirty.read_text() == scrub_mod.dumps(RAW)
    assert scrub_mod.main([str(dirty)]) == 0
    assert "zq_sandbox" not in dirty.read_text()
    assert scrub_mod.main([str(dirty), "--check"]) == 0
    assert "would change" in capsys.readouterr().out


def test_scrub_names_file_format():
    assert scrub_mod.load_names(None) == []


def test_scrub_names_file_parsing(tmp_path):
    f = tmp_path / "n.txt"
    f.write_text("# comment\nab\nZorvath Quillon\nzq_sandbox = demo_catalog  # inline\n\n")
    assert scrub_mod.load_names(f) == [("Zorvath Quillon", "eval-sp"), ("zq_sandbox", "demo_catalog")]
