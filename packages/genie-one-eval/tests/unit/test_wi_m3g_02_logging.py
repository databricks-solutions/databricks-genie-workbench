"""F-075 review r1 P1 (logging): the SDK and transport containment inside every reader, proven in a fresh process.

``test_wi_m3g_02_fresh_child.py`` runs the real SDK with sockets disabled and every logger at DEBUG into both
streams, over every reader (tags and usage statements, table metadata, the schema and table listings, the Genie
Agent and the dashboard), once where each read succeeds and once where each is refused. Nothing installs the
boundary at import, so only the readers' own ``diagnostics.install`` can withhold the SDK's records.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

CHILD = Path(__file__).with_name("test_wi_m3g_02_fresh_child.py")
SRC = Path(__file__).resolve().parents[2] / "src"
SECRET = "SECRET-r1-9c2e"


def _run(mode: str, tmp_path: Path) -> tuple[dict, str, str]:
    out = tmp_path / f"{mode}.json"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("PYTHON", "MLFLOW", "DATABRICKS"))}
    env.update(PYTHONPATH=str(SRC), PYTHONDONTWRITEBYTECODE="1")
    r = subprocess.run([sys.executable, str(CHILD), mode, str(out)], env=env, capture_output=True, text=True,
                       timeout=300, cwd=tmp_path)
    assert r.returncode == 0, r.stderr[-2000:].replace(SECRET, "<secret>")
    return json.loads(out.read_text()), r.stdout, r.stderr


@pytest.mark.parametrize("mode", ["ok", "refused"])
def test_wi_m3g_02_fresh_process_readers_withhold_sdk_records(tmp_path, mode):
    got, stdout, stderr = _run(mode, tmp_path)
    assert got["installed_at_import"] is False  # the control: nothing but the readers installs it
    # before the first reader call: tags, the table listing, the agent, the dashboard (and use, when ok)
    assert got["installed_at_first_call"] is True and got["calls"] >= 4
    assert "databricks.sdk" in stderr and "withheld" in stderr  # the SDK logged, and was withheld
    assert SECRET not in stdout and SECRET not in stderr
    res = got["resolution"]
    if mode == "ok":
        assert [(a["ref"], a["status"]) for a in res["assets"]] == [("agent-1", "ok"), ("main.demo.orders", "ok")]
        assert res["excluded"] == []
    else:
        assert [(a["ref"], a["status"]) for a in res["assets"]] == [("main.demo.orders", "no_metadata_access")]
        assert {e["reason"] for e in res["excluded"]} == {"tags_unreadable", "no_metadata_access"}
        assert len(res["excluded"]) == 4
