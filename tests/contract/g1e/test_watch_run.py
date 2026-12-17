"""tests/e2e/g1e/pilot/watch_run.py: every `jobs get-run` has a time bound; a read that
times out, fails, comes back empty or holds no state is unknown, never "still running"; timings come only from the
Jobs API's own fields. A fake CLI plays back one answer per read. The IDs are fictional."""

import importlib.util
import json
import sys
from pathlib import Path

import pytest

_PATH = Path(__file__).resolve().parents[2] / "e2e" / "g1e" / "pilot" / "watch_run.py"
_spec = importlib.util.spec_from_file_location("watch_run", _PATH)
w = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(w)

RUNNING = {"state": {"life_cycle_state": "RUNNING"},
           "tasks": [{"task_key": "ask", "state": {"life_cycle_state": "RUNNING"}}]}
DONE = {"state": {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"}, "start_time": 1_700_000_000_000,
        "end_time": 1_700_000_600_000, "queue_duration": 0,
        "tasks": [{"task_key": "ask", "attempt_number": 0, "state": {"life_cycle_state": "TERMINATED"},
                   "start_time": 1_700_000_010_000, "end_time": 1_700_000_300_000, "queue_duration": 4_000,
                   "setup_duration": 0, "execution_duration": 290_000}]}

_FAKE = """#!{py}
import json, sys, time
from pathlib import Path
script = Path({script!r})
answers = json.loads(script.read_text())
step = answers.pop(0) if answers else {{"kind": "empty"}}
script.write_text(json.dumps(answers))
kind = step["kind"]
if kind == "hang":
    time.sleep(30)
elif kind == "fail":
    sys.stderr.write("Error: the server said no")
    sys.exit(1)
elif kind == "json":
    print(json.dumps(step["run"]))
"""


def _cli(tmp_path, *answers) -> str:
    script = tmp_path / "answers.json"
    script.write_text(json.dumps(list(answers)))
    cli = tmp_path / "databricks"
    cli.write_text(_FAKE.format(py=sys.executable, script=str(script)))
    cli.chmod(0o755)
    return str(cli)


@pytest.mark.parametrize("answer, why", [
    ({"kind": "hang"}, "timed out after 1s"),
    ({"kind": "empty"}, "empty answer"),
    ({"kind": "fail"}, "exit 1"),
    ({"kind": "json", "run": {}}, "no run state in the answer"),
    ({"kind": "json", "run": {"state": {}, "tasks": []}}, "no run state in the answer"),
])
def test_watch_run_a_read_it_cant_trust_is_unknown(tmp_path, answer, why):
    # Only the hang row needs the 1 s bound its message names ("timed out after 1s"). The other reads answer at once,
    # but a fake CLI is a Python process, and under load its start can outlast 1 s and read as a timeout.
    timeout = 1 if answer["kind"] == "hang" else 10
    assert w.read("123", "p", timeout, _cli(tmp_path, answer)) == (None, why)


def test_watch_run_a_hung_read_is_cut_off_at_its_bound(tmp_path):
    cli = _cli(tmp_path, {"kind": "hang"})
    import time
    started = time.monotonic()
    w.read("123", "p", 3, cli)
    assert time.monotonic() - started < 10


def test_watch_run_unknown_reads_never_count_as_running_and_end_the_watch(tmp_path, capsys):
    cli = _cli(tmp_path, {"kind": "json", "run": RUNNING}, {"kind": "empty"}, {"kind": "hang"}, {"kind": "fail"})
    code = w.watch("123", "p", tmp_path / "out", timeout=1, every=0, give_up_after=3, cli=cli, sleep=lambda s: None)
    lines = capsys.readouterr().out.splitlines()
    assert code == w.UNKNOWN_EXIT
    assert [line.split(" ", 1)[1] for line in lines[1:4]] == [
        "UNKNOWN (empty answer); 1 in a row", "UNKNOWN (timed out after 1s); 2 in a row",
        "UNKNOWN (exit 1); 3 in a row"]
    assert "the run's state isn't known" in lines[4]
    assert "the server said no" not in capsys.readouterr().out + "\n".join(lines)
    assert "the server said no" in (tmp_path / "out" / "cli-errors.log").read_text()
    assert not (tmp_path / "out" / "timings.json").exists()
    assert json.loads((tmp_path / "out" / "last-known-job-run.json").read_text()) == RUNNING


def test_watch_run_a_known_read_resets_the_unknown_count(tmp_path):
    cli = _cli(tmp_path, {"kind": "empty"}, {"kind": "empty"}, {"kind": "json", "run": RUNNING}, {"kind": "empty"},
               {"kind": "empty"}, {"kind": "json", "run": DONE})
    assert w.watch("123", "p", tmp_path / "out", timeout=10, every=0, give_up_after=3, cli=cli,
                   sleep=lambda s: None) == 0


def test_watch_run_timings_are_the_jobs_apis_own_fields(tmp_path):
    cli = _cli(tmp_path, {"kind": "json", "run": RUNNING}, {"kind": "json", "run": DONE})
    out = tmp_path / "out"
    assert w.watch("123", "p", out, timeout=10, every=0, give_up_after=3, cli=cli, sleep=lambda s: None) == 0
    t = json.loads((out / "timings.json").read_text())
    assert t["run"]["start_utc"] == "2023-11-14T22:13:20Z" and t["run"]["end_utc"] == "2023-11-14T22:23:20Z"
    assert t["tasks"]["ask#0"] == {"start_time": 1_700_000_010_000, "end_time": 1_700_000_300_000,
                                   "queue_duration": 4_000, "setup_duration": 0, "execution_duration": 290_000,
                                   "cleanup_duration": None, "run_duration": None,
                                   "start_utc": "2023-11-14T22:13:30Z", "end_utc": "2023-11-14T22:18:20Z"}
    assert json.loads((out / "job-run.json").read_text()) == DONE


def test_watch_run_the_hook_runs_once_on_the_tasks_first_known_running_read(tmp_path):
    cli = _cli(tmp_path, {"kind": "empty"}, {"kind": "json", "run": RUNNING}, {"kind": "json", "run": RUNNING},
               {"kind": "json", "run": DONE})
    mark = tmp_path / "fired"
    w.watch("123", "p", tmp_path / "out", timeout=10, every=0, give_up_after=3, cli=cli, sleep=lambda s: None,
            when_running="ask", then=[sys.executable, "-c", f"open({str(mark)!r}, 'a').write('x')"])
    assert mark.read_text() == "x"
