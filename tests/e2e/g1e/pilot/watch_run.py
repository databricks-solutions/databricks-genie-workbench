"""Watch one job run, read-only: every `databricks jobs get-run` has a time bound, and a read that times out, fails,
comes back empty or holds no state is UNKNOWN, never "still running".

    watch_run.py read  <job_run_id> --profile P --out FILE [--timeout S]
    watch_run.py watch <job_run_id> --profile P --out DIR  [--timeout S] [--every S] [--give-up-after N]
                       [--when-running TASK -- CMD ...]

`read` writes one bounded read to FILE; exit 0, or 3 when the read is unknown. `watch` polls until the run is
terminal (exit 0) or N reads in a row are unknown (exit 3; the last known read goes to DIR/last-known-job-run.json, and
no timings are written from a run that wasn't seen to end). On a task's first known RUNNING read it runs CMD once.
A run's timings come only from the Jobs API's own fields (start_time, end_time, queue_duration and the phase
durations), never from this watcher's clock: the watch writes DIR/job-run.json and DIR/timings.json from the
terminal read. Workspace values stay in the arguments and DIR; stdout carries states and timings, and the CLI's
errors go to a cli-errors.log beside the output.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

TERMINAL = {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}
TIMING_FIELDS = ("start_time", "end_time", "queue_duration", "setup_duration", "execution_duration",
                 "cleanup_duration", "run_duration")
UNKNOWN_EXIT = 3


def read(job_run_id: str, profile: str, timeout: float, cli: str = "databricks",
         errors: Path | None = None) -> tuple[dict | None, str]:
    """(the run, "") for a known read; (None, why) for an unknown one. The CLI's stderr can name workspace values,
    so it goes to ``errors`` (a file beside the output), never into ``why``."""
    try:
        p = subprocess.run([cli, "jobs", "get-run", str(job_run_id), "--profile", profile, "-o", "json"],
                           capture_output=True, text=True, timeout=timeout, check=False)
    except subprocess.TimeoutExpired:
        return None, f"timed out after {timeout:g}s"
    except OSError as exc:
        return None, f"couldn't start the CLI: {type(exc).__name__}"
    if p.returncode:
        if errors is not None:
            with errors.open("a") as f:
                f.write(f"{_stamp()} exit {p.returncode}: {p.stderr.strip()}\n")
        return None, f"exit {p.returncode}"
    if not p.stdout.strip():
        return None, "empty answer"
    try:
        run = json.loads(p.stdout)
    except ValueError:
        return None, "not JSON"
    if not isinstance(run, dict) or not life_cycle(run):
        return None, "no run state in the answer"
    return run, ""


def life_cycle(run: dict) -> str | None:
    return (run.get("state") or {}).get("life_cycle_state")


def task_states(run: dict) -> dict[str, tuple]:
    return {t.get("task_key"): ((t.get("state") or {}).get("life_cycle_state"), (t.get("state") or {}).get("result_state"))
            for t in run.get("tasks") or []}


def describe(run: dict) -> str:
    return f"{life_cycle(run)} {(run.get('state') or {}).get('result_state')} {task_states(run)}"


def _utc(ms) -> str | None:
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%dT%H:%M:%SZ") if ms else None


def timings(run: dict) -> dict:
    """The run's and each task's timing fields, as the Jobs API gives them; a field it doesn't give is None."""
    def of(x: dict) -> dict:
        row = {f: x.get(f) for f in TIMING_FIELDS}
        row["start_utc"], row["end_utc"] = _utc(row["start_time"]), _utc(row["end_time"])
        return row
    return {"run": of(run), "tasks": {f"{t.get('task_key')}#{t.get('attempt_number', 0)}": of(t)
                                      for t in run.get("tasks") or []}}


def _stamp() -> str:
    return datetime.now(UTC).strftime("%H:%M:%SZ")


def watch(job_run_id: str, profile: str, out: Path, *, timeout: float, every: float, give_up_after: int,
          when_running: str | None = None, then: list[str] | None = None, cli: str = "databricks",
          sleep=time.sleep) -> int:
    out.mkdir(parents=True, exist_ok=True)
    last, unknown, fired = None, 0, False
    while True:
        run, why = read(job_run_id, profile, timeout, cli, out / "cli-errors.log")
        if run is None:
            unknown += 1
            print(f"{_stamp()} UNKNOWN ({why}); {unknown} in a row", flush=True)
            if unknown >= give_up_after:
                print(f"gave up: {unknown} unknown reads in a row; the run's state isn't known", flush=True)
                if last is not None:
                    (out / "last-known-job-run.json").write_text(json.dumps(last, indent=1))
                return UNKNOWN_EXIT
        else:
            unknown, last = 0, run
            print(f"{_stamp()} {describe(run)}", flush=True)
            if when_running and then and not fired and task_states(run).get(when_running, (None,))[0] == "RUNNING":
                fired = True
                print(f"{when_running} is running: {then[0]}", flush=True)
                subprocess.run(then, check=False)
            if life_cycle(run) in TERMINAL:
                _write(out, run)
                return 0
        sleep(every)


def _write(out: Path, run: dict) -> None:
    (out / "job-run.json").write_text(json.dumps(run, indent=1))
    t = timings(run)
    (out / "timings.json").write_text(json.dumps(t, indent=1))
    for name, row in [("run", t["run"]), *t["tasks"].items()]:
        print(f"timing {name}: start {row['start_utc']} end {row['end_utc']} queue {row['queue_duration']} ms "
              f"setup {row['setup_duration']} ms execution {row['execution_duration']} ms", flush=True)


def main(argv: list[str]) -> int:
    then: list[str] = []
    if "--" in argv:
        i = argv.index("--")
        argv, then = argv[:i], argv[i + 1:]
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("mode", choices=("read", "watch"))
    ap.add_argument("job_run_id")
    ap.add_argument("--profile", required=True)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--timeout", type=float, default=60)
    ap.add_argument("--every", type=float, default=30)
    ap.add_argument("--give-up-after", type=int, default=20)
    ap.add_argument("--when-running")
    a = ap.parse_args(argv)
    if a.mode == "read":
        run, why = read(a.job_run_id, a.profile, a.timeout, errors=a.out.with_name(a.out.name + ".cli-errors.log"))
        if run is None:
            print(f"jobs get-run: UNKNOWN ({why})")
            return UNKNOWN_EXIT
        a.out.write_text(json.dumps(run, indent=1))
        print(describe(run))
        return 0
    return watch(a.job_run_id, a.profile, a.out, timeout=a.timeout, every=a.every, give_up_after=a.give_up_after,
                 when_running=a.when_running, then=then)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
