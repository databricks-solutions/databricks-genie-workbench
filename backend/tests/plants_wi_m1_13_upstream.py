"""Upstream text containment on the Genie One Eval routes and their services (the human,
The 502 leak): planted faults, one at a time, in a throwaway copy (``mutation-checks``).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_m1_13_upstream.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after (both in the exit status), each
target run on its own with JUnit XML, and a target caught only when it fails on an assertion.
Each plant puts an upstream message back where it reached a reply or a log: the 502's detail,
a traceback on the 502's warning or the start path's two warnings, the grant probe's message, the
jobs service's three fallbacks, and an unreadable question set.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

R = "backend/routers/genie_one_eval.py"
G = "backend/services/genie_one_eval_grants.py"
J = "backend/services/genie_one_eval_jobs.py"
Q = "backend/services/genie_one_eval_question_sets.py"
T = "backend/tests/test_wi_m1_13_runs_ddl_and_upstream.py"
CONTROL = (T,)
ROUTES = f"{T}::test_wi_m1_13_a_502_names_the_step_and_the_class_never_the_message"
START = f"{T}::test_wi_m1_13_a_failed_start_logs_and_answers_only_classes"
HELPER = f"{T}::test_wi_m1_13_the_upstream_helper_keeps_only_the_class"
JOBS = f"{T}::test_wi_m1_13_the_jobs_fallbacks_log_only_the_class"
QS = f"{T}::test_wi_m1_13_an_unreadable_question_set_logs_only_the_class"

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    # The detail line is also _persona_upstream's, so the validation log before it anchors this one.
    ("the 502's detail with the upstream message", R,
     ('_validation_where(exc))\n'
      '    return HTTPException(status_code=502, detail=f"{what} failed: {type(exc).__name__}")\n'),
     ('_validation_where(exc))\n'
      '    return HTTPException(status_code=502, detail=f"{what} failed: {type(exc).__name__}: {str(exc)[:300]}")\n'),
     (ROUTES, HELPER, START)),
    ("the 502's warning with a traceback", R,
     '    logger.warning("Genie One Eval: %s failed (%s%s)", what, type(exc).__name__, _validation_where(exc))\n',
     '    logger.warning("Genie One Eval: %s failed (%s%s)", what, type(exc).__name__, _validation_where(exc), exc_info=True)\n',
     (ROUTES, HELPER)),
    ("a run that can't be marked failed logged with a traceback", R,
     '            logger.warning("Could not mark run %s failed (%s)", run_id, type(mark_exc).__name__)\n',
     '            logger.warning("Could not mark run %s failed", run_id, exc_info=True)\n',
     (START,)),
    ("a job run ID that can't be recorded logged with a traceback", R,
     ("job_run_id, run_id, attempt,\n"
      "                           type(exc).__name__)\n"),
     ("job_run_id, run_id, attempt,\n"
      "                           type(exc).__name__, exc_info=True)\n"),
     (START,)),
    ("an undecided grant probe logged with its message", G,
     '        logger.info("Grant probe %s couldn\'t decide (%s)", spec.id, type(exc).__name__)\n',
     '        logger.info("Grant probe %s couldn\'t decide (%s: %s)", spec.id, type(exc).__name__, exc)\n',
     (ROUTES,)),
    ("the job's parameters unread, logged with a traceback", J,
     '        logger.warning("Could not read the job\'s parameters; sending the M1 set (%s)", type(exc).__name__)\n',
     '        logger.warning("Could not read the job\'s parameters; sending the M1 set", exc_info=True)\n',
     (JOBS,)),
    ("the workspace host unresolved, logged with a traceback", J,
     '        logger.warning("Could not resolve the workspace host for links (%s)", type(exc).__name__)\n',
     '        logger.warning("Could not resolve the workspace host for links", exc_info=True)\n',
     (JOBS,)),
    ("jobs.get_run failed, logged with a traceback", J,
     ('            logger.warning("jobs.get_run failed for job run %s; using runs.phase (%s)", job_run_id,\n'
      "                           type(exc).__name__)\n"),
     ('            logger.warning("jobs.get_run failed for job run %s; using runs.phase", job_run_id,\n'
      "                           exc_info=True)\n"),
     (JOBS,)),
    ("an unreadable question set logged with a traceback", Q,
     '        logger.warning("Could not read question set %s (%s)", ref, type(exc).__name__)\n',
     '        logger.warning("Could not read question set %s", ref, exc_info=True)\n',
     (QS,)),
]

if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
