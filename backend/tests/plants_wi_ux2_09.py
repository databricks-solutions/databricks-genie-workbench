"""planted faults in what Run in progress and Setup read (api 1.24), one at a
time, in a throwaway copy (``mutation-checks``).

Not a test module (pytest doesn't collect it). Run from the repo root:

    .venv/bin/python -I backend/tests/plants_wi_ux2_09.py <new-empty-dir> [<python>]

The runner is plants_wi_m2_35.py's: a control before and after (both in the exit status), each
target run on its own with JUnit XML, and a target caught only when it fails on an assertion.
Each plant fails open: a clearing record of the wrong shape (a status the contract doesn't name,
a count that isn't a whole number of zero or more, a reason that isn't text, an object written
as a string) shown as what clearing did; a repeat's verdict ticked graded; another run's asks
listed; and a row the install doesn't use left out of not_used, or named for the wrong reason.
G-SHR-01 (D-RUNERR): a run's error shown with its upstream message, on either route, through any
loosened named form, or written that way by the router's start failure. api 1.25: G-SHR-08, a
clearing reason its status doesn't allow shown, or one the engine writes refused; G-SHR-07, a job
the app couldn't read named not installed, listed, or forgotten by the cache; the live list ordered
or stamped by the time grade re-writes, or by the text; a fractional repeat or negative latency.
G-SHR-11 (UPSTREAM-502): a route left outside the SDK and transport containment.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_RUNNER = Path(__file__).resolve().with_name("plants_wi_m2_35.py")
_spec = importlib.util.spec_from_file_location("plants_wi_m2_35", _RUNNER)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

S = "backend/services/genie_one_eval_results.py"
ST = "backend/services/genie_one_eval_store.py"
G = "backend/services/genie_one_eval_grants.py"
T = "backend/tests/test_wi_ux2_09_api.py"
TRANSPORT = "backend/tests/test_wi_m1_13_upstream_transport.py"
CONTROL = (T, TRANSPORT)
WRONG_SHAPE = f"{T}::test_wi_ux2_09_a_record_of_the_wrong_shape_gives_no_history"
UPSTREAM = f"{T}::test_wi_ux2_10_an_upstream_message_shows_as_its_phase_and_class_on_both_routes"
ELSE = f"{T}::test_wi_ux2_10_anything_else_shows_as_its_class_or_unrecognised"

REASONS = f"{T}::test_wi_ux2_09_every_reason_its_status_allows_is_shown"
UNREAD = f"{T}::test_wi_ux2_09_a_job_the_app_couldnt_read_leaves_its_m2_rows_unknown_never_settled"
CACHED = f"{T}::test_wi_ux2_09_the_cached_checklist_keeps_what_was_known_of_the_install"
REGRADED = f"{T}::test_wi_ux2_09_grading_never_reorders_the_list_or_restamps_an_ask"
BY_TIME = f"{T}::test_wi_ux2_09_recent_orders_by_time_not_by_the_texts_spelling"
NUMBERS = f"{T}::test_wi_ux2_09_a_row_whose_numbers_the_contract_rejects_isnt_listed"

PLANTS: list[tuple[str, str, str, str, tuple[str, ...]]] = [
    ("AC-09.1: a status the contract doesn't name shown", S,
     '    allowed = CLEARING_REASONS.get(record.get("status"), frozenset())',
     '    allowed = frozenset({None, "opted_out", *HISTORY_REASONS})',
     (WRONG_SHAPE,)),
    # G-SHR-08: each status's reasons only.
    ("G-SHR-08: any reason shown with any status", S,
     " or reason not in allowed):", "):",
     (WRONG_SHAPE,)),
    ("G-SHR-08: cleared shown with a reason", S,
     '    "cleared": frozenset({None}),', '    "cleared": frozenset({None, *HISTORY_REASONS}),',
     (WRONG_SHAPE,)),
    ("G-SHR-08: skipped shown with a not_cleared reason", S,
     '    "skipped": frozenset({"opted_out"}),', '    "skipped": frozenset({"opted_out", *HISTORY_REASONS}),',
     (WRONG_SHAPE,)),
    ("G-SHR-08: not_cleared shown without a reason", S,
     '    "not_cleared": frozenset(HISTORY_REASONS),', '    "not_cleared": frozenset({None, *HISTORY_REASONS}),',
     (WRONG_SHAPE,)),
    ("G-SHR-08: a reason the engine writes refused", S,
     '    "skipped": frozenset({"opted_out"}),', '    "skipped": frozenset(),',
     (REASONS,)),
    # G-SHR-07: an unread job is unknown, never not installed.
    ("G-SHR-07: an unknown install named not installed", G,
     'why = "m2_not_installed" if installed is False else "install_unknown"',
     'why = "m2_not_installed" if not installed else "install_unknown"',
     (UNREAD, CACHED)),
    ("G-SHR-07: a failed jobs.get read as not installed", G,
     '(%s)", type(exc).__name__)\n        return None', '(%s)", type(exc).__name__)\n        return False',
     (UNREAD,)),
    ("G-SHR-07: no client or no job read as not installed", G,
     "    if ctx.ws is None or ctx.settings.job_id is None:\n        return None",
     "    if ctx.ws is None or ctx.settings.job_id is None:\n        return False",
     (UNREAD,)),
    ("G-SHR-07: an unknown install lists its M2 rows", G,
     "            if (installed is True or not s.m2_gate)", "            if (installed is not False or not s.m2_gate)",
     (UNREAD,)),
    ("G-SHR-07: the cache forgets the install state", G,
     ("            if age >= CACHE_TTL_S:\n                _probe_in_background(settings)\n"
      "            return [g.model_copy() for g in cached[2]], cached[3], cached[1]"),
     ("            if age >= CACHE_TTL_S:\n                _probe_in_background(settings)\n"
      "            return [g.model_copy() for g in cached[2]], False, cached[1]"),
     (CACHED,)),
    # The live list.
    ("P2-1: recent ordered by the time grade re-writes", ST,
     '        f"ORDER BY asked_at DESC', '        f"ORDER BY o.created_at DESC',
     (REGRADED,)),
    ("P2-1: asked_at given as the time grade re-writes", ST,
     "{_ASKED_AT} AS asked_at", "o.created_at AS asked_at",
     (REGRADED,)),
    ("P2-1: the ask's time ordered as text", ST,
     "COALESCE(try_to_timestamp(get_json_object(o.observation, '$.asked_at')), o.created_at)",
     "COALESCE(get_json_object(o.observation, '$.asked_at'), o.created_at)",
     (BY_TIME,)),
    ("P3-4: a fractional repeat truncated and listed", S,
     'repeat=r["repeat"],\n', 'repeat=int(r["repeat"]),\n',
     (NUMBERS,)),
    ("P3-4: a negative latency listed", "backend/models.py",
     "    latency_ms: int | None = Field(ge=0)\n    asked_at: datetime  # api 1.25",
     "    latency_ms: int | None\n    asked_at: datetime  # api 1.25",
     (NUMBERS,)),
    ("AC-09.1: a count that isn't a whole number of zero or more shown", S,
     "(deleted is not None and (type(deleted) is not int or deleted < 0))",
     "(deleted is not None and False)",
     (WRONG_SHAPE,)),
    ("AC-09.1: a reason that isn't text shown", S,
     "            or not (reason is None or isinstance(reason, str)) or reason",
     "            or False or reason",
     (WRONG_SHAPE,)),
    ("AC-09.1: a record written as a string read as an object", S,
     "    return record if isinstance(record, dict) else _UNREADABLE\n",
     "    return record if isinstance(record, dict) else (_json(record) or _UNREADABLE)\n",
     (WRONG_SHAPE,)),
    ("AC-09.2: a repeat's verdict ticked graded", ST,
     "WHERE run_id = :run_id AND repeat = 0 AND {question_score()}) g ",
     "WHERE run_id = :run_id AND {question_score()}) g ",
     (f"{T}::test_wi_ux2_09_a_repeat_verdict_alone_is_not_graded",)),
    ("AC-09.2: another run's asks listed", ST,
     """WHERE o.run_id = :run_id AND {plain_ask('o')} "\n        f"ORDER BY asked_at DESC""",
     """WHERE 1 = 1 AND {plain_ask('o')} "\n        f"ORDER BY asked_at DESC""",
     (f"{T}::test_wi_ux2_09_another_runs_asks_are_never_listed",)),
    ("AC-09.6: an M2 row of an M1 install left out of not_used", G,
     "        if spec.m2_gate and installed is not True:\n", "        if False:\n",
     (f"{T}::test_wi_ux2_09_an_m1_install_does_not_use_the_m2_rows",)),
    ("G-SHR-01: RunProgress.error the stored text", S,
     '        error=shown_error(row.get("error")),\n        recent=',
     '        error=row.get("error"),\n        recent=',
     (UPSTREAM,)),
    ("G-SHR-01: RunDetail.error the stored text", S,
     '        error=shown_error(row.get("error")),\n        job_run_url=',
     '        error=row.get("error"),\n        job_run_url=',
     (UPSTREAM,)),
    ("G-SHR-01: an unnamed error keeps its message after the class", S,
     '    return f"{phase}: {cls}" if sep and _CLASS.fullmatch(cls) else f"{phase}: {UNRECOGNISED}"',
     '    return error if sep and _CLASS.fullmatch(cls) else f"{phase}: {UNRECOGNISED}"',
     (UPSTREAM, ELSE)),
    ("G-SHR-01: any word read as an exception class", S,
     '_CLASS = re.compile(r"[A-Z][A-Za-z]{0,63}")', '_CLASS = re.compile(r"[^:]+")',
     (ELSE,)),
    ("G-SHR-01: an unknown phase read as one", S,
     '    if not sep or phase not in (*ERROR_PHASES, "start"):', "    if not sep:",
     (ELSE,)),
    ("G-SHR-01: a cancel's earlier failure kept as written", S,
     "(after {_shown_failure(after)})", "(after {after})",
     (ELSE,)),
    ("G-SHR-01: any text read as the cancelling caller", S,
     'r"([A-Za-z0-9._%+@-]{1,254})', 'r"(.+?)',
     (ELSE,)),
    ("G-SHR-01: any history reason named", S,
     "rf\"genie_one_history (?:{'|'.join(HISTORY_REASONS)})\",", 'r"genie_one_history .+",',
     (ELSE,)),
    ("G-SHR-01: any mlflow step and class named", S,
     "rf\"mlflow_unavailable:(?:{'|'.join(MLFLOW_STEPS)}) {_CLASS.pattern}\",", 'r"mlflow_unavailable:.+",',
     (ELSE,)),
    ("G-SHR-01: any retest reason named", S,
     '"retest [a-z_]{1,64}",', '"retest .+",',
     (ELSE,)),
    ("G-SHR-01: any count of errored repeats named", S,
     '"all [0-9]+ repeats errored",', '"all .+ repeats errored",',
     (ELSE,)),
    ("G-SHR-01: the router's start failure writes the upstream message", "backend/routers/genie_one_eval.py",
     'f"start: {type(exc).__name__}")', 'f"start: {exc}")',
     ("backend/tests/test_wi_m1_13_genie_one_eval_router.py::test_wi_m1_13_start_run_job_failure_marks_row_failed",)),
    ("G-SHR-11: only the scope routes contained, so the SDK logs an upstream refusal", "backend/services/genie_one_eval_access.py",
     "            with contained():\n",
     "            with (contained() if \"/scopes\" in self.path else __import__('contextlib').nullcontext()):\n",
     (f"{TRANSPORT}::test_wi_m1_13_an_upstream_refusal_leaks_through_no_logger_or_stream",)),
]


if __name__ == "__main__":
    sys.exit(runner.main(PLANTS, CONTROL))
