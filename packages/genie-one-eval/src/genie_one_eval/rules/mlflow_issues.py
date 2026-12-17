"""A run's recorded MLflow step errors, read as names and counts (api, RunDetail.mlflow_issues).

runs.config_json.mlflow_errors holds strings written by pipeline._record_mlflow_errors, each ``<step>: <rest>``. This is
the one parser of them, in the rules package (the backend's results module may import only rules, ADR-059 AD-2). It keeps
the step, the closed reason word after it (when there is one) and a trailing count (when there is one). It never returns
a message: an exception's class is recorded as a word, and that is what a reason keeps.

The known steps: grade.trace_rebuild, grade.trace_stale, grade.feedback_missing, grade.trace_owner, grade.trace_retire,
grade.evaluate, grade.recommendation, grade.map, prepare.snapshot, prepare.prompts, and prepare.judges (retired by JR-1:
nothing writes it now, but a run prepared before it still carries it). The known reasons on
grade.trace_rebuild: not_landed (the spans never reached the trace store in time, ADR-114 / B28i) and
not_in_sync:<part>[+<part>] (landed, with other evidence; the parts are the words of build.PARTS).
"""

from __future__ import annotations

KNOWN_STEPS = ("grade.trace_rebuild", "grade.trace_stale", "grade.feedback_missing", "grade.trace_owner",
               "grade.trace_retire", "grade.evaluate", "grade.recommendation", "grade.map",
               "prepare.snapshot", "prepare.prompts", "prepare.judges")
NOT_LANDED = "not_landed"
NOT_IN_SYNC = "not_in_sync"


def parse(entries: object) -> list[dict]:
    """One {step, reason, count} per recorded entry, in order. Entries that aren't strings are skipped, never guessed."""
    out: list[dict] = []
    for entry in entries if isinstance(entries, list) else []:
        if not isinstance(entry, str) or not entry.strip():
            continue
        step, _, rest = entry.partition(": ")
        step = step.strip()
        if not step:
            continue
        count = None
        head, sep, tail = rest.rpartition(": ")
        if sep and tail.strip().isdigit():
            count = int(tail.strip())
            rest = head
        elif not sep and rest.strip().isdigit():
            count = int(rest.strip())
            rest = ""
        reason = rest.strip() or None
        out.append({"step": step, "reason": reason, "count": count})
    return out
