"""The run's MLflow run (MLflow practices §2 and §5).

One MLflow run per Genie One Eval run, named ``g1e-<scope>-<run_id first 8>``. ``prepare`` opens
it with its tags (the dataset pin among them) and records its ID on ``runs``. From WI-M2-24,
``grade`` resumes it to run ``mlflow.genai.evaluate`` over the recorded traces. This is the only
module the allowlist gives ``mlflow.start_run`` (MLflow practices §11); its tags, keyed by
``TagKey``, go through ``tracing/emit.py``, the one module that sets tags.

``evaluate_run``: one ``evaluate`` per run, ``data`` with ``trace`` and
``expectations`` columns, the cascade's scorers (``scorers/feedback.py``), ``model_id``, no
``predict_fn``: nothing is asked again. A row gets its ``trace_id`` only when exactly one
Feedback from this call landed on its repeat's trace with the row's outcome; a mapped row without
one is counted in ``grade.feedback_missing``. A Feedback no row took, or any MLflow failure, fails
the whole call: every row stands as the cascade wrote it, trace_id None, the error named.

The AI checks are judges (``scorers/judges.py``): given the first pass's ``requests``, a ``judge`` and
``regrade``, evaluate judges each request on its repeat's verified trace, the verdicts are read back from its
result, and ``regrade(verdicts)`` gives the rows linked and returned in place of the first pass's. When evaluate
fails as a whole, ``regrade`` gets every request unjudged (``grader_error``), so no AI row claims a verdict.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from dataclasses import dataclass

import mlflow
import mlflow.genai
import pandas as pd

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.persona import persona_key
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.feedback import (
    EVALUATION_KEY,
    FeedbackError,
    cascade_scorers,
    feedback_rows,
    prompts_used,
    row_key,
    scorer_version,
)
from genie_one_eval.scorers.judges import (
    Requests,
    feedback_fields,
    judge_feedback,
    unjudged,
    verdicts,
)
from genie_one_eval.tracing import emit
from genie_one_eval.tracing.build import in_sync, load_traces

EVALUATE_ERROR = "grade.evaluate"  # runs.config_json.mlflow_errors
FEEDBACK_MISSING = "grade.feedback_missing"
TRACE_STALE = "grade.trace_stale"  # traces left ungraded: they don't hold the evidence graded


class ParityError(Exception):
    """A Feedback landed that no row maps to: the result can't be trusted for any row."""


@dataclass(frozen=True)
class Evaluation:
    scores: list[Score]  # the input rows, trace_id set on each row that has its Feedback
    errors: list[str]  # for config_json.mlflow_errors: "grade.evaluate: <Class>", "grade.feedback_missing: <n>"


def run_name(scope: str, run_id: str) -> str:
    return conventions.run_name(scope, run_id)


def open_run(experiment_id: str, scope: str, run_id: str, tags: dict, *, dataset) -> str:
    """Create the MLflow run with its tags (TagKey keys), log the pinned evaluation dataset as its
    input (mlflow_conventions 1.3 ``run.input``, AC-WI-M2-24.6 form (a)) and return its ID. The run
    is ended at once; later tasks resume it by ID. Any failure raises: ``start_run`` ends the run
    FAILED, and prepare stops (``mlflow_unavailable:run``) with no ID recorded."""
    if dataset is None:
        raise ValueError("open_run: no pinned dataset to log as the run's input")
    with mlflow.start_run(experiment_id=experiment_id, run_name=run_name(scope, run_id)) as active:
        emit.set_run_tags(tags)
        mlflow.log_input(dataset, context=conventions.RUN_INPUT_CONTEXT)
        return active.info.run_id


def scorer_versions(scores: list[Score]) -> dict[str, str]:
    """``g1e.scorer_versions``: each check's scorer version, from the rows' ``grader_ref``; more
    than one version of a check lists each, and an unversioned row shows as ``unknown``."""
    seen: dict[str, set[str]] = {}
    for row in scores:
        try:
            version = scorer_version(row)
        except FeedbackError:
            version = "unknown"
        seen.setdefault(row.check_id, set()).add(version)
    return {check: ",".join(sorted(v)) for check, v in sorted(seen.items())}


def expectations_for(question: Question) -> dict:
    """The ``expectations`` column: the question's expectations as ``questions`` stores them, the expected tools under
    MLflow's own name, ``expected_tool_calls`` (mlflow_conventions 1.38 expectation.names)."""
    out = {k: v for k, v in question.expectations().items() if k != "schema_version" and v is not None}
    if "expected_tools" in out:
        out["expected_tool_calls"] = out.pop("expected_tools")
    return out


def landed_feedback(result, evaluation_id: str, trace_ids=()) -> dict[tuple[str, str], list[dict]]:
    """This call's Feedback by (trace_id, name). A Unity Catalog result may omit assessments
    (mlflow_conventions 1.67). If both sources carry one, they must agree on the exact decision."""
    frame = result.result_df if result is not None else None
    out: dict[tuple[str, str], list[dict]] = {}
    if frame is not None and "assessments" in frame.columns:
        for assessments in frame["assessments"]:
            for a in assessments if isinstance(assessments, list) else []:
                if not isinstance(a, dict) or "feedback" not in a or (a.get("metadata") or {}).get(EVALUATION_KEY) != evaluation_id:
                    continue
                out.setdefault((a.get("trace_id"), a.get("assessment_name")), []).append(a)
    ids = list(dict.fromkeys(trace_ids))
    stored = load_traces(ids) if ids else {}  # the engine's one trace read (MLflow allowlist)
    from_store: dict[tuple[str, str], list[dict]] = {}
    for trace_id in ids:
        trace = stored.get(trace_id)
        for assessment in (trace.info.assessments or []) if trace is not None else []:
            entry = assessment.to_dictionary()
            if "feedback" not in entry or (entry.get("metadata") or {}).get(EVALUATION_KEY) != evaluation_id:
                continue
            key = (trace_id, entry.get("assessment_name"))
            if entry.get("trace_id", trace_id) != trace_id:
                raise ParityError("stored Feedback names another trace")
            from_store.setdefault(key, []).append({**entry, "trace_id": trace_id})
    for key, entries in from_store.items():
        frame_entries = out.setdefault(key, [])
        if len(frame_entries) == len(entries) == 1 and feedback_fields(frame_entries[0]) == feedback_fields(entries[0]):
            continue  # one mirrored decision; all other duplicates stay visible to the parity check
        frame_entries.extend(entries)
    return out


def _traced(observations: list[Observation], run_id: str) -> dict[tuple[str, str, str], str]:
    """(question_id, repeat, persona) -> trace_id for each observation whose trace was built (each asker's repeat
    is its own trace, trace.one_per in mlflow_conventions 1.70); a repeat of one asker seen twice is left out (two traces
    can't both be its one)."""
    keys: dict[tuple[str, str, str], list[str | None]] = {}
    for o in observations:
        if o.run_id == run_id:
            keys.setdefault((o.question_id, str(o.repeat), persona_key(o.persona)), []).append(
                o.trace_id if o.trace_status == "ok" else None)
    return {k: ids[0] for k, ids in keys.items() if len(ids) == 1 and ids[0]}


def _check_identity(traced: dict[tuple[str, str, str], str], traces: dict, run_id: str) -> None:
    """Every trace the observations name is the trace of that repeat (trace review r1 #2): one
    trace per (question, repeat, persona), and each loaded trace's own run, question, repeat and persona tags equal
    the repeat that names it. An observation's trace_id alone isn't trusted: two repeats with the
    same outcome could swap traces. Any mismatch fails the whole call (ParityError)."""
    owners: dict[str, tuple[str, str, str]] = {}
    for key, tid in traced.items():
        if tid in owners:
            raise ParityError("one trace is named by two repeats")
        owners[tid] = key
    for tid, trace in traces.items():
        if tid not in owners:
            raise ParityError("a trace no repeat names was loaded")
        tags = trace.info.tags or {}
        question_id, repeat, persona = owners[tid]
        identity = (tags.get(conventions.RUN_ID), tags.get(conventions.QUESTION_ID), tags.get(conventions.REPEAT),
                    tags.get(conventions.PERSONA))
        if identity != (run_id, question_id, repeat, persona):
            raise ParityError("a trace's run, question, repeat or persona tags aren't the repeat that names it")


def unjudged_rows(rows: list[Score], requests: Requests | None, regrade: Callable | None, why: str) -> list[Score]:
    """The rows when evaluate gave no verdict: regraded with every request unjudged, else as they are."""
    if requests is None or not requests.asked or regrade is None:
        return rows
    try:
        return [s.model_copy(update={"trace_id": None}) for s in regrade(unjudged(requests, why))]
    except Exception:  # noqa: BLE001 -- the first pass's rows stand
        return rows


def warm_for_evaluate() -> None:
    """Import, on the calling thread, the modules evaluate's scorer threads would otherwise import lazily (S1e root cause).

    MLflow's own harness does the same before its workers start (mlflow.genai.evaluation.harness, _warmup_databricks_sdk: "Import
    databricks.sdk in the main thread to avoid import-lock deadlocks in workers"); mlflow.telemetry.client warms the same SDK
    for the same reason (_DATABRICKS_SDK_WARM_UP_MODULES). The rest are the modules MLflow's scorer telemetry and the judges'
    registry path import lazily (conventions.WARM_UP_MODULES)."""
    # The same modules as contracts.mlflow_conventions.WARM_UP_MODULES, imported by name (the reflection guard, M2-29,
    # forbids importlib here). databricks.sdk is MLflow's own warm-up; the other three are the modules its scorer telemetry
    # and the judges' registry path import lazily.
    import databricks.sdk  # noqa: F401
    import mlflow.genai.scorers.job  # noqa: F401
    import mlflow.server.jobs.utils  # noqa: F401
    import mlflow.utils.databricks_utils  # noqa: F401


def evaluate_run(*, mlflow_run_id: str | None, experiment_id: str | None, model_id: str | None,
                 questions: list[Question], observations: list[Observation], scores: list[Score],
                 llm_endpoint: str | None, requests: Requests | None = None, judge=None,
                 regrade: Callable | None = None) -> Evaluation:
    """Never raises, never asks. The Delta scores are computed first by the cascade
    (scorers.grade_question) and passed in; the exact and decision checks' Feedback is built from
    them, so parity holds by construction, and the AI checks' from their judges, whose verdicts
    the regraded rows carry. A failed evaluate leaves no row linked (trace_id None).
    No mlflow_run_id or experiment_id: Evaluation(scores, []) with no MLflow call."""
    rows = [s.model_copy(update={"trace_id": None}) for s in scores]
    if not mlflow_run_id or not experiment_id:
        return Evaluation(list(scores), [])
    evaluation_id = uuid.uuid4().hex
    judging = requests is not None and judge is not None and regrade is not None and bool(requests.asked)
    try:
        run_ids = {s.run_id for s in rows} | {o.run_id for o in observations}
        if len(run_ids) != 1:
            raise ParityError("the scores and observations aren't one run's")
        (run_id,) = run_ids
        traced = _traced(observations, run_id)
        traces = load_traces(list(traced.values()))
        _check_identity(traced, traces, run_id)
        by_id = {q.id: q for q in questions}
        # Feedback goes only on a trace that holds the evidence graded (W-08 part 2 review r1 #2):
        # any other trace is left out, so its rows get no Feedback, and the count is reported.
        graded = {(o.question_id, str(o.repeat), persona_key(o.persona)): o for o in observations if o.run_id == run_id}
        stale = {tid for key, tid in traced.items()
                 if tid in traces and not (key[0] in by_id and in_sync(traces[tid], graded[key], by_id[key[0]]))}
        traces = {tid: t for tid, t in traces.items() if tid not in stale}
        records = [{"trace": traces[tid], "expectations": expectations_for(by_id[qid])}
                   for (qid, _, _), tid in sorted(traced.items()) if tid in traces and qid in by_id]
        judged = (lambda key: judge_feedback(requests, key, judge, run_id=run_id, evaluation_id=evaluation_id)
                  ) if judging else None
        scorers = cascade_scorers(rows, run_id=run_id, evaluation_id=evaluation_id, grader_model=llm_endpoint,
                                  asked=requests.asked if judging else (), judged=judged)
        mlflow.set_experiment(experiment_id=experiment_id)
        if judging:  # The judges' prompts resolve here, before any scorer thread can ask (mlflow_conventions 1.65)
            judge.prepare(list({a.prompt.ref: a.prompt for a in requests.asked.values()}.values()))
        warm_for_evaluate()
        with mlflow.start_run(run_id=mlflow_run_id):
            emit.set_run_tags({conventions.TagKey.SCORER_VERSIONS: json.dumps(scorer_versions(rows), sort_keys=True),
                               conventions.TagKey.GRADER_MODEL: llm_endpoint or "",
                               conventions.TagKey.PROMPTS: json.dumps(prompts_used(rows), sort_keys=True)})
            result = None
            if records and scorers:
                result = mlflow.genai.evaluate(data=pd.DataFrame(records, columns=["trace", "expectations"]),
                                               scorers=scorers, model_id=model_id)
        landed = landed_feedback(result, evaluation_id, trace_ids=list(traces) if judging else ())
        if judging:
            answers = verdicts(requests, landed, traced, set(traces) if records else set())
            rows = [s.model_copy(update={"trace_id": None}) for s in regrade(answers)]
        mapped = feedback_rows(rows)
        out, used, missing = [], set(), 0
        counts: dict[tuple[str, str, str], int] = {}
        for row in mapped:
            counts[row_key(row)] = counts.get(row_key(row), 0) + 1
        mapped_ids = {id(r) for r in mapped}
        for row in rows:
            if id(row) not in mapped_ids:
                out.append(row)
                continue
            tid = traced.get((row.question_id, str(row.repeat), persona_key(row.persona)))
            got = landed.get((tid, row.check_id), []) if tid in traces else []
            value = (got[0].get("feedback") or {}).get("value") if len(got) == 1 else None
            if counts[row_key(row)] == 1 and value == row.outcome:
                out.append(row.model_copy(update={"trace_id": tid}))
                used.add((tid, row.check_id))
            else:
                out.append(row)
                missing += 1
        # The other direction: a Feedback with a value that no row took. (A scorer error carries no
        # value; its row is already counted missing.)
        valued = {k for k, v in landed.items() if any((a.get("feedback") or {}).get("value") is not None for a in v)}
        if valued - used:
            raise ParityError("a Feedback landed that no row maps to")
    except Exception as exc:  # any MLflow failure: the Delta rows stand as the cascade wrote them
        return Evaluation(unjudged_rows([s.model_copy(update={"trace_id": None}) for s in scores], requests, regrade,
                                        "evaluate failed"), [f"{EVALUATE_ERROR}: {type(exc).__name__}"])
    errors = [f"{TRACE_STALE}: {len(stale)}"] if stale else []
    return Evaluation(out, errors + ([f"{FEEDBACK_MISSING}: {missing}"] if missing else []))
