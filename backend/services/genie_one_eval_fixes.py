"""Mark a fix applied, and plan its retest (api 1.22, uc 1.20).

The engine never applies anything: ``mark_applied`` records that a person did, with the set's
last finished run as the run its verdict compares with. ``plan_retest`` checks one or more applied
fixes and builds the ``config_json.retest`` record the router writes in the retest's row; every
refusal comes before any row or job, with the contract's status.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

from genie_one_eval.verify.retest import parse

from backend.models import Recommendation
from backend.services import genie_one_eval_question_sets as question_sets
from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_retest_plan as retest_plan
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings

NOT_FROM_TARGET = ("This fix came from a retest or a must-never-break run, so there's no run of "
                   "target questions to compare a retest with")
NOT_APPLIED = "This fix isn't marked applied yet, so there's nothing to retest"
NO_BEFORE_RUN = "This fix has no finished run of its question set before it to compare with"
NOT_PINNED = "The run before this fix pinned no evaluation dataset, so a retest can't ask the same questions"
#: NOT_PINNED's other three conditions, each in its own words.
NOT_TARGET_DATASET = ("The run before this fix pinned a must-never-break dataset, not its target questions, so a "
                      "retest can't ask the same questions")
NO_PINNED_VERSION = ("The run before this fix recorded no question set version, so a retest can't be sure to ask the "
                     "same questions")
NO_SCOPE = "The run before this fix recorded no scope, so a retest can't find the set's must-never-break questions"
OTHER_IDENTITY = "The run before this fix asked as another identity than this app asks as now"
BEFORES_DIFFER = "These fixes' runs before them differ in question set version, identity or repeats"
GUARD_NOT_PINNED = "The set's must-never-break run pinned no evaluation dataset, so it can't be asked again"
NO_FOLDER = "A retest needs the MLflow experiment folder, which this app doesn't send"
RUN_GOING = "Another run is going for this identity. Try again when it finishes."
# (the pre-walk review's 1.8, 1.9; api 1.149).
BENCHMARK_FIX_LEVER = "benchmark_fix"
BENCHMARK_FIX_NOT_MARKED = ("A benchmark fix is the benchmark author's decision: it's applied by saving the benchmark, "
                            "not marked here")
BEFORE_RUN_NOT_OF_SET = "Compare with a finished run of this fix's question set that isn't a retest"
NO_QUESTIONS = "This fix names no questions to retest"
QUESTION_NOT_IN_SET = "This fix names a question the run before it didn't ask"


class FixRefused(RuntimeError):
    """A refusal with its HTTP status (404, 409 or 422); nothing is written."""

    def __init__(self, status: int, detail: str):
        super().__init__(detail)
        self.status, self.detail = status, detail


def _set_of(settings: EvalSettings, run: dict | None) -> tuple[str, str] | None:
    """The run's question set (scope key, kind), or None for a retest or an unknown one."""
    if run is None:
        return None
    kinds = store.question_summaries(settings, [run["run_id"]]).get(run["run_id"], {}).get("kinds", set())
    return results.set_key(run, results.set_kind(run["run_id"], kinds, results.is_retest(run)))


def _a_before_run(settings: EvalSettings, run: dict | None, key: tuple[str, str] | None) -> bool:
    """A run a fix may compare with (api 1.149): finished (succeeded or partial), not a retest, and of the
    fix's set and kind."""
    return (run is not None and key is not None and run.get("status") in ("succeeded", "partial")
            and run.get("finished_at") is not None and not results.is_retest(run) and _set_of(settings, run) == key)


def mark_applied(settings: EvalSettings, rec: Recommendation, applied_by: str,
                 before_run_id: str | None = None) -> Recommendation:
    """Append for the exact recommendation the caller could read. (the pre-walk
    review's 1.8, 1.9; api 1.149): a benchmark fix is refused (409, only saving the benchmark applies it); the before
    run is the run the fix was proposed from when it's a finished run of the set, else the set's last finished run, or
    the person's ``before_run_id``, which must be such a run. Nothing is written on a refusal."""
    if rec.lever == BENCHMARK_FIX_LEVER:
        raise FixRefused(409, BENCHMARK_FIX_NOT_MARKED)
    if not rec._proposal_hash:
        raise FixRefused(409, NOT_APPLIED)
    proposed_from = store.get_run(settings, rec.run_id)
    key = _set_of(settings, proposed_from)
    # Whole milliseconds: a retest record repeats this time, and publish matches it exactly.
    now = datetime.now(UTC)
    now = now.replace(microsecond=now.microsecond // 1000 * 1000)
    if before_run_id is not None:
        chosen = store.get_run(settings, before_run_id)
        if not _a_before_run(settings, chosen, key):
            raise FixRefused(422, BEFORE_RUN_NOT_OF_SET)
        before = chosen
    elif _a_before_run(settings, proposed_from, key):
        before = proposed_from
    else:
        before = store.last_finished_run(settings, key[0], key[1], now) if key else None
    store.insert_fix_application(settings, {
        "recommendation_id": rec.recommendation_id, "applied_by": applied_by, "applied_at": now,
        "proposal_hash": rec._proposal_hash,
        "before_run_id": before["run_id"] if before else None})
    # The applied fix reads as the list shows it (its state and its source questions), through the one rule.
    return results.recommendation_views(settings, [rec], proposed_from or {},
                                        store.questions(settings, rec.run_id))[0]


def _iso(value) -> str:
    return store.as_datetime(value).isoformat()


def comparison_candidates(settings: EvalSettings, baseline: results.HistoricalRead,
                          retest_id: str) -> list[Recommendation]:
    """Recover answer impact only. Require the retest's own record, not merely a matching target."""
    applications, _, _ = baseline.unmatched
    retest, rows = store.together(
        lambda: store.run_row(settings, retest_id),
        lambda: store.compared_proposals(settings, sorted(applications)))
    if not retest or retest["status"] not in results.READY_STATUSES:
        return []
    try:
        record = parse(json.loads(retest["config_json"]))
    except (ValueError, TypeError):
        return []
    if (not record or record.target_version != baseline.baseline_version
            or retest.get("question_set_version") != baseline.baseline_version
            or any(f.before_run_id != baseline.run_id for f in record.fixes)):
        return []
    selected = {f.recommendation_id: f for f in record.fixes}
    ids = [row["recommendation_id"] for row in rows]
    if len(ids) != len(set(ids)):
        return []
    candidates = []
    for row in rows:
        key = row["recommendation_id"]
        link = selected.get(key)
        if not link or key not in applications or row["run_id"] in (baseline.run_id, retest_id):
            continue
        rec = results.recommendation_model(row, None)
        if sorted(rec.expected_effect["question_ids"]) != list(link.question_ids):
            continue
        # This also strips any direct check when the proposal did not originate on the baseline.
        compared, = results.with_fix_state(settings, [rec], baseline.unmatched)
        if (compared.applied and compared.applied.before_run_id == baseline.run_id
                and compared.applied.applied_at == link.applied_at and compared.verification
                and compared.verification.before_run_id == baseline.run_id
                and compared.verification.retest_run_id == retest_id
                and not (compared.verification.detail and compared.verification.detail.direct)):
            candidates.append(compared)
    return candidates


def plan_retest(settings: EvalSettings, recs: dict[str, Recommendation], eval_identity: str) -> tuple[dict, dict]:
    """(the retest record, the before run) for one run over the authorized recommendations, refused with
    FixRefused otherwise. ``eval_identity`` is the kind a new run records now (asking.KIND, ``group``): a before run of
    any other kind (app, eval_sp; history) is never a baseline for it, so it refuses as OTHER_IDENTITY."""
    ids = sorted(recs)
    for rec in recs.values():
        key = _set_of(settings, store.get_run(settings, rec.run_id))
        if key is None or key[1] != "target":
            raise FixRefused(409, NOT_FROM_TARGET)
    applications = store.newest_fix_applications(settings, ids)
    if any(i not in applications or not results.same_proposal(recs[i], applications[i]) for i in ids):
        raise FixRefused(409, NOT_APPLIED)
    befores = {}
    for i in ids:
        before_id = applications[i].get("before_run_id")
        before = store.get_run(settings, before_id) if before_id else None
        if before is None:
            raise FixRefused(409, NO_BEFORE_RUN)
        befores[i] = before
    #: a benchmark version's dataset is pinned too, and each condition refuses in its own words.
    pinned = {i: question_sets.pinned_dataset(settings, b) for i, b in befores.items()}
    for i, p in pinned.items():
        if p is None:
            raise FixRefused(409, NOT_PINNED)
        if p.kind != "target":
            raise FixRefused(409, NOT_TARGET_DATASET)
        if not befores[i].get("question_set_version"):
            raise FixRefused(409, NO_PINNED_VERSION)
        if not befores[i].get("scope"):
            raise FixRefused(409, NO_SCOPE)
    shapes = {(pinned[i].ref, befores[i]["question_set_version"], befores[i]["eval_identity"],
               int(befores[i]["repeats"]), results.identity_key(befores[i])) for i in ids}
    if len(shapes) != 1:
        raise FixRefused(409, BEFORES_DIFFER)
    first = befores[ids[0]]
    if first["eval_identity"] != eval_identity or results.identity_key(first) is None:
        raise FixRefused(409, OTHER_IDENTITY)
    asked: dict[str, set[str]] = {}
    fixes = []
    for i in ids:
        raw = recs[i].expected_effect.get("question_ids")
        if not (isinstance(raw, list) and raw and all(isinstance(q, str) for q in raw)):
            raise FixRefused(422, NO_QUESTIONS)
        question_ids = sorted(set(raw))
        before_id = befores[i]["run_id"]
        if before_id not in asked:
            asked[before_id] = {q["question_id"] for q in store.questions(settings, before_id)
                                if q.get("kind") == "target"}
        if any(q not in asked[before_id] for q in question_ids):
            raise FixRefused(422, QUESTION_NOT_IN_SET)
        fixes.append({"recommendation_id": i, "question_ids": question_ids,
                      "before_run_id": befores[i]["run_id"], "applied_at": _iso(applications[i]["applied_at"])})
    guard_ref = None
    guard = store.newest_guard_run(settings, question_sets.scope_key(first["scope"]))
    if guard is not None:
        dataset = question_sets.pinned_dataset(settings, guard)
        if dataset is None or dataset.kind != "must_never_break":
            raise FixRefused(409, GUARD_NOT_PINNED)
        guard_ref = dataset.ref
    record = {
        "schema_version": 1, "recommendation_ids": ids,
        "question_ids": sorted({q for f in fixes for q in f["question_ids"]}), "fixes": fixes,
        "target_version": first["question_set_version"], "must_never_break_ref": guard_ref,
    }
    return record, first


def retest_plan_view(settings: EvalSettings, recs: dict[str, Recommendation], eval_identity: str) -> dict:
    """api 1.144: what a retest of these fixes would ask, by plan_retest's own
    checks and refusals, writing nothing: the run it compares with and the must-never-break run it asks again (the one
    plan_retest pins), so the dialog never reads them from a capped list of runs."""
    record, before = plan_retest(settings, recs, eval_identity)
    guard = store.newest_guard_run(settings, question_sets.scope_key(before["scope"])) if record["must_never_break_ref"] else None
    guard_id = guard["run_id"] if guard else None
    # The engine's own planner over the record a start would write: the control and held-out sets, and
    # what the retest can claim (retest_plan.planned; one planner, never re-derived here).
    mine = retest_plan.planned(settings, record, guard_id)
    return {"recommendation_ids": record["recommendation_ids"], "question_ids": record["question_ids"],
            "before_run_id": before["run_id"], "must_never_break_run_id": guard_id,
            "control": {"count": len(mine.control_ids)}, "held_out": {"count": len(mine.held_out_ids)},
            "decisive": {"fix": mine.decisive_fix, "control": mine.decisive_control},
            "can_verdict": mine.can_verdict, "verdict_reason": mine.verdict_reason, "reachable": list(mine.reachable)}


def retest_config(record: dict) -> str:
    """The record as it goes in config_json (sorted keys, as prepare writes)."""
    return json.dumps(record, sort_keys=True)
