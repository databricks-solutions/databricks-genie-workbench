"""The "is the reference wrong?" check (§6.5 step 4 "Benchmark fix").

Per repeat, only when ``rows_match`` fails with answer SQL to compare, one judge picks exactly one of
``genie_one_correct``, ``reference_wrong``, ``reference_right``, ``both_right``, ``neither`` or
``none_of_these`` (``REFERENCE_WRONG``, version 3). WI-M2-09 reads only ``reference_wrong`` as a benchmark fix. The grader gets structured fields only: the question, the
answer, each cited source with its update time, the expected sources and the row-match result.
The pick is stored ``uncalibrated``, out of every measure, with the pick in the evidence; the
pick-one quick verdict replaces this grader.

No grader call, and ``not_evaluable`` with the reason, when:
- the repeat errored (``repeat_error``);
- the reference query failed (``reference_failed``, the recorded error in the evidence) or
  can't read its data (``reference_no_access``, the object in the evidence);
- the rows matched (``rows_matched``);
- the row check failed with no answer SQL (``no_answer_sql``, diagnosis 1.8);
- the row check couldn't decide (its own reason: ``no_result``, ``handoff_unread``, ...);
- there is no grader (``no_llm_endpoint``), or it gave no usable pick (``grader_error``, or the
  judge's named cause: ``no_trace``, ``prompt_registry_unavailable``, ``prompt_mismatch``);
- the item is a routing key (``routing_key``, WI-M3G-13 AC.3): the adjudication never runs on it. Its
  mismatch is a relay finding (``relay_match``, ``relay_mismatch``), see ``relay_match``.

``key_adjudication`` (WI-M3G-13 AC.2) reads a pick on a generated item: ``reference_wrong`` is a key wrong verdict,
which retires the item in the next benchmark version and opens a benchmark fix for the scope's owners. The retirement
and the fix are written by their own owners (generate/store.py, recommend/); this module only decides.
"""

from __future__ import annotations

from dataclasses import dataclass

from genie_one_eval.contracts.observation import Observation, errored_reason
from genie_one_eval.contracts.persona import persona_key
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score, judged_outcome
from genie_one_eval.scorers.ai import NO_LLM_ENDPOINT, GraderError
from genie_one_eval.scorers.context import MetadataAccessError, SlotContext
from genie_one_eval.scorers.exact import ReferenceResult, row_match
from genie_one_eval.scorers.prompts import REFERENCE_WRONG
from genie_one_eval.scorers.reference import IDENTITY

CHECK_ID = "reference_wrong"
ROWS_MATCHED = "rows_matched"
REFERENCE_FAILED = "reference_failed"
REFERENCE_NO_ACCESS = "reference_no_access"
NO_ANSWER_SQL = "no_answer_sql"
NOT_A_SOURCE = frozenset({"query_result"})  # the answer's own rows, not a source
ROUTING_KEY = "routing_key"
KEY_WRONG = "key_wrong"
KEY_WRONG_PICK = "reference_wrong"  # the pick that says the key is wrong (rules.py)
RELAY_CHECK_ID = "relay_match"
RELAY_GRADER_REF = "exact.relay_match@1"
RELAY_MISMATCH = "relay_mismatch"


@dataclass(frozen=True)
class KeyVerdict:
    """A key wrong verdict on a generated item: its retirement (``retired_as``, benchmark 1.24 retired_reasons) and
    the id and pattern the benchmark fix names. The scope and benchmark versions are the caller's."""

    item_id: str
    pattern_id: str | None
    retired_as: str = KEY_WRONG


def _score(obs: Observation, outcome: str, reason: str | None = None, **evidence) -> Score:
    return Score(
        run_id=obs.run_id,
        question_id=obs.question_id,
        repeat=obs.repeat,
        check_id=CHECK_ID,
        outcome=outcome,
        reason=reason,
        grader_kind="ai",
        grader_ref=REFERENCE_WRONG.ref,
        evidence=evidence,
    )


def _iso(at) -> str | None:
    return at.isoformat() if at is not None else None


def cited_sources(obs: Observation, ctx: SlotContext) -> list[dict]:
    """Each cited source with its update time: Unity Catalog's ``updated_at`` for a table or metric
    view, the latest ``pages`` audit change for a Page, None when it can't be read."""
    out = []
    for c in obs.citations:
        if c.kind in NOT_A_SOURCE:
            continue
        updated = None
        if c.kind == "table_or_metric_view" and ctx.metadata is not None:
            try:
                meta = ctx.metadata.table(c.ref.replace("`", "").strip())
            except MetadataAccessError:
                meta = None
            updated = meta.updated_at if meta is not None else None
        elif c.kind == "page" and ctx.page_audit is not None:
            try:
                updated = ctx.page_audit.page_changed_at(c.ref)
            except (PermissionError, OSError):
                updated = None
        out.append({"kind": c.kind, "ref": c.ref, "updated_at": _iso(updated)})
    return out


def grader_fields(question: Question, obs: Observation, rows: Score, ctx: SlotContext) -> dict:
    """The structured fields the grader gets, and nothing else."""
    return {
        "question": question.question,
        "answer": obs.final_answer or "",
        "cited_sources": cited_sources(obs, ctx),
        "expected_sources": [{"kind": s.kind, "ref": s.ref} for s in question.expected_sources],
        "row_match": {"outcome": rows.outcome, "reason": rows.reason, "evidence": rows.evidence},
    }


def _reference_problem(obs: Observation, question: Question, reference: ReferenceResult | None) -> Score | None:
    """The not-evaluable row when the reference itself can't be judged against."""
    if not question.reference_sql:
        return None  # row_match records no_reference_sql
    if reference is not None and reference.no_access:
        return _score(obs, "not_evaluable", REFERENCE_NO_ACCESS, identity=IDENTITY, object=reference.object)
    if reference is None or reference.error is not None:
        error = reference.error if reference is not None else "reference query was not run"
        return _score(obs, "not_evaluable", REFERENCE_FAILED, error=error)
    return None


def key_adjudication(score: Score, question: Question) -> KeyVerdict | None:
    """The key wrong verdict of one ``reference_wrong`` score on a generated item, or None. Only a judged pick of
    ``reference_wrong`` (JUDGE-1: an AI row with a pick, its outcome pass or fail) on an item with a generated key
    strength counts, and never on a routing key."""
    if score.check_id != CHECK_ID or score.grader_kind != "ai" or score.outcome not in ("pass", "fail"):
        return None
    if question.key_strength is None or question.key_strength == "routing":
        return None
    if score.evidence.get("pick") != KEY_WRONG_PICK:
        return None
    return KeyVerdict(item_id=question.id, pattern_id=question.pattern_id)


def key_verdicts(scores: list[Score], questions: list[Question]) -> list[KeyVerdict]:
    """The key wrong verdicts of a graded run (WI-M3G-13 AC.2): one per item whose ``reference_wrong`` pick says its key
    is wrong, each item once. The caller retires the item and opens the benchmark fix; this only decides."""
    by_id = {q.id: q for q in questions}
    out: dict[str, KeyVerdict] = {}
    for score in scores:
        question = by_id.get(score.question_id)
        verdict = key_adjudication(score, question) if question is not None else None
        if verdict is not None:
            out.setdefault(verdict.item_id, verdict)
    return list(out.values())


GENERATED_FIX = "generated_benchmark_fix"  # recommendation 1.8: the evidence item kind that carries a key wrong fix


def generated_fix_evidence(verdicts: list[KeyVerdict], *, scope_id: str, scope_version: int,
                           benchmark_version: int) -> dict[str, dict]:
    """The generated_benchmark_fix evidence of each key wrong verdict, by item_id (recommendation 1.8, benchmark 1.32):
    the scope and the benchmark version the item was graded in, the item, its pattern and ``retired_as`` key_wrong.
    The next generate's store step retires the item from this (generate.store.key_wrong_retirements)."""
    return {v.item_id: {"scope_id": scope_id, "scope_version": scope_version, "benchmark_version": benchmark_version,
                        "item_id": v.item_id, "pattern_id": v.pattern_id, "retired_as": v.retired_as}
            for v in verdicts}


def _relay(obs: Observation, outcome: str, reason: str | None = None, **evidence) -> Score:
    return Score(run_id=obs.run_id, question_id=obs.question_id, repeat=obs.repeat, check_id=RELAY_CHECK_ID,
                 outcome=outcome, reason=reason, grader_kind="exact", grader_ref=RELAY_GRADER_REF, evidence=evidence)


def relay_match(question: Question, obs: Observation, ctx: SlotContext) -> Score | None:
    """The relay check of a routing key (diagnosis 1.7): pass when Genie One's answer carries the agent's result under
    the row check's normalisation. A mismatch is ``relay_mismatch``, a finding about Genie One: no diagnosis and no
    recommendation, and the adjudication never runs on it. None for any other key."""
    if question.key_strength != "routing":
        return None
    if obs.status == "error":
        return _relay(obs, "not_evaluable", errored_reason(obs))
    reference = ctx.references.get(question.id)
    problem = _reference_problem(obs, question, reference)
    if problem is not None:
        return _relay(obs, "not_evaluable", problem.reason, **problem.evidence)
    rows = row_match(obs, question, reference)
    if rows.outcome == "pass":
        return _relay(obs, "pass")
    if rows.outcome == "fail":
        return _relay(obs, "fail", RELAY_MISMATCH, rows_match=rows.reason)
    return _relay(obs, "not_evaluable", rows.reason, rows_match=rows.reason)


def relay_run(question: Question, observations: list[Observation], ctx: SlotContext) -> list[Score]:
    """The relay check's slot: one row per repeat of a routing key, none for any other key."""
    rows = [relay_match(question, obs, ctx) for obs in sorted(observations, key=lambda o: o.repeat)]
    return [row for row in rows if row is not None]


def judge(question: Question, obs: Observation, ctx: SlotContext) -> Score:
    """The check on one repeat."""
    if question.key_strength == "routing":
        return _score(obs, "not_evaluable", ROUTING_KEY)
    if obs.status == "error":
        return _score(obs, "not_evaluable", errored_reason(obs))
    reference = ctx.references.get(question.id)
    problem = _reference_problem(obs, question, reference)
    if problem is not None:
        return problem
    rows = row_match(obs, question, reference)
    if rows.outcome == "pass":
        return _score(obs, "not_evaluable", ROWS_MATCHED)
    if rows.outcome != "fail":
        return _score(obs, "not_evaluable", rows.reason, rows_match=rows.reason)
    if rows.reason == "no_sql":
        return _score(obs, "not_evaluable", NO_ANSWER_SQL, rows_match=rows.reason)
    if not ctx.llm_endpoint or ctx.grader is None:
        return _score(obs, "not_evaluable", NO_LLM_ENDPOINT)
    prompt = REFERENCE_WRONG
    try:
        verdict = ctx.grader.grade(prompt, grader_fields(question, obs, rows, ctx), run_id=ctx.run_id,
                                   at=(obs.question_id, obs.repeat, persona_key(obs.persona)))
        if verdict.pick not in prompt.choices:
            raise GraderError("the reply doesn't pick exactly one of the choices")
    except GraderError as exc:
        return _score(obs, "not_evaluable", exc.reason, error=str(exc)[:200], prompt=prompt.ref)
    return _score(
        obs,
        judged_outcome(CHECK_ID, pick=verdict.pick),  # JUDGE-1: fail when the pick judges the key wrong, else pass
        pick=verdict.pick,
        rationale=verdict.rationale[:1000],
        rows_match=rows.reason,
        prompt=prompt.ref,
        prompt_hash=prompt.sha256,
        **({"prompt_uri": verdict.uri} if verdict.uri else {}),
    )


def reference_wrong(question: Question, observations: list[Observation], ctx: SlotContext) -> list[Score]:
    """One row per repeat (a SlotRun)."""
    return [judge(question, obs, ctx) for obs in sorted(observations, key=lambda o: o.repeat)]
