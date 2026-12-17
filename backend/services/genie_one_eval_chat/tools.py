"""The Chat agent's tools (Chat 2, and H2's run_results): read-only views of runs, their results per question, their
fixes and what changed.

Each calls one public reader of the eval core, the one Screens' routes call (``genie_one_eval_results``), so
redaction (F-104) and every rule of the read apply to what the agent's LLM is shown. None writes: marking a fix
applied and retesting it are the panel's buttons on the REST routes (the human's D2). Failures follow the router's
rule: the unknown is ``not_found``, and an upstream failure names its class only, never its message.
"""

from __future__ import annotations

import logging
import uuid
from typing import Any, Callable

from genie_one_eval.rules.citations import names_a_source

from backend.services import genie_one_eval_redaction as redaction
from backend.services import genie_one_eval_results as results
from backend.services.genie_one_eval_chat import quoted
from backend.services.genie_one_eval_settings import load_settings

logger = logging.getLogger(__name__)

MAX_RUNS = 20
CONTENT_CHARS = 1500   # of a fix's proposed content shown to the LLM; the panel shows all of it
EVIDENCE_ITEMS = 5
MAX_QUESTIONS = 50     # of a run's questions shown to the LLM at once; ask for one by question_id for the rest
MAX_DETAILED = 10      # CW9: questions whose answers and sources lists are read too (one read each)
ANSWER_CHARS = 1500    # of Genie One's answer text shown to the LLM

_RUN_ID = {"type": "string", "description": "A run's run_id, as list_runs gives it."}

TOOL_DEFINITIONS: list[dict] = [
    {"type": "function", "function": {
        "name": "list_runs",
        "description": "The newest evaluation runs, newest first: each run's question set, status, times, its "
                       "headline (right of evaluable, of total), fixes waiting by owner, and whether it retests fixes.",
        "parameters": {"type": "object", "properties": {
            "limit": {"type": "integer", "minimum": 1, "maximum": MAX_RUNS, "description": "How many (default 10)."},
        }},
    }},
    {"type": "function", "function": {
        "name": "run_fixes",
        "description": "A run's proposed fixes, grouped by owner, then lever: what to change, where, the evidence, "
                       "the expected effect, the confidence and each fix's state. Benchmark fixes (the answer key "
                       "looked wrong) come apart and are read only.",
        "parameters": {"type": "object", "properties": {"run_id": _RUN_ID}, "required": ["run_id"]},
    }},
    {"type": "function", "function": {
        "name": "run_results",
        "description": "A run's results per question, as Screens shows them: each question's checks (rows_match is "
                       "whether the answer was right; citation_match whether it cited the expected sources) and the "
                       "sources Genie One cited. Redacted questions show only their ID. Every verdict is the base one "
                       "(the evaluation identity's own asks); a run that also asked as personas names them.",
        "parameters": {"type": "object", "properties": {
            "run_id": _RUN_ID,
            "question_id": {"type": "string", "description": "One question only; omit for all (the first 50)."},
        }, "required": ["run_id"]},
    }},
    {"type": "function", "function": {
        "name": "run_changes",
        "description": "What changed in a run against its set's baseline, or against another run: the questions "
                       "improved, regressed and unchanged among those evaluable in both, or why they can't be compared.",
        "parameters": {"type": "object", "properties": {
            "run_id": _RUN_ID,
            "with_run_id": {"type": "string", "description": "Another run to compare with; omit for the baseline."},
        }, "required": ["run_id"]},
    }},
]


class _Refusal(Exception):
    def __init__(self, error: str, message: str):
        self.out = {"error": error, "message": message}


def _run_id(value: Any) -> str:
    try:
        return str(uuid.UUID(str(value)))
    except (ValueError, TypeError, AttributeError):
        raise _Refusal("bad_run_id", "That isn't a run's ID; list_runs gives them.") from None


def _accepts_kwarg(fn: Callable, name: str) -> bool:
    import inspect
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False
    return name in params or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())


def _read(what: str, fn: Callable, *args, **kwargs):
    settings = load_settings()
    if not (settings.catalog and settings.schema):
        raise _Refusal("not_configured", "Genie One Eval isn't set up in this workspace yet.")
    try:
        out = fn(settings, *args, **kwargs)
    except Exception as exc:  # noqa: BLE001 - the class only, as the router reports it
        logger.warning("Genie One Eval chat: %s failed (%s)", what, type(exc).__name__)
        raise _Refusal("upstream", f"{what} failed: {type(exc).__name__}") from None
    if out is None:
        raise _Refusal("not_found", "No such run.")
    return out


def _redactor(run_id: str, viewer):
    """Lane M16's finding: this read's one redaction, the routes' own (``genie_one_eval_redaction.Redactor``), with the
    chat's caller as viewer. No viewer is a non-owner. A failed owner check refuses the read (fail closed), as the
    routes answer it."""
    try:
        return redaction.Redactor(load_settings(), run_id, viewer)
    except Exception as exc:  # noqa: BLE001 - the class only, as the router reports it
        logger.warning("Genie One Eval chat: checking who owns the run failed (%s)", type(exc).__name__)
        raise _Refusal("upstream", f"Checking who owns the run failed: {type(exc).__name__}") from None


def _evidence(rec) -> list[str]:
    items = (rec.evidence or {}).get("items") if isinstance(rec.evidence, dict) else None
    texts = [i.get("detail") for i in items or [] if isinstance(i, dict)]
    return [t for t in texts if isinstance(t, str) and t.strip()][:EVIDENCE_ITEMS]


def _content(rec) -> dict:
    content = rec.proposed_content or ""
    if len(content) <= CONTENT_CHARS:
        return {"proposed_content": content}
    return {"proposed_content": content[:CONTENT_CHARS] + "…", "proposed_content_cut": True}


def _fix(rec, names: dict[str, str]) -> dict:
    out = {"fix_id": rec.recommendation_id, "action": rec.action, "target": names.get(rec.target_ref, rec.target_ref),
           "confidence": rec.confidence, "state": rec.fix_state, **_content(rec),
           "evidence": _evidence(rec), "expected_effect": rec.expected_effect}
    v = rec.verification
    if v and v.result == rec.fix_state and rec.target_ref != redaction.WITHHELD_ARTIFACT:
        out["answer_impact"] = {"result": v.result, "improved": v.improved, "regressed": v.regressed,
                                "protection": v.must_never_break, "broken": len(v.must_never_break_breaks)}
        if v.detail and v.detail.direct:
            out["direct_check"] = v.detail.direct.model_dump()
    return out


def visible_fixes(run_id: str, viewer, *, include_review: bool = False):
    """Use the same view when reading a suggestion and when offering its action."""
    if include_review and _accepts_kwarg(results.run_recommendations, "include_review"):
        recs = _read("Reading the fixes", results.run_recommendations, run_id, include_review=True)
    else:
        recs = _read("Reading the fixes", results.run_recommendations, run_id)
    # The route's rule: a fix for a question redacted for the caller is withheld, read from the run's redactions.
    redactor = _redactor(run_id, viewer)
    detail = None if redactor.unredacted else _read("Reading the run", results.run_detail, run_id)
    return redactor.recommendations(recs, detail)


def _review_payload(review) -> dict | None:
    """Task 6: structured review state & closed reason codes only. Never raw judge rationales."""
    if review is None:
        return None
    return {
        "state": review.state,
        "clean_confirmed": review.clean_confirmed,
        "question_count": review.question_count,
        "incomplete_count": review.incomplete_count,
        "holdout_present": review.holdout_present,
        "items": [
            {
                "question_id": item.question_id,
                "primary": item.primary,
                "reasons": [
                    {
                        "direction": r.direction,
                        "code": r.code,
                        **({"check_id": r.check_id} if r.check_id is not None else {}),
                        **({"asker_ref": r.asker_ref} if r.asker_ref is not None else {}),
                        **({"repeat": r.repeat} if r.repeat is not None else {}),
                        **({"turn": r.turn} if r.turn is not None else {}),
                        **({"answer_passed": r.answer_passed} if r.answer_passed is not None else {}),
                    }
                    for r in item.reasons
                ],
            }
            for item in review.items
        ],
    }


def _run_fixes(args: dict, viewer=None) -> dict:
    run_id = _run_id(args.get("run_id"))
    recs = visible_fixes(run_id, viewer, include_review=True)
    names = dict(recs.agent_names or {})
    owners, bench = [], []
    for group in recs.groups:
        levers = []
        for lever in group.levers:
            shown = []
            for rec in lever.recommendations:
                if rec.lever == "benchmark_fix":
                    bench.append({"action": rec.action, "proposed_content": rec.proposed_content, "read_only": True})
                else:
                    shown.append(_fix(rec, names))
            if shown:
                levers.append({"lever": lever.lever, "fixes": shown})
        if levers:
            owners.append({"owner_role": group.owner_role, "owner": group.owner_ref, "levers": levers})
    out: dict[str, Any] = {
        "run_id": recs.run_id,
        "status": recs.status,
        "ready": recs.ready,
        "owners": owners,
        "benchmark_fixes": bench,
    }
    review = _review_payload(getattr(recs, "review", None))
    if review is not None:
        out["review"] = review
    return out


def _cited(question) -> list[dict]:
    """The sources Genie One cited across the question's repeats, once each, in order: only citations whose kind names
    a source (``names_a_source``, the one rule; the panel's namesASource is its port)."""
    out, seen = [], set()
    for repeat in question.repeats:
        for c in repeat.citations:
            if names_a_source(c.kind) and (c.kind, c.ref) not in seen:
                seen.add((c.kind, c.ref))
                out.append({"kind": c.kind, "label": c.label, "ref": c.ref})
    return out


def _result(question) -> dict:
    if question.redaction is not None:  # F-104: the question cites an asset the caller can't read
        return {"question_id": question.question_id, "redacted": question.redaction.reason}
    return {"question_id": question.question_id, "question": question.question, "inconsistent": question.inconsistent,
            "checks": {c.check_id: c.outcome for c in question.checks},
            "check_reasons": {c.check_id: c.reason for c in question.checks if c.reason},
            "cited": _cited(question)}


def _labels(items) -> list[str]:
    return [i.label or i.ref for i in items or []]


def _answer(text: str | None) -> dict:
    text = text or ""
    if len(text) <= ANSWER_CHARS:
        return {"answer": text}
    return {"answer": text[:ANSWER_CHARS] + "…", "answer_cut": True}


def _question_detail(run_id: str, question_id: str, viewer=None, redactor=None) -> dict:
    """CW9: a question's answers and its sources check, through the reader Screens' question view calls
    (``results.question_detail``): what Genie One answered in each ask, the cited, missing and extra sources (each
    repeat's too), the expected answer and facts as the run asked them, and whether a reference query exists. A read
    that fails says so by itself, and names only its class in the log."""
    try:
        d = results.question_detail(load_settings(), run_id, question_id)
        # Lane M16's finding: the route's one redaction (its answers, sources and ground truth go for a non-owner).
        if d is not None:
            d = (redactor or redaction.Redactor(load_settings(), run_id, viewer)).question_detail(d)
    except Exception as exc:  # noqa: BLE001 - the class only
        logger.warning("Genie One Eval chat: reading a question's answers failed (%s)", type(exc).__name__)
        return {"answers_unread": True}
    if d is None:
        return {}
    if d.redaction is not None:
        return {"redacted": d.redaction.reason}
    out: dict[str, Any] = {
        "answers": [{"repeat": r.repeat, "status": r.status, **_answer(r.final_answer)} for r in d.repeats or []],
        "has_reference_query": d.reference is not None,
    }
    if d.not_evaluable_reason:
        out["not_evaluable_reason"] = d.not_evaluable_reason
    out["answer_outcome"] = d.answer_outcome
    if d.turns:
        out["failed_turns"] = sorted(t.turn for t in d.turns if t.outcome == "fail")
    if d.review_step and d.review_step != "none":
        out["review_step"] = d.review_step
    if getattr(d, "review_findings", None):
        out["review_findings"] = [
            {
                "direction": r.direction,
                "code": r.code,
                **({"check_id": r.check_id} if r.check_id is not None else {}),
                **({"asker_ref": r.asker_ref} if r.asker_ref is not None else {}),
                **({"repeat": r.repeat} if r.repeat is not None else {}),
                **({"turn": r.turn} if r.turn is not None else {}),
                **({"answer_passed": r.answer_passed} if r.answer_passed is not None else {}),
            }
            for r in d.review_findings
        ]
    if d.ground_truth is not None:
        out["expected_answer"] = d.ground_truth.expected_answer
        out["expected_facts"] = list(d.ground_truth.expected_facts or [])
    s = d.sources
    if s is not None:
        out["sources"] = {
            "outcome": s.outcome, "answer_status": s.answer_status, "expected": _labels(s.expected),
            "cited": _labels(s.cited), "missing": _labels(s.missing), "extra": _labels(s.extra),
            "per_repeat": [{"repeat": r.repeat, "outcome": r.outcome, "cited": _labels(r.cited),
                            "missing": _labels(r.missing), "extra": _labels(r.extra)} for r in s.per_repeat or []],
        }
    return out


def _run_results(args: dict, viewer=None) -> dict:
    run_id = _run_id(args.get("run_id"))
    detail = _read("Reading the run", results.run_detail, run_id)
    # Lane M16's finding: the route's one redaction, the owner check read once for the whole read.
    redactor = _redactor(run_id, viewer)
    detail = redactor.run_detail(detail)
    questions = detail.questions
    wanted = args.get("question_id")
    if wanted not in (None, ""):
        questions = [q for q in questions if q.question_id == str(wanted)]
    shown = []
    for i, q in enumerate(questions[:MAX_QUESTIONS]):
        row = _result(q)
        if q.redaction is None and i < MAX_DETAILED:  # CW9: the answers of the first few, each its own read
            row.update(_question_detail(detail.run.run_id, q.question_id, viewer, redactor))
        shown.append(row)
    out = {"run_id": detail.run.run_id, "status": detail.run.status, "questions": shown}
    if len(questions) > MAX_DETAILED:
        out["answers_shown_for"] = MAX_DETAILED  # ask for one question by question_id for the rest's answers
    if len(questions) > MAX_QUESTIONS:
        out["more"] = len(questions) - MAX_QUESTIONS
    personas = list(getattr(detail.run, "personas", None) or [])
    if personas:
        # The checks above are base-only (run_detail's combined scores). A persona's verdict is its own and no reader
        # gives it per question yet (request n), so the agent is told who else asked, never what they got.
        out["personas"] = [{"persona": p.persona_id, "name": p.name} for p in personas]
        out["persona_results"] = "not_available"
    return out


def _run_changes(args: dict) -> dict:
    run_id = _run_id(args.get("run_id"))
    other = args.get("with_run_id")
    with_run_id = None if other in (None, "") else _run_id(other)
    changes = _read("Reading what changed", results.run_changes, run_id, with_run_id)
    s = changes.summary
    return {"run_id": changes.run_id, "with_run_id": s.with_run_id, "comparable": s.comparable, "reason": s.reason,
            "versions_differ": s.versions_differ, "evaluable_in_both": s.evaluable_in_both,
            "improved": s.improved, "regressed": s.regressed, "unchanged": s.unchanged, "delta_pts": s.delta_pts}


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    return value if isinstance(value, str) else value.isoformat()


def _list_runs(args: dict) -> dict:
    try:
        limit = int(args.get("limit") or 10)
    except (TypeError, ValueError):
        limit = 10
    limit = max(1, min(limit, MAX_RUNS))
    runs = _read("Reading runs", results.list_runs, limit)
    out = []
    for r in runs:
        h = r.headline
        out.append({"run_id": r.run_id, "set": r.question_set_name, "status": r.status,
                    "started_at": _iso(r.started_at), "finished_at": _iso(r.finished_at),
                    "right": getattr(h, "right", None), "evaluable": getattr(h, "evaluable", None),
                    "total": getattr(h, "total", None), "fixes_waiting": r.fixes_waiting,
                    "is_retest": bool(r.retest_of)})
    return {"runs": out}


_TOOLS: dict[str, Callable[[dict], dict]] = {
    "list_runs": _list_runs,
    "run_changes": _run_changes,
}
# Lane M16's finding: the reads that show a run's questions, answers or fixes take the caller, for the one redaction.
_VIEWED: dict[str, Callable[..., dict]] = {
    "run_fixes": _run_fixes,
    "run_results": _run_results,
}
_QUOTED = {"run_fixes": quoted.RUN_FIXES, "run_results": quoted.RUN_RESULTS}


def run(name: str, args: dict, viewer=None) -> dict:
    """One tool call's result for the LLM; a refusal is ``{"error", "message"}``. ``viewer``: the chat's caller
    (``genie_one_eval.scope_ownership.Viewer``), for the one redaction; none is a non-owner."""
    args = args if isinstance(args, dict) else {}
    try:
        if name in _VIEWED:
            # chat-3ac (lane M18 finding 2): Genie One's answers and a fix's content are named as quoted data.
            return quoted.label(_VIEWED[name](args, viewer), _QUOTED.get(name, ()))
        tool = _TOOLS.get(name)
        if tool is None:
            return {"error": "unknown_tool", "message": f"There's no tool {name}."}
        return tool(args)
    except _Refusal as refusal:
        return refusal.out
