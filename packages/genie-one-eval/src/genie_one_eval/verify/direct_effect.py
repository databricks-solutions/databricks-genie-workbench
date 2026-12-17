"""Pair an existing proposal's own failed checks, independently of the RT-1 verdict.

Only the main asking group, plain questions and complete, traced repeats are supported. The
prediction is internal; the only result a reader needs is the six fields of DirectEffect.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from dataclasses import dataclass

from genie_one_eval.attribution.rules import _comparison_target
from genie_one_eval.contracts.benchmark import LEVEL_OF_STRENGTH
from genie_one_eval.contracts.live import is_interactive
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import ExpectedSource, Question
from genie_one_eval.contracts.recommendation import (
    Prediction,
    PredictionLink,
    Recommendation,
)
from genie_one_eval.contracts.rows import rows_hash
from genie_one_eval.contracts.run import (
    BENCHMARK_KEY_FIELD,
    KIND_GROUP,
    MUST_NEVER_BREAK_SUFFIX,
    AskingGroup,
    benchmark_version_of,
    dataset_scope,
    scope_key,
)
from genie_one_eval.contracts.score import Score, combined_outcome
from genie_one_eval.generate.ported.benchmark_checks import shape_findings
from genie_one_eval.rules.contamination import excluded_questions
from genie_one_eval.rules.publication_proofs import base_group
from genie_one_eval.rules.review import compare_scalar_claim, extract_scalar_claim
from genie_one_eval.scorers import exact, exists, sources
from genie_one_eval.scorers.prompts import REFERENCE_WRONG
from genie_one_eval.scorers.reference_wrong import ROWS_MATCHED
from genie_one_eval.verify.retest import Fix


def _digest(value) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def _binding(run: dict) -> tuple[str, AskingGroup]:
    """A dataset pin and the exact group that actually asked, never an identity label alone."""
    config = json.loads(run["config_json"])
    group = base_group(config)
    pin, version, repeats = config["dataset_ref"], run["question_set_version"], run["repeats"]
    scope = (run.get("scope_id"), run.get("scope_version"), run.get("benchmark_version"))
    if (config["schema_version"] != 1 or is_interactive(config) or run["eval_identity"] != KIND_GROUP
            or not all(isinstance(v, str) and v.strip() for v in (pin, version, run["scope"], run["run_id"]))
            or pin.endswith(MUST_NEVER_BREAK_SUFFIX) or dataset_scope(pin) != scope_key(run["scope"])
            or benchmark_version_of(pin) != run.get("benchmark_version")
            or (run.get("benchmark_version") and not isinstance(config.get("contaminated"), list))
            or type(repeats) is not int or repeats < 1 or config.get("repeats", repeats) != repeats
            or (any(v is not None for v in scope) and not all(scope))):
        raise ValueError("unproven run binding")
    return _digest([pin, version, config.get(BENCHMARK_KEY_FIELD), scope_key(run["scope"]), scope,
                    group.group_id, group.group_name, repeats]), group


@dataclass(frozen=True)
class _Attempt:
    obs: Observation
    checks: dict[str, Score]


def _visible(q: Question, attempt: _Attempt) -> bool:
    """An observed citation is not evidence of access. Reuse the exact source check."""
    required = [{"kind": s.kind, "ref": exists._ref(s.ref)} for s in q.expected_sources if s.kind in exists.UC_KINDS]
    if not required:
        return True
    access = attempt.checks["source_exists"]
    checked = access.evidence.get("checked")
    return (access.outcome == "pass" and access.grader_kind == "exact" and access.grader_ref == exists.GRADER_REF
            and access.trace_id == attempt.obs.trace_id and not access.evidence.get("unreadable")
            and access.evidence.get("findings") == [] and isinstance(checked, list)
            and all(item in checked for item in required))


class Evidence:
    """One in-memory index per run. Unknowns invalidate the affected question, not its neighbors."""

    def __init__(self, run: dict, questions: list[Question], scores: list[Score], observations: list[Observation]):
        self.run = run
        self.binding, self.group = _binding(run)
        self.excluded, self.assets = excluded_questions(run)
        self.questions = {q.id: q for q in questions}
        self.excluded.update(q for q, n in Counter(q.id for q in questions).items() if n != 1)
        self.obs = defaultdict(dict)
        self.checks = defaultdict(lambda: defaultdict(dict))
        self.traces = Counter(o.trace_id for o in observations)
        for o in observations:
            if o.persona not in (None, "base"):
                continue
            if (o.repeat in self.obs[o.question_id] or o.turn is not None or o.run_id != run["run_id"]
                    or o.status != "completed" or o.error or o.identity != self.group.group_id
                    or o.completed_at is None or not run["started_at"] <= o.asked_at <= o.completed_at
                    or (run.get("finished_at") is not None and o.completed_at > run["finished_at"])
                    or o.run_as != self.group.group_name or o.trace_status != "ok" or not (o.trace_id or "").strip()
                    or self.traces[o.trace_id] != 1):
                self.excluded.add(o.question_id)
            self.obs[o.question_id][o.repeat] = o
        for s in scores:
            if s.persona not in (None, "base"):
                continue
            checks = self.checks[s.question_id][s.repeat]
            if s.check_id in checks or s.turn is not None or s.run_id != run["run_id"]:
                self.excluded.add(s.question_id)
            checks[s.check_id] = s

    def attempts(self, qid: str, check: str) -> list[_Attempt]:
        q, obs, checks = self.questions[qid], self.obs[qid], self.checks[qid]
        if (qid in self.excluded or q.turns or q.memory_scenario or q.holdout or q.expect not in (None, "answer")
                or (q.key_strength and LEVEL_OF_STRENGTH.get(q.key_strength) not in ("certified", "defined"))
                or len(obs) != self.run["repeats"] or set(checks) != {0, *obs}):
            return []
        attempts = [_Attempt(obs[i], checks[i]) for i in range(1, len(obs) + 1)]
        rows = [a.checks[check] for a in attempts]
        combined = checks[0][check]
        if (combined.grader_kind != "exact" or combined.outcome != combined_outcome(s.outcome for s in rows)
                or combined.evidence.get("outcomes") != {str(s.repeat): s.outcome for s in rows}
                or any(s.outcome not in ("pass", "fail") or s.grader_kind != "exact"
                       or s.grader_ref != combined.grader_ref or s.trace_id != a.obs.trace_id or not _visible(q, a)
                       for s, a in zip(rows, attempts))):
            return []
        return attempts


def _claim(q: Question, obs: Observation) -> tuple[str, exact.ParsedNumber] | None:
    """Use the shared pure scalar claim grammar on a *whole* scalar response only."""
    return extract_scalar_claim(q.question, obs, handoff_agent_only=True)


def _calculation(q: Question, attempt: _Attempt, target: str, prior: _Attempt | None = None) -> bool | None:
    """False means the linked miss persists. None means we could not check both parts."""
    obs, checks = attempt.obs, attempt.checks
    rows, review = checks["rows_match"], checks["reference_wrong"]
    if (not q.reference_sql or not exact.is_read_only(q.reference_sql) or shape_findings(q.reference_sql)
            or rows.grader_ref != exact.GRADER_REF
            or review.grader_kind != "ai" or review.grader_ref != REFERENCE_WRONG.ref
            or not obs.handoff or len(obs.result) != 1
            or len(obs.query_items) != 1 or exact._handoff_reason(obs)
            or exact.RESULT_SET_INCOMPLETE in (obs.path_reasons or [])
            or target != f"agent:{obs.handoff.agent_id}"
            or {c.ref for c in obs.citations if c.kind == "agent"} != {obs.handoff.agent_id}):
        return None
    item, result = obs.query_items[0], obs.result[0]
    if (item.source != "handoff" or item.item_id != exact.HANDOFF_ITEM_ID or result.item_id != item.item_id
            or item.statement_id != obs.handoff.statement_id or item.sql != obs.handoff.sql
            or not item.sql.strip() or not exact.shown_complete(result)
            or result.row_count != 1 or len(result.columns) != 1
            or result.rows_hash != rows_hash([c.model_dump() for c in result.columns], result.rows_sample)):
        return None
    claim = _claim(q, obs)
    original = _claim(q, prior.obs) if prior else claim
    if claim is None or original is None or claim[0] != original[0] or claim[1].unit != original[1].unit:
        return None
    matches = compare_scalar_claim(claim[1], result.rows_sample[0][0])
    if matches is None:
        return None  # Plausibly rounded or non-numeric. Neither confirm the exact figure nor call it wrong.
    if rows.outcome == "fail":
        # Reuse the diagnosis rule, including conflicts with the saved facts or expected answer.
        if (not matches or item.sql.strip() == q.reference_sql.strip()
                or rows.reason != "rows_differ" or review.trace_id != obs.trace_id
                or review.evidence.get("prompt") != REFERENCE_WRONG.ref
                or review.evidence.get("prompt_hash") != REFERENCE_WRONG.sha256
                or review.evidence.get("rows_match") != rows.reason
                or _comparison_target(q, [checks], {obs.repeat: obs}) != target
                or (prior and item.sql != prior.obs.handoff.sql)):
            return None
        return False
    if (not prior or item.sql.strip() != q.reference_sql.strip() or rows.reason is not None
            or rows.evidence.get("item_id") != item.item_id or rows.evidence.get("compared") != "rows"
            or rows.evidence.get("columns") != [{"reference": 0, "answer": 0}]
            or review.outcome != "not_evaluable" or review.reason != ROWS_MATCHED
            or "pick" in review.evidence or review.trace_id not in (None, obs.trace_id)):
        return None
    if matches and (q.expected_facts or q.expected_answer) and checks["correctness"].outcome != "pass":
        return None
    if matches and any(checks[k].outcome == "fail" for k in ("correctness", "facts_match", "groundedness") if k in checks):
        return None
    return matches


def _citation(q: Question, attempt: _Attempt, requirement: str) -> bool | None:
    """Recheck the specific requirement, not the all-sources pass bit."""
    row = attempt.checks["citation_match"]
    if any(s.kind not in exists.UC_KINDS for s in q.expected_sources):
        return None
    observed = sources.citation_match(attempt.obs, q)
    if (row.grader_ref != observed.grader_ref or row.outcome != observed.outcome or row.reason != observed.reason
            or row.evidence.get("agent_tables_unknown") or row.evidence.get("unobserved")
            or any(row.evidence.get(k) != observed.evidence[k] for k in ("expected", "missing", "extra", "unobserved"))):
        return None
    wanted, = [pair for pair in row.evidence["expected"] if _digest(pair) == requirement]
    return wanted not in row.evidence["missing"]


def _expectation(q: Question) -> str:
    return _digest([q.id, q.question, q.persona, q.expectations()])


def _link(rec: Recommendation, q: Question, attempt: _Attempt, requirement: str | None) -> PredictionLink:
    obs, checks = attempt.obs, attempt.checks
    check = "citation_match" if requirement else "rows_match"
    # Leave out mutable joins (path, missing sources, cost/audit and gateway annotations).
    observation = obs.model_dump(mode="json", include={
        "run_id", "question_id", "repeat", "identity", "run_as", "trace_id", "conversation_id", "response_id",
        "asked_at", "completed_at", "target", "query_items", "result", "handoff", "final_answer", "citations",
    })
    names = (check, "source_exists") if requirement else (
        check, "reference_wrong", "facts_match", "correctness", "source_exists")
    scores = [checks[k].model_dump(mode="json", exclude={"persona"}) for k in names if k in checks]
    return PredictionLink(
        question_id=q.id, repeat=obs.repeat, check_id=check, grader_ref=checks[check].grader_ref,
        expectation_hash=_expectation(q),
        evidence_hash=_digest([rec.recommendation_id, rec.target_ref, rec.action, rec.owner_ref, rec.proposed_content,
                               "base", observation, scores, requirement]),
        **({"requirement_hash": requirement} if requirement else {}),
    )


def _prediction(rec: Recommendation, evidence: Evidence, requirement: str | None = None) -> Prediction | None:
    qids = rec.expected_effect.question_ids
    if (rec.run_id != evidence.run["run_id"] or not qids or len(qids) != len(set(qids))
            or sorted(qids) != sorted(rec.evidence.question_ids) or rec.target_ref in evidence.assets):
        return None
    if requirement:
        if (rec.category != "conflicting_definitions" or rec.evidence.step != 2 or rec.lever != "page"
                or rec.action != "consolidate_pages" or not rec.target_ref.startswith("page:") or rec.owner_role != "curator"):
            return None
    elif (rec.category != "wrong_query_in_agent" or rec.evidence.step != 4 or rec.confidence != "Likely"
          or rec.lever != "auto_optimize_seeds" or rec.action != "seed_benchmark" or rec.owner_role != "agent_author"):
        return None
    links = []
    for qid in sorted(qids):
        q = evidence.questions[qid]
        attempts = evidence.attempts(qid, "citation_match" if requirement else "rows_match")
        if not attempts:
            return None
        for a in attempts:
            reading = _citation(q, a, requirement) if requirement else _calculation(q, a, rec.target_ref)
            if reading is not False:
                return None
            links.append(_link(rec, q, a, requirement))
    return Prediction(schema_version=1, kind="required_citation" if requirement else "agent_calculation",
                      binding=evidence.binding, links=links)


def with_predictions(recommendations: list[Recommendation], run: dict, questions: list[Question],
                     scores: list[Score], observations: list[Observation]) -> list[Recommendation]:
    """Grade's pure enrichment. Never add, reroute or authorize an action."""
    result = []
    try:
        evidence = Evidence(run, questions, scores, observations)
    except (KeyError, TypeError, ValueError):
        evidence = None
    for rec in recommendations:
        try:
            prediction = _prediction(rec, evidence) if evidence else None
        except (KeyError, TypeError, ValueError, ArithmeticError):
            prediction = None
        effect = rec.expected_effect.model_copy(update={"prediction": prediction})
        result.append(rec.model_copy(update={"expected_effect": effect}))
    return result


def citation_prediction(rec: Recommendation, run: dict, questions: list[Question], scores: list[Score],
                        observations: list[Observation], *, required: ExpectedSource) -> Prediction | None:
    """For synthetic pairs only. Grade never infers a change or a prediction from an omission."""
    try:
        return _prediction(rec, Evidence(run, questions, scores, observations), _digest([required.kind, required.ref]))
    except (KeyError, TypeError, ValueError):
        return None


def _paired(rec: Recommendation, before: Evidence, now: Evidence, qid: str, links: list[PredictionLink]) -> bool | None:
    q = now.questions[qid]
    check = links[0].check_id
    old, new = before.attempts(qid, check), now.attempts(qid, check)
    if not new or rec.target_ref in now.assets:
        return None
    outcomes = []
    for a, b, link in zip(old, new, links, strict=True):
        if (b.obs.trace_id in before.traces or b.obs.target != a.obs.target
                or link.grader_ref != b.checks[check].grader_ref
                or link.expectation_hash != _expectation(q)):
            return None
        observed = (_citation(q, b, link.requirement_hash) if link.requirement_hash
                    else _calculation(q, b, rec.target_ref, a))
        if observed is None:
            return None
        outcomes.append("pass" if observed else "fail")
    return combined_outcome(outcomes) == "pass"


def compare(rec: Recommendation, fix: Fix, before: Evidence | None, now: Evidence | None) -> dict:
    """Publish counts only. With no comparable baseline misses both counts stay unknown."""
    prediction = rec.expected_effect.prediction
    result = {"schema_version": 1, "kind": prediction.kind, "recovered": None, "still_missing": None,
              "excluded": len(fix.question_ids), "reason": "unavailable"}
    if before is None or now is None:
        return result
    try:
        if (rec.recommendation_id != fix.recommendation_id or rec.run_id != fix.before_run_id
                or before.run["run_id"] != fix.before_run_id or now.run["run_id"] == fix.before_run_id
                or before.binding != prediction.binding or now.binding != prediction.binding
                or not before.run["finished_at"] <= fix.applied_at < now.run["started_at"]
                or sorted(rec.expected_effect.question_ids) != sorted(fix.question_ids)):
            return {**result, "reason": "incomparable"}
        # A partial write, replaced trace or regrade cannot silently supply a new baseline.
        if _prediction(rec, before, prediction.links[0].requirement_hash) != prediction:
            return result
    except (KeyError, TypeError, ValueError, ArithmeticError):
        return result
    by_question = defaultdict(list)
    for link in prediction.links:
        by_question[link.question_id].append(link)
    paired = []
    for qid, links in by_question.items():
        try:
            recovered = _paired(rec, before, now, qid, links)
        except (KeyError, TypeError, ValueError, ArithmeticError):
            continue
        if recovered is not None:
            paired.append(recovered)
    if paired:
        excluded = len(fix.question_ids) - len(paired)
        result.update(recovered=sum(paired), still_missing=len(paired) - sum(paired), excluded=excluded,
                      reason="incomplete" if excluded else None)
    return result
