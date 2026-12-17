"""Attempt-level support for a proposed change. A diagnosis alone is a review finding."""

from __future__ import annotations

from dataclasses import dataclass

from genie_one_eval.attribution.rules import source_substitution
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import ExpectedSource, Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.recommend.levers.grant_sql import SECURABLE
from genie_one_eval.recommend.levers.refs import kind_name, parts
from genie_one_eval.rules.sources import matches_source, ref_key
from genie_one_eval.scorers.prompts import CONTEXT_SUFFICIENCY
from genie_one_eval.scorers.sources import citation_match


@dataclass(frozen=True)
class ConfirmedPageConflict:
    """Independent adjudication of opposing definitions, for one base ask.

    Only a trusted reviewer of both definitions can supply this. The citation and row
    checks cannot make this decision. Never put the comparison text in the draft brief.
    """

    run_id: str
    question_id: str
    repeat: int
    trace_id: str
    responsible_page: str
    page_definition: str
    expected: ExpectedSource
    expected_definition: str


def supported_target(d: Diagnosis) -> bool:
    """Don't let an unsupported kind or malformed comment target fall through to a Page."""
    kind, name = kind_name(d)
    if not name.strip() or d.category == "unsupported_claim":
        return False
    table = kind in ("table", "metric_view") and parts(name, 3) is not None
    comment = table or (kind == "column" and parts(name, 4) is not None)
    if d.category in ("vague_context", "hidden_from_identity", "too_much_access"):
        return table
    if d.category == "conflicting_definitions":
        return kind == "page"
    if d.category == "missing_context":
        return d.asset_ref is None or table or kind == "page"
    if d.category == "stale_context":
        return comment or kind == "page"
    if d.category == "out_of_scope_source":
        return comment or kind == "domain"
    if d.category == "out_of_scope_agent":
        return kind in ("agent", "domain")
    return True


def missing_privilege(checks: list[Score], d: Diagnosis) -> str | None:
    """One directly observed shortfall on the base identity's asset, never inferred from a refusal."""
    kind, name = kind_name(d)
    rows = [s for s in checks if s.check_id == "source_exists" and s.repeat > 0 and s.run_id == d.run_id
            and s.question_id == d.question_id and (s.persona or "base") == d.persona]
    if (d.category != "hidden_from_identity" or d.persona != "base" or d.confidence != "exact" or not rows
            or len({s.repeat for s in rows}) != len(rows)):
        return None
    privilege = None
    for s in rows:
        if (s.turn is not None or s.grader_kind != "exact" or s.outcome != "fail"
                or s.reason != "hidden_from_identity"):
            return None
        findings = s.evidence.get("findings")
        if not isinstance(findings, list):
            return None
        hidden = [f for f in findings if isinstance(f, dict) and f.get("outcome") == "hidden_from_identity"]
        if len(hidden) != 1:
            return None
        finding = hidden[0]
        ref, missing = finding.get("ref"), finding.get("missing_privilege")
        if (finding.get("kind") != kind or not isinstance(ref, str) or ref_key(ref) != ref_key(name)
                or not isinstance(missing, str) or missing not in SECURABLE or privilege not in (None, missing)):
            return None
        privilege = missing
    return privilege


def _attempt(repeat: int, observations: list[Observation], checks: list[Score],
             required: tuple[str, ...]) -> tuple[Observation, dict[str, Score]] | None:
    """Inputs are already partitioned by run, question and asker. Reject ambiguous joins."""
    asks = [o for o in observations if o.repeat == repeat]
    if len(asks) != 1 or asks[0].turn is not None or asks[0].status != "completed":
        return None
    obs = asks[0]
    rows = [s for s in checks if s.repeat == repeat and s.check_id in required]
    by_id = {s.check_id: s for s in rows}
    if (len(rows) != len(required) or set(by_id) != set(required)
            or any(s.turn is not None or s.trace_id != obs.trace_id for s in rows)
            or any(s.check_id in ("route_match", "scope_match") and s.outcome == "fail" for s in checks)):
        return None
    exists, cited = by_id["source_exists"], by_id["citation_match"]
    if (exists.grader_kind != "exact" or exists.outcome != "pass" or cited.grader_kind != "exact"
            or cited.evidence.get("agent_tables_unknown") or cited.evidence.get("unobserved")):
        return None
    return obs, by_id


def _same_sources(cited: Score, obs: Observation, q: Question) -> bool:
    """Replay the grading diff without metadata reads, for the single table or Page pair."""
    actual = citation_match(obs, q)
    return (actual.outcome == cited.outcome and actual.reason == cited.reason
            and all(actual.evidence.get(k) == cited.evidence.get(k) for k in ("expected", "missing", "extra")))


def supports_comment(d: Diagnosis, q: Question, observations: list[Observation], checks: list[Score]) -> bool:
    """The sufficiency judge sees descriptions and rows, never instructions or Page text."""
    if len(q.expected_sources) != 1 or not q.expected_facts or d.confidence != "ai":
        return False
    kind, name = kind_name(d)
    expected = q.expected_sources[0]
    if not matches_source("table_or_metric_view", name, expected.kind, expected.ref):
        return False
    prompt = CONTEXT_SUFFICIENCY
    required = ("source_exists", "citation_match", "context_sufficiency")
    if q.reference_sql:
        required += ("rows_match",)
    failures = [s for s in checks if s.check_id == "context_sufficiency" and s.outcome == "fail"]
    for judge in failures:
        attempt = _attempt(judge.repeat, observations, checks, required)
        if (not attempt or judge.grader_kind != "ai" or judge.grader_ref != prompt.ref
                or judge.evidence.get("verdict") != "fail" or judge.evidence.get("prompt") != prompt.ref
                or judge.evidence.get("prompt_hash") != prompt.sha256):
            return False
        obs, rows = attempt
        # The judge saw descriptions *and* query rows. A failed or missing comparison
        # leaves the calculation itself in doubt, not an isolated description gap.
        if q.reference_sql and (rows["rows_match"].outcome != "pass" or rows["rows_match"].grader_kind != "exact"):
            return False
        cited = rows["citation_match"]
        matched = cited.evidence.get("matched")
        if (cited.outcome != "pass" or cited.evidence.get("extra") or not _same_sources(cited, obs, q)
                or not isinstance(matched, dict) or matched.get("kind") != expected.kind
                or matched.get("ref") != expected.ref or matched.get("resolved_kind") != kind):
            return False
    return bool(failures)


def supports_page(d: Diagnosis, q: Question, observations: list[Observation], checks: list[Score],
                  proof: ConfirmedPageConflict) -> bool:
    """Require a documented, independently confirmed substitution on the observed attempt."""
    if (len(q.expected_sources) != 1 or not proof.trace_id or not proof.page_definition.strip()
            or not proof.expected_definition.strip() or proof.expected.kind not in ("table_or_metric_view", "page")
            or proof.page_definition.strip().casefold() == proof.expected_definition.strip().casefold()
            or ref_key(proof.responsible_page) != ref_key(kind_name(d)[1])):
        return False
    expected = q.expected_sources[0]
    if not matches_source(proof.expected.kind, proof.expected.ref, expected.kind, expected.ref):
        return False
    attempt = _attempt(proof.repeat, observations, checks,
                       ("source_exists", "citation_match", "rows_match", "reference_wrong"))
    if not attempt:
        return False
    obs, rows = attempt
    cited = rows["citation_match"]
    if obs.trace_id != proof.trace_id or not {"expected", "missing", "extra"} <= cited.evidence.keys():
        return False
    pair = source_substitution(q, obs, cited)
    return pair is not None and matches_source(pair[1].kind, pair[1].ref, "page", proof.responsible_page)
