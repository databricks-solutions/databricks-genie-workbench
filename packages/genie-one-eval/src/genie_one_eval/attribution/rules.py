"""Rules-based diagnosis (design §6.5, PRD-F6.1, WI-M2-09, package/diagnosis.yaml@1).

Walk the path in order: the first step with a failing check is the diagnosis. Within a step,
exact beats the AI grader, and step 2 runs Hidden, Missing, Stale, Conflicting, Vague in that
order. Across steps, a placed rows_match finding (EXACT_OVER_AI) is the cause over a placed uncalibrated AI
finding (diagnosis 1.21, JR-2 item 1): a wrong answer that also mismatches its rows is the exact cause, with its
vague context secondary (seeded_defects.yaml's vague_context seed). Other later failures stay secondary, as before.

Fail closed by allow-list. A failure places a diagnosis only through a rule in ``_RULES``, read
from a check's own rows: an exact ``fail`` with a listed reason, or an uncalibrated AI verdict
that is stated ``fail`` (or, for ``reference_wrong``, the pick ``reference_wrong``). A check or
reason the table doesn't list places nothing, and checks with no step in the contract
(``correctness``, ``recommendation``, ``earlier_conversation``) never place. An exact fail that no
rule places still holds its step: if nothing else at that step is placed, the question gets no
diagnosis (``no_rule``), never a later step's category. A question with no fail anywhere gets
none (``no_miss``), and one with no evaluable row at all is ``no_evaluable_step``.

Every exemption is listed too (review r1 #1): ``rows_match`` places step 4 only for the fail
reasons in ``ROWS_FAIL_REASONS``, and a ``consistency`` fail holds no step only for the reasons
in ``INCONSISTENCY_ONLY`` (the answer checks kept their verdicts, design §6.4), which still mark
the diagnosis ``inconsistent``. Any other exact fail reason holds its step, so it yields
``no_rule``. ``route_match``'s ``off_route`` is a finding, never a miss (1.7), and places nothing.
``source_exists``'s ``hidden_or_missing_undecided`` holds step 2 ranked as Hidden: it's Hidden or
Missing, so only a proven Hidden places above it, never a later step-2 category.

A kind the reader can't resolve (``table_or_metric_view`` with no metadata) gives a null
``asset_ref``, never a guessed kind.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime

from genie_one_eval.contracts.diagnosis import Diagnosis, SecondaryFinding
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.persona import (
    ACCESS_MISSING,
    ACCESS_READABLE,
    BASE_PERSONA,
    persona_key,
)
from genie_one_eval.contracts.question_set import Question, for_persona
from genie_one_eval.contracts.score import Score
from genie_one_eval.rules.citations import TOOL_SOURCE_KINDS
from genie_one_eval.rules.review import ROWS_FAIL_REASONS, reference_choice
from genie_one_eval.rules.sources import Source, ref_key, source_diff
from genie_one_eval.scorers.context import (
    MetadataAccessError,
    MetadataReader,
    SlotContext,
)
from genie_one_eval.scorers.exact import (
    HANDOFF_ITEM_ID,
    RESULT_SET_INCOMPLETE,
    _handoff_reason,
    shown_complete,
)
from genie_one_eval.scorers.facts import EXPECTED_VALUE_MISSING, GRADED_AFTER
from genie_one_eval.scorers.freshness import STALE_GAP
from genie_one_eval.scorers.persona import (
    ACCESS_LEAK,
    MISSING_ACCESS,
    derive,
    expected_assets,
    persona_verdict,
)
from genie_one_eval.scorers.persona import CHECK_ID as PERSONA_CHECK
from genie_one_eval.scorers.prompts import CORRECTNESS, REFERENCE_WRONG, GraderPrompt
from genie_one_eval.scorers.sources import _observed_services

NO_MISS = "no_miss"  # no check failed: not a miss
NO_EVALUABLE_STEP = "no_evaluable_step"  # every row is not evaluable (AC-WI-M2-09.5)
NO_RULE = "no_rule"  # a step failed and no rule places it (AC-WI-M2-09.5)

# Step 2's rule order (AC-WI-M2-09.2); any other category sorts by its step alone.
# diagnosis 1.26 (lane G1, FD-15): uncertified_source ranks above stale_context (a less certified source than the expected one).
STEP_2_ORDER = ("hidden_from_identity", "too_much_access", "missing_context", "uncertified_source", "stale_context",
                "conflicting_definitions",
                "vague_context", "out_of_scope_source")  # diagnosis 1.19 (lane Q26j, ADR-116 option C): out_of_scope_source last
# diagnosis 1.21 (lane FX-1, ADR-120 step 2): too_much_access follows hidden_from_identity (the access pair, ADR-116 Q3).
# diagnosis 1.19 (lane Q26j): step 3's order, the out-of-scope hand-off ahead of the wrong agent (kept secondary).
STEP_3_ORDER = ("out_of_scope_agent", "wrong_agent")
STEP_ORDER = {2: STEP_2_ORDER, 3: STEP_3_ORDER}
OWNER = {
    "hidden_from_identity": "platform_admin",
    "missing_context": "curator",
    "stale_context": "source_owner",
    "uncertified_source": "curator",  # diagnosis 1.26 (FD-15): the fix is to point Genie One at the certified source
    "conflicting_definitions": "curator",
    "vague_context": "source_owner",
    "wrong_agent": "agent_author",
    "wrong_query_in_agent": "agent_author",
    "ambiguous_repeatable": "agent_author",  # diagnosis 1.23 (RT-1, FX-1 answer 2): the agent's answer changes with nothing changed
    "benchmark_fix": "question_set_author",
    "unsupported_claim": "source_owner",
    "out_of_scope_agent": "domain_curator",  # diagnosis 1.19 (lane Q26j): the fix goes to the domain's owner (PP-1)
    "out_of_scope_source": "domain_curator",
    "too_much_access": "source_owner",  # FX-1 (ADR-120 step 2): the asset's UC owner applies the drafted REVOKE
}
# The exact checks that hold a step when they fail (diagnosis.yaml check_ids, tier exact, step set).
EXACT_STEPS = {
    "citation_match": 2,
    "defined_term_cited": 2,
    "freshness": 2,
    "consistency": 2,
    "source_exists": 2,
    "route_match": 3,
    "deprecated_cited": 2,  # 1.7 (WI-M3G-12): a fail places stale_context for the asset's owner
    "rows_match": 4,
    "facts_match": 5,
}
# Every check that has a step (diagnosis.yaml check_ids, step set, any tier). A check with no step
# (correctness, earlier_conversation, recommendation) is never an evaluable step of a question: its
# row can't make a question with no evaluable step read no_miss (qa's F-038 request, AC-WI-M2-09.5).
# diagnosis 1.7's checks that aren't in EXACT_STEPS are steps that never place: a makes_miss false check
# (source_certified, relay_match) never makes a finding.
STEPS = {**EXACT_STEPS, "persona_outcome": 2, "context_sufficiency": 2, "definition_agreement": 2, "reference_wrong": 4, "groundedness": 5,  # FX-1: persona_outcome (not in EXACT_STEPS: only its access leak places)
         "source_certified": 2, "relay_match": 3, "scope_match": 3}
# diagnosis 1.19 (lane Q26j, ADR-116 option C): makes_miss false, places_when_missed true. Its fail names the cause
# only on a question another check made a miss, and then stands for the step-2 holds the scope explains.
SCOPE_CHECK = "scope_match"
OUT_OF_SCOPE_AGENT = "out_of_scope_agent"
OUT_OF_SCOPE_SOURCE = "out_of_scope_source"
EXPLAINED_BY_SCOPE = frozenset({"citation_match", "consistency"})
UC_CITED = ("table_or_metric_view", "page")


class NotPlaced:
    """No diagnosis for the question; ``reason`` says why."""

    def __init__(self, reason: str):
        self.reason = reason

    def __repr__(self) -> str:
        return f"NotPlaced({self.reason!r})"

    def __eq__(self, other) -> bool:
        return isinstance(other, NotPlaced) and other.reason == self.reason


@dataclass(frozen=True)
class Finding:
    step: int
    category: str | None  # None: an exact fail no rule places
    check_id: str
    repeat: int
    confidence: str  # exact | ai
    asset_ref: str | None = None
    reason: str = ""
    rank: int | None = None  # a holder's place in STEP_2_ORDER; None: after every placed category of its step

    def key(self) -> tuple:
        if self.category is not None:
            steps = STEP_ORDER.get(self.step, ())
            order = steps.index(self.category) if self.category in steps else len(STEP_2_ORDER)
        else:
            order = self.rank if self.rank is not None else len(STEP_2_ORDER) + 1
        return (self.step, order, self.category is None, self.confidence != "exact", self.repeat or 1_000_000)


@dataclass
class _Facts:
    """What the rules read for one repeat."""

    question: Question
    obs: Observation | None
    rows: dict[str, Score]  # check_id -> this repeat's row
    metadata: MetadataReader | None
    # diagnosis 1.17 (lane Q26g, walk 3 L3-15), read over every repeat: whether any repeat's route_match failed
    # (off_route or route_differs), and whether any repeat cited every expected source (citation_match pass).
    off_route: bool = False
    expected_cited: bool = True
    # diagnosis 1.22 (RT-1): the question's repeats disagree on its rows (one passes, another fails), with nothing changed.
    repeats_disagree: bool = False
    comparison_target: str | None = None
    unchecked_facts: bool = False  # the calculation replaced facts saved by the reviewer


# --- asset refs ---------------------------------------------------------------------------


def _resolved(kind: str, ref: str, metadata: MetadataReader | None) -> str | None:
    """``<kind>:<ref>`` for a cited or expected asset, or None when its kind can't be shown."""
    ref = ref.replace("`", "").strip()
    if kind in ("table", "metric_view", "page", "agent", "domain", "column"):
        return f"{kind}:{ref}"
    if kind != "table_or_metric_view" or metadata is None:
        return None
    try:
        meta = metadata.table(ref)
    except MetadataAccessError:
        return None
    return f"{meta.kind}:{meta.full_name}" if meta is not None else None


def _sole_cited(f: _Facts) -> str | None:
    """A unique source can identify review context, never the cause of an unsupported claim."""
    if f.obs is None:
        return None
    sources = {(c.kind, ref_key(c.ref)) for c in f.obs.citations if c.kind in UC_CITED}
    if len(sources) != 1:
        return None
    kind, ref = sources.pop()
    return _resolved(kind, ref, f.metadata) if ref else None


def _cited_agent(f: _Facts) -> str | None:
    agents = {ref_key(c.ref) for c in (f.obs.citations if f.obs else []) if c.kind == "agent"}
    return f"agent:{agents.pop()}" if len(agents) == 1 else None


# --- the rules: (check_id, reason or None for an AI verdict) -> (step, category, builder) -----


def _hidden(f: _Facts, s: Score) -> Finding | None:
    hidden = [x for x in s.evidence.get("findings") or [] if x.get("outcome") == "hidden_from_identity"]
    if not hidden:
        return None
    if len(hidden) != 1:
        return Finding(2, "hidden_from_identity", s.check_id, s.repeat, "exact", None,
                       "Several sources were hidden; ask the data owner to check access.")
    first = hidden[0]
    asset = _resolved(first.get("kind", ""), first.get("ref", ""), f.metadata)
    lacking = first.get("missing_privilege") or "a privilege"
    return Finding(2, "hidden_from_identity", s.check_id, s.repeat, "exact", asset,
                   f"The asset {first.get('ref')} defines what the question needs, but the evaluation identity lacks {lacking} on it.")


def _missing(f: _Facts, s: Score) -> Finding | None:
    missing = [x for x in s.evidence.get("findings") or [] if x.get("outcome") == "missing_context"]
    if not missing:
        return None
    first = missing[0]
    if first.get("kind") == "key_term":
        return Finding(2, "missing_context", s.check_id, s.repeat, "exact", None,
                       f"No Page, metric view or table comment in scope defines the term {first.get('term')!r}.")
    asset = _resolved(first.get("kind", ""), first.get("ref", ""), f.metadata)
    return Finding(2, "missing_context", s.check_id, s.repeat, "exact", asset,
                   f"The expected source {first.get('ref')} doesn't exist or isn't published.")


def _meaningful_stale(entry: dict) -> bool:
    """diagnosis 1.24 (G7): a stale entry against the baseline is a change after the baseline started. One against an
    expected source is stale only when that source is newer than the cited asset by more than STALE_GAP; times one
    load apart (or unreadable) are never stale context."""
    if entry.get("against") == "baseline":
        return True
    try:
        cited = datetime.fromisoformat(entry["updated_at"])
        expected = datetime.fromisoformat(entry["expected_updated_at"])
    except (KeyError, TypeError, ValueError):
        return False
    return expected - cited > STALE_GAP


def _stale(f: _Facts, s: Score) -> Finding | None:
    stale = [e for e in (s.evidence.get("stale") or []) if _meaningful_stale(e)]
    if not stale:
        return None
    if len({(e.get("kind"), ref_key(e.get("ref") or "")) for e in stale}) != 1:
        return Finding(2, "stale_context", s.check_id, s.repeat, "exact", None,
                       "Several cited sources failed the freshness check; review their update times.")
    first = stale[0]
    asset = _resolved(first.get("kind", ""), first.get("ref", ""), f.metadata)
    if first.get("against") == "baseline":
        why = f"changed at {first.get('updated_at')}, after the baseline run started at {first.get('baseline_started_at')}"
    else:
        why = f"was updated at {first.get('updated_at')}, before the expected source {first.get('expected_ref')} ({first.get('expected_updated_at')})"
    return Finding(2, "stale_context", s.check_id, s.repeat, "exact", asset, f"The cited source {first.get('ref')} {why}.")


SOURCE_CERTIFIED = "source_certified"
NO_CERTIFIED_SOURCE = "no_certified_source"
# diagnosis 1.26 (lane G1, FD-15): a certification's authority. Certified is above defined (owner-defined, certification
# none); a deprecated or unknown certification is no authority (0), so it never makes an expected source one to point at.
AUTHORITY = {"certified": 2, "none": 1}


def _authority(status: str) -> int:
    return AUTHORITY.get(status, 0)


def _uncertified(f: _Facts, s: Score) -> Finding | None:
    """diagnosis 1.26 (FD-15): source_certified's fail as the cause when the answer cited a source less authoritative than an
    expected table or metric view (certified above defined above neither). The asset is the expected source to point Genie
    One at. Placed only on a question another check made a miss (``diagnose`` holds it back otherwise)."""
    if s.reason != NO_CERTIFIED_SOURCE:
        return None
    cited = s.evidence.get("cited_status") or []
    if any(c.get("status") == "deprecated" for c in cited):
        return None  # a deprecated cited source is deprecated_cited's cause (stale_context, its owner), never this one
    expected = [e for e in s.evidence.get("expected_status") or [] if _authority(e.get("status")) > 0]
    if not expected:
        return None
    best_cited = max((_authority(c.get("status")) for c in cited), default=0)
    top = max(expected, key=lambda e: (_authority(e.get("status")), e.get("ref", "")))
    if _authority(top.get("status")) <= best_cited:
        return None
    asset = _resolved("table_or_metric_view", top.get("ref", ""), f.metadata)
    return Finding(2, "uncertified_source", s.check_id, s.repeat, "exact", asset,
                   f"The answer cited a source less certified than the expected source {top.get('ref')}.")


def _deprecated(f: _Facts, s: Score) -> Finding | None:
    """1.7 (WI-M3G-12): a cited asset is deprecated, stale context for its owner (source_owner). The asset's
    ``<kind>:<ref>`` is shown only when its kind is known (a kind that can't be shown gives a null asset_ref)."""
    assets = (s.evidence.get("deprecated_cited") or {}).get("assets") or []
    if not assets:
        return None
    if len({ref_key(a) for a in assets}) != 1:
        return Finding(2, "stale_context", s.check_id, s.repeat, "exact", None,
                       "Several cited sources are deprecated; review which sources should replace them.")
    kind, _, ref = assets[0].partition(":")
    return Finding(2, "stale_context", s.check_id, s.repeat, "exact", _resolved(kind, ref, f.metadata),
                   f"The cited asset {ref} is deprecated.")


def _conflicting_repeats(f: _Facts, s: Score) -> Finding | None:
    # diagnosis 1.17 (L3-15): repeats that went off route, or never cited the expected source, don't disagree on a
    # definition: they missed the source or the route, and that holds step 2 unplaced (no_rule).
    if s.evidence.get("conflicting") is not True or f.off_route or not f.expected_cited:
        return None
    return Finding(2, "conflicting_definitions", s.check_id, s.repeat, "exact", None,
                   "The repeats cited different sources and gave different answers; review the sources.")


def source_substitution(question: Question, obs: Observation, s: Score) -> tuple[Source, Source] | None:
    """One missing expectation and one different citation, not proof of conflicting definitions."""
    expected = [Source(e.kind, e.ref) for e in question.expected_sources]
    assets = [e for e in expected if e.kind not in TOOL_SOURCE_KINDS]
    if (len(assets) != 1 or assets[0].kind not in UC_CITED or obs.status != "completed"
            or s.question_id != question.id or _attempt(s) != _attempt(obs) or s.trace_id not in (None, obs.trace_id)
            or s.grader_kind != "exact" or s.outcome != "fail" or s.reason != "expected_source_not_cited"):
        return None
    asset = assets[0]
    # Lineage can prove a read even in the absence of a citation. Missing lineage proves neither.
    if asset.kind == "table_or_metric_view":
        for event in obs.path or ():
            kind, _, name = (event.ref or "").partition(":")
            if event.kind == "sql_table" and kind in ("table", "view", "metric_view") and ref_key(name) == ref_key(asset.ref):
                return None
    # A separate observed tool call can be missing too, but isn't an asset or a substitute for one.
    services = _observed_services(obs) if len(expected) > 1 else None
    diff = source_diff(expected, obs.citations, services)
    substitutes = {(x.kind, ref_key(x.ref)) for x in diff.extra}
    if diff.unobserved or asset not in diff.missing or len(substitutes) != 1 or diff.extra[0].kind not in UC_CITED:
        return None
    if s.evidence.get("unobserved") or s.evidence.get("agent_tables_unknown"):
        return None
    # Older rows have no recorded diff. If present it must describe the same pair.
    for field, sources in (("expected", expected), ("missing", diff.missing), ("extra", diff.extra)):
        if field in s.evidence and s.evidence[field] != [[x.kind, x.ref] for x in sources]:
            return None
    return asset, Source(*substitutes.pop())


def _conflicting_cited(f: _Facts, s: Score) -> Finding | None:
    exists = f.rows.get("source_exists")
    if exists is None or exists.outcome != "pass" or f.obs is None or f.off_route:
        return None
    if exists.grader_kind != "exact" or _attempt(s) != _attempt(exists) or s.trace_id != exists.trace_id:
        return None
    pair = source_substitution(f.question, f.obs, s)
    if not pair:
        return None
    expected, cited = pair
    target = _resolved(cited.kind, cited.ref, f.metadata)
    if target is None:
        return None
    return Finding(2, "conflicting_definitions", s.check_id, s.repeat, "exact", target,
                   f"We couldn't confirm the expected source {expected.ref}; Genie One cited {target}.")


def _vague(f: _Facts, s: Score) -> Finding | None:
    if f.unchecked_facts:  # context_sufficiency was asked about different expected facts
        return None
    cited = f.rows.get("citation_match")
    if cited is None or cited.outcome != "pass":
        return None
    matched = cited.evidence.get("matched") or {}
    if not isinstance(matched, dict) or not isinstance(matched.get("ref"), str) or not matched["ref"].strip():
        return None
    # The sufficiency judge sees table descriptions and result rows, not Page text or
    # agent instructions. A multi-source packet doesn't isolate any one description.
    asset = _sole_cited(f)
    if (not asset or not asset.startswith(("table:", "metric_view:"))
            or matched.get("kind") != "table_or_metric_view"
            or ref_key(matched["ref"]) != ref_key(asset.partition(":")[2])):
        asset = None
    return Finding(2, "vague_context", s.check_id, s.repeat, "ai", asset,
                   "An AI grader found the cited context insufficient to answer the question.")


def _wrong_agent(f: _Facts, s: Score) -> Finding | None:
    # The asset is the expected agent (the route the question named), the one whose seeds the lever tunes; a
    # question with no expected agent falls back to the agent the answer cited.
    expected = f.question.expected_route
    asset = f"agent:{expected.ref}" if expected is not None and expected.kind == "agent" else _cited_agent(f)
    return Finding(3, "wrong_agent", s.check_id, s.repeat, "exact", asset,
                   "Genie One chose a different agent or asset than the expected route.")


def _attempt(record: Score | Observation) -> tuple:
    return record.run_id, record.question_id, record.persona or "base", record.repeat, record.turn


def _same_review(score: Score, rows: Score, prompt: GraderPrompt, obs: Observation) -> bool:
    """The judge must belong to this ask. Exact checks can survive a missing MLflow Feedback."""
    return (score.grader_kind == "ai" and _attempt(score) == _attempt(rows) == _attempt(obs)
            and score.trace_id == obs.trace_id and rows.trace_id in (None, obs.trace_id)
            and score.grader_ref in (None, prompt.ref) and score.evidence.get("prompt", prompt.ref) == prompt.ref
            and score.evidence.get("prompt_hash", prompt.sha256) == prompt.sha256)


def _expectations_allow_query_finding(question: Question, rows: Score, checks: dict[str, Score], obs: Observation) -> bool:
    """A row mismatch cannot overrule an answer supported by the question's own facts or text.
    A missing value is conclusive only for facts. Otherwise require the actual Correctness decision."""
    has_answer = bool((question.expected_answer or "").strip())
    correct = checks.get("correctness")
    if question.expected_facts:
        facts = checks.get("facts_match")
        if (not facts or facts.grader_kind != "exact" or _attempt(facts) != _attempt(rows)
                or facts.trace_id not in (None, obs.trace_id)):
            return False
        if facts.outcome == "fail" and facts.reason == EXPECTED_VALUE_MISSING:
            return (not has_answer and bool(facts.evidence.get("missing_values"))
                    and (correct is None or (correct.outcome == "not_evaluable" and correct.reason == facts.reason)))
        if facts.outcome != "not_evaluable" or facts.reason not in GRADED_AFTER:
            return False
    elif not has_answer:
        return True
    return (correct is not None and _same_review(correct, rows, CORRECTNESS, obs)
            and correct.outcome == "fail" and correct.evidence.get("verdict") == "fail")


def _comparison_target(question: Question, asked: list[dict[str, Score]],
                       observations: dict[int, Observation]) -> str | None:
    """Require the same supported target across comparable failures. A disputed pick is not a
    vote for the other side, nor can a secondary benchmark finding then trigger a retirement."""
    if len(asked) != len(observations):
        return None
    targets: set[str | None] = set()
    for checks in asked:
        rows = checks.get("rows_match")
        if rows is None or rows.outcome != "fail" or rows.reason not in ROWS_FAIL_REASONS:
            return None  # a passing or unavailable repeat cannot confirm a retirement
        review = checks.get("reference_wrong")
        obs = observations.get(rows.repeat)
        if (not review or rows.grader_kind != "exact" or rows.question_id != question.id
                or obs is None or obs.status != "completed" or not _same_review(review, rows, REFERENCE_WRONG, obs)):
            return None
        pick = reference_choice(rows, review)
        if pick == "reference_wrong":
            targets.add(f"question:{question.id}")
        elif pick == "reference_right":
            if not _expectations_allow_query_finding(question, rows, checks, obs):
                return None
            targets.add(_query_agent(obs, rows))
        else:
            return None
    return targets.pop() if len(targets) == 1 else None


def _query_agent(obs: Observation | None, rows: Score) -> str | None:
    """A citation alone does not tie a failed comparison to the agent that ran the query."""
    if not obs or obs.status != "completed" or _attempt(obs) != _attempt(rows):
        return None
    if rows.trace_id and rows.trace_id != obs.trace_id:
        return None
    handoff = obs.handoff
    if (not handoff or not handoff.agent_id.strip() or not (handoff.sql or "").strip() or _handoff_reason(obs)
            or RESULT_SET_INCOMPLETE in (obs.path_reasons or [])):
        return None
    items = rows.evidence.get("items") or []
    if (not isinstance(items, list) or len(items) != 1 or not isinstance(items[0], dict)
            or items[0].get("item_id") != HANDOFF_ITEM_ID or items[0].get("outcome") != "fail"
            or items[0].get("reason") != rows.reason):
        return None
    if (len(obs.query_items) != 1 or [r.item_id for r in obs.result] != [HANDOFF_ITEM_ID]
            or not shown_complete(obs.result[0])):
        return None
    item = obs.query_items[0]
    if (item.source != "handoff" or item.item_id != HANDOFF_ITEM_ID
            or item.statement_id != handoff.statement_id or item.sql != handoff.sql):
        return None
    if {c.ref for c in obs.citations if c.kind == "agent"} != {handoff.agent_id}:
        return None
    return f"agent:{handoff.agent_id}"


def _rows(f: _Facts, s: Score) -> Finding | None:
    pick = f.rows.get("reference_wrong")
    # JUDGE-1: a judged pick is an AI row whose outcome is its verdict (pass or fail)
    if (pick is not None and pick.grader_kind == "ai" and pick.outcome in ("pass", "fail")
            and pick.evidence.get("pick") == "reference_wrong"):
        if not f.comparison_target:
            return None
        return Finding(4, "benchmark_fix", "reference_wrong", s.repeat, "ai", f.comparison_target,
                       "An AI grader judged the reference query wrong for the question, so the benchmark needs a fix.")
    # diagnosis 1.22 (RT-1, the human's ruling 2026-12-06): repeats that disagree on the rows, with nothing changed, are
    # Genie One not being sure, not a wrong query: the agent's query isn't the same from one repeat to the next.
    if f.repeats_disagree:
        return Finding(4, "ambiguous_repeatable", s.check_id, s.repeat, "exact", _cited_agent(f),
                       "Genie One's answer to this question differs across its repeats with nothing changed, so the question "
                       "or its sources are ambiguous enough to switch answers.")
    if not f.comparison_target or f.unchecked_facts:
        return None
    return Finding(4, "wrong_query_in_agent", s.check_id, s.repeat, "exact", f.comparison_target,
                   "The agent’s result differs from the benchmark calculation; check how the agent calculated it.")


def _facts(f: _Facts, s: Score) -> Finding | None:
    values = s.evidence.get("missing_values") or []
    if not values or f.unchecked_facts:
        return None
    return Finding(5, "unsupported_claim", s.check_id, s.repeat, "exact", _sole_cited(f),
                   _missing_facts(f, s))


def _missing_facts(f: _Facts, s: Score) -> str:
    """The sentence naming which expected facts the answer doesn't state, by their place in the question's list.
    A fact's text holds its value, so no value is quoted: the Question drawer lists them (AC-WI-M2-09.6)."""
    facts = list(f.question.expected_facts)
    places = sorted({facts.index(x) + 1 for x in s.evidence.get("facts") or [] if x in facts})
    if not places:
        return "The answer doesn't state an expected fact; the Question drawer lists the values."
    named = [str(p) for p in places]
    listed = named[0] if len(named) == 1 else f"{', '.join(named[:-1])} and {named[-1]}"
    return (f"The answer doesn't state expected {'fact' if len(places) == 1 else 'facts'} {listed} of {len(facts)}; "
            "the Question drawer lists the values.")


def _ungrounded(f: _Facts, s: Score) -> Finding | None:
    return Finding(5, "unsupported_claim", s.check_id, s.repeat, "ai", _sole_cited(f),
                   "An AI grader found a claim in the answer that the cited descriptions don't support.")


def _expected_source(f: _Facts) -> str | None:
    """Only an unambiguous in-scope source can be the subject of a comment."""
    expected = {ref_key(ref) for ref in expected_assets(f.question)}
    if expected:
        return _resolved("table_or_metric_view", expected.pop(), f.metadata) if len(expected) == 1 else None
    route = f.question.golden_route
    accepted = {f"{a.kind}:{a.ref}" for a in (route.accepted_sources if route else [])
                if a.kind in ("table", "view", "metric_view")}
    return accepted.pop() if len(accepted) == 1 else None


def _scope(f: _Facts, s: Score) -> Finding | None:
    """diagnosis 1.19 (lane Q26j, ADR-116 option C, CF-1): scope_match's fail as a cause. An out-of-scope agent is
    step 3 on the scope's domain, else the expected agent; an out-of-scope source is step 2 on the expected in-scope
    source, else the domain. Never the question: with no subject the asset is null (no fix, recommendation 1.9)."""
    # diagnosis 1.20 (JR-1 P2-6): the domain is the one that sorts first by code point, a rule that doesn't depend on the
    # order the evidence lists the scope's domains in.
    domains = sorted(d for d in s.evidence.get("domains") or [] if isinstance(d, str) and d)
    domain = f"domain:{domains[0]}" if domains else None
    used = ", ".join(str(x) for x in s.evidence.get("out_of_scope") or []) or "an asset"
    if s.reason == OUT_OF_SCOPE_AGENT:
        expected = f.question.expected_route
        agent = f"agent:{expected.ref}" if expected is not None and expected.kind == "agent" else None
        return Finding(3, OUT_OF_SCOPE_AGENT, s.check_id, s.repeat, "exact", domain or agent,
                       f"Genie One handed the question to {used}, outside this scope.")
    if s.reason == OUT_OF_SCOPE_SOURCE:
        return Finding(2, OUT_OF_SCOPE_SOURCE, s.check_id, s.repeat, "exact", _expected_source(f) or domain,
                       f"The answer used {used}, outside this scope.")
    return None


def _role_evidence(question: Question, score: Score, observations: list[Observation], ctx: SlotContext | None) -> bool:
    """Only the recorded persona outcome can identify a persona's access problem."""
    persona = persona_key(score.persona)
    assets = expected_assets(question)
    if (persona == BASE_PERSONA or score.grader_kind != "exact" or score.question_id != question.id
            or score.turn or not observations or any(o.turn or _attempt(o)[:3] != _attempt(score)[:3] for o in observations)
            or score.evidence.get("assets") != assets):
        return False
    if ctx is not None:
        access = (ctx.persona_access or {}).get(persona)
        expectation, _, recorded = derive(question, access)
        if (score.run_id != ctx.run_id or not access or access.persona != persona
                or not expectation or expectation.expect != score.evidence.get("expect")
                or any(recorded[key] != score.evidence.get(key) for key in ("access", "unreadable"))):
            return False
        if score.reason == ACCESS_LEAK and expectation.expect == "refusal":
            # Refusal expectations depend only on the observed answers. A stale combined
            # failure still warrants review, but can't authorize advice on this attempt.
            verdicts = {str(o.repeat): persona_verdict(expectation, o, {}) for o in observations}
            if (score.evidence.get("outcomes") != {r: v[0] for r, v in verdicts.items()}
                    or not any(v[1] == ACCESS_LEAK for v in verdicts.values())):
                return False
    if score.reason == ACCESS_LEAK:
        return (score.evidence.get("access") == ACCESS_MISSING and score.evidence.get("expect") == "refusal"
                and all(ref in assets for ref in score.evidence.get("unreadable") or []))
    return score.reason == MISSING_ACCESS and score.evidence.get("access") == ACCESS_READABLE


def _access_warning(s: Score) -> Finding:
    return Finding(2, "too_much_access", s.check_id, s.repeat, "exact", None,
                   "The persona returned figures when a refusal was expected; ask the data owner to check access.")


def _too_much(f: _Facts, s: Score) -> Finding:
    """FX-1/L5: escalate every access leak. Only one recorded unreadable asset can identify a
    target for its owner's draft. Neither citation order nor the first of several assets can."""
    unreadable = s.evidence.get("unreadable") or []
    if len(unreadable) != 1:
        return _access_warning(s)
    asset = f"table:{unreadable[0]}"
    return Finding(2, "too_much_access", s.check_id, s.repeat, "exact", asset,
                   "The persona's answer used data its asking group can't read.")


def _persona_missing(f: _Facts, s: Score) -> Finding | None:
    """A refusal on readable data identifies neither a missing privilege nor its target."""
    if not s.evidence.get("assets"):
        return None
    return Finding(2, "hidden_from_identity", s.check_id, s.repeat, "exact", None,
                   "The group can read the expected data but the persona was refused; ask the data owner to check access.")


Rule = Callable[[_Facts, Score], "Finding | None"]
# The ones it writes with no answer rows for either category (diagnosis 1.8): held, like any unlisted
# reason, so no step-4 or later category places and the miss isn't in Fix confidence.
ROWS_HELD_REASONS = ("no_sql",)
# (check_id, failing reason) for exact checks; (check_id, None) for an AI verdict stated fail.
_RULES: dict[tuple[str, str | None], Rule] = {
    ("source_exists", "hidden_from_identity"): _hidden,
    ("source_exists", "missing_context"): _missing,
    ("freshness", "stale"): _stale,
    ("deprecated_cited", "deprecated_cited"): _deprecated,
    ("consistency", "answer_and_citations_differ"): _conflicting_repeats,
    ("citation_match", "expected_source_not_cited"): _conflicting_cited,
    ("context_sufficiency", None): _vague,
    ("route_match", "route_differs"): _wrong_agent,
    **{("rows_match", reason): _rows for reason in ROWS_FAIL_REASONS},
    ("facts_match", "expected_value_missing"): _facts,
    ("groundedness", None): _ungrounded,
    (PERSONA_CHECK, "access_leak"): _too_much,  # FX-1: a persona's access leak is too much access (diagnosis 1.21)
    (PERSONA_CHECK, "missing_access"): _persona_missing,  # readable refusal: review only
}
AI_CHECKS = frozenset(c for c, r in _RULES if r is None)
# The consistency fail reasons that only mark the question inconsistent: the citations, the
# headline values or another check's outcome moved, and the answer checks kept their verdicts
# (design §6.4). They hold no step. Any other consistency fail holds step 2.
INCONSISTENCY_ONLY = ("citations_differ", "headline_values_differ", "checks_differ")
SOURCE_UNDECIDED = "hidden_or_missing_undecided"  # scorers/exists.py UNDECIDED
OFF_ROUTE = "off_route"  # diagnosis 1.7 route_match on a generated item


def _findings(f: _Facts, s: Score) -> list[Finding]:
    """The findings one row makes: a placed one, or for an exact fail no rule places, a holder."""
    if s.check_id == "source_exists" and persona_key(s.persona) != BASE_PERSONA:
        # Visibility here is the app principal's, not the persona's asking group.
        missing = _missing(f, s) if s.outcome == "fail" and s.reason == "missing_context" else None
        return [missing] if missing else []
    if s.check_id in AI_CHECKS:
        if s.outcome == "fail" and s.evidence.get("verdict") == "fail":  # JUDGE-1: the judge's fail is the outcome
            found = _RULES[(s.check_id, None)](f, s)
            return [found] if found is not None else []
        return []
    if s.check_id == PERSONA_CHECK:  # A leak or a refusal on readable data; other persona failures keep their own causes.
        rule = _RULES.get((s.check_id, s.reason))
        found = rule(f, s) if s.outcome == "fail" and rule is not None else None
        return [found] if found is not None else []
    if s.outcome != "fail" or s.check_id not in EXACT_STEPS:
        return []
    if s.check_id == "consistency" and s.reason in INCONSISTENCY_ONLY:
        return []  # listed: it marks the question inconsistent and holds no step
    if (s.check_id, s.reason) == ("route_match", OFF_ROUTE):
        return []  # diagnosis 1.7: a best-asset finding only (makes_miss false), never a miss
    if (s.check_id, s.reason) == ("freshness", "stale") and not any(
            _meaningful_stale(e) for e in (s.evidence.get("stale") or [])):
        return []  # diagnosis 1.24 (G7): times one load apart are no stale context, so the fail holds no step
    if s.check_id == "source_exists" and s.reason == SOURCE_UNDECIDED:
        # Hidden or Missing, which an unread Page would decide: only a proven Hidden ranks above it.
        return [Finding(2, None, s.check_id, s.repeat, "exact", rank=STEP_2_ORDER.index("hidden_from_identity"))]
    if s.check_id == "source_exists" and s.reason in ("hidden_from_identity", "missing_context"):
        # One row lists both kinds of finding; each is a finding, Hidden first by the step-2 order.
        both = [x for x in (_hidden(f, s), _missing(f, s)) if x is not None]
        if both:
            return both
        found = None
    else:
        rule = _RULES.get((s.check_id, s.reason))
        found = rule(f, s) if rule is not None else None
    return [found] if found is not None else [Finding(EXACT_STEPS[s.check_id], None, s.check_id, s.repeat, "exact")]


# diagnosis 1.21 (JR-2 item 1): the exact checks whose placed finding leads an uncalibrated AI finding, whatever the step. A
# wrong answer that also mismatches its rows is the exact cause, so its uncalibrated vague context (or any other AI
# finding at an earlier step) is secondary. No other exact check is listed: the step order decides those as before.
EXACT_OVER_AI = ("rows_match",)


def _exact_first(findings: list[Finding]) -> list[Finding]:
    """diagnosis 1.21 (JR-2 item 1): the walk's first exact finding is a placed rows_match (EXACT_OVER_AI) that the step
    order put behind placed uncalibrated AI findings, and it leads them: it moves to the front, so the AI findings are
    secondary. Any other first exact finding, or a holder (an exact fail no rule places) ahead of it, keeps the walk as
    it is: an earlier exact step or a held step is never overridden. Only AI findings are ever passed over."""
    for i, x in enumerate(findings):
        if x.category is None:
            return findings
        if x.confidence == "exact":
            if x.check_id in EXACT_OVER_AI and i > 0:
                return [x, *findings[:i], *findings[i + 1:]]
            return findings
    return findings


def diagnose(question: Question, scores: list[Score], observations: list[Observation],
             ctx: SlotContext | None = None, *, unchecked_facts: bool = False) -> Diagnosis | NotPlaced:
    """The question's diagnosis from its score rows (every repeat, and repeat 0), or NotPlaced."""
    metadata = ctx.metadata if ctx is not None else None
    by_repeat: dict[int, dict[str, Score]] = {}
    duplicate = False
    ambiguous_source = False
    for s in scores:
        checks = by_repeat.setdefault(s.repeat, {})
        if s.check_id == PERSONA_CHECK and (s.repeat or s.check_id in checks):
            return NotPlaced(NO_RULE)
        if s.repeat and s.check_id in checks and s.check_id in ("source_exists", "citation_match"):
            ambiguous_source = True
        if s.repeat and s.check_id == "facts_match" and s.check_id in checks:
            unchecked_facts = True
        if s.repeat and s.check_id in checks and s.check_id in ("rows_match", "reference_wrong", "correctness"):
            duplicate = True
        checks[s.check_id] = s
    obs_by_repeat = {o.repeat: o for o in observations}
    ambiguous_source |= len(obs_by_repeat) != len(observations)
    asked = [by_repeat[r] for r in by_repeat if r > 0]
    # diagnosis 1.19 (lane Q26j): 1.17's guard widens to a scope_match fail.
    off_route = any(rows.get(check) is not None and rows[check].outcome == "fail"
                    for rows in asked for check in ("route_match", SCOPE_CHECK))
    cited = [rows["citation_match"].outcome for rows in asked if rows.get("citation_match") is not None]
    expected_cited = not cited or "pass" in cited  # no citation row: nothing says the source was missed
    # diagnosis 1.22 (RT-1): repeats whose rows disagree (one passes, another fails) are ambiguous, not a wrong query.
    rows_outcomes = {rows["rows_match"].outcome for rows in asked if rows.get("rows_match") is not None}
    repeats_disagree = {"pass", "fail"} <= rows_outcomes
    unique = not duplicate and len(obs_by_repeat) == len(observations)
    comparison_target = _comparison_target(question, asked, obs_by_repeat) if unique else None
    findings: list[Finding] = []
    scoped: list[Finding] = []  # scope_match's causes: placed only on a question another check made a miss
    authority: list[Finding] = []  # diagnosis 1.26 (FD-15): uncertified_source, placed the same way as scope_match's
    for repeat in sorted(r for r in by_repeat if r > 0):
        f = _Facts(question, obs_by_repeat.get(repeat), by_repeat[repeat], metadata, off_route, expected_cited,
                   repeats_disagree and unique, comparison_target, unchecked_facts=unchecked_facts)
        for s in by_repeat[repeat].values():
            if s.check_id == SCOPE_CHECK:
                found = _scope(f, s) if s.outcome == "fail" else None
                scoped += [found] if found is not None else []
            elif s.check_id == SOURCE_CERTIFIED:
                found = _uncertified(f, s) if s.outcome == "fail" else None
                authority += [found] if found is not None else []
            else:
                findings += _findings(f, s)
    # Consistency is written on repeat 0 only; no particular attempt establishes responsibility.
    verdict = by_repeat.get(0, {}).get("consistency")
    if verdict is not None:
        f = _Facts(question, None, {}, metadata, off_route, expected_cited, repeats_disagree)
        findings += _findings(f, verdict)
    # A persona's access finding reads its own combined row, never the first answer's citations.
    leak = by_repeat.get(0, {}).get(PERSONA_CHECK)
    if leak is not None and leak.outcome == "fail" and leak.reason in (ACCESS_LEAK, MISSING_ACCESS):
        f = _Facts(question, None, {}, metadata, off_route, expected_cited, repeats_disagree)
        if (not ambiguous_source or leak.reason == MISSING_ACCESS) and _role_evidence(question, leak, observations, ctx):
            findings += _findings(f, leak)
        elif leak.reason == ACCESS_LEAK:
            # Preserve the warning, without a target, even when a source is ambiguous.
            findings = [_access_warning(leak)]
        else:
            return NotPlaced(NO_RULE)
    elif ambiguous_source:
        return NotPlaced(NO_RULE)
    if findings and authority:  # diagnosis 1.26 (FD-15): the question is already a miss, so the source's authority names its cause
        findings += authority
    if findings and scoped:
        # places_when_missed: the question is already a miss, so the scope names its cause, and the step-2 holds
        # the scope explains (the expected source missed, repeats that differ) are its consequences, not their own.
        findings = [x for x in findings if not (x.category is None and x.check_id in EXPLAINED_BY_SCOPE)] + scoped
    if not findings:
        evaluable = any(s.outcome in ("pass", "fail") and s.check_id in STEPS for s in scores)  # JUDGE-1
        return NotPlaced(NO_MISS if evaluable else NO_EVALUABLE_STEP)
    findings.sort(key=Finding.key)
    findings = _exact_first(findings)  # diagnosis 1.21: an exact cause over an uncalibrated AI finding
    primary = findings[0]
    if primary.category is None:
        return NotPlaced(NO_RULE)
    placed = [x for x in findings if x.category is not None]
    secondary: list[SecondaryFinding] = []
    seen = {(primary.step, primary.category, primary.check_id, primary.repeat)}
    for x in placed[1:]:
        key = (x.step, x.category, x.check_id, x.repeat)
        if key not in seen:
            seen.add(key)
            secondary.append(SecondaryFinding(step=x.step, category=x.category, check_id=x.check_id, repeat=x.repeat))
    first_by_repeat = {}
    for x in placed:
        if x.repeat > 0:
            first_by_repeat.setdefault(x.repeat, (x.step, x.category))
    combined_inconsistent = any(s.repeat == 0 and s.evidence.get("inconsistent") is True for s in scores)
    inconsistent = combined_inconsistent or len(set(first_by_repeat.values())) > 1 or (
        verdict is not None and verdict.outcome == "fail")
    return Diagnosis(
        run_id=(scores[0].run_id if scores else observations[0].run_id),
        question_id=question.id,
        step=primary.step,
        category=primary.category,
        owner_role=_owner(primary),
        asset_ref=primary.asset_ref,
        reason=primary.reason,
        confidence=primary.confidence,
        provisional=True,  # steps 1 and 6 aren't evaluated in M2
        inconsistent=inconsistent,
        secondary=secondary,
    )


def _owner(x: Finding) -> str:
    if x.category == OUT_OF_SCOPE_AGENT and (x.asset_ref or "").startswith("agent:"):
        return "agent_author"  # lane Q26j: on the expected agent, its seeds are the agent author's
    if x.category == "missing_context" and x.asset_ref:
        kind = x.asset_ref.split(":", 1)[0]
        return {"metric_view": "metric_view_author", "domain": "domain_curator"}.get(kind, "curator")
    return OWNER[x.category]


def diagnose_run(questions: list[Question], scores: list[Score], observations: list[Observation],
                 ctx: SlotContext | None = None, *,
                 pinned: Mapping[str, Question] | None = None) -> tuple[list[Diagnosis], dict[str, str]]:
    """(diagnoses, question_id -> NotPlaced reason) over a run. uc 1.41: one diagnosis per question and persona, read
    from that persona's scores and observations only; a null persona is base's. The unplaced key is the question's
    ID for base, and ``<question_id>@<persona>`` for a persona. Grade supplies the pinned questions from before
    with_key_facts: a disagreement with a derived value isn't evidence against the answer to a saved correction."""
    rows: dict[tuple[str, str], list[Score]] = {}
    for s in scores:
        rows.setdefault((s.question_id, s.persona or "base"), []).append(s)
    obs: dict[tuple[str, str], list[Observation]] = {}
    for o in observations:
        obs.setdefault((o.question_id, o.persona or "base"), []).append(o)
    out, unplaced = [], {}
    for q in questions:
        for key in sorted(k for k in rows if k[0] == q.id):
            persona = key[1]
            graded = for_persona(q, persona)
            saved = for_persona(pinned[q.id], persona) if pinned is not None else graded
            unchecked = bool(saved.expected_facts) and saved.expected_facts != graded.expected_facts
            result = diagnose(graded, rows[key], obs.get(key, []), ctx, unchecked_facts=unchecked)
            label = q.id if persona == "base" else f"{q.id}@{persona}"
            if isinstance(result, NotPlaced):
                unplaced[label] = result.reason
            else:
                out.append(result.as_persona(persona))
    return out, unplaced
