"""Recommendations from diagnoses (design §6.7, WI-M2-10, package/recommendation.yaml@1).

A supported diagnosis yields at most one recommendation: one owner, one action, its content, a Likely
or Possible label and its evidence, after the leakage firewall. Diagnoses of one run that name
the same target and category share one recommendation (its ID hashes run, lever, target and
category), listing every such question in ``expected_effect`` and ``evidence.question_ids``.

- The label follows ``label_rule`` (package/diagnosis.yaml 1.4): Likely only when an exact check
  placed the diagnosis and its category isn't ``unsupported_claim``; otherwise Possible.
- A Benchmark fix goes to the question-set author with the reference SQL and the disagreeing
  rows in its evidence, and is never grouped with a context fix (its target is the question).
- Text the gate refuses isn't stored: each of its questions gets a ``recommendation`` score,
  repeat 0, ``not_evaluable`` / ``leakage``, with the gate's reason code (never the text).
- A not-evaluable question has no diagnosis, so it gets nothing here.
- ``owner_ref`` is what ``owner`` finds (``recommend/owners.py``, WI-M2-19); with no lookup, the
  platform admin fallback.

From WI-M2-20 (F-049, ADR-110; recommendation 1.3):
- The lever's text comes from ``recommend/levers`` (``levers.build``), and the one gate
  (``firewall.gate``) checks every text by its destination, read from the contract; benchmark-owner
  text passes only for its two owner roles. The corpus is ``recommend/corpus.build_corpus``'s; a
  corpus that can't be built refuses every text of the run (each diagnosis scored ``leakage``).
- **The template is the floor.** The template is built and gated first. For a drafted lever
  (``comment``, ``page``, ``domain``) with a drafter, the AI draft is attempted from the closed
  brief (``recommend/brief.py``) through ``scorers.ai.draft_text``, validated for its lever and
  gated the same way; anything short of a gated, valid draft ships the template.
  ``evidence.draft`` always says which, with its reason from ``draft_reasons``.
- ``recommend/`` makes no MLflow call: a draft attempt is handed to ``trace``, which grade wires to
  ``tracing/draft.trace_draft``; a tracing failure never changes the record.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable
from dataclasses import dataclass

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import Question, for_persona
from genie_one_eval.contracts.recommendation import (
    LEVER_OWNER_ROLE,
    DraftOutcome,
    Evidence,
    EvidenceItem,
    ExpectedEffect,
    Prerequisite,
    Prerequisites,
    Recommendation,
    recommendation_id,
)
from genie_one_eval.contracts.score import Score
from genie_one_eval.recommend import firewall, levers
from genie_one_eval.recommend.artifact import Artifact, LeverContext
from genie_one_eval.recommend.corpus import (
    BenchmarkCorpus,
    CorpusUnavailable,
    build_corpus,
)
from genie_one_eval.recommend.evidence import (
    ConfirmedPageConflict,
    supported_target,
    supports_comment,
    supports_page,
)
from genie_one_eval.recommend.evidence import (
    missing_privilege as _missing_privilege,
)
from genie_one_eval.recommend.templates import target_ref
from genie_one_eval.rules.review import reference_choice
from genie_one_eval.rules.sources import ref_key
from genie_one_eval.scorers.persona import expected_assets

LEAKAGE = "leakage"
CHECK_ID = "recommendation"
GRADER_REF = "exact.leakage_firewall@1"
NO_OWNER = "platform_admin:no_owner_visible"
# label_rule (package/diagnosis.yaml 1.4): the only categories an exact diagnosis can't make Likely.
NOT_LIKELY = frozenset({"unsupported_claim"})
MAX_ROWS = 5  # disagreeing rows kept per side in a Benchmark fix's evidence
DRAFTED = "drafted"
TEMPLATE = "template"
GENERATED_FIX = "generated_benchmark_fix"  # recommendation 1.8: a key wrong fix's evidence item (benchmark 1.32)
MISROUTED = "misrouted"  # R1: benchmark content routed outside its owner roles (the leakage score's firewall code)
# The diagnosis categories whose lever is benchmark content (the lever: benchmark_fix), so the routing check (R1)
# runs on the diagnosis before any lever builds text from benchmark data. The seeds (recommendation 1.11) are a
# question's shape, gated at agent_author, so they are not benchmark content and not in this table.
BENCHMARK_LEVER_OF_CATEGORY = {"benchmark_fix": "benchmark_fix"}
# The brief's target kinds (draft_brief.fields target_kind); any other target is never drafted.
BRIEF_KINDS = ("table", "column", "metric_view", "page", "domain")

OwnerLookup = Callable[[Diagnosis, str], str]
# (recommendation_id, lever, brief, draft, gate_reason, status, reason, prompt_ref): one draft attempt.
DraftTrace = Callable[..., None]


def proposes_fix(d: Diagnosis, question: Question | None) -> bool:
    """Whether a diagnosis may yield a recommendation (recommendation 1.9): never from a held-out question
    (L3-39: held-out questions check fixes fairly, never choose them), a Benchmark fix of its own item excepted; and
    never with a question as its subject (L3-14), but for the categories that can act with no asset."""
    if question is not None and question.holdout is True and d.category != "benchmark_fix":
        return False
    return supported_target(d)


@dataclass(frozen=True)
class _VerifiedPersona:
    """Carry grade's historical group check across the base-only score boundary."""

    diagnosis: Diagnosis
    group: str


def recommendable(diagnoses: Iterable[Diagnosis], asking_groups: dict[str, str] | None, *,
                  asked_as: dict[tuple[str, str], str] | None = None) -> list[Diagnosis | _VerifiedPersona]:
    """Keep each supporting question. The lever emits one statement per distinct asking
    group *after* holdout filtering. Grade supplies the verified group for each question and
    persona; today's registry can rule one out, never substitute another."""
    eligible: list[Diagnosis | _VerifiedPersona] = []
    for d in diagnoses:
        if d.persona == "base":
            eligible.append(d)
        elif d.category == "too_much_access" and d.asset_ref and asked_as:
            group = asked_as.get((d.question_id, d.persona))
            if group and group.strip() and (asking_groups or {}).get(d.persona) == group:
                eligible.append(_VerifiedPersona(d, group))
    return eligible


def _bound(candidate: Diagnosis | _VerifiedPersona, questions: dict[str, Question], ctx: LeverContext) -> Diagnosis | None:
    if isinstance(candidate, Diagnosis):
        return candidate if candidate.persona == "base" and candidate.category != "too_much_access" else None
    d = candidate.diagnosis
    q = questions.get(d.question_id)
    if (q is None or d.category != "too_much_access" or not d.asset_ref or d.confidence != "exact"
            or (ctx.asking_groups or {}).get(d.persona) != candidate.group):
        return None
    assets = expected_assets(for_persona(q, d.persona))
    return d if ref_key(d.asset_ref.partition(":")[2]) in {ref_key(a) for a in assets} else None


def label(d: Diagnosis) -> str:
    return "Likely" if d.confidence == "exact" and d.category not in NOT_LIKELY else "Possible"


def _citation_only(checks: list[Score]) -> bool:
    """A source substitution without an observed answer difference is review-only.

    Don't borrow a mismatch from a different attempt, a combined row or a disputed key.
    A difference is necessary here, not proof that the two definitions conflict.
    """
    for citation in checks:
        if citation.check_id != "citation_match" or citation.outcome != "fail":
            continue
        same = [s for s in checks if s.repeat == citation.repeat and s.turn == citation.turn]
        rows = [s for s in same if s.check_id == "rows_match"]
        reviews = [s for s in same if s.check_id == "reference_wrong"]
        if (len(rows) != 1 or len(reviews) != 1 or rows[0].trace_id != citation.trace_id
                or reviews[0].trace_id != citation.trace_id or reference_choice(rows[0], reviews[0]) != "reference_right"):
            return True
    return False


def _items(d: Diagnosis, question: Question, observations: list[Observation], references: dict) -> list[EvidenceItem]:
    items = [EvidenceItem(kind="diagnosis", ref=d.asset_ref, detail=d.reason)]
    if d.category != "benchmark_fix":
        return items
    reference = references.get(d.question_id)
    if question.reference_sql:
        items.append(EvidenceItem(kind="reference_sql", ref=f"question:{d.question_id}", detail=question.reference_sql))
    ref_rows = list(reference.rows if reference is not None else [])[:MAX_ROWS]
    items.append(EvidenceItem(kind="rows_diff", ref="reference", detail=repr(ref_rows)))
    for o in sorted(observations, key=lambda o: o.repeat):
        for r in o.result:
            items.append(EvidenceItem(kind="rows_diff", ref=f"answer:repeat={o.repeat}:item={r.item_id}",
                                      detail=repr(r.rows_sample[:MAX_ROWS])))
    return items


def recommend(
    diagnoses: Iterable[Diagnosis | _VerifiedPersona],
    questions: Iterable[Question],
    observations: Iterable[Observation],
    scores: Iterable[Score] = (),
    references: dict | None = None,
    owner: OwnerLookup | None = None,
    corpus: BenchmarkCorpus | CorpusUnavailable | None = None,
    lever_context: LeverContext | None = None,
    drafter=None,
    trace: DraftTrace | None = None,
    generated_fixes: dict[str, dict] | None = None,
    errors: list[str] | None = None,
    conflicts: Iterable[ConfirmedPageConflict] = (),
) -> tuple[list[Recommendation], list[Score]]:
    """(recommendations, leakage scores) for one run's diagnoses. ``corpus`` is the gate's, when the
    caller holds samples beyond ``observations`` (grade: ``pipeline.firewall_corpus``); otherwise it
    is built from the arguments. ``drafter`` (``scorers.ai.Drafter``) is None with no
    ``llm_endpoint``: every drafted lever then ships its template, ``no_llm_endpoint``. A group whose
    build raises is left out, and ``errors`` (when given) gains ``grade.recommendation: <ErrorClass>``;
    the other groups are built as before (mlflow_conventions 1.58, P0)."""
    questions, observations = list(questions), list(observations)
    references = references or {}
    by_q = {q.id: q for q in questions}
    # Conflicting copies of a question (in particular, its holdout bit) can't authorize a proposal.
    ctx = lever_context if lever_context is not None else LeverContext()
    if not ctx.questions:
        ctx = LeverContext(metadata=ctx.metadata, domains=ctx.domains, eval_principal=ctx.eval_principal,
                           questions=by_q, asking_groups=ctx.asking_groups)
    ambiguous = {q.id for q in questions if q != by_q[q.id] or q != ctx.questions.get(q.id)}
    candidates = [d for candidate in diagnoses if (d := _bound(candidate, by_q, ctx)) is not None
                  and d.question_id not in ambiguous and d.question_id in by_q and proposes_fix(d, by_q[d.question_id])]
    comparisons: dict[tuple[str, str, str], list[Score]] = {}
    for score in scores:
        if score.repeat > 0 and score.check_id in ("source_exists", "citation_match", "rows_match", "reference_wrong",
                                                   "context_sufficiency", "route_match", "scope_match"):
            comparisons.setdefault((score.run_id, score.question_id, score.persona or "base"), []).append(score)
    obs_by_q: dict[tuple[str, str, str], list[Observation]] = {}
    for o in observations:
        obs_by_q.setdefault((o.run_id, o.question_id, o.persona or "base"), []).append(o)
    proofs: dict[tuple[str, str], list[ConfirmedPageConflict]] = {}
    for proof in conflicts:
        proofs.setdefault((proof.run_id, proof.question_id), []).append(proof)
    # Eligibility belongs to a single diagnosis, never inherited from a group member.
    groups: dict[tuple[str, str, str], list[Diagnosis]] = {}
    privileges: dict[tuple[str, str, str], str | None] = {}
    for d in sorted(candidates, key=lambda d: (d.question_id, d.persona)):
        key = d.run_id, d.question_id, d.persona
        checks, asks = comparisons.get(key, []), obs_by_q.get(key, [])
        group = d.run_id, target_ref(d), d.category
        if d.category == "hidden_from_identity":
            privilege = _missing_privilege(checks, d)
            if not privilege:
                continue
            # One artifact ID can carry only one privilege. A disagreement stays unresolved.
            if privileges.setdefault(group, privilege) != privilege:
                privileges[group] = None
        if d.category == "vague_context" and not supports_comment(d, by_q[d.question_id], asks, checks):
            continue
        if d.category == "conflicting_definitions":
            found = proofs.get((d.run_id, d.question_id), [])
            if (len(found) != 1 or _citation_only(checks)
                    or not supports_page(d, by_q[d.question_id], asks, checks, found[0])):
                continue
        members = groups.setdefault(group, [])
        if not members or members[-1] != d:
            members.append(d)
    if corpus is None:
        try:
            corpus = build_corpus(questions, observations, references)
        except CorpusUnavailable as no:
            corpus = no
    if isinstance(corpus, CorpusUnavailable):  # fail closed: no text of the run is shown clean (AC-30)
        reason = corpus.args[0] if corpus.args else "read_failed"
        return [], [_leakage(d, reason) for members in groups.values() for d in members]
    out: list[Recommendation] = []
    refused: list[Score] = []
    for group, members in groups.items():
        _, target, category = group
        if category == "hidden_from_identity" and privileges[group] is None:
            continue
        try:
            made, skipped = _one(target, category, members, by_q=by_q, obs_by_q=obs_by_q,
                                 privilege=privileges.get(group), proofs=proofs,
                                 references=references, owner=owner, corpus=corpus, ctx=ctx, drafter=drafter,
                                 trace=trace, generated_fixes=generated_fixes)
        except Exception as exc:  # P0: one recommendation that can't be built never fails the grade; its class is recorded
            if errors is not None:
                errors.append(f"grade.recommendation: {_class_name(exc)}")
            continue
        refused += skipped
        if made is not None:
            out.append(made)
    return out, refused


def _one(target: str, category: str, members: list[Diagnosis], *, by_q, obs_by_q, privilege, proofs, references, owner, corpus,
         ctx, drafter, trace, generated_fixes) -> tuple[Recommendation | None, list[Score]]:
    """One group's recommendation (None when refused) and its refusals: ``recommend``'s loop body, one group at a time."""
    # R1 (review r1 P0), layer 1: benchmark content (a Benchmark fix's reference SQL and rows, seeds'
    # questions) is refused before any content or evidence is built when a member is routed to a role
    # outside its destination's owner roles: a routing check, not a corpus match.
    benchmark_lever = BENCHMARK_LEVER_OF_CATEGORY.get(category)
    if benchmark_lever is not None and \
            not all(firewall.benchmark_owner_passes(benchmark_lever, d.owner_role) for d in members):
        return None, [_leakage(d, MISROUTED) for d in members]
    artifact = levers.build(members, privilege, ctx)
    if category == "vague_context" and not artifact.current_text:
        return None, []
    if category == "conflicting_definitions":
        current = artifact.current_text
        supported = [d for d in members if proofs[d.run_id, d.question_id][0].page_definition == current]
        if not supported:
            return None, []
        if len(supported) != len(members):
            # Don't carry stale members' synonyms or expected sources into a still-supported proposal.
            members = supported
            artifact = levers.build(members, privilege, ctx)
            if artifact.current_text != current:
                return None, []
    first = members[0]
    qids = sorted({d.question_id for d in members})
    # R9: the selected lever decides the emitted owner role (levers[].owner_role), and the owner lookup follows it.
    role = LEVER_OWNER_ROLE.get(artifact.lever, first.owner_role)
    if firewall.destination(artifact.lever) == firewall.BENCHMARK_OWNER and \
            not all(firewall.benchmark_owner_passes(artifact.lever, d.owner_role) for d in members):
        return None, [_leakage(d, MISROUTED) for d in members]  # a lever the category table doesn't list
    # The floor: the template is gated first, and refused it drops the recommendation.
    reason = firewall.gate(artifact.content, corpus, lever=artifact.lever, owner_role=role,
                           identifiers=artifact.identifiers, current_text=artifact.current_text,
                           current_spans=artifact.current_spans)
    if reason is not None:
        return None, [_leakage(d, reason) for d in members]
    items: list[EvidenceItem] = []
    for d in members:
        items += _items(d, by_q[d.question_id], obs_by_q.get((d.run_id, d.question_id, d.persona), []), references)
        fix = (generated_fixes or {}).get(d.question_id) if category == "benchmark_fix" else None
        if fix is not None:  # AC-WI-M3G-13.2: a key wrong verdict on a generated item, carried to the next generate
            items.append(EvidenceItem(kind=GENERATED_FIX, ref=f"question:{d.question_id}",
                                      detail=json.dumps(fix, sort_keys=True)))
    items += [EvidenceItem(kind=kind, ref=ref, detail=detail) for kind, ref, detail in artifact.items]
    # R1, layer 2: evidence bound for anyone but a benchmark owner is gated like text (the reference SQL
    # is a corpus entry from recommendation 1.5, so a misrouted query is refused even with no rows).
    if not firewall.benchmark_owner_passes(artifact.lever, role):
        reason = next((r for item in items
                       if (r := firewall.gate(item.detail, corpus, lever=None, owner_role=role)) is not None), None)
        if reason is not None:
            return None, [_leakage(d, reason) for d in members]
    rid = recommendation_id(first.run_id, artifact.lever, target, category)
    key_terms = sorted({t for d in members for t in (by_q[d.question_id].key_terms if d.question_id in by_q else [])})
    lead = first.model_copy(update={"owner_role": role})
    content, outcome = _drafted_or_template(lead, artifact, target, corpus, drafter=drafter, key_terms=key_terms,
                                            members=members, ctx=ctx,
                                            trace=(lambda **kw: trace(recommendation_id=rid, lever=artifact.lever, **kw))
                                            if trace is not None else None)
    items += [EvidenceItem(kind=kind, ref=ref, detail=detail)
              for kind, ref, detail in levers.final_items(artifact, content, target=target)]
    # Likely only when every grouped diagnosis is Likely: one Possible member makes it Possible.
    confidence = "Likely" if all(label(d) == "Likely" for d in members) else "Possible"
    made = Recommendation(
        recommendation_id=rid,
        run_id=first.run_id,
        category=category,
        lever=artifact.lever,
        action=artifact.action,
        target_ref=target,
        owner_role=role,
        owner_ref=(owner(lead, target) if owner else None) or NO_OWNER,
        proposed_content=content,
        evidence=Evidence(category=category, step=first.step, question_ids=qids, items=items, draft=outcome),
        expected_effect=ExpectedEffect(question_ids=qids),
        reach=artifact.reach,
        prerequisites=Prerequisites(items=[Prerequisite(kind=k, text=v) for k, v in artifact.prerequisites]),
        confidence=confidence,
        verification_status="pending",
    )
    return made, []


def _class_name(exc: BaseException) -> str:
    """The exception's class name, never its message (no reflection: ``str`` of the type)."""
    name = str(type(exc)).removeprefix("<class '").removesuffix("'>")
    return name.rsplit(".", 1)[-1]


def _schema_names(target: str) -> list[str]:
    """The target's own Unity Catalog names: the table (or metric view) and, for a column, the column."""
    kind, _, name = target.partition(":")
    if kind in ("table", "metric_view"):
        return [name]
    if kind == "column":
        table, _, column = name.rpartition(".")
        return [n for n in (table, column) if n]
    return []


def _drafted_or_template(d: Diagnosis, artifact: Artifact, target: str, corpus: BenchmarkCorpus, *, drafter,
                         key_terms: list[str], members: list[Diagnosis], ctx: LeverContext,
                         trace) -> tuple[str, DraftOutcome]:
    """(proposed_content, evidence.draft) for a recommendation whose template passed the gate.

    N1 (F-049 r2): for a lever that marks a prose field (Page, domain), the draft is that field's
    prose only, put into the template (``levers.fill``), and the result must meet the action's
    invariants from every grouped input (``levers.shortfall``); any shortfall ships the template,
    ``drafter_refused``."""
    from genie_one_eval.recommend import brief as briefs

    kind = target.partition(":")[0]
    # A Page whose template marks no prose field (point_to_certified, P0) has nothing a draft could fill: no call.
    no_prose_page = artifact.lever == "page" and artifact.prose is None
    if artifact.lever not in briefs.DRAFTED_LEVERS or kind not in BRIEF_KINDS or no_prose_page:
        return artifact.content, DraftOutcome(status=TEMPLATE, reason="not_drafted_lever", prompt=None)
    if drafter is None:
        return artifact.content, DraftOutcome(status=TEMPLATE, reason="no_llm_endpoint", prompt=None)
    try:
        brief = briefs.build_draft_brief(d, artifact, target_kind=kind, current_text=artifact.current_text,
                                         schema_names=_schema_names(target), key_terms=key_terms)
    except briefs.NotDrafted:
        return artifact.content, DraftOutcome(status=TEMPLATE, reason="not_drafted_lever", prompt=None)
    from genie_one_eval.scorers import ai
    from genie_one_eval.scorers.prompts import DRAFT_TEXT

    prompt = DRAFT_TEXT.ref
    text, gate_reason, reason, error_class = None, None, DRAFTED, None
    try:
        text = ai.draft_text(brief, drafter=drafter, run_id=d.run_id)
    except ai.DraftFailed as failed:
        reason = failed.args[0] if failed.args and failed.args[0] in ai.DRAFT_FAILURES else "drafter_error"
        error_class = "DraftFailed"  # mlflow_conventions 1.6: a failed call's span records its class only
    except Exception as exc:  # noqa: BLE001 -- any drafter failure ships the template (AC-34)
        reason, error_class = "drafter_error", _class_name(exc)
    # R3: a comment draft is valid only when every statement binds to the diagnosed target.
    if reason == DRAFTED and not levers.validate(artifact.lever, text, current_text=artifact.current_text, target=target):
        reason = "drafter_refused"
    if reason == DRAFTED:
        # The same gate: a draft's identifiers are the brief's target ref and schema names (gate.identifiers).
        identifiers = (*artifact.identifiers, target.partition(":")[2], *brief.schema_names)
        gate_reason = firewall.gate(text, corpus, lever=artifact.lever, owner_role=d.owner_role,
                                    identifiers=identifiers, current_text=artifact.current_text)
        if gate_reason is not None:
            reason = "gate_refused"
    final = text
    if reason == DRAFTED and artifact.prose is not None:
        try:
            final = levers.fill(artifact, text)
        except ValueError:
            final = None
        if final is None or levers.shortfall(artifact, final, members, ctx) is not None:
            reason = "drafter_refused"
    elif reason == DRAFTED and artifact.lever != "comment":
        reason = "drafter_refused"  # a Page or domain plan marks its prose field; with none, no draft fits
    status = DRAFTED if reason == DRAFTED else TEMPLATE
    if trace is not None:
        try:
            trace(brief=brief, draft=text, gate_reason=gate_reason, status=status, reason=reason, prompt_ref=prompt,
                  error_class=error_class, usage=drafter.usage)
        except Exception:  # noqa: BLE001 -- a tracing failure never changes the recommendation (AC-35)
            pass
    return (final if status == DRAFTED else artifact.content), DraftOutcome(status=status, reason=reason, prompt=prompt)


def _leakage(d: Diagnosis, reason: str) -> Score:
    # ADR-120 P6: a persona's refusal keeps its persona, so it never shares the base's score row.
    persona = None if (d.persona or "base") == "base" else d.persona
    return Score(run_id=d.run_id, question_id=d.question_id, repeat=0, check_id=CHECK_ID, outcome="not_evaluable",
                 reason=LEAKAGE, grader_kind="exact", grader_ref=GRADER_REF, evidence={"firewall": reason}, persona=persona)
