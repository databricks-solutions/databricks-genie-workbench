"""WI-M2-20 review r2 N1, decided past the cap: a Page or domain plan keeps its required
structure outside model text.

For each of the five actions (``create_page``, ``update_page``, ``consolidate_pages``,
``assign_domain``, ``create_subdomain``) the shipped record is checked against what its inputs
require, specified here from the fixtures and never from the code under test: every grouped
question's key terms as synonyms, the target, the related asset, the cited and every expected
source, the Page's current text, the asset with the selected domain and tag key and value, and the
sub-domain's parent and child. On four paths: the template (no drafter), a valid draft (prose for
the marked field), an invalid draft (the reviewer's probe, a whole replacement Page) and the
fallback (a drafter that fails). Every group has two questions, and every loop first asserts it
has a recommendation to check. Synthetic data only.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import (
    Citation,
    Column,
    Observation,
    QueryResult,
)
from genie_one_eval.contracts.question_set import ExpectedSource, Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.recommend import levers, recommend
from genie_one_eval.recommend.artifact import LeverContext
from genie_one_eval.scorers.ai import DraftFailed, FakeDrafter
from genie_one_eval.scorers.context import FakeMetadataReader, PageMeta
from genie_one_eval.scorers.prompts import DRAFT_TEXT
from genie_one_eval.scorers.sources import citation_match

RUN = "00000000-0000-4000-8000-0000000000d4"
T0 = datetime(2026, 11, 4, 12, 0, tzinfo=timezone.utc)
TABLE = "main.synthetic.orders"
PAGE_ID = "00000000-0000-4000-8000-000000000201"
CURRENT = "Revenue includes returned orders."
PROBE = "# Unrelated\n\nUse a different definition."  # Shipped as drafted on all five actions
PROSE = "The amount booked after returns and discounts."  # names no required part, so a test can drop one

QUESTIONS = [
    Question(id="q-1", question="What did the stores book last month?", key_terms=["net revenue"],
             expected_sources=[ExpectedSource(kind="table_or_metric_view", ref="main.finance.mv_revenue")]),
    Question(id="q-2", question="Which branch sold the most?", key_terms=["refunds", "net sales"],
             expected_sources=[ExpectedSource(kind="table_or_metric_view", ref="main.sales.shipments")]),
]
TERMS = ("net revenue", "refunds", "net sales")


class Tagged:
    """Tables of the target's schema tagged with the Finance domain, value ``core``."""

    def table_tags(self):
        return [{"catalog_name": "main", "schema_name": "synthetic", "table_name": t, "tag_name": "Finance",
                 "tag_value": "core"} for t in ("invoices", "refunds_ledger")]

    def domain_names(self):
        return {}


class Untagged:
    def table_tags(self):
        return []

    def domain_names(self):
        return {}


def _diag(category: str, asset: str, qid: str) -> Diagnosis:
    return Diagnosis(run_id=RUN, question_id=qid, step=2, category=category, owner_role="curator", asset_ref=asset,
                     reason="A synthetic reason.", confidence="exact", provisional=True, inconsistent=False, secondary=[])


def _obs(qid: str) -> Observation:
    result = QueryResult(item_id="i1", columns=[Column(name="store")], row_count=1, rows_sample=[["eastgate"]],
                         rows_hash="h")
    return Observation(run_id=RUN, question_id=qid, repeat=1, identity="app", status="completed", asked_at=T0,
                       polls=1, final_answer="It was eastgate.", result=[result])


def _page_reader():
    return FakeMetadataReader(pages={PAGE_ID: PageMeta(page_id=PAGE_ID, title="Revenue", text=CURRENT)})


# action -> (category, asset, context kwargs, the lines the record must hold, the table cells it must hold)
CASES = {
    "create_page": ("missing_context", f"table:{TABLE}", {},
                    [f"**Related assets:** {TABLE}"], []),
    "update_page": ("stale_context", f"page:{PAGE_ID}", {"metadata": _page_reader},
                    [f"**Page:** {PAGE_ID}", CURRENT], []),
    "consolidate_pages": ("conflicting_definitions", f"page:{PAGE_ID}", {"metadata": _page_reader},
                          [CURRENT], [f"Page {PAGE_ID}", "main.finance.mv_revenue", "main.sales.shipments"]),
    "assign_domain": ("missing_context", f"table:{TABLE}", {"domains": Tagged},
                      ["**Domain:** Finance", f"| {TABLE} | Finance | core |"], []),
    "create_subdomain": ("missing_context", f"table:{TABLE}", {"domains": Untagged},
                         ["create sub-domain <Parent>/synthetic", f"| {TABLE} |"], []),
}
PAGE_ACTIONS = ("create_page", "update_page", "consolidate_pages")


def _opposed(q):
    """Independent review identifies the responsible published Page, not just different names."""
    from genie_one_eval.recommend import ConfirmedPageConflict

    return ConfirmedPageConflict(run_id=RUN, question_id=q.id, repeat=1, trace_id=f"trace-{q.id}",
                                 responsible_page=PAGE_ID, page_definition=CURRENT, expected=q.expected_sources[0],
                                 expected_definition="Revenue excludes returned orders.")


def _substitution(q):
    cited = Citation(kind="page", ref=PAGE_ID, label="Revenue", url="https://example.com/revenue")
    obs = _obs(q.id).model_copy(update={"citations": [cited], "trace_id": f"trace-{q.id}"})

    def score(check_id, outcome, **kw):
        return Score(run_id=RUN, question_id=q.id, repeat=1, trace_id=obs.trace_id,
                     check_id=check_id, outcome=outcome, **kw)

    return obs, [citation_match(obs, q).model_copy(update={"trace_id": obs.trace_id}),
                 score("source_exists", "pass"), score("rows_match", "fail", reason="rows_differ"),
                 score("reference_wrong", "pass", grader_kind="ai", evidence={"pick": "reference_right"})]


def _run(action: str, drafter=None):
    category, asset, kw, _, _ = CASES[action]
    ctx = LeverContext(questions={q.id: q for q in QUESTIONS}, **{k: make() for k, make in kw.items()})
    diagnoses = [_diag(category, asset, q.id) for q in QUESTIONS]
    asks = [_obs(q.id) for q in QUESTIONS]
    support = {}
    if action == "consolidate_pages":
        asks, paired = zip(*(_substitution(q) for q in QUESTIONS), strict=True)
        support = {"scores": [s for pair in paired for s in pair], "conflicts": [_opposed(q) for q in QUESTIONS]}
    try:
        recs, refused = recommend(diagnoses, QUESTIONS, asks, lever_context=ctx, drafter=drafter, **support)
    except Exception as exc:  # noqa: BLE001 -- a draft's failure must ship the template, never fail the run
        raise AssertionError(f"recommend raised {type(exc).__name__}") from None
    assert refused == [], refused
    assert len(recs) == 1, recs  # non-zero cardinality: one grouped record to check
    return recs[0]


def test_wi_m2_20_consolidation_requires_an_independently_confirmed_pair_on_this_attempt():
    from dataclasses import replace

    from genie_one_eval.attribution.rules import diagnose_run
    from genie_one_eval.contracts.observation import PathEvent

    q, other = QUESTIONS
    obs, scores = _substitution(q)
    (diagnosis,), unplaced = diagnose_run([q], scores, [obs])
    assert not unplaced and (diagnosis.category, diagnosis.owner_role, diagnosis.asset_ref) == (
        "conflicting_definitions", "curator", f"page:{PAGE_ID}")
    ctx = LeverContext(metadata=_page_reader())
    drafter = FakeDrafter(answer=lambda b: PROSE)
    assert recommend([diagnosis], [q], [obs], scores, lever_context=ctx, drafter=drafter) == ([], [])
    assert not drafter.calls
    proof = _opposed(q)

    def actions(*proofs, checks=scores, context=ctx, answers=(obs,)):
        return recommend([diagnosis], [q], answers, checks, lever_context=context, conflicts=proofs)

    assert len(actions(proof)[0]) == 1
    for delta in ({"run_id": "other"}, {"question_id": other.id}, {"repeat": 2}, {"trace_id": "another"},
                  {"expected": other.expected_sources[0]}, {"responsible_page": "another-page"},
                  {"page_definition": "Old version."}, {"expected_definition": CURRENT}, {"expected_definition": " "}):
        assert actions(replace(proof, **delta)) == ([], [])
    assert actions(proof, proof) == ([], [])
    assert actions(proof, answers=[]) == ([], [])
    assert actions(proof, answers=[obs, obs]) == ([], [])
    assert actions(proof, answers=[obs.model_copy(update={"citations": []})]) == ([], [])
    read = PathEvent(seq=1, kind="sql_table", ref=f"table:{q.expected_sources[0].ref}", label="Read")
    assert actions(proof, answers=[obs.model_copy(update={"path": [read]})]) == ([], [])
    # A stale context can't substitute different names in the Page payload after validation.
    other_version = q.model_copy(update={"expected_sources": other.expected_sources})
    assert actions(proof, context=LeverContext(metadata=_page_reader(), questions={q.id: other_version})) == ([], [])
    assert actions(proof, context=LeverContext()) == ([], [])
    for check in ("route_match", "scope_match"):
        off = scores[0].model_copy(update={"check_id": check, "outcome": "fail"})
        assert actions(proof, checks=[*scores, off]) == ([], [])
    for missing in scores:
        assert actions(proof, checks=[*scores, missing]) == ([], [])
        assert actions(proof, checks=[s for s in scores if s is not missing]) == ([], [])
        for delta in ({"repeat": 0}, {"turn": 1}, {"trace_id": "another"}, {"persona": "analyst"}):
            changed = [s if s is not missing else s.model_copy(update=delta) for s in scores]
            assert actions(proof, checks=changed) == ([], [])
    for pick in ("reference_wrong", "both_right", "neither", "genie_one_correct", "none_of_these"):
        changed = scores[-1].model_copy(update={"evidence": {"pick": pick}})
        assert actions(proof, checks=[*scores[:-1], changed]) == ([], [])


def test_wi_m2_20_confirmation_does_not_spread_to_another_group_member():
    from dataclasses import replace

    q, other = QUESTIONS
    asks, paired = zip(*(_substitution(x) for x in QUESTIONS), strict=True)
    diagnoses = [_diag("conflicting_definitions", f"page:{PAGE_ID}", x.id) for x in QUESTIONS]
    (rec,), refused = recommend(diagnoses, QUESTIONS, asks, [s for pair in paired for s in pair],
                               lever_context=LeverContext(metadata=_page_reader()), conflicts=[_opposed(q)])
    assert not refused
    assert rec.evidence.question_ids == rec.expected_effect.question_ids == [q.id]
    assert other.expected_sources[0].ref not in rec.proposed_content
    assert _opposed(q).expected_definition not in rec.model_dump_json()
    stale = replace(_opposed(other), page_definition="An older definition.")
    assert recommend(diagnoses[::-1], QUESTIONS, asks, [s for pair in paired for s in pair],
                     lever_context=LeverContext(metadata=_page_reader()), conflicts=[stale, _opposed(q)]) == ([rec], [])


def _assert_invariants(r, action: str) -> None:
    """The record holds every required part, as the fixtures specify it."""
    _, _, _, lines, cells = CASES[action]
    assert r.action == action
    assert r.expected_effect.question_ids == ["q-1", "q-2"] and r.evidence.question_ids == ["q-1", "q-2"]
    text = r.proposed_content.splitlines()
    for line in lines:
        assert line in text or line in r.proposed_content, (action, line)
    row_cells = {c.strip() for ln in text if ln.startswith("|") for c in ln.strip().strip("|").split("|")}
    for cell in cells:
        assert cell in row_cells, (action, cell)
    if action in PAGE_ACTIONS:
        (synonyms,) = [ln for ln in text if ln.startswith("**Synonyms:** ")]
        assert set(TERMS) <= {t.strip() for t in synonyms.removeprefix("**Synonyms:** ").split(", ")}, synonyms
    assert "Unrelated" not in r.proposed_content and "Use a different definition." not in r.proposed_content


def _fail(brief):
    raise DraftFailed("drafter_error")


PATHS = {
    "template": (None, "no_llm_endpoint"),
    "valid_draft": (lambda: FakeDrafter(answer=lambda b: PROSE), "drafted"),
    "invalid_draft": (lambda: FakeDrafter(answer=lambda b: PROBE), "drafter_refused"),
    "fallback": (lambda: FakeDrafter(answer=_fail), "drafter_error"),
}


@pytest.mark.parametrize("path", list(PATHS))
@pytest.mark.parametrize("action", list(CASES))
def test_wi_m2_20_n1_every_path_keeps_the_actions_structure(action, path):
    make, reason = PATHS[path]
    r = _run(action, make() if make else None)
    _assert_invariants(r, action)
    assert r.evidence.draft.reason == reason
    template = _run(action)
    if reason == "drafted":
        assert r.evidence.draft.status == "drafted" and r.evidence.draft.prompt == DRAFT_TEXT.ref
        assert PROSE in r.proposed_content and r.proposed_content != template.proposed_content
    else:
        assert r.evidence.draft.status == "template" and r.proposed_content == template.proposed_content


@pytest.mark.parametrize("action", list(CASES))
def test_wi_m2_20_n1_reviewer_probe_ships_the_template(action):
    """Review r2 N1's probe, on each of the five actions: a draft replacing the whole artifact."""
    r = _run(action, FakeDrafter(answer=lambda b: PROBE))
    assert r.evidence.draft.model_dump() == {"status": "template", "reason": "drafter_refused", "prompt": DRAFT_TEXT.ref}
    assert r.proposed_content == _run(action).proposed_content
    _assert_invariants(r, action)


@pytest.mark.parametrize("prose", [
    "Plain words.\n\n**Synonyms:** none", "Text\n| a | b |", "Text\n## Heading", "Fill <this> in", "```\ncode\n```",
    "x" * 2001, "  ",
], ids=["field_label", "table_row", "heading", "placeholder", "fence", "too_long", "blank"])
@pytest.mark.parametrize("action", list(CASES))
def test_wi_m2_20_n1_a_draft_with_structure_of_its_own_ships_the_template(action, prose):
    r = _run(action, FakeDrafter(answer=lambda b: prose))
    assert r.evidence.draft.status == "template" and r.proposed_content == _run(action).proposed_content
    _assert_invariants(r, action)


@pytest.mark.parametrize("action", list(CASES))
def test_wi_m2_20_n1_a_filled_artifact_short_of_its_invariants_ships_the_template(action, monkeypatch):
    """The invariant check is the last step and decides on its own: a fill that loses a required
    line (whatever caused it) ships the template, ``drafter_refused``."""
    _, _, _, lines, cells = CASES[action]
    real = levers.fill
    lost = (lines + cells)[0] if action not in PAGE_ACTIONS else "**Synonyms:** "

    def lossy(artifact, prose):
        return "\n".join(ln for ln in real(artifact, prose).splitlines() if lost not in ln) + "\n"

    monkeypatch.setattr(levers, "fill", lossy)
    r = _run(action, FakeDrafter(answer=lambda b: PROSE))
    assert r.evidence.draft.model_dump() == {"status": "template", "reason": "drafter_refused", "prompt": DRAFT_TEXT.ref}
    _assert_invariants(r, action)


@pytest.mark.parametrize("action", list(CASES))
def test_wi_m2_20_n1_shortfall_names_each_missing_part(action):
    """``levers.shortfall`` itself: the template passes, and dropping or changing any required
    part (each term, line and cell the fixtures specify) is a shortfall."""
    category, asset, kw, lines, cells = CASES[action]
    ctx = LeverContext(questions={q.id: q for q in QUESTIONS}, **{k: make() for k, make in kw.items()})
    members = [_diag(category, asset, q.id) for q in QUESTIONS]
    artifact = levers.build(members, None, ctx)
    assert artifact.action == action
    assert levers.shortfall(artifact, artifact.content, members, ctx) is None  # the control
    filled = levers.fill(artifact, PROSE)
    assert levers.shortfall(artifact, filled, members, ctx) is None
    parts = [*lines, *cells, *(TERMS if action in PAGE_ACTIONS else ())]
    assert parts
    for part in parts:
        broken = filled.replace(part, "x", 1)
        assert broken != filled, part
        assert levers.shortfall(artifact, broken, members, ctx) is not None, (action, part)
    assert levers.shortfall(artifact, filled + "\n**Synonyms:** extra\n", members, ctx) is not None  # a label twice


@pytest.mark.parametrize("action, old, new", [
    ("assign_domain", "| Finance | core |", "| Finance | other |"),
    ("assign_domain", "| Finance | core |", "| Sales | core |"),
    ("assign_domain", "**Domain:** Finance", "**Domain:** Sales"),
    ("assign_domain", f"| {TABLE} |", "| main.synthetic.refunds_ledger |"),
    ("create_subdomain", "<Parent>/synthetic", "<Parent>/other"),
    ("create_subdomain", "<Parent>/synthetic", "Finance/synthetic"),
    ("update_page", PAGE_ID, "00000000-0000-4000-8000-000000000999"),
    ("consolidate_pages", "main.sales.shipments", "main.sales.returns"),
    ("create_page", f"**Related assets:** {TABLE}", "**Related assets:** main.synthetic.refunds_ledger"),
], ids=["tag_value", "tag_key", "domain", "asset", "child", "parent", "page_target", "expected_source", "related"])
def test_wi_m2_20_n1_a_changed_part_is_a_shortfall(action, old, new):
    """A required part changed, not dropped: the asset, domain, tag key and value, the parent and
    child, the target and the sources are each checked for their value."""
    category, asset, kw, _, _ = CASES[action]
    ctx = LeverContext(questions={q.id: q for q in QUESTIONS}, **{k: make() for k, make in kw.items()})
    members = [_diag(category, asset, q.id) for q in QUESTIONS]
    artifact = levers.build(members, None, ctx)
    filled = levers.fill(artifact, PROSE)
    assert old in filled
    assert levers.shortfall(artifact, filled.replace(old, new, 1), members, ctx) is not None


def test_wi_m2_20_n1_an_action_with_no_invariants_is_a_shortfall():
    """An allow-list: an action the invariants don't know ships its template."""
    import dataclasses

    ctx = LeverContext(questions={q.id: q for q in QUESTIONS})
    members = [_diag("missing_context", f"table:{TABLE}", q.id) for q in QUESTIONS]
    artifact = dataclasses.replace(levers.build(members, None, ctx), action="rename_page")
    assert levers.shortfall(artifact, artifact.content, members, ctx) == "unknown_action"
