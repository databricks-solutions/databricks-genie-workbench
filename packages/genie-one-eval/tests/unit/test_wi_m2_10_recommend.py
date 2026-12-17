"""The recommendation record, its templates, and the leakage firewall.

From F-049 the firewall is the one gate (``firewall.gate``, reasons ``corpus_text``,
``corpus_number``, ``gate_error``) over the run's ``BenchmarkCorpus`` (``recommend/corpus.py``).
F-039's rules that still hold are checked here against the gate; the registered-form shape rule
(``unvetted_text``) and the benchmark echo (``benchmark_leak``) are retired with ADR-110 and their
tests removed. Synthetic diagnoses, questions and results only.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import pytest

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Column, Observation, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.recommendation import LEVERS, Recommendation, recommendation_id
from genie_one_eval.contracts.score import Score
from genie_one_eval.recommend import LEAKAGE, NO_OWNER, label, recommend
from genie_one_eval.recommend import firewall, levers, templates
from genie_one_eval.recommend.artifact import Artifact, LeverContext
from genie_one_eval.recommend.corpus import BenchmarkCorpus, CorpusUnavailable, build_corpus
from genie_one_eval.scorers.exact import ReferenceResult

RUN = "00000000-0000-4000-8000-0000000000b2"
T0 = datetime(2026, 10, 1, 12, 0, tzinfo=timezone.utc)
MV = "main.finance.mv_revenue"
TBL = "main.finance.orders"
PAGE = "00000000-0000-4000-8000-000000000101"
AGENT = "0123456789abcdef0123456789abcdef"
SEEDED = ("wrong_agent", "wrong_query_in_agent")  # their seeds pass the gate only for agent_author


def q(qid: str = "q-1", text: str = "How much net revenue did the northern stores book in October?", **kw) -> Question:
    return Question(id=qid, question=text, **kw)


def d(qid: str = "q-1", category: str = "stale_context", asset: str | None = f"table:{TBL}", confidence: str = "exact",
      step: int = 2, owner: str = "source_owner") -> Diagnosis:
    return Diagnosis(run_id=RUN, question_id=qid, step=step, category=category, owner_role=owner, asset_ref=asset,
                     reason="A synthetic reason.", confidence=confidence, provisional=True, inconsistent=False, secondary=[])


def owner_for(category: str) -> str:
    """The owner role the attribution rules give the category's diagnosis, where the gate cares:
    benchmark-owner text (seeds, a Benchmark fix) carries the question and passes only for them."""
    return "agent_author" if category in SEEDED else "question_set_author" if category == "benchmark_fix" else "source_owner"


def obs(qid: str = "q-1", repeat: int = 1, rows=(("north", 12.5),)) -> Observation:
    result = QueryResult(item_id="i1", columns=[Column(name="region"), Column(name="revenue")], row_count=len(rows),
                         rows_sample=[list(r) for r in rows], rows_hash="h")
    return Observation(run_id=RUN, question_id=qid, repeat=repeat, identity="app", status="completed", asked_at=T0,
                       polls=1, final_answer="ok", result=[result])


def build(diagnoses, questions=None, observations=None, **kw):
    return recommend(diagnoses, questions or [q()], observations if observations is not None else [obs()], **kw)


# --- AC-WI-M2-10.1 ----------------------------------------------------------------------------


def test_wi_m2_10_a_diagnosis_yields_exactly_one_recommendation_with_every_field():
    recs, refused = build([d()])
    assert refused == [] and len(recs) == 1
    r = recs[0]
    # No metadata reader: no current comment can be read, so the comment is added.
    assert (r.lever, r.action, r.target_ref, r.owner_role) == ("comment", "add_comment", f"table:{TBL}", "source_owner")
    assert r.owner_ref == NO_OWNER and r.proposed_content.strip()
    assert r.theme_id is None and r.rank_score is None and r.verification_status == "pending"
    assert r.reach == "asset" and r.prerequisites.items
    assert r.evidence.category == "stale_context" and r.evidence.question_ids == ["q-1"] and r.evidence.items
    assert r.expected_effect.question_ids == ["q-1"]
    assert r.recommendation_id == recommendation_id(RUN, "comment", f"table:{TBL}", "stale_context")
    row = r.to_row()
    for column in ("lever", "action", "target_ref", "owner_role", "owner_ref", "proposed_content", "evidence_json",
                   "expected_effect_json", "reach", "prerequisites_json", "confidence", "verification_status"):
        assert row[column] is not None, column
    assert row["theme_id"] is None and row["rank_score"] is None
    assert Recommendation.from_row(row) == r


def test_wi_m2_10_expected_effect_is_the_questions_with_the_same_target_and_category():
    diagnoses = [d("q-1"), d("q-2"), d("q-3", category="out_of_scope_source"), d("q-4", asset=f"table:{MV}")]
    questions = [q(f"q-{i}", f"Question number {w} about synthetic stores?") for i, w in
                 zip(range(1, 5), ("one", "two", "three", "four"))]
    recs, _ = build(diagnoses, questions, [])
    by_target = {(r.target_ref, r.category): r for r in recs}
    assert by_target[(f"table:{TBL}", "stale_context")].expected_effect.question_ids == ["q-1", "q-2"]
    assert by_target[(f"table:{TBL}", "out_of_scope_source")].expected_effect.question_ids == ["q-3"]
    assert by_target[(f"table:{MV}", "stale_context")].expected_effect.question_ids == ["q-4"]
    # Every diagnosis is in exactly one recommendation.
    listed = [qid for r in recs for qid in r.evidence.question_ids]
    assert sorted(listed) == ["q-1", "q-2", "q-3", "q-4"]


def test_wi_m2_10_a_null_asset_targets_the_question_and_is_never_grouped():
    # recommendation 1.9: a context fix with no source to change proposes nothing; a
    # category that acts with no asset (seeds here) still targets its question, one each.
    recs, _ = build([d("q-1", "unsupported_claim", None), d("q-2", "unsupported_claim", None)],
                    [q("q-1"), q("q-2", "Which synthetic district sold the most units?")], [])
    assert recs == []
    recs, _ = build([d("q-1", "wrong_query_in_agent", None, owner="agent_author"),
                     d("q-2", "wrong_query_in_agent", None, owner="agent_author")],
                    [q("q-1"), q("q-2", "Which synthetic district sold the most units?")], [])
    assert sorted(r.target_ref for r in recs) == ["question:q-1", "question:q-2"]


@pytest.mark.parametrize("category,asset,lever,action", [
    ("missing_context", None, "page", "create_page"),
    ("missing_context", f"metric_view:{MV}", "page", "create_page"),
    ("stale_context", f"page:{PAGE}", "page", "update_page"),
    ("wrong_agent", f"agent:{AGENT}", "auto_optimize_seeds", "seed_benchmark"),
    ("wrong_query_in_agent", None, "auto_optimize_seeds", "seed_benchmark"),
    ("benchmark_fix", "question:q-1", "benchmark_fix", "fix_reference"),
])
def test_wi_m2_10_eligible_categories_have_a_lever_and_action_of_the_contract(category, asset, lever, action):
    recs, refused = build([d(category=category, asset=asset, owner=owner_for(category))])
    assert refused == []
    assert (recs[0].lever, recs[0].action) == (lever, action)
    assert action in LEVERS[lever][2]


@pytest.mark.parametrize("category", ["hidden_from_identity", "unsupported_claim", "vague_context", "conflicting_definitions"])
@pytest.mark.parametrize("asset", [None, f"metric_view:{MV}", f"table:{TBL}", f"page:{PAGE}", f"agent:{AGENT}"])
def test_wi_m2_10_a_stored_category_and_asset_alone_are_not_edit_evidence(category, asset):
    seen = []
    assert build([d(category=category, asset=asset)], owner=lambda *args: seen.append(args)) == ([], [])
    assert not seen


@pytest.mark.parametrize("category", ["stale_context", "out_of_scope_source", "missing_context"])
@pytest.mark.parametrize("asset", ["dashboard:summary", "agent:another", "table:malformed"])
def test_wi_m2_10_an_uneditable_layer_never_falls_back_to_an_unrelated_page(category, asset):
    errors = []
    assert build([d(category=category, asset=asset)], errors=errors) == ([], [])
    assert not errors


def test_wi_m2_10_hidden_never_gets_a_create_action_and_names_the_missing_privilege():
    findings = [{"ref": TBL, "kind": "table", "outcome": "hidden_from_identity", "missing_privilege": "SELECT"}]
    exists = Score(run_id=RUN, question_id="q-1", repeat=1, check_id="source_exists", outcome="fail",
                   reason="hidden_from_identity", evidence={"findings": findings})
    recs, _ = build([d(category="hidden_from_identity", owner="platform_admin")], scores=[exists])
    r = recs[0]
    assert (r.lever, r.action) == ("access", "grant_access") and not r.action.startswith("create_")
    assert f"SELECT ON TABLE {TBL}" in r.proposed_content


def test_wi_m2_10_an_owner_lookup_fills_owner_ref():
    recs, _ = build([d()], owner=lambda diagnosis, target: "finance-owners")
    assert recs[0].owner_ref == "finance-owners"


# --- AC-WI-M2-10.2 ----------------------------------------------------------------------------


@pytest.mark.parametrize("category,confidence,expected", [
    ("stale_context", "exact", "Likely"),
    ("vague_context", "ai", "Possible"),
    ("benchmark_fix", "ai", "Possible"),
    ("wrong_query_in_agent", "exact", "Likely"),
    ("unsupported_claim", "exact", "Possible"),  # label_rule: a facts-only miss (A-02)
    ("unsupported_claim", "ai", "Possible"),
])
def test_wi_m2_10_likely_only_for_an_exact_diagnosis_else_possible(category, confidence, expected):
    diagnosis = d(category=category, confidence=confidence, owner=owner_for(category))
    recs, _ = build([diagnosis])
    assert label(diagnosis) == expected
    if category in ("unsupported_claim", "vague_context"):
        assert recs == []
    else:
        assert [r.confidence for r in recs] == [expected]


def test_wi_m2_10_a_group_with_one_possible_member_is_possible():
    recs, _ = build([d("q-1"), d("q-2", confidence="ai")], [q("q-1"), q("q-2", "Which synthetic district sold most?")], [])
    assert [r.confidence for r in recs] == ["Possible"]


def test_wi_m2_10_no_other_label_is_written():
    with pytest.raises(ValueError, match="confidence"):
        Recommendation.model_validate({**build([d()])[0][0].model_dump(), "confidence": "Certain"})


# --- AC-WI-M2-10.3, on the gate ----------------------------------------------------------------


def test_wi_m2_10_proposed_text_containing_a_question_is_dropped_as_leakage():
    # The question's text is the Page template's own title: the content carries it verbatim.
    recs, refused = build([d(category="missing_context", asset=None)], [q(text="Definition needed")])
    assert recs == []
    assert [(s.question_id, s.repeat, s.check_id, s.outcome, s.reason) for s in refused] == [
        ("q-1", 0, "recommendation", "not_evaluable", LEAKAGE)]
    assert refused[0].evidence == {"firewall": firewall.CORPUS_TEXT}


def test_wi_m2_10_proposed_text_containing_a_sample_value_is_dropped_as_leakage():
    recs, refused = build([d()], observations=[obs(rows=((TBL, 3),))])  # the whole table name was sampled
    assert recs == [] and refused[0].evidence == {"firewall": firewall.CORPUS_TEXT}


def test_wi_m2_10_a_reference_value_is_in_the_corpus_too():
    refs = {"q-1": ReferenceResult(columns=["x"], rows=[[TBL]])}
    recs, refused = build([d()], observations=[], references=refs)
    assert recs == [] and refused[0].reason == LEAKAGE and refused[0].evidence == {"firewall": firewall.CORPUS_TEXT}


def test_wi_m2_10_every_grouped_question_gets_its_leakage_row():
    recs, refused = build([d("q-1"), d("q-2")], [q("q-1"), q("q-2", "Which synthetic district sold most?")],
                          [obs(rows=((TBL, 1),))])
    assert recs == [] and sorted(s.question_id for s in refused) == ["q-1", "q-2"]


QUESTION = "How much net revenue did the northern stores book in October?"


def corp(cells=("EMEA", 12.5), question: str = QUESTION) -> BenchmarkCorpus:
    """The run's corpus for one question and one sampled row of ``cells`` (no answer text)."""
    result = QueryResult(item_id="i1", columns=[Column(name=f"c{i}") for i in range(len(cells))], row_count=1,
                         rows_sample=[list(cells)], rows_hash="h")
    o = Observation(run_id=RUN, question_id="q-1", repeat=1, identity="app", status="completed", asked_at=T0,
                    polls=1, final_answer=None, result=[result])
    return build_corpus([q(text=question)], [o], {})


CORPUS = corp()
CLEAN = levers.build(d(), None, LeverContext())  # stale_context on a table: the comment lever, one identifier


def gated(a: Artifact, corpus: BenchmarkCorpus, owner_role: str = "source_owner") -> str | None:
    return firewall.gate(a.content, corpus, lever=a.lever, owner_role=owner_role, identifiers=a.identifiers,
                         current_text=a.current_text)


def text_gate(text: str, corpus: BenchmarkCorpus = CORPUS, **kw) -> str | None:
    return firewall.gate(text, corpus, lever="page", owner_role="curator", **kw)


def test_wi_m2_10_the_gate_passes_a_clean_template_with_its_identifiers():
    assert CLEAN.identifiers == (TBL,)
    assert gated(CLEAN, CORPUS) is None


@pytest.mark.parametrize("category,asset", [
    ("hidden_from_identity", f"table:{TBL}"), ("hidden_from_identity", f"page:{PAGE}"), ("hidden_from_identity", None),
    ("missing_context", f"metric_view:{MV}"), ("missing_context", None),
    ("stale_context", f"page:{PAGE}"), ("vague_context", None), ("unsupported_claim", f"column:{TBL}.amount"),
    ("conflicting_definitions", f"page:{PAGE}"), ("conflicting_definitions", f"table:{TBL}"),
    ("conflicting_definitions", f"agent:{AGENT}"), ("conflicting_definitions", None),
    ("wrong_agent", f"agent:{AGENT}"), ("wrong_query_in_agent", None), ("benchmark_fix", "question:q-1"),
])
def test_wi_m2_10_every_template_the_code_makes_is_admitted_on_a_clean_corpus(category, asset):
    diagnosis = d(category=category, asset=asset, owner=owner_for(category))
    a = levers.build(diagnosis, "SELECT", LeverContext(questions={"q-1": q()}))
    assert gated(a, CORPUS, diagnosis.owner_role) is None, (category, asset)


def test_wi_m2_10_seeds_carry_no_question_text_and_pass_the_gate_as_a_shape():
    """AC-33 (recommendation 1.11, JR-1 P0-3): an Auto-Optimize seed carries no question text, so it is no longer
    benchmark content: the seed is gated at agent_author like any text. A curated question has no stored shape, so
    the template's form carries its ID alone."""
    ctx = LeverContext(questions={"q-1": q()})
    for category in SEEDED:
        a = levers.build(d(category=category, asset=None, owner="agent_author"), None, ctx)
        assert QUESTION not in a.content, category
        assert gated(a, CORPUS, "agent_author") is None
        assert gated(a, CORPUS, "source_owner") is None  # the destination, not the owner role, decides


def test_wi_m2_10_conflicting_definitions_with_no_asset_ships_a_vettable_proposal():
    """qa's al-m1-04: a conflicting_definitions diagnosis with no asset_ref. Before, its target
    fell back to the question, whose ID filled {name} and failed the name pattern, so the
    recommendation was dropped. Now it gets the slot-free form, as every other category does with
    no asset, and ships."""
    question = q("al-m1-04", "How is on-time performance defined in our flight operations data?")
    diagnosis = d(qid="al-m1-04", category="conflicting_definitions", asset=None, owner="curator")
    t = templates.template(diagnosis)
    assert (t.lever, t.action, t.form, t.slots) == ("page", "consolidate_pages", templates._CONSOLIDATE_NONE, {})
    assert "al-m1-04" not in t.content and "**Cited:** none in scope" in t.content
    corpus = build_corpus([question], [], {})
    assert gated(levers.from_template(t), corpus, "curator") is None
    # recommendation 1.9: the template still builds, but with no source to consolidate
    # no fix is proposed, so the question's ID is never a fix's subject or owner.
    recs, refused = recommend([diagnosis], [question], [])
    assert refused == [] and recs == []


@pytest.mark.parametrize("asset,slots", [(f"table:{TBL}", {"name": TBL}), (f"page:{PAGE}", {"page": PAGE}),
                                         (f"agent:{AGENT}", {"name": AGENT})])
def test_wi_m2_10_conflicting_definitions_with_an_asset_keeps_its_named_form(asset, slots):  # the fallback's control
    t = templates.template(d(category="conflicting_definitions", asset=asset))
    assert t.slots == slots and t.form != templates._CONSOLIDATE_NONE


def test_wi_m2_10_a_question_split_over_lines_is_question_text():
    text = "Intro\n" + QUESTION.replace(" ", "\n").upper() + "\nOutro\n"
    assert text_gate(text) == firewall.CORPUS_TEXT
    assert text_gate("Intro\nOutro\n") is None  # the control


def test_wi_m2_10_an_empty_corpus_refuses_everything():
    # A corpus that can't be built refuses every text of the run, with CorpusUnavailable's reason.
    for questions in ([], [q(text="  ")], [q(text="?!")]):
        with pytest.raises(CorpusUnavailable) as no:
            build_corpus(questions, [obs()], {})
        assert no.value.args[0] == "no_question_text"
    recs, refused = recommend([d("q-1"), d("q-2", "missing_context", None)], [q("q-1", "  "), q("q-2")], [obs()])
    assert recs == [] and [(s.question_id, s.reason, s.evidence) for s in refused] == [
        ("q-1", LEAKAGE, {"firewall": "no_question_text"}), ("q-2", LEAKAGE, {"firewall": "no_question_text"})]
    # A corpus handed in unavailable refuses the same way; an empty one handed to the gate is gate_error.
    recs, refused = build([d()], corpus=CorpusUnavailable("read_failed"))
    assert recs == [] and refused[0].evidence == {"firewall": "read_failed"}
    assert gated(CLEAN, BenchmarkCorpus(frozenset(), frozenset(), {})) == firewall.GATE_ERROR


# --- review r1 #3: every cell type, numbers in canonical form ---------------------------------


@pytest.mark.parametrize("cell,written", [
    (True, "true"), (False, "False"), ("EMEA", "emea"), (12.5, "12.50"), (12.5, "+1.25e1"), (12.5, "-12.5"),
    (1234.5, "1,234.5"), (1234.5, "1_234.50"), (1234, "1,234"), (7, "7.0"), ("12.50", "12.5"), ("1,234", "1234"),
    (0.5, ".5"),
])
def test_wi_m2_10_a_sampled_value_is_refused_in_any_written_form(cell, written):
    expected = firewall.CORPUS_TEXT if isinstance(cell, bool) or cell == "EMEA" else firewall.CORPUS_NUMBER
    assert text_gate(f"-- The figure was {written} last time.\n", corp([cell])) == expected, (cell, written)


@pytest.mark.parametrize("cell,written", [(12.5, "112.55"), ("EMEA", "EMEAN"), (5, "q5"), (True, "untrue")])
def test_wi_m2_10_a_value_inside_a_longer_token_is_no_leak(cell, written):
    assert text_gate(f"-- See {written} here.\n", corp([cell])) is None


@pytest.mark.parametrize("value,expected", [
    ("main.finance.orders", firewall.CORPUS_TEXT), ("MAIN.FINANCE.ORDERS", firewall.CORPUS_TEXT),
    ("orders", None), ("finance", None),  # a part of the identifier, never the whole: copied, not added
])
def test_wi_m2_10_a_slot_is_refused_only_when_the_whole_identifier_is_a_sampled_value(value, expected):
    assert gated(CLEAN, corp([value])) == expected


# --- recommendation 1.2 gate.identifiers: a metadata identifier is one token -------------------


def test_wi_m2_10_a_metadata_identifier_is_compared_whole():
    """A Page ID ending 101 passes beside a sampled 101 (or 0): its digit runs are never numbers.
    The same ID equal to a corpus value is refused."""
    a = levers.build(d(category="stale_context", asset=f"page:{PAGE_101}"), None, LeverContext())
    assert PAGE_101 in a.identifiers
    for cell in (101, 0, "101", 4000):
        assert gated(a, corp([cell])) is None, cell
    assert gated(a, corp([PAGE_101])) == firewall.CORPUS_TEXT
    assert gated(a, corp([PAGE_101.upper()])) == firewall.CORPUS_TEXT


def test_wi_m2_10_an_engine_added_number_beside_an_identifier_is_refused():
    c = corp([101])
    assert text_gate(f"**Page:** {PAGE_101}\n", c, identifiers=[PAGE_101]) is None  # the control
    assert text_gate(f"**Page:** {PAGE_101} has 101 rows.\n", c, identifiers=[PAGE_101]) == firewall.CORPUS_NUMBER
    # touching the ID, still the engine's number
    assert text_gate(f"**Page:** {PAGE_101}-101\n", c, identifiers=[PAGE_101]) == firewall.CORPUS_NUMBER


def test_wi_m2_10_the_identifier_spans_are_where_the_slots_went():
    t = templates.template(d(category="hidden_from_identity", owner="platform_admin"), "SELECT")
    assert [t.content[a:b] for a, b in t.identifier_spans] == ["SELECT", TBL]
    seeds = templates.template(d("q-7", "wrong_query_in_agent", None))  # a form with {{ }} escapes
    assert [seeds.content[a:b] for a, b in seeds.identifier_spans] == ["q-7"]


# --- review r2, as recommendation 1.2 rules: slot type x corpus type, on the production templates ---
# Each slot type the templates fill, holding a value that is also a sampled cell of each kind the
# corpus keeps (text, number, boolean). A slot is one identifier (gate.identifiers): refused when the
# whole of it equals the sampled value, as text or as one number; a part of it (a dotted part, a
# digit run) never is. ADR-110 retired the slot-pattern rule, so a value no pattern would spell is
# compared like any other.

PAGE_101 = "00000000-0000-4000-8000-000000000101"
TEXT, NUMBER = firewall.CORPUS_TEXT, firewall.CORPUS_NUMBER
MATRIX = [
    # (pair id, diagnosis, privilege, sampled cell, expected)
    ("name-string", d(asset="table:main.finance.orders"), None, "main.finance.orders", TEXT),
    ("name-string-part", d(asset="table:main.finance.orders"), None, "orders", None),
    ("name-number", d(asset="column:12"), None, 12.0, NUMBER),  # the whole name is one number
    ("name-number-text", d(asset="column:12"), None, "12.00", NUMBER),
    ("name-number-part", d(asset="table:main.finance.12"), None, 12.0, None),
    ("name-boolean", d(asset="column:true"), None, True, TEXT),
    ("name-boolean-part", d(asset="table:main.finance.true"), None, True, None),
    ("page-string", d(asset=f"page:{PAGE_101}"), None, PAGE_101, TEXT),
    ("page-number", d(asset=f"page:{PAGE_101}"), None, 101, None),  # a digit run inside the ID
    ("page-boolean", d(asset="page:true"), None, True, TEXT),
    ("question-string", d("north", "wrong_query_in_agent", None), None, "north", TEXT),
    ("question-number", d("12.50", "wrong_query_in_agent", None), None, 12.5, NUMBER),  # the reviewer's
    ("question-boolean", d("true", "wrong_query_in_agent", None), None, True, TEXT),
    ("privilege-string", d(category="hidden_from_identity", owner="platform_admin"), "SELECT", "select", TEXT),
    ("privilege-number", d(category="hidden_from_identity", owner="platform_admin"), "12", 12, NUMBER),
    ("privilege-boolean", d(category="hidden_from_identity", owner="platform_admin"), "TRUE", True, TEXT),
]


@pytest.mark.parametrize("pair,diagnosis,privilege,cell,expected", MATRIX, ids=[m[0] for m in MATRIX])
def test_wi_m2_10_every_slot_type_holding_every_sampled_type_is_refused(pair, diagnosis, privilege, cell, expected):
    t = templates.template(diagnosis, privilege)
    assert t.form in templates.FORMS  # a production template, not a test-only form
    a = levers.from_template(t)
    # The diagnoses keep their source_owner/platform_admin role: a seed routed there is gated too.
    assert gated(a, corp([cell]), diagnosis.owner_role) == expected, pair
    # The control: the same proposal beside an unrelated sample passes.
    assert gated(a, corp(["unrelated-cell"]), diagnosis.owner_role) is None, pair


def test_wi_m2_10_the_matrix_covers_every_slot_type_and_corpus_type():
    slots = {m[0].split("-")[0] for m in MATRIX}
    kinds = {m[0].split("-")[1] for m in MATRIX}
    assert {"question" if s == "question_id" else s for s in templates.SLOTS} == slots
    assert kinds == {"string", "number", "boolean"}
    for slot in slots:
        assert {m[0].split("-")[1] for m in MATRIX if m[0].split("-")[0] == slot} >= kinds, slot


def test_wi_m2_10_the_sample_check_reads_the_rendered_text_whole():
    t = templates.template(d("12.50", "wrong_query_in_agent", None))
    corpus = corp([12.5])
    assert text_gate(t.content, corpus, identifiers=["12.50"]) == firewall.CORPUS_NUMBER  # the whole ID is the number
    assert text_gate(t.form, corpus) is None  # the slot is where the value is


@pytest.mark.parametrize("cell", [datetime(2026, 1, 1), b"raw", {"a": 1}, [1], float("nan"), float("inf"),
                                  Decimal("1.5")])
def test_wi_m2_10_a_cell_type_the_firewall_doesnt_handle_refuses_every_proposal(cell):
    refs = {"q-1": ReferenceResult(columns=["x", "y"], rows=[["EMEA", cell]])}
    with pytest.raises(CorpusUnavailable) as no:
        build_corpus([q()], [], refs)
    assert no.value.args[0] == "unsupported_value_type"
    recs, refused = build([d()], observations=[], references=refs)
    assert recs == [] and refused[0].evidence == {"firewall": "unsupported_value_type"}


def test_wi_m2_10_the_corpus_reads_every_sample_and_reference_cell():
    refs = {"q-1": ReferenceResult(columns=["x", "y"], rows=[[True, "south"]])}
    corpus = build_corpus([q()], [obs(rows=(("north", 12.5),))], refs)
    assert {"north", "south", "true"} <= corpus.texts and corpus.numbers == {firewall.canonical_number("12.5")}


# --- AC-WI-M2-10.4 ----------------------------------------------------------------------------


def test_wi_m2_10_a_benchmark_fix_goes_to_the_question_set_author_with_reference_sql_and_rows():
    question = q(reference_sql="SELECT region, SUM(x) FROM t GROUP BY region")
    refs = {"q-1": ReferenceResult(columns=["region", "revenue"], rows=[["south", 9.0]])}
    fix = d(category="benchmark_fix", asset="question:q-1", confidence="ai", step=4, owner="question_set_author")
    recs, refused = recommend([fix], [question], [obs()], references=refs)
    assert refused == [] and len(recs) == 1
    r = recs[0]
    assert (r.lever, r.action, r.owner_role, r.target_ref) == ("benchmark_fix", "fix_reference", "question_set_author", "question:q-1")
    kinds = {(i.kind, i.ref): i.detail for i in r.evidence.items}
    assert {("reference_sql", "question:q-1"), ("rows_diff", "reference"), ("rows_diff", "answer:repeat=1:item=i1")} <= set(kinds)
    assert kinds[("reference_sql", "question:q-1")] == question.reference_sql
    assert "south" in kinds[("rows_diff", "reference")]
    assert "north" in kinds[("rows_diff", "answer:repeat=1:item=i1")]
    assert question.reference_sql not in r.proposed_content


def test_wi_m2_10_a_benchmark_fix_is_never_batched_with_a_context_fix():
    fix = d("q-1", category="benchmark_fix", asset="question:q-1", confidence="ai", step=4, owner="question_set_author")
    # An undefined term has no asset. Both recommendations legitimately use the same question target.
    context = d("q-1", category="missing_context", asset=None, owner="curator")
    recs, refused = build([fix, context], [q(key_terms=["net revenue"])])
    assert not refused and {r.target_ref for r in recs} == {"question:q-1"}
    assert len({r.recommendation_id for r in recs}) == 2
    assert sorted((r.lever, r.category) for r in recs) == [("benchmark_fix", "benchmark_fix"), ("page", "missing_context")]
    assert build([d(category="missing_context", asset="question:q-1")]) == ([], [])


# --- AC-WI-M2-10.5 ----------------------------------------------------------------------------


def test_wi_m2_10_a_not_evaluable_question_gets_no_recommendation():
    recs, refused = build([d("q-1")], [q("q-1"), q("q-2", "Which synthetic district sold most?")], [obs("q-2")])
    assert [r.evidence.question_ids for r in recs] == [["q-1"]] and refused == []
    assert build([], [q("q-2")], [obs("q-2")]) == ([], [])
