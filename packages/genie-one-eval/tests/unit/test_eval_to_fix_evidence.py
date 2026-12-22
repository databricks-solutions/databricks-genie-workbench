"""Paired diagnostic probes for the public sales cases. Nothing here grades a customer run."""

from dataclasses import replace

import pytest
from genie_one_eval.scorers.ai import Verdict
from genie_one_eval.scorers.exact import (
    RESULT_SET_INCOMPLETE,
    headline_values,
    parse_numbers,
    row_match,
    shown_complete,
)
from genie_one_eval.scorers.facts import missing_values
from genie_one_eval.scorers.prompts import (
    CONTEXT_SUFFICIENCY,
    CORRECTNESS,
    GROUNDEDNESS,
    REFERENCE_WRONG,
)
from genie_one_eval.scorers.sources import MAX_ROWS

from . import seeded_defects as sd
from ._generation_sales import GROSS, NET, QUESTION, Ledger
from .test_eval_to_fix import CASES, _actual, _proposal, _reading, replay
from .test_eval_to_fix_context import OPENING, Q2
from .test_generated_answer_controls import _answer


def _reply(text, *, facts=(), response=None, sql=None, judged=True):
    given = {**CASES["sales_control"]["given"], "answer": text, "handoff": None, "cited": ["orders"]}
    case = replay(given, None).case
    question = case.question.model_copy(update={"reference_sql": sql, "expected_facts": list(facts),
                                                "expected_answer": response})
    env = replace(case.faulted, verdicts=((CORRECTNESS, Verdict(judged, "Synthetic")),))
    return sd.run_case(replace(case, question=question, faulted=env), faulted=True, answer="wrong")


@pytest.mark.parametrize("facts,response,sql,expected,check,answer", [
    ([], None, None, None, None, None),
    ([], "Sales were $4.2M.", None, "no_expected_facts", "correctness", "fail"),
    (["Sales were $4.2M."], None, None, "values_found", "facts_match", "fail"),
    (["Sales were $4.2M."], "Sales were $4.2M.", None, "values_found", "facts_match", "fail"),
    (["Sales were positive."], None, None, "no_expected_values", "facts_match", None),
    (["Sales were $4.2M."], None, NET, "values_found", "rows_match", "pass"),
])
def test_mentioning_a_value_is_not_asserting_it_or_deciding_the_published_answer(
        facts, response, sql, expected, check, answer):
    text = "Northeast sales were not $4.2M."
    run = _reply(text, facts=facts, response=response, sql=sql, judged=False)
    deciding, counted, scores = _reading(run)
    assert (deciding, counted) == (check, answer)
    packets = dict(run.packets)
    assert (CORRECTNESS.ref in packets) == bool(facts or response)
    if facts or response:
        packet = packets[CORRECTNESS.ref]
        assert packet.get("expected_facts", []) == facts
        assert packet.get("expected_response") == response
        assert packet["answer"].startswith(text)
        assert scores["correctness"].outcome == "fail"
        assert scores["facts_match"].reason == expected
    if facts:
        assert packets[CONTEXT_SUFFICIENCY.ref]["expected_facts"] == facts
        assert "answer" not in packets[CONTEXT_SUFFICIENCY.ref]
    assert "expected_facts" not in packets[GROUNDEDNESS.ref]
    assert "expected_response" not in packets[GROUNDEDNESS.ref]


def test_a_wrong_period_can_be_supported_by_the_returned_rows_but_still_be_the_wrong_answer():
    run = _reply("Last quarter, Northeast net sales were $4.2M.", response="This quarter: $4.2M.", judged=False)
    _, counted, checks = _reading(run)
    assert checks["groundedness"].outcome == "pass" and counted == "fail"
    # A simulated judge cannot recover a hidden period from a column called 'total'.
    fields = dict(run.packets)[GROUNDEDNESS.ref]
    assert fields["result_rows"][0]["columns"] == ["total"]
    assert "This quarter" not in str(fields)


def test_context_and_grounding_see_the_same_prefix_not_the_rest_of_a_long_result():
    case = _reply("Total sales were $4.2M.", facts=["Sales were $4.2M."]).case
    rows = tuple((n,) for n in range(MAX_ROWS)) + ((4_200_000,),)
    case = replace(case, wrong=replace(case.wrong, rows=rows))
    run = sd.run_case(case, faulted=True, answer="wrong")
    assert len(run.observations[0].result[0].rows_sample) == MAX_ROWS + 1
    packets = dict(run.packets)
    item, = packets[GROUNDEDNESS.ref]["result_rows"]
    assert [item] == packets[CONTEXT_SUFFICIENCY.ref]["result_rows"]
    assert item["row_count"] == MAX_ROWS + 1 and len(item["rows"]) == MAX_ROWS
    assert "4200000" not in str(item["rows"])


def _single_figure(question, obs, rows):
    """Shadow only: two closed sales examples with known measures and dates, not general prose."""
    sql = {QUESTION: NET, OPENING: Q2}.get(question.question)
    if (not sql or question.reference_sql != sql or len(obs.query_items) != 1 or len(obs.result) != 1
            or RESULT_SET_INCOMPLETE in (obs.path_reasons or []) or rows.outcome != "pass" or rows.repeat != obs.repeat
            or rows.check_id != "rows_match" or question.id != obs.question_id or rows.turn != obs.turn
            or (rows.persona or "base") != (obs.persona or "base") or rows.trace_id != obs.trace_id
            or rows.question_id != obs.question_id or rows.run_id != obs.run_id):
        return "insufficient"
    item, result = obs.query_items[0], obs.result[0]
    if (item.sql != sql or not shown_complete(result) or item.item_id != result.item_id
            or rows.evidence.get("item_id") != item.item_id
            or rows.evidence.get("columns") != [{"reference": 0, "answer": 0}]):
        return "insufficient"
    amounts = _sales_amounts(obs, q1=sql == NET)
    if amounts is None:
        return "insufficient"
    claim, value = amounts
    return "contradiction" if missing_values(claim, "$" + value) else "consistent"


def _sales_amounts(obs, *, q1):
    """Only the two literal sales sentence forms and one already linked result. No comparison yet."""
    cells = headline_values(None, obs.result)
    if len(cells) != 1 or cells[0].unit:
        return None
    # Allow a trailing recorded hand-off link, never arbitrary text after the claim.
    text = obs.final_answer or ""
    for c in obs.citations:
        if c.kind == "agent" and obs.handoff and c.ref == obs.handoff.agent_id and c.label == "Sales":
            text = text.removesuffix(" " + sd._cite(c.label, c.url))
    dollars = [n.text for n in parse_numbers(text) if n.unit == "$"]
    if len(dollars) != 1:
        return None
    plain = text == f"Northeast net sales were {dollars[0]}."
    bold = q1 and text == f"Northeast net sales in Q1 were **{dollars[0]}**."
    if not (plain or bold):
        return None
    return dollars[0], cells[0].value


@pytest.mark.parametrize("headline,expected", [
    ("Northeast net sales in Q1 were **$4.2M**.", "consistent"),
    ("Northeast net sales in Q1 were **$4,200,000**.", "consistent"),
    ("Northeast net sales in Q1 were **$4M**.", "consistent"),
    ("Northeast net sales in Q1 were **$4.5M**.", "contradiction"),
    ("Northeast net sales in Q1 were **-$4.2M**.", "contradiction"),
    ("Northeast net sales in Q1 were **$42M**.", "contradiction"),
    ("Northeast net sales in Q1 were **4.2%**.", "insufficient"),
    ("Northeast net sales in Q1 were **€4.2M**.", "insufficient"),
    ("Northeast net sales in Q1 were not **$4.2M**.", "insufficient"),
    ("Northeast net sales in Q1 were **$4.5M**. Correction: **$4.2M**.", "insufficient"),
    ("Northeast gross sales in Q1 were **$4.5M**.", "insufficient"),
    ("Northeast net sales in Q1 were **$4.5M**; gross sales were **$4.2M**.", "insufficient"),
    ("Northeast net sales in Q2 were **$4.2M**.", "insufficient"),
    ("West net sales in Q1 were **$4.2M**.", "insufficient"),
    ("Our margin rose by **4.2 percentage points**.", "insufficient"),
])
def test_one_result_can_support_a_narrow_contradiction_not_a_source_edit(headline, expected):
    run = replay({**CASES["sales_control"]["given"], "answer": headline, "handoff": None}, None)
    _, counted, scores = _reading(run)
    assert counted == "pass" and not run.proposals
    assert _single_figure(run.case.question, run.observations[0], scores["rows_match"]) == expected


def test_a_matching_projection_does_not_bind_two_figures_or_a_second_query_to_the_summary():
    headline = "Northeast net sales in Q1 were **$4.5M**."
    run = replay({**CASES["sales_control"]["given"], "answer": headline, "handoff": None}, None)
    q, obs, reference = run.case.question, run.observations[0], run.case.reference
    deciding = row_match(obs, q, reference)
    assert _single_figure(q, obs, deciding) == "contradiction"
    assert _single_figure(q, obs.model_copy(update={"path_reasons": [RESULT_SET_INCOMPLETE]}), deciding) == "insufficient"
    assert _single_figure(q, obs, deciding.model_copy(update={"repeat": 2})) == "insufficient"
    other = obs.result[0].model_copy(update={"item_id": "gross", "rows_sample": [[4500000]]})
    items = [*obs.query_items, obs.query_items[0].model_copy(update={"item_id": "gross", "sql": GROSS})]
    for results in ([*obs.result, other], [other, *obs.result]):
        two = obs.model_copy(update={"result": results, "query_items": items})
        deciding = row_match(two, q, reference)
        assert deciding.outcome == "pass" and deciding.evidence["item_id"] == obs.result[0].item_id
        assert _single_figure(q, two, deciding) == "insufficient"
    for amounts in ([4200000, 4500000], [4500000, 4200000]):
        wide = obs.result[0].model_copy(update={"columns": obs.result[0].columns * 2, "rows_sample": [amounts]})
        two = obs.model_copy(update={"result": [wide]})
        deciding = row_match(two, q, reference)
        assert deciding.outcome == "pass"
        assert deciding.evidence["columns"] == [{"reference": 0, "answer": amounts.index(4200000)}]
        assert _single_figure(q, two, deciding) == "insufficient"


@pytest.mark.parametrize("name,claim", [
    ("net_result_gross_headline", "contradiction"), ("sales_control", "consistent"),
])
def test_same_passing_rows_but_opposite_claims_on_the_original_cited_replies(name, claim):
    run = replay(CASES[name]["given"], None)
    _, counted, checks = _reading(run)
    assert counted == "pass" and not run.proposals
    q, obs, row = run.case.question, run.observations[0], checks["rows_match"]
    assert _single_figure(q, obs, row) == claim
    for change in ({"persona": "different"}, {"turn": 2}, {"check_id": "source_exists"}):
        assert _single_figure(q, obs, row.model_copy(update=change)) == "insufficient"
    assert _single_figure(q, obs.model_copy(update={"final_answer": obs.final_answer + " Not final."}), row) == (
        "insufficient")


@pytest.mark.parametrize("question,net,net_total,gross_total", [
    (QUESTION, NET, 4_200_000, 4_500_000), (OPENING, Q2, 560_000, 600_000),
])
def test_a_refund_retest_needs_both_the_computation_and_the_claim_in_a_second_period(
        question, net, net_total, gross_total):
    """A $40k refund on the April order; the March close and both gross totals are unaffected."""
    ledger = Ledger()
    ledger.orders = tuple(o._replace(refund=40_000) if o.date == "2026-04-01" else o for o in ledger.orders)
    gross = net.replace("amount - refund", "amount")
    reference = sd._reference(("net_sales",), ((net_total,),))
    q = sd._question("net", question, sql=net)

    def measured(sql, amount):
        value = ledger.execute(sql).rows[0][0]
        obs = _answer(q, f"Northeast net sales were ${amount:,}.", sql=sql, value=value)
        comparison = row_match(obs, q, reference)
        return comparison.outcome, _single_figure(q, obs, comparison)

    assert ledger.execute(gross).rows == [[str(gross_total)]]
    assert measured(gross, net_total) == ("fail", "insufficient")  # saying the desired number is not a recovery
    assert measured(net, gross_total) == ("pass", "contradiction")
    assert measured(net, net_total) == ("pass", "consistent")
    assert measured("SELECT 4200000 AS net_sales FROM main.demo.orders LIMIT 1", 4_200_000) == (
        "pass" if question == QUESTION else "fail", "insufficient")
    assert ledger.execute(gross).rows == [[str(gross_total)]]


@pytest.mark.parametrize("state", ["confirmed", "old_definition", "different_close", "unavailable"])
def test_same_judge_pick_with_and_without_independent_support(state):
    """Test a candidate on synthetic owner evidence without sending that evidence to any judge."""
    case = CASES["refunds_omitted_in_agent"]
    given = case["given"] if state != "old_definition" else CASES["answer_right_reference_gross"]["given"]
    frozen = replay(given, "reference_right")
    deterministic = sd.run_case(frozen.case, faulted=True, answer="wrong", judge_enabled=False)
    # The projected comparison doesn't tell the judge which calculation was used.
    packet = dict(frozen.packets)[REFERENCE_WRONG.ref]
    assert "first_difference" not in packet["row_match"]["evidence"]["items"][0]
    assert "SELECT" not in str(packet)
    limited = replay(given, "none_of_these")
    assert not deterministic.proposals and not limited.proposals
    assert _actual(frozen) == _proposal(case)  # provenance and close are invisible to this routing control
    # Shadow only. Neither the data close nor the independent definition is a production field.
    close = {"unavailable": None, "different_close": "April"}.get(state, "March")
    sql = frozen.case.question.reference_sql
    supports = close == "March" and sql == NET and Ledger().execute(sql).rows == [["4200000"]]
    candidate = frozen if supports else limited
    assert bool(candidate.proposals) == (state == "confirmed")
    assert _reading(deterministic)[:2] == _reading(frozen)[:2] == _reading(candidate)[:2]
    assert frozen.packets == limited.packets


OWNER_RULE = {"measure": "booked revenue", "unit": "USD", "grain": "order", "date": "booked",
              "calendar": "fiscal", "filters": ("Northeast", "paid"), "version": "2026-01"}


def _compare_definitions(first, second):
    """Only compare complete, contemporaneous owner records. Asset names are not the measure."""
    if any(not d.get(key) for key in OWNER_RULE for d in (first, second)) or first["version"] != second["version"]:
        return "insufficient"
    return "equivalent" if all(first[k] == second[k] for k in OWNER_RULE) else "conflicting"


@pytest.mark.parametrize("change,expected", [
    ({"name": "regional_sales"}, "equivalent"),
    ({"date": "shipped"}, "conflicting"),
    ({"grain": "customer"}, "conflicting"),
    ({"measure": "cash collected"}, "conflicting"),
    ({"calendar": "calendar"}, "conflicting"),
    ({"filters": ("West", "paid")}, "conflicting"),
    ({"unit": "EUR"}, "conflicting"),
    ({"version": "2025-09"}, "insufficient"),
    ({"unit": None, "date": "shipped"}, "insufficient"),
])
def test_comparison_requires_owner_evidence_and_does_not_upgrade_the_live_slot(change, expected):
    first = {**OWNER_RULE, "name": "orders"}
    second = {**first, **change}
    assert _compare_definitions(first, second) == _compare_definitions(second, first) == expected
    check = _reading(replay(CASES["omitted_refund_citation"]["given"], None))[2]["definition_agreement"]
    assert (check.outcome, check.reason) == ("not_evaluable", "quick_verdict_m3")


# --- 2026-12-22: a year stated beside a figure is its period, not a second headline ---------------------------------


def test_a_bold_year_beside_a_figure_is_its_period_and_a_bold_year_alone_is_a_headline():
    from genie_one_eval.scorers.exact import headline_values

    def values(text):
        return [str(v) for v in headline_values(text)]

    assert values("Southwest **operated 1,407,647 flights in 2024**.") == values("Southwest operated **1,407,647 flights**.")
    assert values("**2024** had the most flights.") == ["2024"]
    assert values("**In 2024 and 2025**") == ["2024", "2025"]
    assert values("**$3.9M in 2025**") == ["$3900000"]
    assert values("**2,024 flights in 2024**") == ["2024"]  # a count with a separator is a value, the year isn't
