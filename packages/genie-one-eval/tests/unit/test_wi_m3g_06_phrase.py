"""WI-M3G-06 W-06: the phraser (AC-WI-M3G-06.1 to 06.3; lanes/semantics/requirements.md R-03 and
the layering rule). Every test runs on contracts.benchmark's GoldenRoute and Key and on doubles with
exactly their fields; the doubles alone carry inputs the contract refuses at construction."""

from __future__ import annotations

import copy
import json
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest
from .contract_yaml import load_yaml

from genie_one_eval.contracts.benchmark import GoldenRoute, Key, parse
from genie_one_eval.generate.phrase import (
    CODES,
    INPUT_FIELDS,
    MAX_EXAMPLES,
    NO_KEY,
    PHRASE_V1,
    PHRASE_V2,
    PhraseError,
    Phrasing,
    phrase,
    phrase_input,
    restate,
)

DATA = json.loads((Path(__file__).resolve().parents[1] / "fixtures" / "wi_m3g_06" / "route.json").read_text())
BENCHMARK = Path(__file__).resolve().parents[4] / "contracts" / "package" / "benchmark.yaml"
TZ = "America/New_York"
GOOD = "How did net revenue by region compare between 2026-Q2 and 2026-Q3?"


MODE = {"classes": "contract"}


@pytest.fixture(autouse=True, params=["contract", "double"])
def classes(request):
    """Each test runs on contracts.benchmark's GoldenRoute and Key, built by its own parse, and on the
    doubles; inputs the contract refuses at construction use ``double_route`` and ``double_key``."""
    MODE["classes"] = request.param
    yield request.param


def double_route(**changes) -> SimpleNamespace:
    return SimpleNamespace(**{**copy.deepcopy(DATA["route"]), **changes})


def double_key(**changes) -> SimpleNamespace:
    return SimpleNamespace(**{**copy.deepcopy(DATA["key"]), **changes})


def route(**changes):
    if MODE["classes"] == "double":
        return double_route(**changes)
    return parse(GoldenRoute, {**copy.deepcopy(DATA["route"]), **changes})


def key(**changes):
    if MODE["classes"] == "double":
        return double_key(**changes)
    return parse(Key, {**copy.deepcopy(DATA["key"]), **changes})


class Completer:
    """Records every (prompt, payload) and answers with ``question``."""

    def __init__(self, question: str = GOOD, raw: str | None = None):
        self.calls: list[tuple] = []
        self.raw = raw if raw is not None else json.dumps({"question": question})

    def __call__(self, prompt, payload):
        self.calls.append((prompt, copy.deepcopy(payload)))
        return self.raw


def never(prompt, payload):
    raise AssertionError("the completer was called")


_DEFAULT = object()


def run(r=None, k=_DEFAULT, complete=None, history=(), tz=TZ) -> Phrasing:
    return phrase(r or route(), key=key() if k is _DEFAULT else k, scope_timezone=tz,
                  complete=complete or Completer(), history=history)


def refused(**kw) -> tuple:
    with pytest.raises(PhraseError) as e:
        run(**kw)
    assert e.value.args[0] in CODES
    return e.value.args


# --- AC-WI-M3G-06.1: the layering rule ---------------------------------------------------------

def test_wi_m3g_06_the_phrasing_input_holds_only_the_allow_listed_route_fields():
    c = Completer()
    run(complete=c, history=DATA["history"])
    assert len(c.calls) == 1
    prompt, payload = c.calls[0]
    assert prompt is PHRASE_V2  # The phraser is asked phrase_question@2
    assert tuple(payload) == INPUT_FIELDS
    assert payload == {
        "measure": "net_revenue",
        "dimensions": ["region"],
        "filters": [{"dimension": "fiscal_quarter", "op": "in", "values": ["2026-Q2", "2026-Q3"]}],
        "time_period": {"time_grain": "quarter", "as_of": "2026-10-15", "timezone": TZ},
        "style_examples": payload["style_examples"],
    }
    assert payload == phrase_input(route(), payload["style_examples"])


def test_wi_m3g_06_no_key_value_row_or_hash_reaches_the_phrasing_input():
    c = Completer()
    r = route()
    run(r=r, complete=c, history=DATA["history"])
    prompt, payload = c.calls[0]
    sent = json.dumps(payload) + prompt.text
    k = DATA["key"]
    for cell in {str(v) for row in k["rows_sample"] for v in row} - {"2026-Q2", "2026-Q3"}:  # the filter's own values
        assert cell not in sent, cell
    assert "98765" not in sent and "65432" not in sent
    assert k["rows_hash"] not in sent and "rows" not in sent and "row_count" not in sent
    assert r.sql not in sent and "SELECT" not in sent and "main.demo.mv_revenue" not in sent
    assert "app_sp" not in sent  # run_as, like every field outside the allow-list


def test_wi_m3g_06_the_prompt_holds_no_route_key_or_history_text():
    for text in ("net_revenue", "region", "2026", "Zephyria", DATA["history"][0]):
        assert text not in PHRASE_V1.text


def test_wi_m3g_06_phrase_prompt_hash_is_pinned():
    assert PHRASE_V1.ref == "phrase_question@1"
    assert PHRASE_V1.sha256 == "8c8052157d2470a8b19153018c62fcdf236cea18341538c0939569fd4a2a6b51"


@pytest.mark.parametrize("question", [
    "How did Zephyria do in 2026-Q2?",  # a text cell, folded
    "how did ZEPHYRIA do?",
    "Did revenue reach 98,765.43 in 2026-Q2?",  # a number cell, canonical
    "Was it 98765.430 in the third quarter?",
    "Was Q3 above 65432.1?",  # a number stored as text
    "Hash 9f2c4e7a1b3d5f60718293a4b5c6d7e8f90112233445566778899aabbccddeef?",
])
def test_wi_m3g_06_a_question_carrying_a_key_value_is_refused(question):
    assert refused(complete=Completer(question)) == ("key_value_in_question",)


@pytest.mark.parametrize("question", [
    GOOD,  # the filter values are key cells too, but the route writes them
    "What was net revenue for each region last quarter compared with the one before, as of 2026-10-15?",
    "How did Zephyrian revenue compare by region?",  # a longer word isn't the cell
])
def test_wi_m3g_06_a_route_value_in_the_question_is_not_refused(question):  # the gate's control
    assert run(complete=Completer(question)).question == question


# --- review r1 P1-2: no number is exempt by its components ---------------------------------------

# Measure values equal to as_of 2026-10-15's components, and to its year.
DATE_COLLIDING_ROWS = [["Zephyria", "2026-Q2", 10], ["Zephyria", "2026-Q3", 15],
                       ["Borealis", "2026-Q2", 2026], ["Borealis", "2026-Q3", 1.5]]


@pytest.mark.parametrize("question", [
    "Was net revenue exactly 10 last quarter?",  # the reviewer's case: F-049's gate refuses it (corpus_number)
    "As of 2026-10-15, was net revenue exactly 10?",  # the whole date is exempt, a 10 elsewhere isn't
    "Did any region reach 15 by mid October?",
    "How did net revenue in 2026 compare by region?",  # 2026 alone isn't a route literal
    "Was it 10.0 in 2026-Q2?",  # canonical: 10.0 is 10
])
def test_wi_m3g_06_r1_a_date_component_never_exempts_a_key_number(question):
    assert refused(k=key(rows_sample=copy.deepcopy(DATE_COLLIDING_ROWS)), complete=Completer(question)) == (
        "key_value_in_question",)


@pytest.mark.parametrize("question", [
    "What was net revenue by region as of 2026-10-15?",  # the whole as_of, where it occurs
    GOOD,  # the whole filter values 2026-Q2 and 2026-Q3
    "How did net revenue by region compare between 2026-Q2 and 2026-Q3, as of 2026-10-15 (America/New_York)?",
    "What was net revenue by region last quarter?",  # a relative date with no number at all
])
def test_wi_m3g_06_r1_a_whole_route_date_in_the_question_passes(question):  # the rule's controls
    assert run(k=key(rows_sample=copy.deepcopy(DATE_COLLIDING_ROWS)), complete=Completer(question)).question == question


def test_wi_m3g_06_r1_a_route_literal_inside_a_longer_word_is_not_blanked():
    rows = [["Regionalia", "2026-Q2", 98765.43]] + copy.deepcopy(DATA["key"]["rows_sample"][1:])
    # "region" is a route literal (group_by); inside "Regionalia" it is not one, so the key cell is still found
    assert refused(k=key(rows_sample=rows), complete=Completer("How did Regionalia do last quarter?")) == (
        "key_value_in_question",)


# --- review r2 N1: a key value is exempt only where a whole route literal covers it ---------------

def _rows_with(first_cell_row):
    return [first_cell_row] + copy.deepcopy(DATA["key"]["rows_sample"][1:])


@pytest.mark.parametrize("question,rows,changes", [
    # the reviewer's repro: the key's "North Region", with "region" a route literal (group_by) inside it
    ("How did North Region perform last quarter?", _rows_with(["North Region", "2026-Q2", 98765.43]), {}),
    # the reviewer's repro: a filter literal "10" and the key value 10.5
    ("Was net revenue exactly 10.5?", _rows_with(["Zephyria", "2026-Q2", 10.5]),
     {"filters": [{"dimension": "store_id", "op": "eq", "values": ["10"]}]}),
    # the same class: a whole filter literal inside a longer key text
    ("How did 2026-Q2 EMEA do?", _rows_with(["2026-Q2 EMEA", "2026-Q2", 98765.43]), {}),
    # and a literal's digits at the start of a longer number
    ("Did a store reach 10,500?", _rows_with(["Zephyria", "2026-Q2", 10500]),
     {"filters": [{"dimension": "store_id", "op": "eq", "values": ["10"]}]}),
])
def test_wi_m3g_06_r2_a_route_literal_inside_a_key_value_exempts_nothing(question, rows, changes):
    assert refused(r=route(**changes), k=key(rows_sample=rows), complete=Completer(question)) == (
        "key_value_in_question",)


@pytest.mark.parametrize("question,rows", [
    ("How did NorthRegionalia perform last quarter?", _rows_with(["North Region", "2026-Q2", 98765.43])),  # control
    (GOOD, _rows_with(["Zephyria", "2026-Q2", 98765.43])),  # the key cell 2026-Q2, covered whole by the filter literal
])
def test_wi_m3g_06_r2_a_key_value_covered_whole_or_absent_passes(question, rows):  # the rule's controls
    assert run(k=key(rows_sample=rows), complete=Completer(question)).question == question


def _area(value):
    return {"filters": [{"dimension": "area", "op": "eq", "values": [value]}]}


@pytest.mark.parametrize("question,first,changes", [  # qa's semantics r2 evidence: one case per rule of the gate
    ("How did Subregion West do?", "West", _area("Region West")),  # a literal can't start inside a word
    ("How did West Subregion do?", "West", _area("West Sub")),  # nor end inside one
    ("Did we sell 0.5 apples?", "5 apples", _area("5 apples")),  # nor start after a decimal point
    ("Was it apples 10.5?", "apples 10", _area("apples 10")),  # nor end before one
])
def test_wi_m3g_06_r2_a_literal_that_isnt_whole_in_the_question_exempts_nothing(question, first, changes):
    rows = _rows_with([first, "2026-Q2", 98765.43])
    assert refused(r=route(**changes), k=key(rows_sample=rows), complete=Completer(question)) == (
        "key_value_in_question",)


def test_wi_m3g_06_r2_a_key_value_is_found_in_the_nfkc_folded_question():
    """qa's semantics r2 evidence: full-width letters fold to the key's value before the question is read."""
    rows = _rows_with(["North Region", "2026-Q2", 98765.43])
    assert refused(k=key(rows_sample=rows), complete=Completer("How did Ｎｏｒｔｈ Ｒｅｇｉｏｎ do?")) == (
        "key_value_in_question",)


# --- AC-WI-M3G-06.2: pinned time and the restatement ---------------------------------------------

def test_wi_m3g_06_a_relative_period_keeps_the_routes_as_of_and_the_scopes_timezone():
    p = run(complete=Completer("How did net revenue by region change last quarter?"))
    assert (p.as_of, p.timezone, p.prompt) == ("2026-10-15", TZ, "phrase_question@2")  # Phrase_question@2
    other = run(r=route(as_of=None, timezone="Europe/London"), tz="Europe/London")
    assert (other.as_of, other.timezone) == (None, "Europe/London")


def test_wi_m3g_06_the_contracts_date_as_of_is_kept_as_its_iso_date(classes):
    r = route()
    assert isinstance(r.as_of, date if classes == "contract" else str)  # GoldenRoute's Date is a date
    p = run(r=r)
    assert p.as_of == "2026-10-15" and p.restatement.endswith("as of 2026-10-15 (America/New_York)")
    assert run(r=route()).as_of == "2026-10-15"


def test_wi_m3g_06_the_restatement_is_built_from_the_route_with_no_model_call():
    assert restate(route()) == (
        "net_revenue by region; fiscal_quarter in 2026-Q2, 2026-Q3; per quarter; as of 2026-10-15 (America/New_York)"
    )
    c = Completer()
    p = run(complete=c)
    assert p.restatement == restate(route()) and len(c.calls) == 1  # the one call is the question's
    assert restate(route(measure=None, group_by=[], time_grain=None, as_of=None,
                         filters=[{"dimension": "d", "op": "between", "values": ["a", "b"]}])) == "lookup; d between a and b"


# --- F-081 (review A P1): a relative period needs the route's as_of, refused in code, not by the prompt ----

@pytest.mark.parametrize("question", [
    "How did net revenue by region change last quarter?",
    "What was net revenue by region this year?",
    "Net revenue by region year to date?",
    "How many orders in the past 30 days?",
    "What was revenue by region 3 months ago?",
    "Monthly net revenue by region this month?",
    "Net revenue by region, the previous fiscal quarter?",
    "What was net revenue by region today?",
    # the round 2 re-review's P1: spelled-out counts, and trailing, rolling and latest
    "Monthly net revenue by region over the last three months?",
    "Net revenue by region in the last twelve months?",
    "Net revenue by region in the past two quarters?",
    "Net revenue by region for the trailing 12 months?",
    "Net revenue by region on a rolling three month basis?",
    "Net revenue by region over the trailing quarter?",
    "Net revenue by region in the latest month?",
    "Net revenue by region over the last few weeks?",
    "Net revenue by region over the last couple of quarters?",
    "What was net revenue by region a year ago?",
])
def test_wi_m3g_06_f081_a_relative_period_with_no_as_of_is_refused_in_code(question):
    assert refused(r=route(as_of=None), complete=Completer(question)) == ("bad_as_of",)


def test_wi_m3g_06_f081_the_same_relative_question_is_phrased_when_the_route_pins_an_as_of():
    # The metamorphic pair: one question, the route's as_of the only change.
    q = "How did net revenue by region change last quarter?"
    assert run(complete=Completer(q)).question == q
    assert refused(r=route(as_of=None), complete=Completer(q)) == ("bad_as_of",)


def test_wi_m3g_06_f081_a_question_with_no_relative_period_passes_with_no_as_of():
    assert run(r=route(as_of=None), complete=Completer(GOOD)).question == GOOD


@pytest.mark.parametrize("question", [
    "Net revenue by region and fiscal year?",
    "Net revenue by region for one product line?",
    "Which region had the latest order?",
])
def test_wi_m3g_06_f081_a_count_or_latest_without_a_period_is_not_one(question):
    """The widened list still names periods only: a count or "latest" with no period unit is no relative period."""
    from genie_one_eval.generate.phrase import _RELATIVE_PERIOD, _fold

    assert _RELATIVE_PERIOD.search(_fold(question)) is None


def test_wi_m3g_06_f081_a_relative_words_that_are_the_routes_own_literal_are_not_a_period():
    r = route(as_of=None, filters=[{"dimension": "season", "op": "eq", "values": ["this year"]}])
    q = "How did net revenue by region for this year change?"
    assert run(r=r, complete=Completer(q)).question == q


# --- AC-WI-M3G-06.3: style examples -----------------------------------------------------------

def test_wi_m3g_06_up_to_five_history_questions_go_as_style_examples():
    c = Completer()
    run(complete=c, history=DATA["history"])
    examples = c.calls[0][1]["style_examples"]
    assert MAX_EXAMPLES == 5
    assert examples == [
        "how many orders did we ship last week?",
        "What was churn by plan in September?",
        "top products by margin this year",
        "average ticket age by team",
        "which reps closed the most deals last month?",
    ]
    c2 = Completer()
    run(complete=c2)
    assert c2.calls[0][1]["style_examples"] == []


@pytest.mark.parametrize("question", ["How many orders did we ship last week?", "what was churn, by plan, in september"])
def test_wi_m3g_06_a_question_copying_a_style_example_is_refused(question):
    assert refused(complete=Completer(question), history=DATA["history"]) == ("copies_example",)


@pytest.mark.parametrize("history", ["one string", [1, 2], None])
def test_wi_m3g_06_a_bad_history_is_refused_before_the_call(history):
    assert refused(complete=never, history=history) == ("bad_history",)


# --- R-03: the completer and its output -------------------------------------------------------

@pytest.mark.parametrize("exc", [TimeoutError("gateway token sk-SECRET timed out"), RuntimeError("tool error")])
def test_wi_m3g_06_a_completer_error_is_a_phrase_error(exc):
    def boom(prompt, payload):
        raise exc

    with pytest.raises(PhraseError) as e:
        run(complete=boom)
    assert e.value.args == ("completer_error",) and e.value.__cause__ is None
    assert "SECRET" not in repr(e.value.args)


@pytest.mark.parametrize("raw,code", [
    ("not json", "unparseable_output"),
    ('{"question": "cut off', "unparseable_output"),
    ('{"question": "a?", "answer": "b"}', "unparseable_output"),
    ('{"question": 7}', "unparseable_output"),
    ('["a?"]', "unparseable_output"),
    ("", "unparseable_output"),
    ('{"question": ""}', "empty_question"),
    ('{"question": " ?! "}', "empty_question"),
    ('{"question": "first?\\nsecond?"}', "not_one_question"),
    (json.dumps({"question": "why " * 120 + "?"}), "too_long"),
])
def test_wi_m3g_06_an_unusable_output_is_refused(raw, code):
    assert refused(complete=Completer(raw=raw)) == (code,)


def test_wi_m3g_06_a_non_string_output_is_refused():
    assert refused(complete=lambda p, x: {"question": GOOD}) == ("unparseable_output",)


# --- R-03: inputs checked before the call -----------------------------------------------------

@pytest.mark.parametrize("kw,code", [
    ({"k": None}, "key_missing"),
    ({"k": double_key(rows_sample=DATA["key"]["rows_sample"][:3])}, "key_partial"),
    ({"k": double_key(row_count=3)}, "key_unreadable"),
    ({"k": double_key(rows_sample=[["Zephyria", "2026-Q2", {"nested": 1}]] * 4)}, "key_unreadable"),
    ({"k": double_key(rows_sample=[["Zephyria", "2026-Q2", float("nan")]] * 4)}, "key_unreadable"),
    ({"k": double_key(rows_sample=[["Zephyria", "2026-Q2"]] * 4)}, "key_unreadable"),
    ({"k": double_key(rows_hash="")}, "key_unreadable"),
    ({"k": double_key(row_count=True)}, "key_unreadable"),
    ({"k": SimpleNamespace(rows_sample=[])}, "key_unreadable"),
    ({"r": SimpleNamespace(measure="m")}, "bad_route"),
    ({"r": double_route(filters=[{"dimension": "d", "op": "like", "values": ["x"]}])}, "bad_route"),
    ({"r": double_route(filters=[{"dimension": "d", "op": "eq", "values": []}])}, "bad_route"),
    ({"r": double_route(filters=[{"dimension": "d", "op": "eq", "values": ["x"], "sql": "SELECT"}])}, "bad_route"),
    ({"r": double_route(group_by="region")}, "bad_route"),
    ({"r": double_route(time_grain="fortnight")}, "bad_route"),
])
def test_wi_m3g_06_an_incomplete_key_or_route_is_refused_before_the_call(kw, code):
    assert refused(complete=never, **kw) == (code,)


def test_wi_m3g_06_a_route_with_no_key_is_phrased_only_when_stated():
    assert run(k=NO_KEY).question == GOOD
    assert refused(k=None) == ("key_missing",)


@pytest.mark.parametrize("kw,code", [
    ({"r": double_route(as_of="2026-13-01")}, "bad_as_of"),
    ({"r": double_route(as_of="15/10/2026")}, "bad_as_of"),
    ({"r": double_route(as_of="2026-10-15T00:00:00")}, "bad_as_of"),
    ({"r": double_route(as_of=20261015)}, "bad_as_of"),
    ({"r": double_route(timezone="Mars/Olympus")}, "bad_timezone"),
    ({"r": double_route(timezone="../etc/passwd")}, "bad_timezone"),
    ({"r": double_route(timezone=None)}, "bad_timezone"),
    ({"tz": "Not/AZone"}, "bad_timezone"),
    ({"tz": "Europe/London"}, "timezone_mismatch"),
])
def test_wi_m3g_06_a_bad_period_is_refused_before_the_call(kw, code):
    assert refused(complete=never, **kw) == (code,)


def test_wi_m3g_06_the_doubles_have_exactly_the_contracts_fields():
    """A-01: the doubles stand in for GoldenRoute and Key until contracts/benchmark.py is on the base."""
    schemas = load_yaml(BENCHMARK)["schemas"]
    route = schemas["GoldenRoute"]
    # benchmark 1.19: flags is optional and left out when empty, as a stored route without one is; 1.31: so is cross
    assert set(DATA["route"]) == set(route["required"]) == set(route["properties"]) - {"flags", "cross"}
    assert set(DATA["key"]) == set(schemas["Key"]["properties"])
