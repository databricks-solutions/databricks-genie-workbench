"""Cross-asset family 1, the phrase and the closed-plan round trip (the spike's two prompts, now the real ones): the
phrase is gated by the real phrase gate and by ``sql_in_question``; its payload holds names, filters and the period,
never a key value; the round trip reads the question into a closed plan, and an answer off that shape is undecidable,
never a pass. A question is kept only when the re-keyed plan reproduces the key's rows and columns. Synthetic data only."""

import json

import pytest
from genie_one_eval.generate import cross_asset as X
from genie_one_eval.generate.phrase import PhraseError
from genie_one_eval.generate.route import CrossSpec, cross_route

from . import crossfixture as fx

EVIDENCE = ["name_match", "uc_key"]
SPEC = CrossSpec(first=fx.REVENUE, first_measure="net_revenue", second=fx.ORDERS, second_measure="order_count",
                 shared="region", filters=())


def _key_of(warehouse, spec=SPEC):
    return cross_route(spec, semantics=fx.semantics(), certification=fx.certified(), evidence=EVIDENCE,
                       execute=warehouse, run_as="app_sp", as_of=None, timezone=fx.TZ)[1]


def _phrase(reply, key, spec=SPEC):
    model = fx.FakeModel(reply)
    question = X.phrase_cross(spec, key, scope_timezone=fx.TZ, complete=model)
    return question, model


def test_the_phrase_is_the_real_gate_s_question_and_the_payload_holds_names_not_key_values():
    key = _key_of(fx.FakeWarehouse())
    question, model = _phrase(fx.phrase_reply(), key)
    assert question.startswith("For each region")
    (prompt_id, payload), = model.calls
    assert prompt_id == "phrase_cross_asset"
    assert payload["measures"] == ["net_revenue", "order_count"] and payload["dimensions"] == ["region"]
    text = json.dumps(payload)
    for row in key.rows_sample:
        for value in row:
            if isinstance(value, str) and value:
                assert value not in text.replace("region", "")  # no key value, though names may hold letters


def test_a_question_that_carries_sql_is_refused():
    key = _key_of(fx.FakeWarehouse())
    with pytest.raises(PhraseError) as err:
        _phrase(fx.phrase_reply("SELECT region FROM main.demo.mv_revenue"), key)
    assert err.value.args[0] == "sql_in_question"


def test_a_question_that_quotes_a_key_value_is_refused_by_the_gate():
    key = _key_of(fx.FakeWarehouse())
    with pytest.raises(PhraseError):
        _phrase(fx.phrase_reply("What is the 1000 for North?"), key)


def test_a_completer_error_is_refused_with_its_code_only():
    key = _key_of(fx.FakeWarehouse())

    def boom(prompt, payload):
        raise RuntimeError("gateway said: secret detail")

    with pytest.raises(PhraseError) as err:
        X.phrase_cross(SPEC, key, scope_timezone=fx.TZ, complete=boom)
    assert err.value.args[0] == "completer_error" and "secret" not in str(err.value)


def test_a_round_trip_reads_the_closed_plan_back_into_the_cell():
    read = X.round_trip_cross("question", SPEC, fx.semantics(), fx.FakeModel(fx.round_trip_plan()))
    assert read == SPEC


def test_the_round_trip_sees_the_names_and_never_the_key():
    model = fx.FakeModel(fx.round_trip_plan())
    X.round_trip_cross("question", SPEC, fx.semantics(), model)
    (prompt_id, payload), = model.calls
    assert prompt_id == "round_trip_cross_asset"
    assert set(payload) == {"question", "assets"}


@pytest.mark.parametrize("reply", [
    "not json",
    json.dumps({"numerator": {"asset": fx.REVENUE, "measure": "net_revenue"}}),  # a missing key
    json.dumps({"numerator": {"asset": fx.REVENUE, "measure": "net_revenue"},
                "denominator": {"asset": fx.ORDERS, "measure": "order_count"}, "group_by": ["region"],
                "filters": [], "sql": "SELECT 1"}),  # an extra key
    json.dumps({"numerator": {"asset": "main.demo.elsewhere", "measure": "net_revenue"},
                "denominator": {"asset": fx.ORDERS, "measure": "order_count"}, "group_by": ["region"],
                "filters": []}),  # a view outside the pair
    json.dumps({"numerator": {"asset": fx.REVENUE, "measure": "net_revenue"},
                "denominator": {"asset": fx.ORDERS, "measure": "order_count"}, "group_by": ["product_line"],
                "filters": []}),  # another dimension
    json.dumps({"numerator": {"asset": fx.REVENUE, "measure": "net_revenue"},
                "denominator": {"asset": fx.ORDERS, "measure": "order_count"}, "group_by": ["region"],
                "filters": [{"dimension": "region", "op": "like", "values": ["N%"]}]}),  # an op off the list
    None,
])
def test_an_answer_off_the_closed_shape_is_undecidable_never_a_pass(reply):
    assert X.round_trip_cross("q", SPEC, fx.semantics(), fx.FakeModel(reply)) is None


def test_a_dropped_filter_does_not_reproduce_the_key():
    filtered = CrossSpec(fx.REVENUE, "net_revenue", fx.ORDERS, "order_count", "region",
                         (("product_line", "eq", ("A",)),))
    warehouse = fx.FakeWarehouse()
    key = _key_of(warehouse, filtered)
    checks = X.qualify_cross(filtered, key, "question", semantics=fx.semantics(), certification=fx.certified(),
                             evidence=EVIDENCE, execute=warehouse, run_as="app_sp", as_of=None, timezone=fx.TZ,
                             round_trip_complete=fx.FakeModel(fx.round_trip_plan()))  # the reader drops the filter
    state, checks_out = checks
    assert state == "ambiguity_test"
    assert [c.reason for c in checks_out if c.check == "round_trip"] == ["key_not_reproduced"]


def test_an_inverted_ratio_does_not_reproduce_the_key():
    warehouse = fx.FakeWarehouse()
    key = _key_of(warehouse)
    inverted = fx.round_trip_plan(numerator=fx.ORDERS, num_measure="order_count", denominator=fx.REVENUE,
                                  den_measure="net_revenue")
    state, checks = X.qualify_cross(SPEC, key, "question", semantics=fx.semantics(), certification=fx.certified(),
                                    evidence=EVIDENCE, execute=warehouse, run_as="app_sp", as_of=None,
                                    timezone=fx.TZ, round_trip_complete=fx.FakeModel(inverted))
    assert state == "ambiguity_test"


def test_a_faithful_question_qualifies_with_every_check_passing():
    warehouse = fx.FakeWarehouse()
    key = _key_of(warehouse)
    state, checks = X.qualify_cross(SPEC, key, "question", semantics=fx.semantics(), certification=fx.certified(),
                                    evidence=EVIDENCE, execute=warehouse, run_as="app_sp", as_of=None,
                                    timezone=fx.TZ, round_trip_complete=fx.FakeModel(fx.round_trip_plan()))
    assert state == "qualified"
    assert {c.check: c.outcome for c in checks} == {"deterministic": "pass", "non_empty": "pass", "row_cap": "pass",
                                                    "round_trip": "pass"}


def test_an_undecidable_round_trip_excludes_the_question():
    warehouse = fx.FakeWarehouse()
    state, checks = X.qualify_cross(SPEC, _key_of(warehouse), "question", semantics=fx.semantics(),
                                    certification=fx.certified(), evidence=EVIDENCE, execute=warehouse,
                                    run_as="app_sp", as_of=None, timezone=fx.TZ,
                                    round_trip_complete=fx.FakeModel("off-shape"))
    rt = next(c for c in checks if c.check == "round_trip")
    assert state == "excluded" and rt.outcome == "fail" and rt.detail["undecidable"] == "unusable_answer"


def test_an_empty_key_excludes_the_question():
    empty = fx.FakeWarehouse(tables={fx.REVENUE: [], fx.ORDERS: []})
    state, checks = X.qualify_cross(SPEC, _key_of(empty), "question", semantics=fx.semantics(),
                                    certification=fx.certified(), evidence=EVIDENCE, execute=empty,
                                    run_as="app_sp", as_of=None, timezone=fx.TZ,
                                    round_trip_complete=fx.FakeModel(fx.round_trip_plan()))
    assert state == "excluded"
    assert any(c.check == "non_empty" and c.reason == "no_rows" for c in checks)
