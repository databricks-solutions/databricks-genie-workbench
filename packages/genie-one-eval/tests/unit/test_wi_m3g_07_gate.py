"""Out-of-scope and ambiguous items pass through the same qualify gate as every other item, and an
unqualified one is never recorded as qualified (benchmark.yaml §4). Since benchmark 1.61 §5b a
generated item of these kinds is gated by its kind's own rule: its key checks and round_trip are not_run ``no_key``,
and the quality judge decides it (an out_of_scope item passes on pass, an ambiguous one on judged_ambiguous). Each
check is run or recorded, never left out. Offline: the executor, the quality
completer and the metadata are fakes. Synthetic data only.
"""

from pathlib import Path

from .contract_yaml import load_yaml

from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.generate import qualify as q
from genie_one_eval.generate import special
from genie_one_eval.generate.qualify_checks import KEY_CHECKS, ORDER

CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "package" / "benchmark.yaml"
EXAMPLE = load_yaml(CONTRACT)["examples"]["BenchmarkItem"]
SCOPE_ID = "scope-synthetic-07g"
IN_SCOPE = ["main.demo.orders"]
OUTSIDE = "main.demo.payroll"
MEASURE = "net revenue"
METADATA = {
    OUTSIDE: {"name": OUTSIDE, "columns": [{"name": "total", "type_text": "DECIMAL(18,2)"}]},
    IN_SCOPE[0]: {"name": IN_SCOPE[0], "columns": [{"name": "amount", "type_text": "DECIMAL(18,2)"}]},
}
CONTEXT = {OUTSIDE: "Synthetic payroll table: pay runs and employee totals.",
           IN_SCOPE[0]: "Synthetic orders table: one row per order line."}  # each asset's text, as the job reads it


class Quality:
    """The quality completer, if one were given: a pick, and each call's payload kept."""

    model = "databricks-claude-sonnet-4-5"

    def __init__(self, pick="pass"):
        self.pick, self.payloads = pick, []

    def __call__(self, prompt, payload):
        self.payloads.append(payload)
        return self.pick


class Executor:
    """Records every statement. An item without a key runs nothing, so the list stays empty."""

    def __init__(self):
        self.sql = []

    def __call__(self, sql, *, run_as):
        self.sql.append(sql)
        return []


def _items():
    oos = special.out_of_scope_candidate(scope_id=SCOPE_ID, scope_refs=IN_SCOPE, asset_ref=OUTSIDE, measure=MEASURE,
                                         cell_id="cell-oos")
    amb = special.underspecified_candidate(
        scope_id=SCOPE_ID, cell_id="cell-amb", route=bm.GoldenRoute.model_validate(EXAMPLE["golden_route"]),
        question="What was net revenue in Q3 2026?", period="in Q3 2026", restatement="Net revenue in Q3 2026.",
        pattern_id=EXAMPLE["pattern_id"], asset_ref=IN_SCOPE[0])
    return [oos, amb]


def _gate(candidates, *, quality, contexts=None, executor=None):
    return q.qualify(candidates, execute=executor or Executor(), contexts=CONTEXT if contexts is None else contexts,
                     metadata=METADATA, phraser_model=None, round_trip=None, repair=None, quality=quality)


def test_wi_m3g_07_gate_out_of_scope_and_ambiguous_items_get_every_check_and_their_kinds_quality_rule():
    executor, quality = Executor(), Quality("pass")
    verdicts = _gate(_items(), quality=quality, executor=executor)
    for v in verdicts:
        names = [c.check for c in v.qualification.checks]
        assert sorted(names) == sorted(set(ORDER) | {"round_trip", "quality"}) and len(names) == 9  # all, run or recorded
        by = {c.check: c for c in v.qualification.checks}
        assert all(by[name].outcome == "not_run" and by[name].reason == "no_key" for name in KEY_CHECKS)
        assert (by["round_trip"].outcome, by["round_trip"].reason) == ("not_run", "no_key")
    assert len(quality.payloads) == 2  # benchmark 1.61 §5b: each kind is judged by its own rule
    assert executor.sql == []  # nothing without a key runs


def test_wi_m3g_07_gate_an_item_of_these_kinds_qualifies_only_on_its_kinds_answer():
    """benchmark 1.61 §5b: an out_of_scope item qualifies on pass; an ambiguous one only when the judge finds it
    ambiguous, so one the judge reads one way (pass) is excluded, not_ambiguous."""
    oos, amb = _gate(_items(), quality=Quality("pass"))
    assert oos.qualification.state == "qualified" and amb.qualification.state == "excluded"
    assert amb.qualification.reasons == ["quality:not_ambiguous"]
    oos, amb = _gate(_items(), quality=Quality("judged_ambiguous"))
    assert amb.qualification.state == "qualified" and oos.qualification.state == "excluded"


def test_wi_m3g_07_gate_a_question_that_leaks_its_context_is_never_qualified():
    oos = _items()[0]
    verdicts = _gate([oos], quality=None, contexts={**CONTEXT, OUTSIDE: oos.question})
    assert verdicts[0].qualification.state != "qualified"
    by = {c.check: c for c in verdicts[0].qualification.checks}
    assert (by["leaks_context"].outcome, by["leaks_context"].reason) == ("fail", "question_in_context")


def test_wi_m3g_07_gate_a_qualified_item_always_has_its_checks():
    # every verdict for these kinds carries its checks; an excluded one carries its reasons, a qualified one none
    for v in _gate(_items(), quality=Quality("pass")):
        assert v.qualification.checks
        assert bool(v.qualification.reasons) == (v.qualification.state == "excluded")


def test_wi_m3g_07_gate_follow_ups_and_personas_stay_ungated_until_they_are_built():
    assert q.GATED_KINDS == ("keyed",)
