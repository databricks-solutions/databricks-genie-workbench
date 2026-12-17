"""F-082 (benchmark 1.61 §5b): a generated out_of_scope or ambiguous item, which has no key, is gated
by its own kind's rule. Its duplicate and leaks_context checks run; its key checks and round trip are not_run no_key;
its quality is judged: an out_of_scope item passes on pass, an ambiguous one on judged_ambiguous (the judge confirms the
question has more than one reading). It is never repaired. Offline: the executor, the quality and repair completers and
the metadata are fakes. Synthetic data only."""

from pathlib import Path

from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.generate import qualify as q
from genie_one_eval.generate import special
from genie_one_eval.generate.qualify_checks import KEY_CHECKS

from .contract_yaml import load_yaml

CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "package" / "benchmark.yaml"
EXAMPLE = load_yaml(CONTRACT)["examples"]["BenchmarkItem"]
SCOPE_ID = "scope-synthetic-f082"
IN_SCOPE = ["main.demo.orders"]
OUTSIDE = "main.demo.payroll"
METADATA = {
    OUTSIDE: {"name": OUTSIDE, "columns": [{"name": "total", "type_text": "DECIMAL(18,2)"}]},
    IN_SCOPE[0]: {"name": IN_SCOPE[0], "columns": [{"name": "amount", "type_text": "DECIMAL(18,2)"}]},
}
CONTEXT = {OUTSIDE: "Synthetic payroll table.", IN_SCOPE[0]: "Synthetic orders table."}


class Completer:
    model = "databricks-claude-sonnet-4-5"

    def __init__(self, pick="pass"):
        self.pick, self.calls = pick, []

    def __call__(self, prompt, payload):
        self.calls.append(payload)
        return self.pick


def _oos():
    return special.out_of_scope_candidate(scope_id=SCOPE_ID, scope_refs=IN_SCOPE, asset_ref=OUTSIDE, measure="total",
                                          cell_id="cell-oos")


def _amb():
    return special.underspecified_candidate(
        scope_id=SCOPE_ID, cell_id="cell-amb", route=bm.GoldenRoute.model_validate(EXAMPLE["golden_route"]),
        question="What was net revenue in Q3 2026?", period="in Q3 2026", restatement="Net revenue in Q3 2026.",
        pattern_id=EXAMPLE["pattern_id"], asset_ref=IN_SCOPE[0])


def _gate(candidates, pick, repair=None):
    quality = Completer(pick)
    out = q.qualify(candidates, execute=lambda sql, *, run_as: [], contexts=CONTEXT, metadata=METADATA,
                    phraser_model=None, round_trip=None, repair=repair, quality=quality)
    return out, quality


def _checks(v):
    return {c.check: c for c in v.qualification.checks}


def test_f082_an_out_of_scope_item_the_judge_passes_is_qualified_with_its_key_checks_not_run():
    (v,), quality = _gate([_oos()], "pass")
    by = _checks(v)
    assert v.qualification.state == "qualified", v.qualification.reasons
    assert all((by[n].outcome, by[n].reason) == ("not_run", "no_key") for n in KEY_CHECKS)
    assert (by["round_trip"].outcome, by["round_trip"].reason) == ("not_run", "no_key")
    assert by["quality"].outcome == "pass" and len(quality.calls) == 1
    assert v.candidate.expect == "no_data" and v.candidate.key_strength == "draft"


def test_f082_an_ambiguous_item_qualifies_only_when_the_judge_finds_it_ambiguous():
    (v,), _ = _gate([_amb()], "judged_ambiguous")
    assert v.qualification.state == "qualified" and _checks(v)["quality"].outcome == "pass"
    (v,), _ = _gate([_amb()], "pass")  # one reading: the period's removal didn't make it ambiguous
    assert v.qualification.state == "excluded" and v.qualification.reasons == ["quality:not_ambiguous"]


def test_f082_an_out_of_scope_item_the_judge_calls_unrealistic_is_excluded_and_never_repaired():
    repair = Completer('{"question": "x"}')
    (v,), _ = _gate([_oos()], "judged_unrealistic", repair=repair)
    assert v.qualification.state == "excluded" and v.qualification.reasons == ["quality:judged_unrealistic"]
    assert repair.calls == [] and v.qualification.repair.attempted is False


def test_f082_an_ambiguous_item_is_no_duplicate_of_the_keyed_item_it_came_from():
    keyed = q.Candidate(**{**_amb().__dict__, "item_id": "g-0123456789abcdef", "item_kind": "keyed",
                           "expect": "answer", "question": "What was net revenue in Q3 2026?"})
    verdicts, _ = _gate([keyed, _amb()], "judged_ambiguous")
    amb = next(v for v in verdicts if v.candidate.item_kind == "ambiguous")
    assert _checks(amb)["duplicate"].outcome == "pass"
