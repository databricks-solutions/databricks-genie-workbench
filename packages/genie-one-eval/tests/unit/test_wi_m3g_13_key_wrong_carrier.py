"""A key_wrong verdict retires its generated item in the next benchmark version, and
its one carrier is the generated_benchmark_fix recommendation (benchmark 1.32, recommendation 1.8). grade reads the
verdicts from the existing reference_wrong scores (no model call); recommend writes the fix with the verdict's
evidence; the next generate's store step reads the scope's fixes for the version it carries, by item_id, into
build_version's retire map. A routing key never gets one.

Synthetic data only. No test calls a model."""

import copy
import json
from datetime import datetime, timezone
from pathlib import Path

from .contract_yaml import load_yaml

from genie_one_eval.contracts.benchmark import BenchmarkItem
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Column, Observation, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.generate import store as gs
from genie_one_eval.recommend import recommend
from genie_one_eval.scorers.exact import ReferenceResult
from genie_one_eval.scorers.reference_wrong import generated_fix_evidence, key_verdicts
from genie_one_eval.store import Store
from genie_one_eval.store.fake import FakeSqlEngine

CONTRACTS = Path(__file__).resolve().parents[4] / "contracts"
EXAMPLE = load_yaml(CONTRACTS / "package" / "benchmark.yaml")["examples"]["BenchmarkItem"]
RUN = "77777777-3333-4444-8555-666666666666"
CAT, SCH, SCOPE, SEED = "main", "genie_one_eval", "finance-revenue", 20261104
AT = datetime(2026, 11, 22, 9, 0, tzinfo=timezone.utc)
KEY_FIELDS = {"scope_id", "scope_version", "benchmark_version", "item_id", "pattern_id", "retired_as"}


def _iid(n: int) -> str:
    return f"g-{n:016x}"


def _q(n: int, key: str = "certified") -> Question:
    return Question(id=_iid(n), question=f"How much net revenue in case {n}?", key_strength=key,
                    reference_sql="SELECT sum(net) FROM main.finance.orders")


def _verdict(n: int, pick: str = "reference_wrong") -> Score:
    return Score(run_id=RUN, question_id=_iid(n), repeat=0, check_id="reference_wrong", outcome="uncalibrated",
                 grader_kind="ai", evidence={"pick": pick})


def _fix_diagnosis(n: int) -> Diagnosis:
    return Diagnosis(run_id=RUN, question_id=_iid(n), step=4, category="benchmark_fix", owner_role="question_set_author",
                     asset_ref=f"question:{_iid(n)}", reason="The key is wrong.", confidence="ai", provisional=True,
                     inconsistent=False, secondary=[])


def _obs(n: int) -> Observation:
    result = QueryResult(item_id="i1", columns=[Column(name="net", type_text="DECIMAL(12,2)")], row_count=1,
                         rows_sample=[[900]], rows_hash="h")
    return Observation(run_id=RUN, question_id=_iid(n), repeat=1, identity="app", status="completed", asked_at=AT,
                       polls=1, final_answer="Net revenue was 900.", result=[result])


def _item(n: int, *, version: int, key: str = "certified") -> BenchmarkItem:
    item = copy.deepcopy(EXAMPLE)
    item.update(item_id=_iid(n), scope_id=SCOPE, scope_version=3, benchmark_version=version,
                question=f"How much net revenue in case {n}?", key_strength=key, retired_reason=None)
    item["holdout"] = gs.held_out(_iid(n), SEED, gs.HOLDOUT_SHARE)
    return BenchmarkItem.model_validate(item)


def _stored(engine: FakeSqlEngine, recs) -> None:
    """The recommendations as the table holds them: each row's own serialized shape (to_row). The fake engine's MERGE
    reads VALUES tuples without parentheses, and a reference SQL has them, so the rows go in directly."""
    engine.table("recommendations").rows.extend(r.to_row() for r in recs)


def _fixes_for(n: int, *, benchmark_version: int = 1) -> tuple:  # the version graded: the one the next generate carries
    questions = [_q(n)]
    scores = [_verdict(n)]
    verdicts = key_verdicts(scores, questions)
    return verdicts, generated_fix_evidence(verdicts, scope_id=SCOPE, scope_version=3,
                                            benchmark_version=benchmark_version)


def test_wi_m3g_13_2_a_key_wrong_pick_on_a_generated_item_is_one_verdict_with_its_fix_evidence():
    questions = [_q(1), _q(2, "routing")]
    scores = [_verdict(1), _verdict(2)]
    verdicts = key_verdicts(scores, questions)
    assert [v.item_id for v in verdicts] == [_iid(1)]  # a routing key's pick is never a verdict
    fixes = generated_fix_evidence(verdicts, scope_id=SCOPE, scope_version=3, benchmark_version=2)
    assert set(fixes) == {_iid(1)} and set(fixes[_iid(1)]) == KEY_FIELDS
    assert fixes[_iid(1)]["retired_as"] == "key_wrong" and fixes[_iid(1)]["benchmark_version"] == 2


def test_wi_m3g_13_2_the_benchmark_fix_recommendation_carries_the_key_wrong_evidence():
    _, fixes = _fixes_for(1)
    refs = {_iid(1): ReferenceResult(columns=[{"name": "net"}], rows=[[1000]])}
    recs, refused = recommend([_fix_diagnosis(1)], [_q(1)], [_obs(1)], references=refs, generated_fixes=fixes)
    assert refused == [] and len(recs) == 1
    [carried] = [i for i in recs[0].evidence.items if i.kind == "generated_benchmark_fix"]
    assert carried.ref == f"question:{_iid(1)}"
    assert json.loads(carried.detail) == fixes[_iid(1)]


def test_wi_m3g_13_2_a_routing_key_never_gets_a_generated_fix():
    verdicts = key_verdicts([_verdict(2)], [_q(2, "routing")])
    assert verdicts == [] and generated_fix_evidence(verdicts, scope_id=SCOPE, scope_version=3, benchmark_version=2) == {}


def test_wi_m3g_13_2_the_next_store_step_retires_the_key_wrong_item_its_fix_names():
    engine = FakeSqlEngine()
    store = Store(engine, CAT, SCH)
    store.ensure_tables()
    _, fixes = _fixes_for(1)
    refs = {_iid(1): ReferenceResult(columns=[{"name": "net"}], rows=[[1000]])}
    recs, _ = recommend([_fix_diagnosis(1)], [_q(1)], [_obs(1)], references=refs, generated_fixes=fixes)
    _stored(engine, recs)

    retire = gs.key_wrong_retirements(store, SCOPE, version=2, carried=frozenset({_iid(1), _iid(9)}))
    assert retire == {_iid(1): "key_wrong"}  # only a carried item, by item_id

    previous = [_item(1, version=1), _item(9, version=1)]
    items, _ = gs.build_version(version=2, scope_version=3, previous=previous, fresh=[], retire=retire, rejected=frozenset(),
                                target=1, seed=SEED, share=gs.HOLDOUT_SHARE)
    by_id = {i.item_id: i for i in items}
    assert by_id[_iid(1)].retired_reason == "key_wrong"  # the verdict retires the item
    assert by_id[_iid(9)].retired_reason is None  # nothing else is retired


def test_wi_m3g_13_2_a_fix_for_another_scope_or_version_retires_nothing():
    engine = FakeSqlEngine()
    store = Store(engine, CAT, SCH)
    store.ensure_tables()
    _, fixes = _fixes_for(1, benchmark_version=3)  # made against version 3, not the version carried into 2
    refs = {_iid(1): ReferenceResult(columns=[{"name": "net"}], rows=[[1000]])}
    recs, _ = recommend([_fix_diagnosis(1)], [_q(1)], [_obs(1)], references=refs, generated_fixes=fixes)
    _stored(engine, recs)
    assert gs.key_wrong_retirements(store, SCOPE, version=2, carried=frozenset({_iid(1)})) == {}
