"""Slice 005's pipeline wiring, first half (W-08, requirements AC-37, for F-038).

Each feature's own tests prove its rules; these prove grade calls them on what it just graded:
diagnoses from the stored scores, one recommendation per diagnosis (or a leakage score), and a
path on every stored observation. Synthetic data and the recorded fixtures only.
"""

import json
import re
import uuid
from datetime import timedelta

import pytest
import yaml

import genie_one_eval.pipeline as pipeline
from genie_one_eval.api import run_eval
from genie_one_eval.attribution.rules import diagnose_run
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Observation, ObservationError
from genie_one_eval.contracts.recommendation import Recommendation
from genie_one_eval.contracts.score import Score
from genie_one_eval.map.lineage import FakeLineage
from genie_one_eval.map.path import LINEAGE_NO_ACCESS
from genie_one_eval.pipeline import run_phase
from genie_one_eval.recommend import firewall
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.store.sql import SqlResult

from . import seeded_defects as sd
from .test_s004_wiring import RUN_1, T0, _conversation, _obs, _prepared, _stored
from .test_wi_m1_08_job_phases import QS_PATH, _config, _target, _workspace
from .test_wi_m2_03_datasets_and_experiment import fake_mlflow  # noqa: F401 (the fixture)
from .test_wi_m2_23_trace_builder import local_mlflow, new_experiment  # noqa: F401 (the fixture)


def _known_miss(w, target):
    """Keep the regrade and firewall positives real: expect the churn agent, observe the sales agent.
    The original q01 is a direct query with no agent or judge. It is the matched negative below."""
    doc = yaml.safe_load(w.fake_files.files[QS_PATH])
    q = next(q for q in doc["questions"] if q["id"] == "q01")
    case = next(c for c in sd.CASES if c.id == "wrong_agent")
    q.update(question=case.question.question, reference_sql=case.question.reference_sql,
             expected_route=case.question.expected_route.model_dump())
    w.engine.register_query(case.question.reference_sql, SqlResult(case.reference.columns, case.reference.rows))
    w.fake_files.files[QS_PATH] = yaml.safe_dump(doc).encode()
    target.fixtures["q01"] = sd._fixture(case, case.wrong)


def _run():
    w = _workspace()
    target = _target()
    _known_miss(w, target)
    run_eval(_config(), workspace_client=w, target=target, run_id=RUN_1, triggered_by="admin")
    return w


def _rows(w, table):
    return [r for r in w.engine.table(table).rows if r["run_id"] == RUN_1]


def _diagnoses(w):
    return [Diagnosis.from_row(r) for r in _rows(w, "diagnoses")]


def _recommendations(w):
    return [Recommendation.from_row(r) for r in _rows(w, "recommendations")]


def _scores(w):
    out = []
    for r in _rows(w, "scores"):
        evidence = json.loads(r["evidence_json"] or "{}")
        evidence.pop("schema_version", None)
        out.append(Score(run_id=r["run_id"], question_id=r["question_id"], repeat=int(r["repeat"]), check_id=r["check_id"],
                         outcome=r["outcome"], reason=r["reason"], grader_kind=r["grader_kind"], evidence=evidence))
    return out


def test_s005_grade_writes_the_diagnoses_the_rules_give_on_the_stored_scores():
    w = _run()
    stored = _diagnoses(w)
    assert [(d.question_id, d.step, d.category) for d in stored] == [("q01", 3, "wrong_agent")]
    # The same rules over what was stored give the same rows: grade wrote what it graded.
    from genie_one_eval.pipeline import _question_from_row

    s_questions = [_question_from_row(r) for r in w.engine.table("questions").rows]
    observations = [Observation.from_json(r["observation"]) for r in _rows(w, "observations")]
    again, unplaced = diagnose_run(s_questions, _scores(w), observations, SlotContext(run_id=RUN_1))
    assert again == stored
    assert set(unplaced) == {"q02", "q13"} and unplaced["q13"] == "no_miss"  # q13's rows match


def test_s005_every_diagnosis_has_exactly_one_recommendation_listing_it():
    w = _run()
    recs = _recommendations(w)
    listed = [q for r in recs for q in r.expected_effect.question_ids]
    assert sorted(listed) == sorted(d.question_id for d in _diagnoses(w))
    (r,) = recs
    assert (r.lever, r.action, r.target_ref, r.confidence) == (
        "auto_optimize_seeds", "seed_benchmark", f"agent:{sd.AGENT}", "Likely")
    assert not [s for s in _rows(w, "scores") if s["check_id"] == "recommendation"]


def test_s005_every_stored_observation_has_its_path_after_grade():
    w = _run()
    for r in _rows(w, "observations"):
        o = Observation.from_json(r["observation"])
        assert o.path and o.path[-1].kind == "answer", (o.question_id, o.repeat)
        assert [e.seq for e in o.path] == list(range(1, len(o.path) + 1))
        assert o.missing is not None


def test_s005_text_the_firewall_refuses_is_a_leakage_score_and_no_recommendation(monkeypatch):
    monkeypatch.setattr(firewall, "gate", lambda text, corpus, **kw: firewall.CORPUS_TEXT)
    w = _run()
    assert _recommendations(w) == []
    leakage = [s for s in _rows(w, "scores") if s["check_id"] == "recommendation"]
    assert [s["question_id"] for s in leakage] == ["q01"]
    row = leakage[0]
    assert (row["question_id"], str(row["repeat"]), row["outcome"], row["reason"]) == ("q01", "0", "not_evaluable", "leakage")
    assert json.loads(row["evidence_json"])["firewall"] == firewall.CORPUS_TEXT


def _question_texts(w) -> dict[str, str]:
    return {r["question_id"]: r["question"] for r in w.engine.table("questions").rows}


def test_s005_the_firewall_corpus_is_every_question_of_the_run(monkeypatch):
    seen = []
    real = firewall.gate

    def spy(text, corpus, **kw):
        seen.append(corpus)
        return real(text, corpus, **kw)

    monkeypatch.setattr(firewall, "gate", spy)
    w = _run()
    questions = _question_texts(w)
    assert sorted(questions) == ["q01", "q02", "q13"]
    # Every gate call of the run reads the one corpus: a recommendation's content and its evidence items are each gated
    # (the seeds, a shape at agent_author, are checked as content and as evidence since 1.11).
    assert seen and all(c is seen[0] for c in seen) and seen[0].counts["question_text"] == len(questions)
    assert {firewall.normalize(t) for t in questions.values()} <= seen[0].texts


def test_s005_grade_reads_lineage_for_the_hand_offs_statement_and_records_a_refusal():
    w = _workspace()
    config, s = _prepared(w)
    s.store.upsert_observation(_obs(), created_at=T0)
    s.conversations = _conversation()
    s.lineage = FakeLineage([{"statement_id": "01ef0000-0000-0000-0000-000000000001",
                              "source_table_full_name": "demo_catalog.demo_commercial_gold.t100_segment",
                              "event_time": (T0 + timedelta(minutes=1, seconds=10)).isoformat()}])
    run_phase("grade", RUN_1, config, s)
    stored = _stored(w)
    assert [e.ref for e in stored.path if e.kind == "sql_table"] == ["table:demo_catalog.demo_commercial_gold.t100_segment"]
    assert s.lineage.calls == [["01ef0000-0000-0000-0000-000000000001"]]

    s.lineage = FakeLineage(denied=True)
    run_phase("grade", RUN_1, config, s)
    again = _stored(w)
    assert not [e for e in again.path if e.kind == "sql_table"]
    assert LINEAGE_NO_ACCESS in again.path_reasons


def test_s005_the_services_read_lineage_through_the_guarded_executor():
    from genie_one_eval.map.lineage import SqlLineage
    from genie_one_eval.pipeline import services_from_workspace

    s = services_from_workspace(_workspace(), _config())
    assert isinstance(s.lineage, SqlLineage)


def test_s005_a_fetch_error_grade_saved_stands_when_the_path_is_written():
    w = _workspace()
    config, s = _prepared(w)
    q = pipeline._question_from_row(next(r for r in w.engine.table("questions").rows if r["question_id"] == "q13"))
    joined = _obs(agent=False)
    failed = joined.model_copy(update={"status": "error", "error": ObservationError(code="http_500", message="m", retryable=True)})
    s.store.upsert_observation(failed, created_at=T0)  # what _rehashed saves on a fetch error
    pipeline._read_the_run([q], [q], [joined], [failed], [], SlotContext(run_id=RUN_1), s)
    stored = _stored(w)
    assert stored.status == "error" and stored.path[-1].kind == "error"


# --- W-08 review r1 #2b: the firewall corpus is every sample grade has seen ----------------------


def _result(item_id, value, source_rows=None):
    from genie_one_eval.contracts.observation import Column, QueryResult

    rows = source_rows or [[value, 1]]
    return QueryResult(item_id=item_id, columns=[Column(name="region"), Column(name="n")], row_count=len(rows),
                       rows_sample=rows, rows_hash="h")


def _secret_diagnosis(secret: str) -> Diagnosis:
    """A diagnosis whose recommendation names the column ``<secret>``: the whole identifier is the
    sampled value (recommendation 1.2 compares an identifier whole), so it leaks unless the
    firewall has that sample in its corpus."""
    return Diagnosis(run_id=RUN_1, question_id="q13", step=2, category="stale_context", owner_role="source_owner",
                     asset_ref=f"column:main.synthetic.orders.{secret}", reason="A synthetic reason.", confidence="exact",
                     provisional=True, inconsistent=False, secondary=[])


# How _rehashed changes grade's copy (pipeline._rehashed): it drops a stale hand-off result, drops
# a result whose fetch came back incomplete, and replaces a result with the one fetched again.
REHASH_WAYS = {
    "handoff_dropped": lambda o: o.model_copy(update={"result": []}),
    "fetch_incomplete_dropped": lambda o: o.model_copy(update={"result": []}),
    "fetch_replaced": lambda o: o.model_copy(update={"result": [_result("i1", "fetchedsecret")]}),
}


@pytest.mark.parametrize("way,secret", [("handoff_dropped", "storedsecret"), ("fetch_incomplete_dropped", "storedsecret"),
                                        ("fetch_replaced", "storedsecret"), ("fetch_replaced", "fetchedsecret")])
def test_s005_a_sample_rehashing_drops_or_replaces_is_still_protected(way, secret, monkeypatch):
    import genie_one_eval.attribution.rules as rules

    w = _workspace()
    config, s = _prepared(w)
    q = pipeline._question_from_row(next(r for r in w.engine.table("questions").rows if r["question_id"] == "q13"))
    stored = _obs(agent=False, result=[_result("i1", "storedsecret")])
    graded = REHASH_WAYS[way](stored)
    monkeypatch.setattr(rules, "diagnose_run", lambda *a, **k: ([_secret_diagnosis(secret)], {}))
    # An incomplete run stops before the firewall. Complete the plan without repeating
    # the sample: only the first attempt can supply the value the firewall must catch.
    rest = [_obs(repeat=i, agent=False) for i in range(2, config.repeats + 1)]
    pipeline._read_the_run([q], [q], [stored, *rest], [graded, *rest], [], SlotContext(run_id=RUN_1), s,
                           planned_repeats=config.repeats)
    assert _recommendations(w) == []
    (row,) = [r for r in _rows(w, "scores") if r["check_id"] == "recommendation"]
    assert (row["reason"], json.loads(row["evidence_json"])["firewall"]) == ("leakage", firewall.CORPUS_TEXT)
    # A real, fully qualified column target must reach the comment lever when its name is not a sample.
    monkeypatch.setattr(rules, "diagnose_run", lambda *a, **k: ([_secret_diagnosis("order_status")], {}))
    pipeline._read_the_run([q], [q], [stored, *rest], [graded, *rest], [], SlotContext(run_id=RUN_1), s,
                           planned_repeats=config.repeats)
    rec, = _recommendations(w)
    assert (rec.lever, rec.target_ref) == ("comment", "column:main.synthetic.orders.order_status")
    assert not [r for r in _rows(w, "scores") if r["check_id"] == "recommendation"]


def test_s005_the_corpus_holds_the_union_of_stored_and_graded_samples():
    q = pipeline._question_from_row({"question_id": "q13", "question": "Synthetic?", "persona": None, "expectations_json": "{}"})
    stored = _obs(agent=False, result=[_result("i1", "storedsecret")])
    graded = REHASH_WAYS["fetch_replaced"](stored)
    corpus = pipeline.firewall_corpus([q], [stored], [graded], {})
    assert {"storedsecret", "fetchedsecret"} <= corpus.texts


def test_s005_grade_hands_recommend_the_one_corpus(monkeypatch):
    import genie_one_eval.recommend as recommend_mod

    seen = []
    real = recommend_mod.recommend

    def spy(*a, corpus=None, **k):
        seen.append(corpus)
        return real(*a, corpus=corpus, **k)

    monkeypatch.setattr(recommend_mod, "recommend", spy)
    w = _run()
    from genie_one_eval.recommend.corpus import BenchmarkCorpus

    assert len(seen) == 1 and isinstance(seen[0], BenchmarkCorpus)
    assert firewall.normalize(_question_texts(w)["q13"]) in seen[0].texts


# --- W-08 part 2: traces and evaluate --------------------------------------------


def _with_mlflow(experiment_id):
    """A prepared run that has its experiment and MLflow run, as prepare records them."""
    from .helpers import evaluation_dataset

    w = _workspace()
    config, s = _prepared(w)
    _link_experiment(experiment_id, s.store, evaluation_dataset(experiment_id))
    return w, config, s


def _link_experiment(experiment_id, store, dataset):
    """Attach the local MLflow experiment, snapshot and the test's own evaluation dataset."""
    from genie_one_eval.contracts.mlflow_conventions import TagKey
    from genie_one_eval.scorers.run import open_run

    import mlflow

    # As prepare records a snapshot (uc 1.8): the LoggedModel's ID in config_json.context_snapshot.
    model_id = mlflow.create_external_model(name="g1e-demo-airline", experiment_id=experiment_id).model_id
    run = store.get_run(RUN_1)
    store.update_run(RUN_1, mlflow_experiment_id=experiment_id,
                     mlflow_run_id=open_run(experiment_id, "demo-airline", RUN_1, {TagKey.RUN_ID: RUN_1},
                                            dataset=dataset),
                     config_json=json.dumps({**json.loads(run["config_json"]), "context_snapshot": model_id}))


def _observations(w):
    return [Observation.from_json(r["observation"]) for r in _rows(w, "observations")]


def test_s005_ask_builds_no_trace_and_grade_builds_each_after_the_observation_is_written(local_mlflow, monkeypatch):
    import genie_one_eval.tracing.build as build

    w, config, s = _with_mlflow(local_mlflow)
    run_phase("ask", RUN_1, config, s)
    assert all(o.trace_id is None and o.trace_status is None for o in _observations(w))  # The ask builds none

    real, seen = build.record_trace_outcome, []

    def spy(obs, question, run):
        stored = {(o.question_id, o.repeat) for o in _observations(w)}
        seen.append(((obs.question_id, obs.repeat) in stored, run.experiment_id, run.set_kind, run.scope))
        return real(obs, question, run)

    monkeypatch.setattr(build, "record_trace_outcome", spy)
    run_phase("grade", RUN_1, config, s)
    # The trace's g1e.scope is the scope key <s> (mlflow_conventions 1.5), not runs.scope's YAML form.
    assert len(seen) == 6 and all(x == (True, local_mlflow, "target", "demo_airline") for x in seen)
    traced = _observations(w)
    assert all(o.trace_status == "ok" and o.trace_id for o in traced if o.status != "error")


def test_s005_a_trace_failure_never_fails_the_repeat_and_grade_builds_it_again(local_mlflow, monkeypatch):
    import genie_one_eval.tracing.build as build

    w, config, s = _with_mlflow(local_mlflow)
    real = build.build_trace
    run_phase("ask", RUN_1, config, s)

    def boom(*a, **k):
        raise build.TraceBuildError("synthetic")

    monkeypatch.setattr(build, "build_trace", boom)
    run_phase("grade", RUN_1, config, s)
    graded = _observations(w)
    assert {o.trace_status for o in graded} == {"failed"} and {o.status for o in graded} == {"completed"}  # kept

    monkeypatch.setattr(build, "build_trace", real)
    run_phase("grade", RUN_1, config, s)
    assert {o.trace_status for o in _observations(w)} == {"ok"}  # retried before evaluating


def test_s005_grade_builds_no_trace_that_is_already_recorded(local_mlflow, monkeypatch):
    import genie_one_eval.tracing.build as build

    w, config, s = _with_mlflow(local_mlflow)
    run_phase("ask", RUN_1, config, s)
    run_phase("grade", RUN_1, config, s)
    assert all(o.trace_status == "ok" and o.trace_id for o in _observations(w))
    seen = []
    monkeypatch.setattr(build, "record_trace_outcome", lambda obs, q, r: (seen.append(obs.question_id) or obs, None))
    run_phase("grade", RUN_1, config, s)
    assert seen == []  # a second trace for the same repeat would break Feedback parity


def test_s005_grade_evaluates_over_the_traces_and_links_each_per_repeat_row(local_mlflow):
    w, config, s = _with_mlflow(local_mlflow)
    run_phase("ask", RUN_1, config, s)
    run_phase("grade", RUN_1, config, s)
    trace_of = {(o.question_id, o.repeat): o.trace_id for o in _observations(w)}
    rows = _rows(w, "scores")
    per_repeat = [r for r in rows if str(r["repeat"]) != "0" and r["check_id"] in ("rows_match", "citation_match")]
    assert per_repeat and all(r["trace_id"] == trace_of[(r["question_id"], int(r["repeat"]))] for r in per_repeat)
    assert all(r["trace_id"] is None for r in rows if str(r["repeat"]) == "0")
    # Negative control: q01 used to get a Likely prescription targeting the question itself.
    # The exact failure still counts. There is no evidence linking it to an agent query.
    failed = [s for s in per_repeat if s["check_id"] == "rows_match" and s["outcome"] == "fail"]
    assert {s["question_id"] for s in failed} == {"q01"}
    assert _diagnoses(w) == [] and _recommendations(w) == []


def test_s005_an_evaluate_failure_keeps_the_delta_rows_and_is_recorded_on_the_run(local_mlflow, monkeypatch):
    import genie_one_eval.scorers.run as run_mod

    w, config, s = _with_mlflow(local_mlflow)
    run_phase("ask", RUN_1, config, s)
    monkeypatch.setattr(run_mod, "evaluate_run",
                        lambda **kw: run_mod.Evaluation(list(kw["scores"]), ["grade.evaluate: RuntimeError"]))
    run_phase("grade", RUN_1, config, s)
    rows = _rows(w, "scores")
    assert rows and all(r["trace_id"] is None for r in rows)
    (run,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    assert json.loads(run["config_json"]).get("mlflow_errors") == ["grade.evaluate: RuntimeError"]
    run_phase("grade", RUN_1, config, s)  # a re-grade doesn't repeat the entry
    (run,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    assert json.loads(run["config_json"]).get("mlflow_errors") == ["grade.evaluate: RuntimeError"]


def test_s005_no_cascade_row_carries_a_trace_id_before_its_feedback(local_mlflow):
    from genie_one_eval.scorers import grade_question

    w, config, s = _with_mlflow(local_mlflow)
    run_phase("ask", RUN_1, config, s)
    run_phase("grade", RUN_1, config, s)  # Grade builds the traces from the final observations
    q = pipeline._question_from_row(next(r for r in w.engine.table("questions").rows if r["question_id"] == "q13"))
    observations = [o for o in _observations(w) if o.question_id == "q13"]
    assert all(o.trace_id for o in observations)
    rows = grade_question(q, observations, None, SlotContext(run_id=RUN_1))
    assert rows and all(r.trace_id is None for r in rows)


def test_s005_the_delta_rows_are_written_before_evaluate_runs(local_mlflow, monkeypatch):
    import genie_one_eval.scorers.run as run_mod

    w, config, s = _with_mlflow(local_mlflow)
    run_phase("ask", RUN_1, config, s)
    stored_first = []

    def spy(**kw):
        stored_first.append(len(_rows(w, "scores")) >= len(kw["scores"]))
        return run_mod.Evaluation(list(kw["scores"]), [])

    monkeypatch.setattr(run_mod, "evaluate_run", spy)
    run_phase("grade", RUN_1, config, s)
    assert stored_first == [True]


def test_s005_a_run_without_an_experiment_builds_no_trace_and_calls_no_evaluate(monkeypatch):
    import genie_one_eval.scorers.run as run_mod
    import genie_one_eval.tracing.build as build

    def never(*a, **k):
        raise AssertionError("called without an experiment")

    monkeypatch.setattr(build, "record_trace_outcome", never)
    monkeypatch.setattr(run_mod, "evaluate_run", never)
    w = _run()
    assert all(o.trace_status is None and o.trace_id is None for o in _observations(w))


def test_s005_the_trace_names_the_runs_mlflow_run_and_the_asking_identity(local_mlflow, monkeypatch):
    """The trace lane's Q2: TraceRun carries the run's MLflow run ID and the evaluation principal."""
    import genie_one_eval.tracing.build as build

    w, config, s = _with_mlflow(local_mlflow)
    s.eval_principal = "6f1d2c3b-4a5e-4f60-8b7a-9c0d1e2f3a4b"
    (run,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    run_phase("ask", RUN_1, config, s)
    seen = []
    monkeypatch.setattr(build, "record_trace_outcome", lambda obs, q, r: (seen.append((r.source_run, r.user)) or obs, None))
    run_phase("grade", RUN_1, config, s)  # Grade builds the traces, so the identity is read there
    assert set(seen) == {(run["mlflow_run_id"], "6f1d2c3b-4a5e-4f60-8b7a-9c0d1e2f3a4b")}
    s.eval_principal = None  # unknown: left out, never guessed
    seen.clear()
    run_phase("grade", RUN_1, config, s)
    assert all(user is None for _, user in seen)


def test_s005_the_trace_carries_the_runs_context_snapshot_when_recorded(local_mlflow, monkeypatch):
    import genie_one_eval.tracing.build as build

    w, config, s = _with_mlflow(local_mlflow)
    (run,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    s.store.update_run(RUN_1, config_json=json.dumps({**json.loads(run["config_json"]), "context_snapshot": "m-123"}))
    run_phase("ask", RUN_1, config, s)
    seen = []
    monkeypatch.setattr(build, "record_trace_outcome", lambda obs, q, r: (seen.append(r.model_id) or obs, None))
    run_phase("grade", RUN_1, config, s)  # Grade builds the traces, so the snapshot is read there
    assert set(seen) == {"m-123"}


# --- W-08 part 2 review r1 #1: the snapshot's ID, one source ------------------------------------------


def _through_prepare(fake_mlflow, monkeypatch, fail=()):
    """prepare -> ask through the production entry, nothing seeded: what each trace was given, and
    the run row. MLflow is the dataset fake; the trace build is spied, so the fake's fictional
    experiment never matters."""
    import genie_one_eval.tracing.build as build

    from .test_wi_m1_08_job_phases import _start
    from .test_wi_m2_03_datasets_and_experiment import _cfg

    f = fake_mlflow(fail=fail)
    w = _workspace()
    config = _cfg()
    s = _start(w, config=config)
    seen = []
    monkeypatch.setattr(build, "record_trace_outcome", lambda obs, q, r: (seen.append(r.model_id) or obs, None))
    run_phase("prepare", RUN_1, config, s)
    run_phase("ask", RUN_1, config, s)
    run_phase("grade", RUN_1, config, s)  # Grade builds each trace, from the final observation
    (run,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    return f, w, config, s, seen, run


def test_s005_r1_a_successful_snapshot_reaches_every_trace_through_prepare(fake_mlflow, monkeypatch):
    """The reviewer's probe 1: snapshot m-1 made and tagged, yet each trace got model_id None."""
    f, w, config, s, seen, run = _through_prepare(fake_mlflow, monkeypatch)
    recorded = json.loads(run["config_json"])
    (model,) = f.models
    (mlrun,) = f.runs
    assert recorded.get("context_snapshot") == model.model_id == mlrun["tags"].get("g1e.context_snapshot")
    assert seen and set(seen) == {model.model_id}
    assert not [e for e in recorded.get("mlflow_errors", []) if e.startswith("prepare.")]  # Grade's own may follow
    run_phase("prepare", RUN_1, config, s)  # a re-run keeps it, as it keeps the manifest
    (rerun,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    assert json.loads(rerun["config_json"]).get("context_snapshot") == model.model_id


def test_wi_m3_18_prepare_keeps_the_zone_and_persona_mode_in_the_runs_record(fake_mlflow, monkeypatch):
    """AC-WI-M3-18.1, .2 and 05.5 (found on dev): prepare's final config_json write keeps the zone it pinned
    so the ask phase never stops a fresh run with ``user_timezone unrecorded``."""
    f, w, config, s, seen, run = _through_prepare(fake_mlflow, monkeypatch)
    recorded = json.loads(run["config_json"])
    assert "user_timezone" in recorded
    assert "persona_mode" not in recorded  # withdrawn (L15.3)


def test_s005_r1_a_skipped_snapshot_leaves_the_id_absent_and_says_why(fake_mlflow, monkeypatch):
    f, w, config, s, seen, run = _through_prepare(fake_mlflow, monkeypatch, fail=("create_external_model",))
    recorded = json.loads(run["config_json"])
    assert "context_snapshot" not in recorded
    assert recorded.get("mlflow_errors")[0] == "prepare.snapshot: RuntimeError"  # Grade's own entries may follow
    assert seen and set(seen) == {None}  # traced with no model link, as the contract allows


def test_s005_r1_an_id_missing_after_a_successful_snapshot_fails_closed(fake_mlflow, monkeypatch):
    import genie_one_eval.tracing.build as build

    f, w, config, s, seen, run = _through_prepare(fake_mlflow, monkeypatch)
    recorded = json.loads(run["config_json"])
    assert recorded.pop("context_snapshot", None)  # recorded; then gone, as prepare left it before this fix
    s.store.update_run(RUN_1, config_json=json.dumps(recorded))
    seen.clear()
    monkeypatch.setattr(build, "record_trace_outcome", lambda *a: (_ for _ in ()).throw(AssertionError("traced")))
    run_phase("grade", RUN_1, config, s)
    (run,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    # with no snapshot the grade has no trace run, and the run says so (the record's phase is grade's)
    assert "grade.context_snapshot: missing" in json.loads(run["config_json"]).get("mlflow_errors")


def test_s005_r1_a_snapshot_with_no_model_id_is_a_failed_snapshot(fake_mlflow, monkeypatch):
    from types import SimpleNamespace

    from .test_wi_m2_03_datasets_and_experiment import FakeMlflow

    monkeypatch.setattr(FakeMlflow, "create_external_model",
                        lambda self, **kw: SimpleNamespace(model_id=None))  # MLflow answered with no ID
    f, w, config, s, seen, run = _through_prepare(fake_mlflow, monkeypatch)
    recorded = json.loads(run["config_json"])
    assert "context_snapshot" not in recorded and recorded.get("mlflow_errors")[0] == "prepare.snapshot: ValueError"


# --- W-08 part 2 review r1 #2: a trace carries the evidence it is graded on ----------------------------


def _ask_traced_without_the_hand_off(w, config, s):
    """ask's trace of q13 repeat 1, built before the hand-off is read (it's read in grade)."""
    from genie_one_eval.tracing.build import record_trace

    from .test_s004_wiring import _obs

    q13 = pipeline._question_from_row(next(r for r in w.engine.table("questions").rows if r["question_id"] == "q13"))
    traced = record_trace(_obs(), q13, pipeline._trace_run(RUN_1, "ask", s))
    assert traced.trace_status == "ok"
    s.store.upsert_observation(traced, created_at=T0)
    return traced


def test_s005_r1_a_hand_off_read_in_grade_is_on_the_trace_its_feedback_lands_on(local_mlflow):
    """The reviewer's probe 2: a later matched hand-off was graded rows_match=pass and linked to a
    trace holding only genie_one.ask and citations."""
    import mlflow

    from genie_one_eval.tracing.handoff import HANDOFF_ITEM_ID

    from .test_s004_wiring import _conversation, _stored

    # Its own experiment: the session's holds other tests' traces of this same run, question and repeat.
    experiment_id = new_experiment(f"g1e-r1-handoff-{uuid.uuid4().hex}")
    w, config, s = _with_mlflow(experiment_id)
    asked = _ask_traced_without_the_hand_off(w, config, s)
    s.conversations = _conversation()
    run_phase("grade", RUN_1, config, s)
    stored = _stored(w)
    assert stored.handoff is not None and stored.handoff.status == "matched"
    assert stored.trace_status == "ok" and stored.trace_id != asked.trace_id
    names = {sp.name for sp in mlflow.get_trace(stored.trace_id).data.spans}
    assert {"genie_one.ask", "citations", "handoff", f"sql.{HANDOFF_ITEM_ID}"} <= names
    (rows,) = [r for r in _rows(w, "scores") if r["check_id"] == "rows_match" and str(r["repeat"]) == "1"]
    assert (rows["outcome"], rows["trace_id"]) == ("pass", stored.trace_id)


def test_s005_r1_the_re_sync_leaves_one_trace_per_repeat(local_mlflow, monkeypatch):
    """The stale trace is retired by grade itself: evaluate is stubbed here, since MLflow's own
    evaluate run can drop traces from the experiment and would hide a missing retirement."""
    import mlflow

    import genie_one_eval.scorers.run as run_mod

    from .test_s004_wiring import _conversation, _stored

    experiment_id = new_experiment(f"g1e-r1-retire-{uuid.uuid4().hex}")
    w, config, s = _with_mlflow(experiment_id)
    asked = _ask_traced_without_the_hand_off(w, config, s)
    s.conversations = _conversation()
    monkeypatch.setattr(run_mod, "evaluate_run", lambda **kw: run_mod.Evaluation(list(kw["scores"]), []))
    run_phase("grade", RUN_1, config, s)
    stored = _stored(w)
    identity = f"tag.`g1e.run_id` = '{RUN_1}' AND tag.`g1e.question_id` = 'q13' AND tag.`g1e.repeat` = '1'"
    found = [t.info.trace_id for t in mlflow.search_traces(locations=[experiment_id], filter_string=identity,
                                                           return_type="list")]
    assert found == [stored.trace_id] and stored.trace_id != asked.trace_id


def test_s005_r1_a_trace_in_sync_is_left_alone(local_mlflow, monkeypatch):
    import mlflow

    w, config, s = _with_mlflow(local_mlflow)
    run_phase("ask", RUN_1, config, s)
    run_phase("grade", RUN_1, config, s)  # The first grade builds each trace; the second must leave them alone
    before = {(o.question_id, o.repeat): o.trace_id for o in _observations(w)}
    retired = []
    monkeypatch.setattr(mlflow.MlflowClient, "delete_traces", lambda self, e, trace_ids=None, **k: retired.append(trace_ids))
    run_phase("grade", RUN_1, config, s)
    assert {(o.question_id, o.repeat): o.trace_id for o in _observations(w)} == before and retired == []


def test_s005_r1_a_trace_not_holding_the_graded_evidence_gets_no_feedback(local_mlflow, monkeypatch):
    from .test_s004_wiring import _conversation

    w, config, s = _with_mlflow(local_mlflow)
    asked = _ask_traced_without_the_hand_off(w, config, s)
    s.conversations = _conversation()
    monkeypatch.setattr(pipeline, "_synced", lambda run_id, questions, by_question, trace_run, s: by_question)
    run_phase("grade", RUN_1, config, s)  # the re-sync skipped: the trace still lacks the hand-off
    rows = [r for r in _rows(w, "scores") if str(r["repeat"]) == "1"]
    assert rows and all(r["trace_id"] is None for r in rows)
    (run,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    errors = json.loads(run["config_json"]).get("mlflow_errors") or []
    assert "grade.trace_stale: 1" in errors, errors
    assert asked.trace_id


def test_s005_r1_a_stale_trace_that_cant_be_retired_is_recorded(local_mlflow, monkeypatch):
    import mlflow

    from .test_s004_wiring import _conversation

    w, config, s = _with_mlflow(local_mlflow)
    _ask_traced_without_the_hand_off(w, config, s)
    s.conversations = _conversation()

    def refuse(self, experiment_id, trace_ids=None, **kw):
        raise TimeoutError("synthetic")

    monkeypatch.setattr(mlflow.MlflowClient, "delete_traces", refuse)
    run_phase("grade", RUN_1, config, s)
    (run,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    assert "grade.trace_retire: TimeoutError" in (json.loads(run["config_json"]).get("mlflow_errors") or [])


# --- W-08 part 2 review r2 (decided past the cap): Delta first, MLflow contained, one owner check ------

SECRET = "read timed out https://user:dapi0123456789abcdef@workspace.example.com/api/2.0/mlflow"
SANITISED = re.compile(r"^(grade|ask)\.[a-z_]+: ([A-Z][A-Za-z0-9_]*|\d+|missing|[a-z_]+)$")


def _delta(w):
    """The run's Delta scores as graded, without the MLflow link."""
    return sorted((r["question_id"], str(r["repeat"]), r["check_id"], r["outcome"], r.get("reason")) for r in _rows(w, "scores"))


def _status(w):
    (run,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    return run["status"], run["error"]


def _mlflow_errors(w):
    (run,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    return json.loads(run["config_json"]).get("mlflow_errors") or []


def _grade_must_not_raise(config, s):
    """grade, where an MLflow failure escaping it is this test's failure, not an error."""
    raised = None
    try:
        run_phase("grade", RUN_1, config, s)
    except Exception as exc:  # the reviewer's probe 1: it raised out of grade
        raised = type(exc).__name__
    # Asserted outside the except, so the report is this assertion, not the chained error.
    assert raised is None, f"grade raised {raised}: MLflow work reached past its boundary"


def _twin(handoff: bool):
    """The same run graded with no MLflow at all: the Delta scores and status MLflow must not change."""
    from .test_s004_wiring import _conversation, _obs

    w = _workspace()
    config, s = _prepared(w)
    if handoff:
        s.store.upsert_observation(_obs(), created_at=T0)
        s.conversations = _conversation()
    else:
        run_phase("ask", RUN_1, config, s)
    run_phase("grade", RUN_1, config, s)
    return _delta(w), _status(w)


def _handoff_scenario(experiment_id):
    """q13 repeat 1 traced at ask, its hand-off read in grade: grade must re-sync and replace it."""
    from .test_s004_wiring import _conversation

    w, config, s = _with_mlflow(experiment_id)
    asked = _ask_traced_without_the_hand_off(w, config, s)
    s.conversations = _conversation()
    return w, config, s, asked


def test_s005_r2_probe_a_trace_read_timeout_keeps_every_delta_score(local_mlflow, monkeypatch):
    """The reviewer's probe 1: a TimeoutError at mlflow.get_trace raised out of grade before the
    Delta scores were written."""
    import mlflow

    w, config, s = _with_mlflow(local_mlflow)
    run_phase("ask", RUN_1, config, s)
    run_phase("grade", RUN_1, config, s)  # Grade builds the traces; the timed-out read is grade's second

    def timeout(*a, **k):
        raise TimeoutError(SECRET)

    monkeypatch.setattr(mlflow, "get_trace", timeout)
    _grade_must_not_raise(config, s)
    assert (_delta(w), _status(w)) == _twin(handoff=False)
    assert all(r["trace_id"] is None for r in _rows(w, "scores"))  # nothing linked to an unverified trace
    errors = _mlflow_errors(w)
    assert "grade.resync: TimeoutError" in errors and all(SANITISED.match(e) for e in errors), errors
    assert not any("dapi" in e or "http" in e for e in errors)


def test_s005_r2_probe_another_runs_trace_is_never_retired(local_mlflow):
    """The reviewer's probe 2: resync retired whatever trace the observation named."""
    import mlflow

    from genie_one_eval.tracing.build import TraceRun, record_trace

    from .test_s004_wiring import _conversation, _obs, _stored
    from .test_wi_m1_08_job_phases import RUN_2

    w, config, s = _with_mlflow(local_mlflow)
    q13 = pipeline._question_from_row(next(r for r in w.engine.table("questions").rows if r["question_id"] == "q13"))
    theirs = record_trace(_obs(run_id=RUN_2), q13, TraceRun(run_id=RUN_2, scope="demo-airline", set_kind="target",
                                                            experiment_id=local_mlflow, model_id=None))
    assert theirs.trace_status == "ok"
    s.store.upsert_observation(_obs().model_copy(update={"trace_id": theirs.trace_id, "trace_status": "ok"}), created_at=T0)
    s.conversations = _conversation()  # out of sync: grade would replace it
    run_phase("grade", RUN_1, config, s)
    assert mlflow.get_trace(theirs.trace_id, silent=True) is not None  # the other run's trace stands
    assert "grade.trace_owner: run_id" in _mlflow_errors(w)
    assert _stored(w).trace_id == theirs.trace_id  # nothing replaced
    assert all(r["trace_id"] != theirs.trace_id for r in _rows(w, "scores"))  # no Feedback on it
    assert (_delta(w), _status(w)) == _twin(handoff=True)


# MLflow step -> (the object and name to fail, how its failure shows in mlflow_errors)
STEPS = {
    "search": ("mlflow", "search_traces"),
    "get": ("mlflow", "get_trace"),
    "start_span": ("mlflow", "start_span_no_context"),
    "set_tags": ("mlflow", "set_tags"),
    "retire": ("MlflowClient", "delete_traces"),
    "evaluate": ("mlflow.genai", "evaluate"),
    "log_feedback": ("mlflow", "log_assessment"),
}


@pytest.mark.parametrize("step", sorted(STEPS))
def test_s005_r2_a_failure_at_each_mlflow_step_keeps_the_delta_scores_and_is_recorded(local_mlflow, monkeypatch, step):
    import mlflow
    import mlflow.genai

    experiment_id = new_experiment(f"g1e-r2-{step}-{uuid.uuid4().hex}")
    w, config, s, asked = _handoff_scenario(experiment_id)
    where, name = STEPS[step]
    owner = {"mlflow": mlflow, "mlflow.genai": mlflow.genai, "MlflowClient": mlflow.MlflowClient}[where]
    reached = []

    def fail(*a, **k):
        reached.append(name)
        raise RuntimeError(SECRET)

    monkeypatch.setattr(owner, name, fail)
    _grade_must_not_raise(config, s)
    assert reached, f"grade never reached {step}"
    assert (_delta(w), _status(w)) == _twin(handoff=True)  # every Delta score, the status unchanged
    errors = _mlflow_errors(w)
    assert errors and all(SANITISED.match(e) for e in errors), errors
    assert not any("dapi" in e or "http" in e or "Traceback" in e for e in errors)


def test_s005_r2_no_mlflow_call_comes_before_every_score_is_written(local_mlflow, monkeypatch):
    import mlflow
    import mlflow.genai

    experiment_id = new_experiment(f"g1e-r2-order-{uuid.uuid4().hex}")
    w, config, s, asked = _handoff_scenario(experiment_id)
    seen = []
    for owner, name in [(mlflow, n) for n in ("get_trace", "search_traces", "flush_trace_async_logging",
                                             "start_span_no_context", "set_tags", "log_assessment")] + [
                        (mlflow.genai, "evaluate"), (mlflow.MlflowClient, "delete_traces")]:
        real = getattr(owner, name)

        def spy(*a, _real=real, **k):
            seen.append(len(_rows(w, "scores")))
            return _real(*a, **k)

        monkeypatch.setattr(owner, name, spy)
    run_phase("grade", RUN_1, config, s)
    assert seen and min(seen) == len(_delta(w)) == len(_twin(handoff=True)[0])


def test_s005_r2_a_failed_rebuild_unlinks_the_repeat_and_records_its_class(local_mlflow, monkeypatch):
    """G13 (mlflow_conventions): a grade-time rebuild that fails is no silent fallback. The repeat is unlinked (no trace,
    failed), never graded as in sync with the old trace, and grade records grade.trace_rebuild with the failure's class."""
    import mlflow

    from .test_s004_wiring import _stored

    experiment_id = new_experiment(f"g1e-r2-rebuild-{uuid.uuid4().hex}")
    w, config, s, asked = _handoff_scenario(experiment_id)

    def fail(*a, **k):
        raise RuntimeError("synthetic")

    monkeypatch.setattr(mlflow, "start_span_no_context", fail)
    run_phase("grade", RUN_1, config, s)
    stored = _stored(w)
    assert stored.trace_id is None and stored.trace_status == "failed"  # unlinked, never the stale trace
    assert "grade.trace_rebuild: RuntimeError" in _mlflow_errors(w)  # recorded by class, never the message
    assert "grade.trace_stale" not in " ".join(_mlflow_errors(w))


def _owned(experiment_id, **change):
    """A trace built in ``experiment_id`` from an observation with ``change`` applied, and our
    observation (q13, repeat 1, RUN_1) naming it."""
    from genie_one_eval.tracing.build import TraceRun, record_trace

    from .test_s004_wiring import _obs

    from genie_one_eval.contracts.question_set import Question

    source = _obs(**change)
    q = Question(id=source.question_id, question="Highest load factor route?", persona="default")
    built = record_trace(source, q, TraceRun(run_id=source.run_id, scope="demo-airline", set_kind="target",
                                             experiment_id=experiment_id, model_id=None))
    assert built.trace_status == "ok"
    return _obs().model_copy(update={"trace_id": built.trace_id, "trace_status": "ok"})


@pytest.mark.parametrize("field", ["run_id", "question_id", "repeat", "no_tags", "experiment", "unreadable", "trace_id"])
def test_s005_r2_the_owner_check_refuses_a_trace_that_isnt_the_repeats_own(local_mlflow, monkeypatch, field):
    import mlflow

    import genie_one_eval.tracing.build as build
    from genie_one_eval.contracts.question_set import Question
    from genie_one_eval.tracing.build import TraceOwnerError, TraceRun, replace_trace

    from .test_wi_m1_08_job_phases import RUN_2

    run = TraceRun(run_id=RUN_1, scope="demo-airline", set_kind="target", experiment_id=local_mlflow, model_id=None)
    q13 = Question(id="q13", question="Highest load factor route?", persona="default")
    if field == "no_tags":
        span = mlflow.start_span_no_context(name="untagged", experiment_id=local_mlflow)
        span.end()
        mlflow.flush_trace_async_logging()
        obs = _owned(local_mlflow).model_copy(update={"trace_id": span.trace_id})
    elif field == "experiment":
        obs = _owned(new_experiment(f"g1e-r2-other-{uuid.uuid4().hex}"))
    else:
        obs = _owned(local_mlflow, **{"run_id": {"run_id": RUN_2}, "question_id": {"question_id": "q01"},
                                       "repeat": {"repeat": 2}}.get(field, {}))
    current = None if field == "unreadable" else mlflow.get_trace(obs.trace_id)
    if field == "trace_id":
        obs = obs.model_copy(update={"trace_id": _owned(local_mlflow).trace_id})  # names another trace than loaded
    deleted, built = [], []
    monkeypatch.setattr(mlflow.MlflowClient, "delete_traces", lambda self, *a, **k: deleted.append(k) or 1)
    monkeypatch.setattr(build, "record_trace_outcome", lambda *a: (built.append(a) or a[0], None))
    with pytest.raises(TraceOwnerError) as refused:
        replace_trace(obs, q13, run, current)
    assert str(refused.value) == field and deleted == [] and built == []


@pytest.mark.parametrize("tag,value,reason", [  # qa's W-4 cases (scratch/qa/s005w/test_qa_w08p2.py)
    ("g1e.repeat", "01", "repeat"), ("g1e.repeat", " 1", "repeat"), ("g1e.question_id", "Q13", "question_id"),
    ("g1e.question_id", "q13 ", "question_id"), ("g1e.run_id", None, "run_id"), ("g1e.repeat", None, "repeat"),
], ids=["repeat_01", "repeat_space_1", "question_Q13", "question_q13_space", "run_id_missing", "repeat_missing"])
def test_s005_r2_the_owner_check_refuses_a_near_equal_or_missing_tag(local_mlflow, monkeypatch, tag, value, reason):
    """Exact equality only: no case folding, trimming or number parsing, and a missing tag refuses."""
    import mlflow

    import genie_one_eval.tracing.build as build
    from genie_one_eval.contracts.question_set import Question
    from genie_one_eval.tracing.build import TraceOwnerError, TraceRun, replace_trace

    run = TraceRun(run_id=RUN_1, scope="demo-airline", set_kind="target", experiment_id=local_mlflow, model_id=None)
    obs = _owned(local_mlflow)
    client = mlflow.MlflowClient()
    if value is None:
        client.delete_trace_tag(obs.trace_id, tag)
    else:
        client.set_trace_tag(obs.trace_id, tag, value)
    current = mlflow.get_trace(obs.trace_id)
    deleted, built = [], []
    monkeypatch.setattr(mlflow.MlflowClient, "delete_traces", lambda self, *a, **k: deleted.append(k) or 1)
    monkeypatch.setattr(build, "record_trace_outcome", lambda *a: (built.append(a) or a[0], None))
    with pytest.raises(TraceOwnerError) as refused:
        replace_trace(obs, Question(id="q13", question="Highest load factor route?", persona="default"), run, current)
    assert str(refused.value) == reason and deleted == [] and built == []


def test_s005_r2_the_owner_check_replaces_the_repeats_own_trace(local_mlflow):
    """The control: the repeat's own trace, out of sync, is replaced and the old one deleted."""
    import mlflow

    from genie_one_eval.contracts.question_set import Question
    from genie_one_eval.tracing.build import TraceRun, replace_trace

    run = TraceRun(run_id=RUN_1, scope="demo-airline", set_kind="target", experiment_id=local_mlflow, model_id=None)
    obs = _owned(local_mlflow)
    new, error = replace_trace(obs, Question(id="q13", question="Highest load factor route?", persona="default"), run,
                               mlflow.get_trace(obs.trace_id))
    assert error is None and new.trace_status == "ok" and new.trace_id != obs.trace_id
    assert mlflow.get_trace(obs.trace_id, silent=True) is None and mlflow.get_trace(new.trace_id) is not None


def test_s005_a_reading_failure_fails_grade_after_the_scores_are_written(monkeypatch):
    import genie_one_eval.attribution.rules as rules

    def boom(*a, **kw):
        raise RuntimeError("rules broke")

    monkeypatch.setattr(rules, "diagnose_run", boom)
    w = _workspace()
    config, s = _prepared(w)
    s.store.upsert_observation(_obs(agent=False), created_at=T0)
    with pytest.raises(RuntimeError, match="rules broke"):
        run_phase("grade", RUN_1, config, s)
    (run,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    assert run["status"] == "failed" and run["error"] == "grade: RuntimeError"
    assert [r for r in w.engine.table("scores").rows if r["run_id"] == RUN_1]  # written first
