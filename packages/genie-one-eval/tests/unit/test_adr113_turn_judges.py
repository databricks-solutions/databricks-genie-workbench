"""ADR-113 increment 2's gaps: a conversation's turns are judged like single questions.

1. A turn's AI checks are judged inside ``mlflow.genai.evaluate`` on that turn's own trace, by the same judges and the
   same HG1 rule: an authored turn graded on its expected answer alone gets the Correctness judge's verdict, never
   not_evaluable, and the conversation verdict reads it.
2. A conversation's persona asks as its own asking group, as a single question's ask does.
3. A turn's expected facts go through question_set 1.11's checkable-fact rule, refused naming the turn's field.

The pipeline on MLflow's local store (test_s005_wiring's rig); the judge is a fake with scorers.ai.Judge's shape
reading its prompts from a fake registry. Synthetic run; recorded answers."""

from __future__ import annotations

import json

import pytest
import yaml
from genie_one_eval import pipeline
from genie_one_eval.contracts.question_set import Question, load_question_set
from genie_one_eval.contracts.run import AskingGroup
from genie_one_eval.persona_ask import PersonaRow
from genie_one_eval.pipeline import run_phase
from genie_one_eval.scorers import run as evaluation
from genie_one_eval.scorers.ai import Verdict
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.judges import Requests
from genie_one_eval.scorers.prompts.registry import fake_registry
from pydantic import ValidationError

from .helpers import evaluation_dataset, load_fixture
from .test_wi_m1_08_job_phases import (
    Q13_SQL,
    QS_PATH,
    RUN_1,
    _config,
    _start,
    _workspace,
)
from .test_wi_m2_23_trace_builder import local_mlflow  # noqa: F401 (the fixture)

Q13 = load_fixture("q13")["question"]
CONV = "c-flights"
LLM = "databricks-claude-sonnet-4"


class _Judge:
    """scorers.ai.Judge's shape: every check it is asked passes, and it records what it was asked."""

    model = LLM

    def __init__(self):
        self.prompts = fake_registry()
        self.asked: list[str] = []

    def prepare(self, pins):  # Judge.prepare's shape: each pin's registry outcome, resolved before evaluate
        for pin in pins:
            self.prompts.resolve(pin)

    def ask(self, prompt, fields, *, run_id):
        self.asked.append(prompt.id)
        return Verdict(True, f"judged {prompt.id}", pick=(prompt.choices or (None,))[0]), self.prompts.resolve(prompt)


def _set(*, judge_second=False):
    turns = [{"turn": 1, "question": Q13, "expected_answer": "Southwest flew the most departures."},
             {"turn": 2, "question": Q13, "reference_sql": Q13_SQL}]
    if judge_second:
        turns[1]["expected_answer"] = turns[0]["expected_answer"]
    return yaml.safe_dump({"schema_version": 1, "scope": "demo-airline", "kind": "target", "questions": [
        {"id": "q13", "question": Q13, "reference_sql": Q13_SQL},
        {"id": CONV, "question": Q13, "turns": turns}]}).encode()


def _with_mlflow(experiment_id, *, judge_second=False, **options):
    """A prepared run with its experiment, MLflow run and snapshot, as prepare records them (test_s005's)."""
    import mlflow
    from genie_one_eval.contracts.mlflow_conventions import TagKey
    from genie_one_eval.scorers.run import open_run

    w = _workspace()
    w.fake_files.files[QS_PATH] = _set(judge_second=judge_second)
    config = _config(llm_endpoint=LLM, **options)
    s = _start(w, config=config)
    run_phase("prepare", RUN_1, config, s)
    model_id = mlflow.create_external_model(name="g1e-demo-airline", experiment_id=experiment_id).model_id
    (run,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    s.store.update_run(RUN_1, mlflow_experiment_id=experiment_id,
                       mlflow_run_id=open_run(experiment_id, "demo-airline", RUN_1, {TagKey.RUN_ID: RUN_1},
                                              dataset=evaluation_dataset(experiment_id)),
                       config_json=json.dumps({**json.loads(run["config_json"]), "context_snapshot": model_id}))
    s.judge = _Judge()
    return w, config, s


def _rows(w, **match):
    return [r for r in w.engine.table("scores").rows if all(str(r.get(k)) == str(v) for k, v in match.items())]


def test_adr113_a_turns_correctness_is_judged_in_evaluate_on_its_own_trace(local_mlflow):  # noqa: F811
    w, config, s = _with_mlflow(local_mlflow)
    run_phase("ask", RUN_1, config, s)
    run_phase("grade", RUN_1, config, s)
    (judged,) = _rows(w, question_id=CONV, check_id="correctness", repeat=0, turn=1)
    assert judged["outcome"] in ("pass", "fail") and judged["reason"] in (None, "")  # JUDGE-1: answered, a verdict
    per_turn = _rows(w, question_id=CONV, check_id="correctness", repeat=1, turn=1)
    assert per_turn and all(r["trace_id"] for r in per_turn)  # on the turn's own trace
    (verdict,) = _rows(w, question_id=CONV, check_id="conversation")
    assert verdict["outcome"] == "pass" and json.loads(verdict["evidence_json"])["graded_turns"] == [1, 2]


def _asking_groups(monkeypatch):
    monkeypatch.setattr(pipeline, "_persona_registry", lambda run_id, s_: {"analyst": PersonaRow("g-analyst", True)})
    return (AskingGroup(group_name="analysts-synthetic", group_id="1001", source="chosen"),
            AskingGroup(group_name="g-analyst", group_id="2002", source="persona"))


def test_adr113_replay_keeps_a_personas_wrong_first_turn_out_of_the_main_result(local_mlflow, monkeypatch):  # noqa: F811
    from genie_one_eval.report.markdown import REPORT_FILE

    w, config, s = _with_mlflow(local_mlflow, repeats=1, asking_groups=_asking_groups(monkeypatch))
    run_phase("ask", RUN_1, config, s)
    first, = [o for o in s.store.scripted_turns(RUN_1) if o.persona == "analyst" and o.turn == 1]
    wrong = "Another airline flew the most departures."
    s.store.upsert_observation(first.model_copy(update={"final_answer": wrong}), created_at=s.now())
    original = s.judge.ask

    def judge(prompt, fields, *, run_id):
        answer, pin = original(prompt, fields, run_id=run_id)
        if prompt.id == "correctness" and fields["answer"] == wrong:
            return Verdict(False, "Wrong airline."), pin
        return answer, pin

    monkeypatch.setattr(s.judge, "ask", judge)
    run_phase("grade", RUN_1, config, s)
    judged = _rows(w, question_id=CONV, check_id="correctness", repeat=1, turn=1)
    assert {(r["persona"], r["outcome"]) for r in judged} == {("base", "pass"), ("analyst", "fail")}
    assert len({r["trace_id"] for r in judged if r["trace_id"]}) == 2
    verdicts = _rows(w, question_id=CONV, check_id="conversation")
    assert {r["persona"]: (r["outcome"], json.loads(r["evidence_json"])["wrong_turns"]) for r in verdicts} == {
        "base": ("pass", []), "analyst": ("fail", [1]),
    }
    run_phase("publish", RUN_1, config, s)
    report = w.fake_files.files[s.store.volume_path("raw", RUN_1, REPORT_FILE)].decode()
    assert "| Answer accuracy | 100% | 2 of 2 evaluable |" in report


@pytest.mark.parametrize("fault", ["shared", "swapped"])
def test_adr113_wi_m3g_21_a_turn_must_have_its_own_trace(local_mlflow, monkeypatch, fault):  # noqa: F811
    """Same question ID, words and repeat. Check both the bad links and the unaffected asker's real Feedback."""
    w, config, s = _with_mlflow(local_mlflow, judge_second=True, repeats=1, asking_groups=_asking_groups(monkeypatch))
    run_phase("ask", RUN_1, config, s)
    if fault == "swapped":
        # Different replies should be caught by the ordinary evidence check, even when both traces exist.
        second, = [o for o in s.store.scripted_turns(RUN_1) if o.turn == 2 and o.persona == "base"]
        s.store.upsert_observation(second.model_copy(update={"final_answer": "See departures by airport."}),
                                   created_at=s.now())
    run_phase("grade", RUN_1, config, s)
    first, second = [o for o in s.store.scripted_turns(RUN_1) if o.persona == "base"]
    assert first.trace_id and second.trace_id and first.trace_id != second.trace_id
    if fault == "swapped":
        s.store.upsert_observation(first.model_copy(update={"trace_id": second.trace_id}), created_at=s.now())
    s.store.upsert_observation(second.model_copy(update={"trace_id": first.trace_id}), created_at=s.now())
    run_phase("grade", RUN_1, config, s)
    main = _rows(w, question_id=CONV, persona="base", repeat=1)
    assert not any(r["trace_id"] for r in main)
    opinion, = [r for r in main if r["check_id"] == "correctness" and r["turn"] == "1"]
    assert (opinion["outcome"], opinion["reason"]) == ("not_evaluable", "no_trace")
    exact, = [r for r in main if r["check_id"] == "rows_match" and r["turn"] == "2"]
    assert exact["outcome"] == "pass"
    other, = _rows(w, question_id=CONV, persona="analyst", repeat=1, turn=1, check_id="correctness")
    assert other["outcome"] == "pass" and other["trace_id"]


def test_adr113_wi_m3g_21_a_late_start_cannot_evaluate_the_next_turn_twice(local_mlflow, monkeypatch):  # noqa: F811
    """Deterministically delay one worker until the caller has moved to the next turn."""
    _, config, s = _with_mlflow(local_mlflow, judge_second=True, repeats=1)
    run_phase("ask", RUN_1, config, s)
    ctx = SlotContext(run_id=RUN_1, llm_endpoint=LLM, grader=Requests())
    _, _, graded = pipeline._grade_conversations(RUN_1, pipeline._graded_questions(RUN_1, s), ctx, s)
    first, second = graded.turns
    delayed, observed = [], []

    def defer_first(seconds, call):
        if not delayed:
            delayed.append(call)
            raise TimeoutError
        return call()

    def record(*, requests, observations, questions, scores, **kwargs):
        observed.append((requests, observations[0].trace_id, questions[0]))
        return evaluation.Evaluation(scores, [])

    monkeypatch.setattr(pipeline, "_within", defer_first)
    monkeypatch.setattr(evaluation, "evaluate_run", record)
    pipeline._judge_conversation_turns(RUN_1, config, graded, pipeline._trace_run(RUN_1, "grade", s), s)
    assert "grade.turn_evaluate: TimeoutError" in json.loads(s.store.get_run(RUN_1)["config_json"])["mlflow_errors"]
    delayed[0]()
    one, two = s.store.scripted_turns(RUN_1)
    assert one.trace_id and two.trace_id and one.trace_id != two.trace_id
    assert observed == [(second.requests, two.trace_id, second.question), (first.requests, one.trace_id, first.question)]


def test_adr113_a_conversations_persona_asks_as_its_own_group_and_never_as_the_base_group(monkeypatch):
    """A persona's conversation asks as the persona's own asking group, every turn labelled with the persona
    and that group, and no turn is asked as the run's base group."""
    w = _workspace()
    w.fake_files.files[QS_PATH] = yaml.safe_dump({"schema_version": 1, "scope": "demo-airline", "kind": "target",
                                                  "questions": [{"id": "q13", "question": Q13, "reference_sql": Q13_SQL},
                                                                {"id": CONV, "question": Q13, "persona": "analyst",
                                                                 "turns": [{"turn": 1, "question": Q13},
                                                                           {"turn": 2, "question": Q13}]}]}).encode()
    config = _config(asking_groups=_asking_groups(monkeypatch))
    s = _start(w, config=config)
    for phase in ("prepare", "ask", "grade"):
        run_phase(phase, RUN_1, config, s)
    turns = [o for o in w.engine.table("observations").rows if o["run_id"] == RUN_1 and o["question_id"] == CONV]
    # L5 (benchmark 1.68): the conversation is asked as base too and once per persona; the persona's turns are its group's
    analyst = [o for o in turns if o["persona"] == "analyst"]
    assert sorted(int(o["turn"]) for o in analyst if str(o["repeat"]) == "1") == [1, 2]  # one session per repeat
    assert {(json.loads(o["observation"])["identity"], o["run_as"]) for o in analyst} == {("2002", "g-analyst")}
    base = [o for o in turns if o["persona"] in (None, "base")]
    assert base and {json.loads(o["observation"])["identity"] for o in base} == {"1001"}  # the base asks as its own group
    verdicts = _rows(w, question_id=CONV, check_id="conversation")
    assert sorted((r["persona"], r["reason"]) for r in verdicts) == [
        ("analyst", "no_graded_turn"), ("base", "no_graded_turn")]


def test_adr113_a_turns_expected_facts_must_be_checkable_under_1_11():
    doc = {"schema_version": 1, "scope": "demo-airline", "kind": "target", "contract_version": "1.11", "questions": [
        {"id": CONV, "question": Q13, "turns": [{"turn": 1, "question": Q13, "expected_facts": ["it was busy"]},
                                                {"turn": 2, "question": Q13}]}]}
    with pytest.raises(ValueError, match=r"questions\[0\]\.turns\[0\]\.expected_facts\[0\]"):
        load_question_set(yaml.safe_dump(doc))
    for version in ("1.11", "1.12"):  # a checkable fact loads, as a question's own does
        ok = {**doc, "contract_version": version}
        ok["questions"][0]["turns"][0]["expected_facts"] = ['departures were "1,380,086"']
        load_question_set(yaml.safe_dump(ok))
    with pytest.raises(ValidationError):
        Question(id=CONV, question=Q13, turns=[{"turn": 1, "question": Q13}])  # one turn is no conversation
