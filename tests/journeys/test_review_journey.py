"""Record the authored-flight engine outputs through FastAPI for offline production Chrome."""

import json
from uuid import UUID, uuid4

import httpx
import journey_rig as journey
import mlflow
import pytest
from fastapi.testclient import TestClient
from genie_one_eval.tracing.build import TraceRun, record_trace
from unit import seeded_defects
from unit.test_eval_to_fix_flights import FLIGHT_CASES, _play_authored

from backend.tests._g1e_m2_fixtures import insert_run
from backend.tests.test_eval_advisor_containment import _completed_sse
from backend.tests.test_g1e_task3_review_read_model import _commit_warehouse_publication
from backend.tests.test_review_runtime import (
    OWNER,
    PREFIX,
    TURN,
    _parse_sse,
    _runtime_app,
)

RUN = str(UUID(int=42, version=4))
DATASET = "demo.lab.benchmark_flights__b1"
Q1, Q2 = "q_flight_y1", "q_flight_y2"
CASES = ((Q1, "flight_year_1"), (Q2, "flight_year_2"))
REF = f"{RUN}:{Q2}:1"


@pytest.fixture
def flights(g1e, monkeypatch, tmp_path, request):
    rig = journey.app_rig(g1e, monkeypatch, tmp_path, user="42")
    try:
        monkeypatch.setattr(seeded_defects, "RUN", RUN)
        group = getattr(request, "param", None)
        config = {"schema_version": 1, "dataset_ref": DATASET}
        if group:
            config.update(eval_principal="eval-id", eval_principal_name=group)
        insert_run(rig.warehouse, RUN, ref=DATASET, config=config)
        if group:
            rig.warehouse.db.execute("UPDATE runs SET eval_identity='group' WHERE run_id=?", (RUN,))
        assert mlflow.get_tracking_uri() == f"sqlite:///{tmp_path}/mlflow.db"
        traces = TraceRun(RUN, "finance-revenue", "target", mlflow.create_experiment("flights"), None)
        store = rig.engine_store
        for qid, case in CASES:
            played = _play_authored(FLIGHT_CASES[case], qid=qid, repeats=2)
            assert not played.errors and not played.proposals
            store.upsert_questions(RUN, "target", [played.question])
            for obs in played.observations:
                if group:
                    obs = obs.model_copy(update={"identity": config["eval_principal"], "run_as": group})
                traced = record_trace(obs, played.question, traces)
                assert traced.trace_status == "ok" and traced.trace_id
                store.upsert_observation(traced)
            store.upsert_scores(played.scores)
            store.upsert_diagnoses(list(played.diagnoses))
        journey.sync(rig)
        yield rig
    finally:
        rig.restore()


@pytest.mark.parametrize("published", [False, True])
@pytest.mark.parametrize("qid,case", CASES)
def test_flight_detail_keeps_judge_notes_off_the_wire(flights, published, qid, case):
    if published:
        _commit_warehouse_publication(flights.warehouse, RUN)
    response = flights.get(f"/runs/{RUN}/questions/{qid}", headers=journey.HEADERS)
    assert response.status_code == 200
    detail = response.json()
    assert detail["publication"]["source"] == ("published" if published else "legacy")
    assert detail["review_findings"] and not detail.get("redaction")
    stored = flights.warehouse.rows("scores")
    for check, judgment in FLIGHT_CASES[case]["simulate"].items():
        if judgment is None:
            continue
        # Prove the fixture still holds real notes on both tries, including a passing judge.
        assert {s["repeat"] for s in stored if s["question_id"] == qid and s["check_id"] == check
                and s["repeat"] > 0 and json.loads(s["evidence_json"])["rationale"] == judgment["rationale"]} == {1, 2}
        assert judgment["rationale"] not in response.text
        outcomes = [(r["repeat"], s["outcome"]) for r in detail["repeats"]
                    for s in r["scores"] if s["check_id"] == check]
        expected = "pass" if judgment["passed"] else "fail"
        assert outcomes == [(1, expected), (2, expected)]


def test_flights_through_review_routes(flights):
    for mode in ("legacy", "published"):
        if mode == "published":
            _commit_warehouse_publication(flights.warehouse, RUN)
        # A personal assessment, including a change *after* publication, is not ground truth.
        verdict = "right" if mode == "legacy" else "wrong"
        saved = flights.post(f"/ask/{REF}/verdict", json={"verdict": verdict}, headers=journey.HEADERS)
        assert saved.status_code == 200 and saved.json()["recorded"]
        replies = {}
        for suffix in ("", "/scorecard", "/recommendations?include_review=true", "/verdicts",
                       f"/questions/{Q1}", f"/questions/{Q2}"):
            response = flights.get(f"/runs/{RUN}{suffix}", headers=journey.HEADERS)
            assert response.status_code == 200, (mode, suffix, response.status_code)
            replies[suffix] = response.json()
        assert {"ref": REF, "verdict": verdict} in replies["/verdicts"]["verdicts"]
        headline = replies[""]["run"]["headline"]
        assert (headline["right"], headline["evaluable"], headline["total"]) == (0, 1, 2)
        accuracy = next(m for m in replies["/scorecard"]["measures"] if m["id"] == "answer_accuracy")
        assert (accuracy["value"], accuracy["evaluable"], accuracy["total"]) == (0, 1, 2)
        recs = replies["/recommendations?include_review=true"]
        assert recs["publication"]["source"] == mode and recs["groups"] == []
        review = recs["review"]
        assert (review["state"], review["question_count"], review["clean_confirmed"]) == ("complete", 2, False)
        assert {i["question_id"]: [r["code"] for r in i["reasons"]] for i in review["items"]} == {
            # diagnosis 1.32: the one expected agent is the route, and the answer never reached it.
            Q1: ["check_answer_difference", "compare_sources", "review_failed_check"],
            Q2: ["add_expectation", "verify_claims"],
        }
        for qid, case in CASES:
            detail = replies[f"/questions/{qid}"]
            given = FLIGHT_CASES[case]["given"]
            assert detail["question"] == given["question"]
            assert [obs["repeat"] for obs in detail["repeats"]] == [1, 2]
            assert all(given["answer"] in obs["final_answer"] for obs in detail["repeats"])
        journey.record(flights, f"review-{mode}", replies)


@pytest.mark.parametrize("flights", ["base-group"], indirect=True)
def test_published_flight_followup_wire(flights, monkeypatch, tmp_path):
    """Use the actual authored-flight grades, publication, results routes, reservation and UI wire together."""
    publication = _commit_warehouse_publication(flights.warehouse, RUN)
    turns = [
        ("Why no fixes?", {"intent": "explain_no_fixes", "evidence_refs": [f"ev:run:{RUN}"]}),
        ("But 8 is there", {"intent": "explain_question_finding", "evidence_refs": [f"ev:review:{Q1}"], "next": "answer"}),
        ("What about the other one?", {"intent": "explain_question_finding", "evidence_refs": [f"ev:review:{Q2}"],
                                       "next": "ground_truth"}),
    ]
    sent = []

    def upstream(request):
        envelope = json.loads(request.content)
        assert "conversation_id" not in envelope
        sent.append(json.loads(envelope["input"][0]["content"][0]["text"]))
        frames = _completed_sse(json.dumps(turns[len(sent) - 1][1]))
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=frames)

    runtime = _runtime_app(tmp_path, monkeypatch, upstream)
    sid, recording = None, []
    with TestClient(runtime.app) as client:
        for text, _ in turns:
            body = {"run_id": RUN, "publication_id": publication, "turn_id": str(uuid4()), "message": text,
                    "benchmark_id": "flights", "benchmark_version": 1, "asker": "base", "session_id": sid,
                    "focus_question_id": None, "focus_recommendation_id": None, "focus_repeat_num": None,
                    "focus_turn_num": None, "focus_retest_run_id": None}
            stream = client.post(TURN, headers=OWNER, json=body)
            assert stream.status_code == 200, stream.text
            events = dict(_parse_sse(stream.text))
            assert events["message"]["verified"] and events["done"]["status"] == "completed", events
            sid = sid or events["session"]["session_id"]
            assert events["session"]["session_id"] == sid
            path = f"{PREFIX}/review/sessions/{sid}"
            history = client.get(path, headers=OWNER)
            assert history.json()["messages"][-1] == events["message"]
            recording.append({"request": body, "stream": stream.text, "restore": history.text, "path": path})
    assert [p["user_question"] for p in sent] == [text for text, _ in turns]
    assert [r["question_id"] for r in sent[-1]["evidence_packet"]["review_items"]] == [Q2]
    summary, first, second = history.json()["messages"][1::2]
    assert "0 of 1" in summary["content"] and "2 questions" in summary["content"] and "0 suggested fixes" in summary["content"]
    assert "citation check failed" in first["content"] and "difference" in first["content"]
    assert "no saved expected answer" in second["content"] and "supporting-claims" in second["content"]
    assert [(m["ui_elements"][0]["kind"], m["ui_elements"][0]["question_id"]) for m in (first, second)] == [
        ("answer", Q1), ("ground_truth", Q2),
    ]
    journey.record(flights, "review-flight-wire", {"turns": recording})
