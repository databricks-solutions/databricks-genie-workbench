"""MVP journey (a), Chat (the human's MVP cut): a live ask, Right, accept_answer, a CSV
upload, Save into a new benchmark, a re-run of that version, its results with saved_grade and disagrees, and the
question workspace's reads.

Real across every seam it can be: the app's routes and services (live ask, verdict, drafts, CSV, save, POST /runs,
results), the engine's four job phases on the saved version, and one MLflow (the engine suite's fake datasets, a local
tracking store for the traces and assessments) shared by both. Stand-ins, each at a boundary only dev can prove: the
caller's identity (principal_id), Genie One's API stream (a scripted transport under the real ApiAskTarget), the job
start (the fake workspace's run_now), the job's Genie One MCP (the recorded SPK-06 fixtures), and the copy of the job's
Delta rows into the app's warehouse (both sides' tables are uc/genie_one_eval.yaml's). Synthetic data only."""

from __future__ import annotations

import journey_rig as journey
import pytest

from backend.tests._g1e_fakes import ADMIN, CATALOG, SCHEMA

USER = "42"
Q13 = "Which route has the highest load factor?"   # SPK-06's q13: the job's recorded Genie One answers it
Q01 = "How many trips are in samples.nyctaxi.trips?"


@pytest.fixture
def app(g1e, monkeypatch, tmp_path):
    rig = journey.app_rig(g1e, monkeypatch, tmp_path, user=USER)
    yield rig
    rig.restore()


def test_chat_journey_ask_grade_save_rerun_and_read_the_results(app):
    # 1. A live ask, as the caller, through the real route and target.
    asked = journey.live_ask(app, Q13, answer="LAX to JFK has the highest load factor, 92%.")
    ref = asked["observation_ref"]
    # Lane B25 (the walk's C2): done goes as soon as Genie One finishes, before the trace; the trace is built after it.
    assert asked["trace_id"] is None and asked["status"] == "completed"

    # 2. Right, recorded on the answer's trace and read back.
    graded = app.post(f"/ask/{ref}/verdict", json={"verdict": "right"}, headers=journey.HEADERS)
    assert graded.status_code == 200, graded.text
    assert app.get(f"/ask/{ref}/verdict", headers=journey.HEADERS).json()["verdict"] == "right"

    # 3. A draft: the asked question, then accept_answer keeps the Right answer as its expected answer.
    draft = journey.draft(app, "airline checks")
    rev = journey.edit(app, draft, 1, {"op": "add", "question_id": "q-load", "question": Q13})["revision"]
    accepted = journey.edit(app, draft, rev, {"op": "accept_answer", "question_id": "q-load", "observation_ref": ref})
    (question,) = accepted["questions"]
    assert question["expected_answer"].startswith("LAX to JFK") and question["graded_by"] == USER

    # 4. A CSV upload adds a second question with its expected answer.
    uploaded = journey.upload(app, draft, accepted["revision"],
                              f"question,expected_answer\n{Q01},There are 21932 trips.\n")
    assert [r["status"] for r in uploaded["rows"]] == ["added"]

    # 5. Save into a new benchmark: version 1, its records in MLflow.
    saved = app.post(f"/question-sets/drafts/{draft['draft_id']}/save",
                     json={"revision": uploaded["revision"], "name": "airline checks"},  # typed
                     headers=journey.HEADERS)
    assert saved.status_code == 200, saved.text
    version_ref = saved.json()["question_set_ref"]
    assert version_ref == f"{CATALOG}.{SCHEMA}.benchmark_airline_checks__b1"

    # 6. A re-run of that version: POST /runs starts the job, the engine runs its four phases on the saved records.
    started = app.post("/runs", json={"question_set_ref": version_ref}, headers=ADMIN)
    assert started.status_code == 200, started.text
    run_id = started.json()["run_id"]
    journey.run_job(app, run_id, judge={"correctness": "no"})  # this time the judge reads both answers as wrong

    # 7. The run's results carry each question's saved grade, and flag where the judges disagree.
    detail = app.get(f"/runs/{run_id}", headers=journey.HEADERS)
    assert detail.status_code == 200, detail.text
    run = detail.json()
    assert run["run"]["status"] in ("succeeded", "partial"), run["run"]
    by_id = {q["question_id"]: q for q in run["questions"]}
    assert set(by_id) == {"q-load", journey.csv_id(Q01)}
    assert (by_id["q-load"]["saved_grade"], by_id["q-load"]["disagrees"]) == (
        {"verdict": "right", "graded_by_you": True}, True), [r.get("config_json") for r in journey._tables(app)["runs"]]
    assert (by_id[journey.csv_id(Q01)]["saved_grade"], by_id[journey.csv_id(Q01)]["disagrees"]) == (None, False)

    # 8. The workspace's reads: the question detail and the caller's verdicts on the run.
    one = app.get(f"/runs/{run_id}/questions/q-load", headers=journey.HEADERS)
    assert one.status_code == 200, one.text
    assert one.json()["saved_grade"] == by_id["q-load"]["saved_grade"]
    assert one.json()["disagrees"] == by_id["q-load"]["disagrees"]
    verdicts = app.get(f"/runs/{run_id}/verdicts", headers=journey.HEADERS)
    assert verdicts.status_code == 200, verdicts.text
    journey.record(app, "chat", {"run": detail.json(), "question": one.json(), "verdicts": verdicts.json()})


def test_chat_journey_what_landed_today_reload_late_trace_names_and_the_question_bound(app, monkeypatch):
    """A reload reads the answer back (GET /ask/{ref}); a verdict after a trace that landed late (lane B15's
    verdict-time re-read); Save names a new benchmark as typed, or by the dated default when the name is left blank;
    a question over the product's one bound (2,000 characters) is refused at the live ask and at the draft,
    in words. No job runs: each step is the app's own route."""
    from datetime import UTC, datetime

    from genie_one_eval.tracing import build

    # 1. A live ask whose trace read-back runs out inside the stream: the export is still on its way.
    monkeypatch.setattr(build, "READ_BACK_DELAYS", ())
    with monkeypatch.context() as m:
        m.setattr(build.mlflow, "get_trace", lambda trace_id, silent=False: None)
        asked = journey.live_ask(app, Q13, answer="LAX to JFK has the highest load factor, 92%.")
    ref = asked["observation_ref"]
    assert (asked["trace_id"], asked["trace_status"]) == (None, None)  # Done goes before the trace build

    # 2. A reload: the answer read back for its asker, as the stream left it, with its Genie One conversation.
    reloaded = app.get(f"/ask/{ref}", headers=journey.HEADERS)
    assert reloaded.status_code == 200, reloaded.text
    assert reloaded.json()["answer"].startswith("LAX to JFK") and reloaded.json()["question"] == Q13
    conversation = asked["conversation_id"]
    assert conversation and reloaded.json()["conversation_id"] == conversation  # lane B23 (request aa)

    # 2b. A follow-up continues the caller's own conversation; another caller's is refused before anything is asked.
    app.answers.append("The quarter before it was 90%.")
    followed = app.post("/ask/live", json={"question": "And the quarter before?", "conversation_id": conversation},
                        headers=journey.HEADERS)
    assert followed.status_code == 200 and "event: done" in followed.text, followed.text
    assert app.post("/ask/live", json={"question": "And the quarter before?", "conversation_id": "cv_someone_else"},
                    headers=journey.HEADERS).status_code == 404
    app.answers.clear()

    # 3. Right, seconds later: the verdict reads the trace again, finds it, and records the verdict on it.
    graded = app.post(f"/ask/{ref}/verdict", json={"verdict": "right"}, headers=journey.HEADERS)
    assert graded.status_code == 200, graded.text
    assert graded.json()["trace_id"]
    assert app.get(f"/ask/{ref}/verdict", headers=journey.HEADERS).json()["verdict"] == "right"

    # 4. Save names a new benchmark: as typed, or the dated default when the name is left blank (none sent).
    def saved_as(draft_name: str, name: str | None) -> str:
        made = journey.draft(app, draft_name)
        rev = journey.edit(app, made, 1, {"op": "add", "question_id": "q-load", "question": Q13,
                                          "expected_answer": "LAX to JFK, 92%."})["revision"]
        body = {"revision": rev, **({"name": name} if name else {})}
        saved = app.post(f"/question-sets/drafts/{made['draft_id']}/save", json=body, headers=journey.HEADERS)
        assert saved.status_code == 200, saved.text
        listed = {b["benchmark_id"]: b["name"] for b in app.get("/benchmarks", headers=journey.HEADERS).json()}
        return listed[saved.json()["benchmark_id"]]

    assert saved_as("load factors", "Route load factors") == "Route load factors"
    dated = f"chat questions {datetime.now(UTC).date().isoformat()}"
    assert saved_as("chat questions", None) == dated
    journey.record(app, "chat-names", {"benchmarks": app.get("/benchmarks", headers=journey.HEADERS).json(),
                                       "names": ["Route load factors", dated]})

    # 5. One question bound for the product: over 2,000 characters is refused at the live ask and at the draft.
    long = "Which route " + "x" * 2000 + "?"
    refused = app.post("/ask/live", json={"question": long}, headers=journey.HEADERS)
    assert refused.status_code == 422 and "2000" in refused.text
    made = journey.draft(app, "long questions")
    over = app.post(f"/question-sets/drafts/{made['draft_id']}/edits", headers=journey.HEADERS, json={
        "revision": 1, "edits": [{"op": "add", "question_id": "q-long", "question": long}]})
    assert over.status_code == 422
    assert over.json()["detail"].startswith("edits[0].question: at most 2,000 characters")
