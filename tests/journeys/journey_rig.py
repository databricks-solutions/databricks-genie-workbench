"""The journeys' shared steps: each drives the app's real route or the engine's real job phase, with a
stand-in only at a boundary that needs a workspace (named where it's set). Synthetic data only."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

from backend.services import genie_one_eval_drafts as drafts
from backend.services import genie_one_eval_live_ask as live
from backend.tests._g1e_fakes import ADMIN, CATALOG, HOST, SCHEMA
from backend.tests.test_g1e_benchmarks import FakeDraftStore

TOKEN = "journey-user-t0ken"  # a planted value: the caller's forwarded token
HEADERS = {**ADMIN, "X-Journey-Token": TOKEN}
FOLDER = "/Users/someone/g1e"
OUT = Path(__file__).resolve().parent / ".out"


# --- the app ---------------------------------------------------------------------------------------------------------


class _Stream:
    """Genie One's API reply to the ask's POST: a scripted SSE stream (the boundary only dev can prove)."""

    def __init__(self, answer: str):
        def event(payload):
            return [f"data: {json.dumps(payload)}", ""]

        item = {"type": "message", "role": "assistant", "phase": "final_answer",
                "content": [{"type": "output_text", "text": answer, "annotations": []}]}
        self.status, self.headers = 200, {}
        self._lines = (event({"type": "response.created", "response": {"id": "resp_j", "status": "in_progress",
                                                                       "conversation_id": "cv_j"}})
                       + event({"type": "response.output_item.done", "output_index": 0, "item": item})
                       + event({"type": "response.completed", "response": {"id": "resp_j", "status": "completed",
                                                                           "conversation_id": "cv_j"}})
                       + ["data: [DONE]", ""])

    def lines(self):
        yield from self._lines

    def close(self):
        return None


class _Transport:
    def __init__(self, rig):
        self.rig = rig

    def open_stream(self, method, url, headers, timeout, body=None):
        return _Stream(self.rig.answers.pop(0))

    def request(self, method, url, headers, timeout, body=None):
        raise AssertionError("the journey's ask is answered by its stream")


def app_rig(g1e, monkeypatch, tmp_path, *, user: str, engine=None):
    """The app's rig for a journey: the fake warehouse and draft store, one real MLflow both sides use (a local
    store: experiments, datasets, traces, assessments, evaluate), the caller's token forwarded (the Databricks Apps
    proxy's job), and the caller's identity and Genie One's stream stood in."""
    import mlflow

    from genie_one_eval.store import Store
    from genie_one_eval.store.sql import StatementExecutionExecutor
    from genie_one_eval.targets.genie_one_api import ApiAskTarget, caller_token_provider
    from unit.fake_workspace import FakeWorkspaceClient

    from backend.services import auth

    # Every service-principal lookup is the fake workspace's: a module importing it inside a function reaches
    # auth's own, which the app rig leaves, and the journey must never reach a workspace.
    import sys

    for name, module in list(sys.modules.items()):
        if name.startswith("backend.") and hasattr(module, "get_service_principal_client"):
            monkeypatch.setattr(module, "get_service_principal_client", lambda: g1e.ws)
    monkeypatch.setattr(auth, "get_service_principal_client", lambda: g1e.ws)
    previous = mlflow.get_tracking_uri()
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path}/mlflow.db")
    g1e.restore = lambda: mlflow.set_tracking_uri(previous)
    monkeypatch.setenv("G1E_EXPERIMENT_FOLDER", FOLDER)
    monkeypatch.setenv("G1E_LLM_ENDPOINT", "databricks-claude-opus-5-5")
    g1e.drafts = FakeDraftStore()
    g1e.answers = []
    # The jobs' Delta: the engine's fake SQL engine, which the job phases run on (the generate job's warehouse reads
    # too); sync() copies its rows into the app's warehouse. The app's own writes, its MERGEs included, are the app
    # warehouse's (the backend fake runs MERGE since lane B11).
    g1e.delta = FakeWorkspaceClient(engine=engine)
    engine_store = Store(StatementExecutionExecutor(g1e.delta, "wh", sleep=lambda s: None), CATALOG, SCHEMA)
    engine_store.ensure_tables()
    g1e.engine_store = engine_store
    monkeypatch.setattr(drafts, "_lakebase_store", lambda: g1e.drafts)
    monkeypatch.setattr(live, "principal_id", lambda token: user)  # current_user.me().id, on dev
    monkeypatch.setattr(live, "user_target", lambda settings, token, zone=None: ApiAskTarget(
        host=HOST, token_provider=caller_token_provider(token), warehouse_id=settings.warehouse_id,
        user_timezone=zone, transport=_Transport(g1e), sleep=lambda s: None))

    @g1e.client.app.middleware("http")
    async def forward_token(request, call_next):  # the app's OBO middleware, from the proxy's header
        request.state.user_token = request.headers.get("X-Journey-Token", "")
        return await call_next(request)

    g1e.warehouse.create_contract_tables()  # every table, as uc/genie_one_eval.yaml declares it
    return g1e


def live_ask(rig, question: str, *, answer: str) -> dict:
    """POST /ask/live, read to its end: the started event's ref and the done event's payload."""
    rig.answers.append(answer)
    response = rig.post("/ask/live", json={"question": question}, headers=HEADERS)
    assert response.status_code == 200, response.text
    events = {}
    for frame in response.text.split("\n\n"):
        lines = dict(line.split(": ", 1) for line in frame.splitlines() if ": " in line)
        if "event" in lines:
            events[lines["event"]] = json.loads(lines["data"])
    assert "done" in events, events
    sync(rig)
    return {**events["started"], **events["done"]}


def draft(rig, name: str) -> dict:
    response = rig.post("/question-sets/drafts", json={"name": name}, headers=HEADERS)
    assert response.status_code == 201, response.text
    return response.json()


def edit(rig, draft_row: dict, revision: int, *edits) -> dict:
    response = rig.post(f"/question-sets/drafts/{draft_row['draft_id']}/edits",
                        json={"revision": revision, "edits": list(edits)}, headers=HEADERS)
    assert response.status_code == 200, response.text
    return response.json()


def upload(rig, draft_row: dict, revision: int, text: str) -> dict:
    response = rig.post(f"/question-sets/drafts/{draft_row['draft_id']}/csv?revision={revision}",
                        content=text.encode(), headers={**HEADERS, "Content-Type": "text/csv"})
    assert response.status_code == 200, response.text
    return response.json()


def put(rig, path: str, body: dict):
    return rig.client.put(f"/api/genie-one-eval{path}", json=body, headers=HEADERS)


def save_curated(rig, draft_row: dict, revision: int) -> dict:
    """Save a draft on a generated benchmark: the curated version is the engine's store's write (store_curated_version
    over the app's executor), run on the app's warehouse as on dev."""
    response = rig.post(f"/question-sets/drafts/{draft_row['draft_id']}/save", json={"revision": revision},
                        headers=HEADERS)
    assert response.status_code == 200, response.text
    return response.json()


def csv_id(question: str) -> str:
    """A CSV row's question id (question_set draft.csv rows): csv- and the first 12 hex of its text's SHA-256."""
    return "csv-" + hashlib.sha256(question.encode()).hexdigest()[:12]


def record(rig, name: str, payloads: dict) -> None:
    """The journey's route replies, for the frontend journey to render (tests/journeys/.out, ignored by git)."""
    OUT.mkdir(exist_ok=True)
    (OUT / f"{name}.json").write_text(json.dumps(payloads, indent=1, default=str))


# --- the job ---------------------------------------------------------------------------------------------------------


def _feedback(prompt, says: dict):
    value = says.get(prompt.id, (prompt.choices or ("yes",))[0])
    return SimpleNamespace(value=value, rationale="the journey's judge", error=None)


def generate_job(rig, generate_run_id: str) -> int:
    """The generate job POST /scopes/{id}/generate started (jobs/generate_entry.py generate), with the parameters the
    app passed to run_now, on Delta: the real store, phases, phrase gate and qualify, and the engine suite's stand-ins
    for UC's table reads and the models (test_wi_m3g_10_phases: the phraser, round trip and repair)."""
    from genie_one_eval.jobs import generate_entry as rg
    from genie_one_eval.scorers.ai import ModelCalls
    from genie_one_eval.scorers.prompts.registry import PromptRegistry
    from unit import test_wi_m3g_10_phases as p10

    params = next(c for c in reversed(rig.ws.run_now_calls) if generate_run_id in json.dumps(c, default=str))
    parsed = rg.parse_params(params.get("job_parameters") or params)
    _row_to_delta(rig, "generate_runs", "generate_run_id", generate_run_id)
    code = rg.generate(parsed, rig.engine_store, rg.GeneratePhases(p10.client()),
                       p10.completers(), ModelCalls(), prompts=PromptRegistry(CATALOG, SCHEMA))
    sync(rig)
    return code


def _row_to_delta(rig, table: str, key: str, value: str) -> None:
    """A row the app wrote, as the job finds it in Delta (one table on dev; two fakes here)."""
    (row,) = [dict(r) for r in rig.warehouse.db.execute(f"SELECT * FROM {table} WHERE {key} = :v", {"v": value})]
    rows = _tables(rig)[table]
    rows[:] = [r for r in rows if r.get(key) != value] + [row]


def run_job(rig, run_id: str, *, judge: dict | None = None, answers_from: dict[str, str] | None = None) -> None:
    """The job POST /runs started, phase by phase, as the engine's entry runs it (jobs/entry.py run_task) with the
    parameters the app passed to run_now. Its Genie One is SPK-06's recorded MCP exchanges, its judge a stand-in on
    the real Judge (``judge``: a prompt name's answer), and its Delta rows are then copied into the app's warehouse."""
    from genie_one_eval.jobs.entry import run_task
    from genie_one_eval.scorers import ai
    from genie_one_eval.targets.fake import FakeGenieOneTarget
    from unit.helpers import load_fixture

    params = next(c for c in reversed(rig.ws.run_now_calls) if run_id in json.dumps(c, default=str))
    job_params = params.get("job_parameters") or params
    fixtures = {load_fixture(n)["question"]: load_fixture(n) for n in ("q13", "q01", "q02")}
    # A generated question has no recording of its own: ``answers_from`` maps its text to a recorded one's fixture.
    fixtures |= {text: load_fixture(name) for text, name in (answers_from or {}).items()}
    says = judge or {}
    real = ai.Judge

    def judge_class(*args, **kwargs):
        kwargs.setdefault("build", lambda w, endpoint, prompt, text, **kw: (lambda inputs: _feedback(prompt, says)))
        return real(*args, **kwargs)

    rig.monkeypatch.setattr(ai, "Judge", judge_class)
    _runs_row_to_delta(rig, run_id)
    for phase in ("prepare", "ask", "grade", "publish"):
        run_task(phase, job_params, workspace_client=rig.delta, target=FakeGenieOneTarget(fixtures))
    rig.monkeypatch.setattr(ai, "Judge", real)
    sync(rig)


def _tables(rig) -> dict[str, list[dict]]:
    return {name.split(".")[-1].strip("`"): table.rows for name, table in rig.delta.engine.tables.items()}


def _runs_row_to_delta(rig, run_id: str) -> None:
    _row_to_delta(rig, "runs", "run_id", run_id)


def _cell(value):
    """A Delta value as the app's warehouse returns it: JSON text for a document, ISO text for a time."""
    from datetime import date, datetime

    if isinstance(value, (dict, list)):
        return json.dumps(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value


def sync(rig) -> None:
    """Delta's rows into the app's warehouse, in each table both sides have: each row upserted by its table's primary
    key (uc/genie_one_eval.yaml), so a row the app wrote and the job then updated is the job's."""
    from backend.tests._g1e_fakes import contract

    keys = {t["name"]: t["primary_key"] for t in contract("uc/genie_one_eval.yaml")["tables"]}
    db = rig.warehouse.db
    have = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    for short, rows in _tables(rig).items():
        if short not in have or short not in keys:
            continue
        columns = {row[1] for row in db.execute(f"PRAGMA table_info({short})")}
        for row in rows:
            kept = {k: _cell(v) for k, v in row.items() if k in columns}
            match = " AND ".join(f"{k} IS :{k}" for k in keys[short] if k in kept)
            db.execute(f"DELETE FROM {short} WHERE {match}", kept)
            names = ", ".join(kept)
            db.execute(f"INSERT INTO {short} ({names}) VALUES ({', '.join(':' + k for k in kept)})", kept)
    db.commit()
