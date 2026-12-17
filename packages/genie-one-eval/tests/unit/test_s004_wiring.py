"""Slice 004's pipeline wiring (W-08, requirements AC-26).

Each lane proves its own checks; these tests prove the pipeline calls them: grade reads hand-offs
before the row check and joins the system tables (a re-run fills what was pending), the slots get
the references, the baseline and the Page audit, a large hand-off result is never fetched through
the MCP target, and prepare records the context snapshot. Synthetic data only.
"""

import json
from datetime import datetime, timedelta, timezone

import pytest

from genie_one_eval.contracts.observation import Citation, Handoff, Observation, QueryItem, QueryResult
from genie_one_eval.pipeline import run_phase
from genie_one_eval.tracing.gateway_join import FakeSystemTables
from genie_one_eval.tracing.handoff import HANDOFF_ITEM_ID, FakeConversationReader
from genie_one_eval.versions.snapshot import context_hash, context_manifest

from .test_wi_m1_08_job_phases import RUN_1, RUN_2, _config, _q13_reference, _start, _workspace
from .test_wi_m2_03_datasets_and_experiment import FOLDER, fake_mlflow  # noqa: F401 (fixture)

AGENT = "0123456789abcdef0123456789abcdef"
T0 = datetime(2026, 11, 5, 10, 0, tzinfo=timezone.utc)


def _obs(run_id=RUN_1, repeat=1, *, agent=True, **kw) -> Observation:
    asked = T0 + timedelta(minutes=repeat)
    citations = [Citation(kind="agent", ref=AGENT, label="Agent", url=f"https://workspace.example.com/genie/rooms/{AGENT}")]
    fields = dict(
        run_id=run_id, question_id="q13", repeat=repeat, identity="app",
        conversation_id=f"0000000000000000000000000000c0{repeat:02d}", response_id=f"0000000000000000000000000000r0{repeat:02d}",
        status="completed", asked_at=asked, completed_at=asked + timedelta(seconds=30), polls=3,
        final_answer="SNA to SFO had the highest load factor.", citations=citations if agent else [],
    )
    return Observation(**{**fields, **kw})


def _prepared(w, run_id=RUN_1, config=None):
    config = config or _config()
    s = _start(w, run_id=run_id, config=config)
    run_phase("prepare", run_id, config, s)
    return config, s


def _scores(w, run_id, check_id, repeat=None):
    return [r for r in w.engine.table("scores").rows if r["run_id"] == run_id and r["check_id"] == check_id
            and (repeat is None or str(r["repeat"]) == str(repeat))]


def _stored(w, run_id=RUN_1, question_id="q13", repeat=1) -> Observation:
    (row,) = [r for r in w.engine.table("observations").rows
              if r["run_id"] == run_id and r["question_id"] == question_id and str(r["repeat"]) == str(repeat)]
    return Observation.from_json(row["observation"])


def _conversation(repeat=1):
    ref = _q13_reference()
    reader = FakeConversationReader(
        {AGENT: [{"conversation_id": "01ef00000000000000000000000000c1", "created_at": T0 + timedelta(minutes=repeat, seconds=5),
                  "message_id": "01ef00000000000000000000000000m1", "question": "Highest load factor route",
                  "sql": "SELECT origin, destination FROM demo_catalog.demo_commercial_gold.t100_segment",
                  "statement_id": "01ef0000-0000-0000-0000-000000000001", "attachment_id": "a1"}]},
        results={"01ef00000000000000000000000000c1": {"columns": ref.columns, "rows": list(ref.rows)}},
    )
    return reader


# --- AC-31: hand-offs before the row check -------------------------------------------------------


def test_wi_m2_02_grade_reads_the_hand_off_before_the_row_check_and_saves_it():
    w = _workspace()
    config, s = _prepared(w)
    s.store.upsert_observation(_obs(), created_at=T0)
    s.conversations = _conversation()
    run_phase("grade", RUN_1, config, s)
    stored = _stored(w)
    assert stored.handoff is not None and stored.handoff.status == "matched"
    assert [i.source for i in stored.query_items] == ["handoff"]
    (rows,) = _scores(w, RUN_1, "rows_match", repeat=1)
    assert rows["outcome"] == "pass"  # on the hand-off's rows, no longer no_sql


def test_wi_m2_02_without_a_reader_the_hand_off_answer_is_unread():  # the wiring's control
    w = _workspace()
    config, s = _prepared(w)
    s.store.upsert_observation(_obs(), created_at=T0)
    s.conversations = None
    run_phase("grade", RUN_1, config, s)
    (rows,) = _scores(w, RUN_1, "rows_match", repeat=1)
    assert (rows["outcome"], rows["reason"]) == ("not_evaluable", "handoff_unread") and _stored(w).handoff is None


def _other_run(s, *, started, finished=None, identity=None):
    """Another run of RUN_1's kind that asked as RUN_1's asking groups (ID-5 item 5): the only runs its joins read.
    ``identity`` gives another kind, which the joins must not read."""
    mine = s.store.get_run(RUN_1) or {}
    groups = json.loads(mine.get("config_json") or "{}").get("asking_groups", [])
    s.store.create_run(run_id=RUN_2, question_set_ref="other.yaml", triggered_by="admin",
                       eval_identity=identity or mine.get("eval_identity") or "app", repeats=1, status="running",
                       started_at=started)
    s.store.update_run(RUN_2, config_json=json.dumps({"asking_groups": groups}, sort_keys=True))
    if finished is not None:
        s.store.update_run(RUN_2, status="succeeded", finished_at=finished)


def test_wi_m2_02_grade_reads_the_identitys_other_runs_before_claiming():
    w = _workspace()
    config, s = _prepared(w)
    _other_run(s, started=T0)  # still going when the conversation was created
    s.store.upsert_observation(_obs(), created_at=T0)
    s.conversations = _conversation()
    run_phase("grade", RUN_1, config, s)
    assert _stored(w).handoff.status == "ambiguous"
    (rows,) = _scores(w, RUN_1, "rows_match", repeat=1)
    assert (rows["outcome"], rows["reason"]) == ("not_evaluable", "handoff_ambiguous")


def test_wi_m2_02_another_identitys_run_or_one_finished_before_claims_nothing():  # the wiring's control
    for kw in ({"started": T0, "identity": "eval_sp"}, {"started": T0 - timedelta(hours=1), "finished": T0}):
        w = _workspace()
        config, s = _prepared(w)
        _other_run(s, **kw)
        s.store.upsert_observation(_obs(), created_at=T0)
        s.conversations = _conversation()
        run_phase("grade", RUN_1, config, s)
        assert _stored(w).handoff.status == "matched", kw


def test_wi_m2_02_another_runs_start_that_isnt_a_time_is_unknown(monkeypatch):
    w = _workspace()
    config, s = _prepared(w)
    s.store.upsert_observation(_obs(), created_at=T0)
    s.conversations = _conversation()
    finished = T0 - timedelta(hours=1)  # finished long before: only the unreadable start keeps it open
    monkeypatch.setattr(s.store, "runs_sharing_asker", lambda run: [
        {"run_id": RUN_2, "started_at": "2026-01-01T00:00:00Z", "finished_at": finished}])
    run_phase("grade", RUN_1, config, s)
    assert _stored(w).handoff.status == "ambiguous"


def test_wi_m2_02_other_runs_unread_leaves_the_hand_off_for_the_next_grade(monkeypatch):
    w = _workspace()
    config, s = _prepared(w)
    s.store.upsert_observation(_obs(), created_at=T0)
    s.conversations = _conversation()

    def unread(run):
        raise OSError("runs: read incomplete")

    monkeypatch.setattr(s.store, "runs_sharing_asker", unread)
    run_phase("grade", RUN_1, config, s)
    (rows,) = _scores(w, RUN_1, "rows_match", repeat=1)
    assert (rows["outcome"], rows["reason"]) == ("not_evaluable", "handoff_unread") and _stored(w).handoff is None


def test_wi_m2_02_ask_takes_every_questions_first_repeat_before_any_second():
    # A question's repeats hand off the same text and get the same rows: side by side, no answer
    # table tells their conversations apart (ADR-011 amendment 2026-11-10).
    w = _workspace()
    config, s = _prepared(w, config=_config(repeats=2, concurrency=1))
    run_phase("ask", RUN_1, config, s)
    first, second = s.target.calls[:3], s.target.calls[3:]
    assert [r for _, r in first] == [1, 1, 1] and [r for _, r in second] == [2, 2, 2]
    assert [q for q, _ in first] == [q for q, _ in second] and len({q for q, _ in first}) == 3


# --- AC-31: the gateway join, pending then filled on a re-run ----------------------------------


def _usage_row(obs: Observation) -> dict:
    return {"request_id": "00000000-0000-4000-8000-000000000b01", "event_time": (obs.asked_at + timedelta(seconds=1)).isoformat(),
            "requester": "app", "service_name": "system.ai.genie_one_mcp",
            "user_agent": f"genie-one-eval/0.1.0 (run={obs.run_id}; q={obs.question_id}; r={obs.repeat})",
            "status_code": "200", "latency_ms": "100", "tool_name": "genie_ask", "json_rpc_method": "tools/call"}


def _audit_row(obs: Observation) -> dict:
    return {"event_time": (obs.asked_at + timedelta(seconds=2)).isoformat(), "service_name": "genieChat",
            "action_name": "createGenieChatResponse", "request_id": "r-1", "user_agent": "ua",
            "conversation_id": obs.conversation_id, "source": None, "status_code": "200", "run_as": None}


def test_wi_m2_01_grade_joins_pending_then_a_rerun_fills_it_and_changes_nothing_else():
    w = _workspace()
    config, s = _prepared(w)
    obs = _obs(agent=False)
    s.store.upsert_observation(obs, created_at=T0)
    tables = FakeSystemTables()
    s.system_tables = tables
    run_phase("grade", RUN_1, config, s)
    first = _stored(w)
    assert first.gateway is not None and first.gateway.join_status == "pending"

    tables.usage, tables.audit = [_usage_row(obs)], [_audit_row(obs)]
    run_phase("grade", RUN_1, config, s)
    second = _stored(w)
    assert second.gateway.join_status == "joined" and second.gateway.audit_turn is not None
    assert [r["request_id"] for r in second.gateway.usage_rows] == ["00000000-0000-4000-8000-000000000b01"]
    # Nothing the join doesn't own changes. From slice 005 grade also fills path and
    # missing (observation.yaml "Who fills what"), the same on both grades.
    # From F-101 the join also fills genie_one_tool_calls: null while pending, a list once joined.
    grade_fields = {"gateway", "path", "missing", "genie_one_tool_calls"}
    assert second.model_dump(exclude=grade_fields) == obs.model_dump(exclude=grade_fields)
    assert first.genie_one_tool_calls is None and second.genie_one_tool_calls is not None
    assert second.path == first.path and second.missing == first.missing and second.path


# --- AC-31: references, baseline and Page audit reach the slots ---------------------------------


def test_wi_m2_08_grade_gives_the_slots_references_baseline_and_page_audit(monkeypatch):
    import importlib

    import genie_one_eval.pipeline as pipeline

    freshness = importlib.import_module("genie_one_eval.scorers.freshness")  # the package exports a function of that name

    seen = []
    real = pipeline.grade_by_persona
    monkeypatch.setattr(pipeline, "grade_by_persona", lambda q, o, r, ctx: seen.append((q.id, r, ctx)) or real(q, o, r, ctx))
    sentinel = object()
    monkeypatch.setattr(freshness, "baseline_from", lambda run, rows: (sentinel, run["run_id"]))

    w = _workspace()
    config, s = _prepared(w)
    s.store.upsert_observation(_obs(agent=False), created_at=T0)
    s.system_tables = FakeSystemTables()
    run_phase("grade", RUN_1, config, s)
    ((qid, reference, ctx),) = seen
    assert qid == "q13" and ctx.references == {"q13": reference} and reference.rows
    assert ctx.page_audit is s.system_tables and ctx.baseline is None  # a first run: no_baseline
    s.store.update_run(RUN_1, status="succeeded")

    seen.clear()
    _, s2 = _prepared(w, run_id=RUN_2)
    s2.store.upsert_observation(_obs(run_id=RUN_2, agent=False), created_at=T0)
    run_phase("grade", RUN_2, config, s2)
    ((_, _, ctx2),) = seen
    assert ctx2.baseline == (sentinel, RUN_1)  # the earlier run of the same question set


def test_wi_m2_08_grade_prefetches_every_cited_page_before_any_page_lookup():  # pilot finding 3
    w = _workspace()
    config, s = _prepared(w)
    page = Citation(kind="page", ref="`p-1`", label="P", url="https://workspace.example.com/pages/p-1")
    s.store.upsert_observation(_obs(agent=False, citations=[page]), created_at=T0)
    s.system_tables = tables = FakeSystemTables()
    run_phase("grade", RUN_1, config, s)
    page_calls = [c for c in tables.calls if c[0] in ("prefetch_pages", "page_changed_at", "page_author")]
    assert page_calls[0] == ("prefetch_pages", ["`p-1`", "p-1"]) and len(page_calls) > 1
    assert [c for c in page_calls if c[0] == "prefetch_pages"] == [page_calls[0]]


class _BrokenPrefetch(FakeSystemTables):
    def prefetch_pages(self, page_ids) -> None:
        super().prefetch_pages(page_ids)
        raise RuntimeError(f"secret detail for {sorted(page_ids)}")


def test_wi_m2_08_a_prefetch_that_raises_anything_leaves_grade_to_per_page_lookups(caplog):  # pilot finding 3
    w = _workspace()
    config, s = _prepared(w)
    page = Citation(kind="page", ref="`p-1`", label="P", url="https://workspace.example.com/pages/p-1")
    s.store.upsert_observation(_obs(agent=False, citations=[page]), created_at=T0)
    s.system_tables = tables = _BrokenPrefetch()
    with caplog.at_level("WARNING", logger="genie_one_eval.pipeline"):
        run_phase("grade", RUN_1, config, s)
    assert [c[0] for c in tables.calls].count("prefetch_pages") == 1
    assert any(c[0] == "page_changed_at" for c in tables.calls) and _scores(w, RUN_1, "freshness")
    records = [r for r in caplog.records if r.name == "genie_one_eval.pipeline" and "prefetch" in r.getMessage()]
    assert len(records) == 1
    record = records[0]
    assert record.levelname == "WARNING" and "2 Pages" in record.getMessage()
    assert "secret" not in record.getMessage() and "p-1" not in record.getMessage() and record.exc_info is None


def test_wi_m2_08_the_baseline_run_is_the_latest_earlier_finished_run_of_the_same_set():
    w = _workspace()
    _, s = _prepared(w)
    # RUN_2 prepares while RUN_1 waits queued between tasks (two runs never ask at once),
    # then RUN_1 runs again.
    s.store.update_run(RUN_1, status="queued")
    _prepared(w, run_id=RUN_2, config=_config(clear_history=False))
    s.store.update_run(RUN_1, status="running")
    assert s.store.baseline_run(RUN_1) is None
    assert s.store.baseline_run(RUN_2) is None  # RUN_1 is still running: never a baseline
    s.store.update_run(RUN_1, status="partial")
    assert s.store.baseline_run(RUN_2)["run_id"] == RUN_1
    assert s.store.baseline_run(RUN_1) is None  # RUN_2 isn't earlier
    s.store.update_run(RUN_2, status="succeeded")
    assert s.store.baseline_run(RUN_1) is None  # finished, but later: never the earlier run's baseline
    s.store.update_run(RUN_1, status="failed")
    assert s.store.baseline_run(RUN_2) is None


# --- AC-31: a large hand-off result isn't fetched through the MCP target -------------------------


class _NoFetchTarget:
    def fetch_result(self, **kw):
        raise AssertionError("a hand-off item was fetched through the MCP target")


def test_wi_m2_02_a_large_hand_off_result_is_left_out_of_the_row_check_never_fetched():
    w = _workspace()
    config, s = _prepared(w)
    ref = _q13_reference()
    big = QueryResult(item_id=HANDOFF_ITEM_ID, columns=ref.columns, row_count=len(ref.rows),
                      rows_sample=[list(ref.rows[0])], rows_hash="0" * 64)  # sampled, hashed without the spec
    handoff = Handoff(status="matched", agent_id=AGENT, agent_conversation_id="c1", message_id="m1", sql="SELECT 1")
    obs = _obs(query_items=[QueryItem(item_id=HANDOFF_ITEM_ID, sql="SELECT 1", source="handoff")], result=[big],
               handoff=handoff)
    s.store.upsert_observation(obs, created_at=T0)
    s.target, s.conversations = _NoFetchTarget(), None
    run_phase("grade", RUN_1, config, s)
    (rows,) = _scores(w, RUN_1, "rows_match", repeat=1)
    assert (rows["outcome"], rows["reason"]) == ("not_evaluable", "handoff_result_incomplete")  # never rows_differ
    assert _stored(w).status == "completed"  # the repeat isn't failed either


# --- AC-26, AC-27: prepare records the context snapshot -----------------------------------------


def test_wi_m2_25_prepare_tags_the_mlflow_run_and_records_the_manifest(fake_mlflow):
    f = fake_mlflow()
    w = _workspace()
    config, s = _prepared(w, config=_config(experiment_folder=FOLDER))
    (model,) = f.models
    (mlrun,) = f.runs
    assert mlrun["tags"]["g1e.context_snapshot"] == model.model_id
    (run,) = w.engine.table("runs").rows
    recorded = json.loads(run["config_json"])
    assert recorded["context_hash"] == model.params["context_hash"]
    assert recorded["context_manifest"]["assets"] == [{"fqn": "demo_catalog.demo_commercial_gold.t100_segment", "updated_at": None}]
    assert "mlflow_errors" not in recorded
    run_phase("prepare", RUN_1, config, s)  # a re-run keeps the recorded context
    assert json.loads(w.engine.table("runs").rows[0]["config_json"])["context_hash"] == recorded["context_hash"]


def test_wi_m2_25_the_manifest_reads_updated_at_through_the_metadata_reader(fake_mlflow):
    from genie_one_eval.scorers.context import FakeMetadataReader, TableMeta

    f = fake_mlflow()
    w = _workspace()
    config = _config(experiment_folder=FOLDER)
    s = _start(w, config=config)
    at = datetime(2026, 10, 1, tzinfo=timezone.utc)
    s.metadata = FakeMetadataReader(tables={"demo_catalog.demo_commercial_gold.t100_segment": TableMeta(
        "demo_catalog.demo_commercial_gold.t100_segment", "table", updated_at=at)})
    run_phase("prepare", RUN_1, config, s)
    recorded = json.loads(w.engine.table("runs").rows[0]["config_json"])
    assert recorded["context_manifest"]["assets"][0]["updated_at"] == at.isoformat()
    assert f.models[0].params["context_hash"] == recorded["context_hash"]


@pytest.mark.parametrize("fail", ["search_logged_models", "create_external_model"])
def test_wi_m2_25_a_snapshot_failure_is_recorded_and_the_run_continues(fake_mlflow, fail):
    f = fake_mlflow(fail={fail})
    w = _workspace()
    config, s = _prepared(w, config=_config(experiment_folder=FOLDER))
    (run,) = w.engine.table("runs").rows
    recorded = json.loads(run["config_json"])
    assert recorded["mlflow_errors"] == ["prepare.snapshot: RuntimeError"]  # class only, no text
    # The fake's error text ("... 503 from https://workspace.example.com/...") is never stored. Not a
    # bare "503": config_json holds the clearing record's guard_at, whose milliseconds can be .503.
    assert "workspace.example.com" not in run["config_json"] and "failed:" not in run["config_json"]
    (mlrun,) = f.runs
    assert "g1e.context_snapshot" not in mlrun["tags"] and run["mlflow_run_id"] == mlrun["run_id"]
    assert run["status"] != "failed" and recorded["context_hash"]  # the manifest is still recorded
    assert len(w.engine.table("questions").rows) == 3


def test_wi_m2_25_the_recorded_hash_is_the_manifests():
    from genie_one_eval.contracts.question_set import load_question_set

    from .test_wi_m1_08_job_phases import _question_set

    qs = load_question_set(_question_set()).question_set
    m = context_manifest(qs.questions, lambda fqn: None)
    assert len(context_hash(m)) == 64 and m.assets == (("demo_catalog.demo_commercial_gold.t100_segment", None),)
