"""The store - additive DDL and idempotent writes (uc/genie_one_eval.yaml@1)."""

import re
from dataclasses import replace
from pathlib import Path

import pytest
from .contract_yaml import load_yaml

from genie_one_eval.store import Store, ensure_tables
from genie_one_eval.store.ddl import OBSERVATIONS, TABLES, Col
from genie_one_eval.store.fake import FakeFiles, FakeSqlEngine
from genie_one_eval.store.sql import SqlError, ident
from genie_one_eval.contracts.score import Score
from genie_one_eval.targets.fake import observation_from_fixture

from .helpers import load_fixture

UC_CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "uc" / "genie_one_eval.yaml"
DESTRUCTIVE = re.compile(r"\b(DROP|RENAME|TRUNCATE|DELETE|REPLACE)\b|\bALTER\s+COLUMN\b|\bALTER\s+TABLE\b(?!.*\bADD COLUMNS\b)", re.I)


def _strip_literals(sql):
    return re.sub(r"'(?:[^'\\]|\\.)*'", "''", sql)


# --- AC-WI-M1-07.1 -----------------------------------------------------------


def test_wi_m1_07_ensure_tables_twice_is_a_no_op_the_second_time():
    engine = FakeSqlEngine()
    assert ensure_tables(engine, "main", "genie_one_eval") == []  # created, nothing to add
    after_first = engine.snapshot()
    first_count = len(engine.statements)

    assert ensure_tables(engine, "main", "genie_one_eval") == []
    second = [sql for sql, _ in engine.statements[first_count:]]
    assert engine.snapshot() == after_first
    assert all(not DESTRUCTIVE.search(_strip_literals(s)) for s, _ in engine.statements)
    # The second run only creates-if-missing and describes; it alters nothing.
    assert all(s.startswith(("CREATE SCHEMA IF NOT EXISTS", "CREATE VOLUME IF NOT EXISTS",
                             "CREATE TABLE IF NOT EXISTS", "DESCRIBE TABLE")) for s in second)
    assert set(after_first["tables"]) == {f"`main`.`genie_one_eval`.`{t.name}`" for t in TABLES}
    assert after_first["volumes"] == ["`main`.`genie_one_eval`.`question_sets`", "`main`.`genie_one_eval`.`raw`"]


def test_wi_m1_07_created_columns_keep_contract_nullability():
    engine = FakeSqlEngine()
    ensure_tables(engine, "main", "genie_one_eval")
    obs = engine.table("observations")
    assert [(c.name, c.type, c.nullable) for c in obs.columns] == [(c.name, c.type, c.nullable) for c in OBSERVATIONS.columns]


@pytest.mark.skipif(not UC_CONTRACT.is_file(), reason="contract files are not in this checkout")
def test_wi_m1_07_ddl_matches_the_uc_contract():
    contract = load_yaml(UC_CONTRACT)
    by_name = {t.name: t for t in TABLES}
    assert set(by_name) == {t["name"] for t in contract["tables"]}
    for t in contract["tables"]:
        ours = by_name[t["name"]]
        assert list(ours.primary_key) == t["primary_key"]
        assert [(c.name, c.type, c.nullable) for c in ours.columns] == [
            (c["name"], c["type"], c["nullable"]) for c in t["columns"]
        ]
    assert {v["name"] for v in contract["volumes"]} == {"question_sets", "raw"}


def test_wi_m1_07_a_router_created_runs_table_is_accepted_unchanged_and_the_rest_is_created():
    # What the router leaves before prepare (uc 1.1 notice): the schema, and `runs` with exactly
    # the uc columns and nullability, no comments, holding the queued row it wrote. The installers
    # made the schema and volumes; nothing else exists yet.
    from genie_one_eval.store.ddl import RUNS
    from genie_one_eval.store.fake import FakeColumn, FakeTable

    engine = FakeSqlEngine()
    engine.schemas.add("`main`.`genie_one_eval`")
    runs_name = "`main`.`genie_one_eval`.`runs`"
    queued = {c.name: None for c in RUNS.columns} | {
        "run_id": "run-1", "question_set_ref": "/Volumes/main/genie_one_eval/question_sets/x.yaml",
        "status": "queued", "triggered_by": "admin", "eval_identity": "app", "repeats": "2",
        "started_at": "2026-10-29T10:00:00+00:00", "error": None,
    }
    engine.tables[runs_name] = FakeTable([FakeColumn(c.name, c.type, c.nullable) for c in RUNS.columns], [dict(queued)])
    router_runs = engine.snapshot()["tables"][runs_name]

    assert ensure_tables(engine, "main", "genie_one_eval") == []  # no column to add to runs
    runs_statements = [s for s, _ in engine.statements if runs_name in s]
    assert runs_statements == [s for s in runs_statements if s.startswith(("CREATE TABLE IF NOT EXISTS", "DESCRIBE TABLE"))]
    assert not any(DESTRUCTIVE.search(_strip_literals(s)) for s, _ in engine.statements)
    assert engine.snapshot()["tables"][runs_name] == router_runs  # same columns, same row
    assert set(engine.tables) == {f"`main`.`genie_one_eval`.`{t.name}`" for t in TABLES}
    assert len(engine.volumes) == 2

    # A second run, and the store reading and updating the router's row, keep working.
    ensure_tables(engine, "main", "genie_one_eval")
    store = Store(engine, "main", "genie_one_eval")
    store.update_run("run-1", status="running", phase="prepare")
    assert store.get_run("run-1")["status"] == "running"
    assert engine.snapshot()["tables"][runs_name][0] == router_runs[0]


# --- AC-WI-M1-07.2 -----------------------------------------------------------


def test_wi_m1_07_a_new_column_is_added_nullable_and_nothing_is_dropped_or_renamed():
    engine = FakeSqlEngine()
    ensure_tables(engine, "main", "genie_one_eval")
    before = engine.snapshot()["tables"]
    # v2 of the DDL adds a column (declared NOT NULL by mistake) and no longer lists `latency_ms`.
    v2_obs = replace(
        OBSERVATIONS,
        columns=tuple(c for c in OBSERVATIONS.columns if c.name != "latency_ms") + (Col("trace_id", "STRING", False, "M2"),),
    )
    v2 = tuple(v2_obs if t.name == "observations" else t for t in TABLES)
    start = len(engine.statements)
    assert ensure_tables(engine, "main", "genie_one_eval", v2) == ["observations.trace_id"]

    issued = [s for s, _ in engine.statements[start:]]
    (alter,) = [s for s in issued if s.startswith("ALTER")]
    assert alter == "ALTER TABLE `main`.`genie_one_eval`.`observations` ADD COLUMNS (`trace_id` STRING COMMENT 'M2')"
    assert "NOT NULL" not in alter
    assert not any(DESTRUCTIVE.search(_strip_literals(s)) for s in issued)

    cols = engine.table("observations").columns
    assert [c.name for c in cols] == [c.name for c in OBSERVATIONS.columns] + ["trace_id"]  # appended, latency_ms kept
    assert cols[-1].nullable
    after = engine.snapshot()["tables"]
    assert {k: v for k, v in after.items() if "observations" not in k} == {k: v for k, v in before.items() if "observations" not in k}


def test_wi_m1_07_names_that_are_not_plain_identifiers_are_refused():
    for bad in ["main`; DROP TABLE x; --", "a.b", "", "x y"]:
        with pytest.raises(ValueError):
            ident(bad)
    with pytest.raises(ValueError):
        Store(FakeSqlEngine(), "main", "genie_one_eval`")


# --- AC-WI-M1-07.3 -----------------------------------------------------------


def _store():
    engine = FakeSqlEngine()
    store = Store(engine, "main", "genie_one_eval", files=FakeFiles())
    store.ensure_tables()
    return engine, store


def test_wi_m1_07_the_same_observation_written_twice_is_one_row():
    engine, store = _store()
    obs = observation_from_fixture(load_fixture("q13"), run_id="run-1", question_id="q13", repeat=1)
    store.upsert_observation(obs)
    store.upsert_observation(obs)
    rows = engine.table("observations").rows
    assert len(rows) == 1
    assert (rows[0]["run_id"], rows[0]["question_id"], rows[0]["repeat"]) == ("run-1", "q13", "1")
    assert store.observations("run-1") == [obs]


def test_wi_m1_07_an_observation_row_carries_its_persona_and_run_as():
    # batch 3 review P2-2: uc 1.17's observations.persona and run_as columns are written, not left null
    engine, store = _store()
    obs = observation_from_fixture(load_fixture("q13"), run_id="run-1", question_id="q13", repeat=1)
    store.upsert_observation(obs.model_copy(update={"persona": "finance-analyst", "run_as": "persona:finance-analyst"}))
    (row,) = engine.table("observations").rows
    assert (row["persona"], row["run_as"]) == ("finance-analyst", "persona:finance-analyst")
    # uc 1.39: persona is part of the key, so the base ask is its own row beside the persona's
    store.upsert_observation(obs)
    rows = engine.table("observations").rows
    assert sorted((r["persona"] or "", r["run_as"] or "") for r in rows) == [
        ("", ""), ("finance-analyst", "persona:finance-analyst")]


def test_wi_m1_07_a_rewritten_observation_replaces_the_row_and_other_repeats_are_kept():
    engine, store = _store()
    obs = observation_from_fixture(load_fixture("q13"), run_id="run-1", question_id="q13", repeat=1)
    errored = obs.model_copy(update={"status": "error"})
    store.upsert_observation(errored)
    store.upsert_observation(obs)
    store.upsert_observation(obs.model_copy(update={"repeat": 2}))
    rows = engine.table("observations").rows
    assert sorted((r["repeat"], r["status"]) for r in rows) == [("1", "completed"), ("2", "completed")]


def test_wi_m1_07_scores_questions_and_runs_upsert_by_key():
    engine, store = _store()
    s = Score(run_id="run-1", question_id="q13", repeat=0, check_id="rows_match", outcome="fail", evidence={"inconsistent": True})
    store.upsert_scores([s, s.model_copy(update={"outcome": "pass"})])
    store.upsert_scores([s.model_copy(update={"outcome": "pass"})])
    (row,) = store.scores("run-1")
    assert row["outcome"] == "pass" and row["repeat"] == 0 and '"schema_version": 1' in row["evidence_json"]

    store.create_run(run_id="run-1", question_set_ref="/Volumes/main/genie_one_eval/question_sets/x.yaml",
                     triggered_by="admin", eval_identity="app", repeats=2)
    store.create_run(run_id="run-1", question_set_ref="/Volumes/main/genie_one_eval/question_sets/x.yaml",
                     triggered_by="admin", eval_identity="app", repeats=2)
    store.update_run("run-1", status="running", phase="prepare")
    assert len(engine.table("runs").rows) == 1
    run = store.get_run("run-1")
    assert (run["status"], run["phase"], run["repeats"]) == ("running", "prepare", 2)
    assert run["started_at"].tzinfo is not None


def test_wi_m1_07_merge_batches_large_writes():
    engine, store = _store()
    scores = [Score(run_id="r", question_id=f"q{i}", repeat=1, check_id="rows_match", outcome="pass") for i in range(120)]
    start = len(engine.statements)
    store.upsert_scores(scores)
    assert len(engine.statements) - start == 3  # 50 + 50 + 20
    assert len(engine.table("scores").rows) == 120


def test_wi_m1_07_not_null_columns_are_enforced_and_unknown_run_columns_refused():
    engine, store = _store()
    with pytest.raises(SqlError, match="NOT NULL"):
        store.merge(OBSERVATIONS, [{"run_id": "r", "question_id": "q", "repeat": 1, "persona": None}])
    with pytest.raises(ValueError):
        store.update_run("r", not_a_column=1)


def test_wi_m1_07_raw_payloads_go_to_the_raw_volume():
    _, store = _store()
    path = store.write_raw("run-1", "q13", 2, {"status": "completed"})
    assert path == "/Volumes/main/genie_one_eval/raw/run-1/q13/2.json"
    assert store.files.files[path] == b'{"status": "completed"}'
