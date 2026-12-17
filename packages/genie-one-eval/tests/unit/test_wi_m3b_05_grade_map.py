"""Grade upserts the run's map into uc 1.38 map_snapshots (scope run) after its reading, a re-grade
overwrites it, and a failing map step never fails grade: it is recorded as grade records its other contained steps
(``config_json.mlflow_errors``, ``grade.map: <ErrorClass>``).

Synthetic data and the recorded fixtures only: prepare, ask and grade on the fake workspace (test_wi_m1_08's rig)."""

import json
from datetime import datetime, timezone

import pytest

from genie_one_eval.map import graph as map_graph
from genie_one_eval.map.graph import DOMAINS_UNREADABLE, node_of
from genie_one_eval.pipeline import run_phase

from .test_wi_m1_08_job_phases import RUN_1, _config, _start, _workspace

T100 = "demo_catalog.demo_commercial_gold.t100_segment"  # the recorded fixture's synthetic table


def _asked():
    w = _workspace()
    config = _config()
    s = _start(w, config=config)
    for phase in ("prepare", "ask"):
        run_phase(phase, RUN_1, config, s)
    return w, config, s


def _snapshots(w):
    return [r for r in w.engine.table("map_snapshots").rows if r["run_id"] == RUN_1]


def _errors(s):
    return json.loads((s.store.get_run(RUN_1) or {}).get("config_json") or "{}").get("mlflow_errors") or []


def test_wi_m3b_05_grade_upserts_the_runs_map_after_its_reading():
    w, config, s = _asked()
    run_phase("grade", RUN_1, config, s)
    (row,) = _snapshots(w)
    assert row["scope"] == "run"
    body = json.loads(row["graph_json"])
    assert body["schema_version"] == 1 and body["reason"] is None  # an run has no scope: nothing unread
    ids = {n["id"] for n in body["graph"]["assets"]["nodes"]}
    assert node_of(f"table:{T100}")[0] in ids  # q13's expected source
    stored = {o.question_id: o for o in s.store.observations(RUN_1) if o.repeat == 1}
    by_q = {m["question_id"]: m for m in body["questions"]}
    # each question's path is its stored path's assets, in order: the map reads what the reading stored
    want = [node_of(e.ref)[0] for e in stored["q13"].path if e.kind in ("handoff", "sql_table", "citation")
            and node_of(e.ref) is not None]
    assert by_q["q13"]["path_ids"] == list(dict.fromkeys(want))
    assert not [e for e in _errors(s) if e.startswith("grade.map")]


def test_wi_m3b_05_a_regrade_overwrites_the_runs_map_snapshot():
    w, config, s = _asked()
    run_phase("grade", RUN_1, config, s)
    later = datetime(2030, 1, 1, tzinfo=timezone.utc)
    s.now = lambda: later
    run_phase("grade", RUN_1, config, s)
    (row,) = _snapshots(w)  # one row per run and scope
    assert str(row["created_at"]) == later.isoformat()  # the fake engine keeps the bound parameter's text
    assert json.loads(row["graph_json"])["graph"]["as_of"] == later.isoformat()


@pytest.mark.parametrize("where", ["write", "read", "build"])
def test_wi_m3b_05_a_failing_map_step_never_fails_grade_and_is_recorded(monkeypatch, where):
    w, config, s = _asked()

    def boom(*a, **k):
        raise RuntimeError("synthetic map failure")

    if where == "write":
        monkeypatch.setattr(s.store, "upsert_map_snapshot", boom)
    elif where == "read":
        monkeypatch.setattr(map_graph, "scope_domains", boom)
    else:
        monkeypatch.setattr(map_graph, "build_run_map", boom)
    run_phase("grade", RUN_1, config, s)  # never raises
    assert "grade.map: RuntimeError" in _errors(s)
    assert _snapshots(w) == []
    assert [r for r in w.engine.table("scores").rows if r["run_id"] == RUN_1]  # the rest of grade stands
    assert not any("synthetic map failure" in e for e in _errors(s))  # the class, never the message


def test_wi_m3b_05_grade_writes_domains_unreadable_when_the_scope_cant_be_read(monkeypatch):
    w, config, s = _asked()
    monkeypatch.setattr(map_graph, "scope_domains", lambda store, run_id: None)
    run_phase("grade", RUN_1, config, s)
    (row,) = _snapshots(w)
    body = json.loads(row["graph_json"])
    assert body["reason"] == DOMAINS_UNREADABLE and body["graph"]["domains"]["nodes"] == []
    assert {n["domain_id"] for n in body["graph"]["assets"]["nodes"]} == {None}


class _Scoped:
    """A TagReader over dicts that reads only the names its one scoped read was given (TableTagReader's rule)."""

    def __init__(self, rows, allowed):
        from .test_wi_m3b_05_map_marks import Tags

        self._tags = Tags(rows)
        self.allowed = {a.replace("`", "").strip().casefold() for a in allowed}

    def tag_rows(self, full_name):
        if full_name.replace("`", "").strip().casefold() not in self.allowed:
            raise LookupError(f"{full_name}: outside this run's one tag read")
        return self._tags.tag_rows(full_name)


UNCITED = "demo_catalog.demo_commercial_gold.t300_expected_uncited"  # q01 expects it; no observation cites it


def test_wi_r2_grade_reads_every_asset_the_map_shows_in_one_read_and_marks_an_expected_uncited_one():
    import yaml

    from . import test_wi_m1_08_job_phases as m1
    from .test_wi_m3b_05_map_marks import SYSTEM_TAG

    doc = yaml.safe_load(m1._question_set())
    doc["questions"][1]["expected_sources"] = [{"kind": "table_or_metric_view", "ref": UNCITED}]
    w = m1._workspace()
    w.fake_files.files[m1.QS_PATH] = yaml.safe_dump(doc).encode()
    config = m1._config()
    s = m1._start(w, config=config)
    for phase in ("prepare", "ask"):
        run_phase(phase, RUN_1, config, s)
    made = []

    def tags(assets):
        made.append(list(assets))
        return _Scoped({UNCITED: [(SYSTEM_TAG, "certified")]}, assets)

    s.tags = tags
    run_phase("grade", RUN_1, config, s)
    assert len(made) == 1  # one tag read per grade run
    assert UNCITED.casefold() in {a.casefold() for a in made[0]}  # expected, never cited: in the one read
    (row,) = _snapshots(w)
    nodes = {n["id"]: n for n in json.loads(row["graph_json"])["graph"]["assets"]["nodes"]}
    assert nodes[node_of(f"table:{UNCITED}")[0]].get("meta") == {"certified": "true"}
    # Every data asset the saved map shows was in the one read (the map and the read share one asset set)
    table_nodes = {i.split(":", 1)[1] for i in nodes if i.startswith("table:")}
    assert table_nodes <= {a.casefold() for a in made[0]}
