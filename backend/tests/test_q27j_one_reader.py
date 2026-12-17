"""BH-1 phase 1 : GET /benchmarks is the one reader
of every benchmark, from both stores: authored ones (Chat and CSV, the benchmarks rows), generated ones (the scopes'
benchmark_items), and imported question sets (the volume's .yaml files). Each says where its questions came from and
the ref its latest version runs as. The rig is test_g1e_benchmarks'; the volume's listing is stood in."""

from __future__ import annotations

import hashlib

from backend.models import QuestionSetInfo
from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_question_sets as question_sets
from backend.tests._g1e_fakes import CATALOG, MEMBER, SCHEMA, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_g1e_benchmarks import _add, _draft, _edit, _name, _save, _scope, rig  # noqa: F401 - rig is a fixture

TARGET = f"/Volumes/{CATALOG}/{SCHEMA}/question_sets/finance_revenue_target.yaml"
GUARD = f"/Volumes/{CATALOG}/{SCHEMA}/question_sets/finance_guard.yaml"


def _info(ref, kind, *, error=None):
    return QuestionSetInfo(ref=ref, name=ref.rsplit("/", 1)[1].removesuffix(".yaml"), scope="finance-revenue", kind=kind,
                           question_count=None if error else 12, version=None if error else "ab" * 32, error=error)


def _listed(rig) -> dict[str, dict]:  # noqa: F811
    response = rig.get("/benchmarks", headers=MEMBER)
    assert response.status_code == 200, response.text
    return {b["benchmark_id"]: b for b in response.json()}


def test_bh1_the_reader_lists_every_benchmark_from_both_stores_with_its_origin(rig, monkeypatch):  # noqa: F811
    _scope(rig, benchmark_version=1)
    chat = _draft(rig)
    _edit(rig, chat, 1, _add())
    _save(rig, chat, 2)
    upload = _draft(rig, name="uploaded checks")
    _edit(rig, upload, 1, _add("q-orders", question="How many orders shipped?", origin="csv"))
    _save(rig, upload, 2)
    rig.post("/benchmarks", json={"name": "empty checks"}, headers=MEMBER)
    monkeypatch.setattr(question_sets, "_list_files", lambda settings: [_info(TARGET, "target"), _info(GUARD, "must_never_break")])
    listed = _listed(rig)

    generated = listed["finance_revenue"]
    assert (generated["source"], generated["origin"], generated["scope_id"]) == ("generated", "generated", "finance-revenue")
    assert generated["question_set_ref"] == _name("finance_revenue", 1)
    assert (listed["finance_checks"]["origin"], listed["finance_checks"]["question_set_ref"]) == ("chat", _name("finance_checks", 1))
    assert listed["uploaded_checks"]["origin"] == "upload"
    assert (listed["empty_checks"]["origin"], listed["empty_checks"]["question_set_ref"]) == ("chat", None)

    target_id = "set_" + hashlib.sha256(TARGET.encode()).hexdigest()[:12]
    imported = listed[target_id]
    assert (imported["source"], imported["origin"], imported["kind"]) == ("imported", "imported", "target")
    assert (imported["name"], imported["question_set_ref"], imported["latest_version"]) == ("finance_revenue_target", TARGET, 1)
    assert listed["set_" + hashlib.sha256(GUARD.encode()).hexdigest()[:12]]["kind"] == "must_never_break"
    assert all(b["kind"] is None for b in listed.values() if b["source"] != "imported")


def test_bh1_an_unreadable_volume_leaves_the_imported_sets_out_and_the_rest_answer(rig, monkeypatch):  # noqa: F811
    _scope(rig, benchmark_version=1)

    def refused(settings):
        raise PermissionError("no")

    monkeypatch.setattr(question_sets, "_list_files", refused)
    assert list(_listed(rig)) == ["finance_revenue"]


def _run(rig, run_id, ref, *, started_at, config, status="succeeded", identity="app", principal=None):  # noqa: F811
    import json
    import sqlite3

    try:
        rig.warehouse.rows("runs")
    except sqlite3.OperationalError:
        rig.warehouse.create_contract_tables("runs", "questions")
    cfg = {**config, **({"eval_principal": principal} if principal else {})}
    rig.warehouse.insert("runs", run_id=run_id, question_set_ref=ref, status=status, triggered_by="admin@example.com",
                         eval_identity=identity, repeats=1, config_json=json.dumps(cfg), started_at=started_at, finished_at=started_at)
    rig.warehouse.insert("questions", run_id=run_id, question_id="q-1", kind="target", question="What was net revenue?",
                         expectations_json="{}")


YAML_RUN = "00000000-0000-4000-8000-0000000000d1"
PINNED = f"{CATALOG}.{SCHEMA}.dataset_finance_revenue__vabcdef12"


def test_bh1_an_imported_sets_run_that_pinned_a_version_dataset_is_its_latest_run(rig, monkeypatch):  # noqa: F811
    # uc 1.12: a YAML run keeps the volume path as its question_set_ref; the version dataset it pinned is
    # config_json.dataset_ref. The run is the set's by that recorded ref, never by a name.
    _run(rig, YAML_RUN, TARGET, started_at="2026-12-04T09:00:00+00:00", config={"dataset_ref": PINNED})
    monkeypatch.setattr(question_sets, "_list_files", lambda settings: [_info(TARGET, "target")])
    (imported,) = _listed(rig).values()
    run = imported["latest_run"]
    assert (run["run_id"], run["status"]) == (YAML_RUN, "succeeded")
    assert (run["headline"]["evaluable"], run["headline"]["total"]) == (0, 1)  # its own Answer accuracy's counts


def test_bh1_a_benchmarks_trend_is_its_overviews_series_same_identity_no_retests_oldest_first(rig, monkeypatch):  # noqa: F811
    from types import SimpleNamespace

    from backend.services import genie_one_eval_scorecard as scorecard

    chat = _draft(rig)
    _edit(rig, chat, 1, _add())
    _save(rig, chat, 2)
    v1 = _name("finance_checks", 1)
    ids = [f"00000000-0000-4000-8000-0000000000e{n}" for n in range(1, 6)]
    _run(rig, ids[0], v1, started_at="2026-12-01T09:00:00+00:00", config={"dataset_ref": v1})
    _run(rig, ids[1], v1, started_at="2026-12-02T09:00:00+00:00", config={"dataset_ref": v1})
    _run(rig, ids[2], v1, started_at="2026-12-03T09:00:00+00:00", config={"dataset_ref": v1, "retest": {"recommendation_ids": ["r"]}})
    _run(rig, ids[3], v1, started_at="2026-12-03T10:00:00+00:00", config={"dataset_ref": v1}, identity="eval_sp", principal="other-sp")
    _run(rig, ids[4], v1, started_at="2026-12-04T09:00:00+00:00", config={"dataset_ref": v1}, status="failed")
    card = lambda v: SimpleNamespace(ready=True, answers={"q-1": "pass"}, headline=SimpleNamespace(value=v, evaluable=4, total=5), by_level=[])  # noqa: E731
    cards = {ids[0]: card(0.5), ids[1]: card(0.75), ids[3]: card(0.9)}
    monkeypatch.setattr(scorecard, "level_strengths", lambda settings, run_ids: {r: cards[r] for r in run_ids if r in cards})
    monkeypatch.setattr(question_sets, "_list_files", lambda settings: [])
    trend = _listed(rig)["finance_checks"]["trend"]
    # The newest finished run that isn't a retest is ids[3] (eval_sp): its identity's runs only; the failed one has no figure.
    assert [(p["run_id"], p["value"]) for p in trend] == [(ids[3], 0.9)]
    cards[ids[3]] = card(0.9)
    _run(rig, "00000000-0000-4000-8000-0000000000f1", v1, started_at="2026-12-05T09:00:00+00:00", config={"dataset_ref": v1})
    cards["00000000-0000-4000-8000-0000000000f1"] = card(0.8)
    read_cache.clear_all()  # The run was written straight to the warehouse, as a job writes it
    trend = _listed(rig)["finance_checks"]["trend"]
    assert [(p["run_id"], p["value"]) for p in trend] == [(ids[0], 0.5), (ids[1], 0.75), ("00000000-0000-4000-8000-0000000000f1", 0.8)]


def test_bh1_the_volumes_sets_are_described_once_per_modified_time_a_warm_list_reads_no_file(monkeypatch):
    from types import SimpleNamespace

    from backend.services.genie_one_eval_settings import EvalSettings

    question_sets.clear_described_cache()
    yaml_text = b"schema_version: 1\nscope: finance-revenue\nkind: target\nquestions: []\n"
    reads: list[str] = []
    modified = {"t": 1_700_000_000_000}

    def entries(path):
        return [SimpleNamespace(name="t.yaml", path=f"{path}/t.yaml", is_directory=False, file_size=len(yaml_text),
                                last_modified=modified["t"])]

    def download(ref):
        reads.append(ref)
        return SimpleNamespace(contents=SimpleNamespace(read=lambda: yaml_text))

    ws = SimpleNamespace(files=SimpleNamespace(list_directory_contents=entries, download=download))
    monkeypatch.setattr(question_sets, "get_service_principal_client", lambda: ws)
    settings = EvalSettings(enabled=True, group="", catalog="c", schema="s", job_id=1, warehouse_id="wh")
    first = question_sets._list_files(settings)
    second = question_sets._list_files(settings)
    assert len(reads) == 1  # warm: the file's listing entry, never the file
    assert [f.model_dump() for f in first] == [f.model_dump() for f in second]
    modified["t"] += 1  # a newer file is read again
    question_sets._list_files(settings)
    assert len(reads) == 2


def _chat_file(draft_id: str, revision: int) -> str:
    """api 1.86's save: one file in the volume named by the draft and its revision."""
    return f"/Volumes/{CATALOG}/{SCHEMA}/question_sets/draft-{draft_id}-r{revision}.yaml"


def test_q27k_an_authored_benchmarks_saved_chat_files_list_with_it_and_its_runs_are_its(rig, monkeypatch):  # noqa: F811
    # Dev's recheck of 1.152: twelve draft-<hex>-r<N> rows read "Imported (target)" while "Chat questions" read No run
    # yet. A file Chat's save wrote is a version of the benchmark its draft was saved into (the draft's benchmark_id).
    draft = _draft(rig)
    _edit(rig, draft, 1, _add())
    _save(rig, draft, 2)
    _edit(rig, draft, 2, _add("q-orders", question="How many orders shipped?"))
    assert _save(rig, draft, 3).json()["version"] == 2
    r2, r3 = _chat_file(draft["draft_id"], 2), _chat_file(draft["draft_id"], 3)
    _run(rig, YAML_RUN, r3, started_at="2026-12-05T09:00:00+00:00", config={"dataset_ref": PINNED})
    monkeypatch.setattr(question_sets, "_list_files", lambda settings: [_info(r2, "target"), _info(r3, "target")])
    listed = _listed(rig)
    assert list(listed) == ["finance_checks"]  # no row for its files
    benchmark = listed["finance_checks"]
    assert (benchmark["origin"], benchmark["latest_version"]) == ("chat", 2)
    assert benchmark["latest_run"]["run_id"] == YAML_RUN  # a run of any of its versions
    assert benchmark["earlier_run"] is None


def test_q27k_a_chat_file_whose_draft_names_no_benchmark_reads_saved_from_chat_never_its_file_name(rig, monkeypatch):  # noqa: F811
    orphan = _chat_file("0ef9affaed9644308ee7f2fa4aba716f", 5)  # its draft isn't in the store
    monkeypatch.setattr(question_sets, "_list_files", lambda settings: [_info(orphan, "target")])
    (only,) = _listed(rig).values()
    assert (only["source"], only["origin"], only["question_set_ref"]) == ("imported", "chat", orphan)
    assert only["name"].startswith("Saved from Chat")
    assert "0ef9affa" not in only["name"] and "draft-" not in only["name"]


def test_q27k_with_the_drafts_store_unreadable_a_chat_file_still_reads_saved_from_chat(rig, monkeypatch):  # noqa: F811
    from backend.services import genie_one_eval_drafts as drafts

    def unavailable():
        raise drafts.DraftsUnavailable()

    monkeypatch.setattr(drafts, "_lakebase_store", unavailable)
    monkeypatch.setattr(question_sets, "_list_files", lambda settings: [_info(_chat_file("ab" * 16, 1), "target")])
    (only,) = _listed(rig).values()
    assert (only["origin"], only["name"][:15]) == ("chat", "Saved from Chat")


def test_bh1_an_imported_set_that_doesnt_validate_is_listed_with_no_version(rig, monkeypatch):  # noqa: F811
    monkeypatch.setattr(question_sets, "_list_files", lambda settings: [_info(TARGET, None, error="questions: required")])
    (only,) = _listed(rig).values()
    assert (only["source"], only["latest_version"], only["question_set_ref"]) == ("imported", None, TARGET)
