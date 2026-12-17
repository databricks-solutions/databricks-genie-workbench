"""option (c), app-backend (AC-WI-M2-03.13 to 03.15; api 1.13, uc 1.12, question_set 1.3).

GET /question-sets lists each YAML version's dataset once as ``<scope> (v<sha8>)``, newest
first; a run's question_set_name carries its version label; compareRuns compares like for
like only. Rows are written in the contract's own table shapes. The failure-mode rows these
prove are R-08 to R-10 of
"""

from __future__ import annotations

import json

import pytest
import yaml

from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    CATALOG,
    QS_DIR,
    SCHEMA,
    contract,
    g1e,
    validate_against,
)

SHA_1 = "1a2b3c4d" + "a" * 56
SHA_2 = "5e6f7a8b" + "b" * 56
SHA_3 = "9c0d1e2f" + "c" * 56
DIGEST = "d" * 64  # an MLflow dataset digest: a dataset-set run's question_set_version
# A registered YAML run's question_set_version is its pinned dataset's MLflow digest, never the
# file's SHA-256 (pipeline.py _snapshot_with_mlflow), so these differ
# from every SHA above on purpose.
DIGEST_1, DIGEST_2, DIGEST_3 = "e1f2a3b4", "f5a6b7c8", "a9b0c1d2"
FILE = f"{QS_DIR}/finance.yaml"
FOLDER = "/Users/app/genie-one-eval/finance-revenue"
DIFFERENT_SETS = "The two runs used different question sets or versions"
VERSIONS = ("These runs used different versions of finance-revenue ({} and {}), so they aren't "
            "compared like for like.")


def rid(n: int) -> str:
    return f"{n:08x}-0000-4000-8000-000000000000"


def dataset(sha8: str | None = None, *, written: str = "finance_revenue",
            must_never_break: bool = False, schema: str = SCHEMA) -> str:
    name = f"{CATALOG}.{schema}.dataset_{written}"
    if sha8:
        name += f"__v{sha8}"
    return name + ("__must_never_break" if must_never_break else "")


def pinned(sha: str, **kwargs) -> dict:
    """config_json of a YAML run with a folder whose prepare pinned its version (uc 1.12)."""
    return {"schema_version": 1, "experiment_folder": FOLDER,
            "dataset_ref": dataset(sha[:8], **kwargs)}


def add_run(wh, n: int, *, ref: str = FILE, version: str | None = None,
            scope: str | None = "finance-revenue", started: str = "2026-11-01T10:00:00+00:00",
            config: dict | str | None = None, status: str = "succeeded", kind: str = "target",
            kinds: tuple[str, ...] | None = None) -> str:
    run_id = rid(n)
    wh.insert("runs", run_id=run_id, scope=scope, question_set_ref=ref,
              question_set_version=version, status=status, phase="publish",
              triggered_by="admin@example.com", eval_identity="app", repeats=1,
              config_json=config if isinstance(config, str) or config is None
              else json.dumps(config),
              job_run_id=None, started_at=started, finished_at=None, cost_json=None, error=None)
    for i, question_kind in enumerate(kinds if kinds is not None else (kind, kind)):
        wh.insert("questions", run_id=run_id, question_id=f"q{i}", kind=question_kind,
                  question=f"Question {i}?", expectations_json=None, persona="default")
    return run_id


@pytest.fixture
def v(g1e):
    g1e.warehouse.create_contract_tables()
    return g1e


def _datasets(rig) -> list[dict]:
    response = rig.get("/question-sets")
    assert response.status_code == 200, response.text
    body = response.json()
    document = contract("api/openapi.yaml")
    for entry in body:
        validate_against(document, "QuestionSetInfo", entry)
    return [q for q in body if q["source"] == "dataset"]


def _names(rig) -> dict[str, str]:
    response = rig.get("/runs")
    assert response.status_code == 200, response.text
    document = contract("api/openapi.yaml")
    for entry in response.json():
        validate_against(document, "RunSummary", entry)
    return {r["run_id"]: r["question_set_name"] for r in response.json()}


def _compare(rig, a: str, b: str):
    return rig.get(f"/runs/{a}/compare?with={b}")


# ── AC-01: question_set 1.3's scope rule ─────────────────────────────────────

@pytest.mark.parametrize("scope", [
    "finance__v1a2b3c4d", "finance--v1a2b3c4d", "finance-_v1a2b3c4d", "finance_-v1a2b3c4d",
    "a__v1a2b3c4d__x", "fin__v00000000"])
def test_wi_m2_03_scope_with_a_version_part_is_refused(v, scope):
    v.ws.files_content[f"{QS_DIR}/bad.yaml"] = yaml.safe_dump(
        {"schema_version": 1, "scope": scope, "kind": "target",
         "questions": [{"id": "q1", "question": "x"}]}).encode()
    entries = v.get("/question-sets").json()
    assert [(e["ref"], e["error"]) for e in entries] == [
        (f"{QS_DIR}/bad.yaml", "scope: must not contain __v and 8 hex characters")]


@pytest.mark.parametrize("scope", [
    "finance_v1a2b3c4d", "finance__v1a2b3c4", "finance__x1a2b3c4d", "finance-revenue",
    "v1a2b3c4d", "finance__v"])
def test_wi_m2_03_scope_without_a_version_part_is_valid(v, scope):
    v.ws.files_content[f"{QS_DIR}/ok.yaml"] = yaml.safe_dump(
        {"schema_version": 1, "scope": scope, "kind": "target",
         "questions": [{"id": "q1", "question": "x"}]}).encode()
    entries = v.get("/question-sets").json()
    assert [(e["error"], e["scope"]) for e in entries] == [(None, scope)]


# ── AC-02 and R-08: the versions in GET /question-sets ───────────────────────

def test_wi_m2_03_versions_newest_first_by_first_pin(v):
    wh = v.warehouse
    add_run(wh, 1, version=DIGEST_1, started="2026-11-01T10:00:00+00:00", config=pinned(SHA_1))
    add_run(wh, 2, version=DIGEST_2, started="2026-11-02T10:00:00+00:00", config=pinned(SHA_2))
    add_run(wh, 3, ref=dataset(), version=DIGEST, started="2026-11-03T10:00:00+00:00",
            config={"schema_version": 1, "dataset_ref": dataset()})
    # Later runs of the first version, a YAML one and a dataset-set one: the version keeps
    # its place, since the order is by the first run that pinned it (R-08 late).
    add_run(wh, 4, version=DIGEST_1, started="2026-11-04T10:00:00+00:00", config=pinned(SHA_1))
    add_run(wh, 5, ref=dataset(SHA_1[:8]), version="e" * 64, started="2026-11-05T10:00:00+00:00",
            config={"schema_version": 1, "dataset_ref": dataset(SHA_1[:8])}, kinds=("target",) * 3)
    add_run(wh, 6, ref=f"{QS_DIR}/never.yaml", version=DIGEST_3, kind="must_never_break",
            started="2026-11-02T11:00:00+00:00", config=pinned(SHA_3, must_never_break=True))
    add_run(wh, 7, ref=f"{QS_DIR}/ops.yaml", version=DIGEST_2, scope="ops",
            config=pinned(SHA_2, written="ops"))
    # A queued YAML run whose prepare hasn't pinned yet: no dataset to list (R-08 late).
    add_run(wh, 8, version=None, status="queued", started="2026-11-06T10:00:00+00:00",
            scope=None, config={"schema_version": 1, "experiment_folder": FOLDER}, kinds=())
    # A queued dataset-set run of the plain dataset: newest, with no scope or version yet, so
    # the dataset's scope and digest come from its newest run that has them.
    add_run(wh, 9, ref=dataset(), version=None, status="queued", scope=None, kinds=(),
            started="2026-11-07T10:00:00+00:00", config={"schema_version": 1})

    datasets = _datasets(v)

    assert [(d["ref"], d["name"], d["scope"], d["kind"]) for d in datasets] == [
        (dataset(SHA_2[:8]), "finance-revenue (v5e6f7a8b)", "finance-revenue", "target"),
        (dataset(SHA_1[:8]), "finance-revenue (v1a2b3c4d)", "finance-revenue", "target"),
        (dataset(), "finance_revenue", "finance-revenue", "target"),
        (dataset(SHA_3[:8], must_never_break=True), "finance-revenue (v9c0d1e2f)",
         "finance-revenue", "must_never_break"),
        (dataset(SHA_2[:8], written="ops"), "ops (v5e6f7a8b)", "ops", "target"),
    ]
    # Each version once, with its newest run's digest and question count.
    by_ref = {d["ref"]: d for d in datasets}
    assert (by_ref[dataset(SHA_1[:8])]["version"],
            by_ref[dataset(SHA_1[:8])]["question_count"]) == ("e" * 64, 3)
    assert (by_ref[dataset()]["version"], by_ref[dataset()]["question_count"]) == (DIGEST, 2)
    # Delta only: the one workspace call is the volume listing, never MLflow.
    assert v.ws.calls == ["files.list_directory_contents"]


def test_wi_m2_03_version_without_digest_is_listed_with_nulls(v):
    add_run(v.warehouse, 1, ref=dataset(SHA_1[:8]), version=None, kinds=(),
            config={"schema_version": 1})
    # No YAML run of finance_revenue recorded a form, so the label shows <s> (question_set 1.4).
    assert [(d["ref"], d["name"], d["version"], d["kind"], d["question_count"])
            for d in _datasets(v)] == [
        (dataset(SHA_1[:8]), "finance_revenue (v1a2b3c4d)", None, None, None)]


DASHED = "convenience-store"


def test_wi_m2_03_dashed_scope_lists_as_one_group_with_the_yaml_form(v):
    # question_set 1.4: runs.scope is the YAML's form on a YAML run and <s> on a dataset run;
    # both belong to <s> convenience_store, and the label shows the newest YAML run's form.
    wh = v.warehouse
    add_run(wh, 1, ref=f"{QS_DIR}/store.yaml", version=DIGEST_1, scope=DASHED,
            started="2026-11-01T10:00:00+00:00", config=pinned(SHA_1, written="convenience_store"))
    add_run(wh, 2, ref=dataset(SHA_1[:8], written="convenience_store"), version=DIGEST_1,
            scope="convenience_store", started="2026-11-03T10:00:00+00:00",
            config={"schema_version": 1, "dataset_ref": dataset(SHA_1[:8], written="convenience_store")})
    add_run(wh, 3, ref=dataset(SHA_2[:8], written="convenience_store"), version=DIGEST_2,
            scope="convenience_store", started="2026-11-02T10:00:00+00:00",
            config={"schema_version": 1, "dataset_ref": dataset(SHA_2[:8], written="convenience_store")})
    add_run(wh, 4, ref=dataset(written="convenience_store"), version=DIGEST, scope="convenience_store",
            started="2026-11-04T10:00:00+00:00", config={"schema_version": 1})
    add_run(wh, 5, ref=f"{QS_DIR}/ops.yaml", version=DIGEST_3, scope="ops",
            config=pinned(SHA_3, written="ops"))
    datasets = _datasets(v)
    assert [(d["ref"], d["name"]) for d in datasets] == [
        (dataset(SHA_2[:8], written="convenience_store"), "convenience-store (v5e6f7a8b)"),
        (dataset(SHA_1[:8], written="convenience_store"), "convenience-store (v1a2b3c4d)"),
        (dataset(written="convenience_store"), "convenience_store"),
        (dataset(SHA_3[:8], written="ops"), "ops (v9c0d1e2f)"),
    ]
    names = _names(v)
    assert (names[rid(1)], names[rid(2)], names[rid(3)]) == (
        "store (v1a2b3c4d)", "convenience-store (v1a2b3c4d)", "convenience-store (v5e6f7a8b)")
    assert v.get(f"/runs/{rid(2)}").json()["run"]["question_set_name"] == (
        "convenience-store (v1a2b3c4d)")
    # One <s>, so one set: the same version compares, another is named in the YAML's form.
    assert _compare(v, rid(2), rid(1)).status_code == 200
    response = _compare(v, rid(3), rid(1))
    assert response.status_code == 409
    assert response.json() == {"detail": (
        "These runs used different versions of convenience-store (v5e6f7a8b and v1a2b3c4d), "
        "so they aren't compared like for like.")}


def test_wi_m2_03_scope_form_is_the_newest_yaml_runs(v):
    # Two YAML runs of one <s> recorded different forms: the newer one's is shown.
    wh = v.warehouse
    add_run(wh, 1, ref=f"{QS_DIR}/a.yaml", version=DIGEST_1, scope="convenience_store",
            started="2026-11-01T10:00:00+00:00", config=pinned(SHA_1, written="convenience_store"))
    add_run(wh, 2, ref=f"{QS_DIR}/b.yaml", version=DIGEST_2, scope=DASHED,
            started="2026-11-02T10:00:00+00:00", config=pinned(SHA_2, written="convenience_store"))
    assert [d["name"] for d in _datasets(v)] == [
        "convenience-store (v5e6f7a8b)", "convenience-store (v1a2b3c4d)"]


def test_wi_m2_03_scope_forms_skip_unusable_scopes(v):
    # A newer YAML run whose recorded scope isn't a valid scope, and a queued one with none:
    # neither gives a form, so the older valid one is shown.
    wh = v.warehouse
    add_run(wh, 1, ref=f"{QS_DIR}/a.yaml", version=DIGEST_1, scope=DASHED,
            started="2026-11-01T10:00:00+00:00", config=pinned(SHA_1, written="convenience_store"))
    add_run(wh, 2, ref=f"{QS_DIR}/b.yaml", version=DIGEST_2, scope="Convenience-Store",
            started="2026-11-02T10:00:00+00:00", config=pinned(SHA_2, written="convenience_store"))
    add_run(wh, 3, ref=f"{QS_DIR}/c.yaml", version=None, scope=None, status="queued", kinds=(),
            started="2026-11-03T10:00:00+00:00", config={"schema_version": 1})
    assert [d["name"] for d in _datasets(v)][1] == "convenience-store (v1a2b3c4d)"
    # With no usable YAML form at all, <s>.
    v.warehouse.db.execute("UPDATE runs SET scope = 'Convenience-Store' WHERE run_id = ?", (rid(1),))
    assert [d["name"] for d in _datasets(v)] == [
        "convenience_store (v5e6f7a8b)", "convenience_store (v1a2b3c4d)"]


@pytest.mark.parametrize("path", ["question-sets", "runs", "detail", "compare"])
def test_wi_m2_03_scope_forms_read_error_is_502(v, path):
    one = add_run(v.warehouse, 1, ref=dataset(SHA_1[:8]), version=DIGEST, scope="finance_revenue",
                  config={"schema_version": 1, "dataset_ref": dataset(SHA_1[:8])})
    two = add_run(v.warehouse, 2, ref=dataset(SHA_2[:8]), version=DIGEST, scope="finance_revenue",
                  config={"schema_version": 1, "dataset_ref": dataset(SHA_2[:8])})
    warehouse = v.warehouse

    def refusing(settings, sql, params=None):
        if "MAX(started_at) AS newest" in sql:
            raise store.StatementError("FAILED: [INSUFFICIENT_PERMISSIONS] no SELECT on runs")
        return warehouse(settings, sql, params)

    v.monkeypatch.setattr(store, "execute", refusing)
    url = {"question-sets": "/question-sets", "runs": "/runs", "detail": f"/runs/{one}",
           "compare": f"/runs/{one}/compare?with={two}"}[path]
    assert v.get(url).status_code == 502


def test_wi_m2_03_version_of_a_run_with_no_scope_is_named_from_the_dataset(v):
    add_run(v.warehouse, 1, version=DIGEST_1, scope=None, config=pinned(SHA_1))
    assert [(d["name"], d["scope"]) for d in _datasets(v)] == [
        ("finance_revenue (v1a2b3c4d)", None)]


@pytest.mark.parametrize("config", [
    "{oops", None, {"schema_version": 1, "dataset_ref": 5},
    {"schema_version": 1, "dataset_ref": {"name": dataset(SHA_1[:8])}},
    {"schema_version": 1, "dataset_ref": [dataset(SHA_1[:8])]}])
def test_wi_m2_03_malformed_dataset_ref_is_not_listed(v, config):
    add_run(v.warehouse, 1, version=SHA_1, config=config)
    # A dataset-set run with the same malformed dataset_ref still counts by its ref.
    add_run(v.warehouse, 2, ref=dataset(SHA_2[:8]), version=DIGEST, config=config)
    assert [d["ref"] for d in _datasets(v)] == [dataset(SHA_2[:8])]


def test_wi_m2_03_no_dataset_runs_lists_only_files(g1e):
    g1e.ws.files_content[f"{QS_DIR}/finance.yaml"] = yaml.safe_dump(
        {"schema_version": 1, "scope": "finance-revenue", "kind": "target",
         "questions": [{"id": "q1", "question": "x"}]}).encode()
    # No runs table yet: _rows_or_empty reads it as empty.
    response = g1e.get("/question-sets")
    assert response.status_code == 200, response.text
    assert [q["source"] for q in response.json()] == ["volume"]
    g1e.warehouse.create_contract_tables()
    add_run(g1e.warehouse, 1, version=SHA_1, config={"schema_version": 1})  # no folder, no pin
    response = g1e.get("/question-sets")
    assert response.status_code == 200, response.text
    assert [q["source"] for q in response.json()] == ["volume"]


@pytest.mark.parametrize("ref", [
    dataset(SHA_1[:8], schema="other"), f"{CATALOG}.{SCHEMA}.dataset_finance_revenue__v1A2B3C4D",
    dataset("22222222", written="finance__v11111111"), f"{CATALOG}.{SCHEMA}.dataset___v12345678",
    f"{CATALOG}.{SCHEMA}.dataset___must_never_break", f"{CATALOG}.{SCHEMA}.dataset_"])
def test_wi_m2_03_foreign_or_ambiguous_dataset_ref_is_not_listed(v, ref):
    add_run(v.warehouse, 1, version=SHA_1, config={"schema_version": 1, "dataset_ref": ref,
                                                   "experiment_folder": FOLDER})
    add_run(v.warehouse, 2, ref=ref, version=DIGEST, config={"schema_version": 1})
    assert _datasets(v) == []


def test_wi_m2_03_question_sets_dataset_read_error_is_502(v):
    add_run(v.warehouse, 1, version=DIGEST_1, config=pinned(SHA_1))
    warehouse = v.warehouse

    def refusing(settings, sql, params=None):
        if "dataset_ref" in sql and "questions" not in sql:
            raise store.StatementError("FAILED: [INSUFFICIENT_PERMISSIONS] no SELECT on runs")
        return warehouse(settings, sql, params)

    v.monkeypatch.setattr(store, "execute", refusing)
    response = v.get("/question-sets")
    assert response.status_code == 502


# ── AC-03 and R-09: question_set_name and the version label ──────────────────

def test_wi_m2_03_run_names_carry_the_version_label(v):
    wh = v.warehouse
    yaml_pinned = add_run(wh, 1, version=DIGEST_1, config=pinned(SHA_1))
    version_set = add_run(wh, 2, ref=dataset(SHA_1[:8]), version=DIGEST,
                          config={"schema_version": 1, "dataset_ref": dataset(SHA_1[:8])})
    plain_set = add_run(wh, 3, ref=dataset(), version=DIGEST,
                        config={"schema_version": 1, "dataset_ref": dataset()})
    no_folder = add_run(wh, 4, version=SHA_2, config={"schema_version": 1})
    folder_unpinned = add_run(wh, 5, version=SHA_2, config={"schema_version": 1,
                                                            "experiment_folder": FOLDER})
    mnb = add_run(wh, 6, ref=dataset(SHA_3[:8], must_never_break=True), version=DIGEST,
                  kind="must_never_break", config={"schema_version": 1})

    assert _names(v) == {
        yaml_pinned: "finance (v1a2b3c4d)",
        version_set: "finance-revenue (v1a2b3c4d)",
        plain_set: "finance_revenue",
        no_folder: "finance (v5e6f7a8b)",
        folder_unpinned: "finance",
        mnb: "finance-revenue (v9c0d1e2f)",
    }
    detail = v.get(f"/runs/{yaml_pinned}").json()
    assert detail["run"]["question_set_name"] == "finance (v1a2b3c4d)"


@pytest.mark.parametrize("version", [
    DIGEST_1, "d" * 64, SHA_1, SHA_2, SHA_1[:8], None,
])
def test_wi_m2_03_registered_yaml_run_is_labelled_by_its_pin_whatever_its_digest(v, version):
# Question_set_version holds the pinned dataset's digest, which says
    # nothing about the file's SHA-256, so the validated pin alone gives the label.
    run_id = add_run(v.warehouse, 1, version=version, config=pinned(SHA_1))
    assert _names(v) == {run_id: "finance (v1a2b3c4d)"}


@pytest.mark.parametrize("change", [
    {"config": pinned(SHA_1, written="ops")},  # the pin's <s> isn't the run's scope key
    {"scope": None}, {"scope": ""}, {"scope": "ops"},
    {"config": {"schema_version": 1, "dataset_ref": dataset(SHA_1[:8])}},  # a pin and no folder
    {"config": {"schema_version": 1, "experiment_folder": "", "dataset_ref": dataset(SHA_1[:8])}},
    {"config": {"schema_version": 1, "experiment_folder": None,
                "dataset_ref": dataset(SHA_1[:8])}},
])
def test_wi_m2_03_inconsistent_dataset_ref_is_unlabelled(v, change):
    run_id = add_run(v.warehouse, 1, **{"version": DIGEST_1, "config": pinned(SHA_1), **change})
    assert _names(v) == {run_id: "finance"}


def test_wi_m2_03_dataset_set_run_whose_pin_isnt_its_ref_is_unlabelled(v):
    labelled = add_run(v.warehouse, 1, version=DIGEST_1, config=pinned(SHA_1))
    odd = add_run(v.warehouse, 2, ref=dataset(SHA_1[:8]), version=DIGEST,
                  config={"schema_version": 1, "dataset_ref": dataset(SHA_2[:8])})
    response = _compare(v, odd, labelled)
    assert response.status_code == 409
    assert response.json() == {"detail": VERSIONS.format("an unnamed version", "v1a2b3c4d")}


@pytest.mark.parametrize("config", ["{oops", None, "[]"])
def test_wi_m2_03_unreadable_config_is_unlabelled(v, config):
    run_id = add_run(v.warehouse, 1, version=SHA_1, config=config)
    assert _names(v) == {run_id: "finance"}


@pytest.mark.parametrize("version,config,name", [
    (SHA_1, {"schema_version": 1}, "finance (v1a2b3c4d)"),
    (SHA_1, {"schema_version": 1, "experiment_folder": ""}, "finance (v1a2b3c4d)"),
    (SHA_1, {"schema_version": 1, "experiment_folder": None}, "finance (v1a2b3c4d)"),
    (SHA_1, {"schema_version": 1, "experiment_folder": FOLDER}, "finance"),
    (SHA_1, {"schema_version": 1, "experiment_folder": 7}, "finance"),
    (SHA_1.upper(), {"schema_version": 1}, "finance"),
    (SHA_1[:63], {"schema_version": 1}, "finance"),
    (None, {"schema_version": 1}, "finance"),
])
def test_wi_m2_03_no_folder_yaml_run_labels_from_its_digest(v, version, config, name):
    run_id = add_run(v.warehouse, 1, version=version, config=config)
    assert _names(v) == {run_id: name}


@pytest.mark.parametrize("pin", [
    dataset(SHA_1[:8], schema="other"), dataset(), "", 5,
    dataset("22222222", written="finance__v11111111"),
    f"{CATALOG}.{SCHEMA}.dataset_finance_revenue__v1A2B3C4D"])
@pytest.mark.parametrize("folder", [{"experiment_folder": FOLDER}, {}])
def test_wi_m2_03_foreign_or_plain_dataset_ref_is_unlabelled(v, pin, folder):
    # A pin that's present decides alone: a bad one never falls back to the file's SHA-256,
    # even with no folder recorded.
    run_id = add_run(v.warehouse, 1, version=SHA_1, config={
        "schema_version": 1, "dataset_ref": pin, **folder})
    assert _names(v) == {run_id: "finance"}


# ── AC-04: compare like for like ─────────────────────────────────────────────

def test_wi_m2_03_compare_same_version_is_200(v):
    first = add_run(v.warehouse, 1, version=DIGEST_1, config=pinned(SHA_1))
    again = add_run(v.warehouse, 2, version=DIGEST_1, config=pinned(SHA_1),
                    started="2026-11-02T10:00:00+00:00")
    rerun = add_run(v.warehouse, 3, ref=dataset(SHA_1[:8]), version=DIGEST,
                    config={"schema_version": 1, "dataset_ref": dataset(SHA_1[:8])})
    document = contract("api/openapi.yaml")
    for a, b in ((again, first), (rerun, first), (first, rerun)):
        response = _compare(v, a, b)
        assert response.status_code == 200, (a, b, response.text)
        validate_against(document, "RunComparison", response.json())


def test_wi_m2_03_compare_different_versions_is_409_naming_both(v):
    one = add_run(v.warehouse, 1, version=DIGEST_1, config=pinned(SHA_1))
    two = add_run(v.warehouse, 2, version=DIGEST_2, config=pinned(SHA_2))
    no_folder = add_run(v.warehouse, 3, version=SHA_3, config={"schema_version": 1})
    for a, b, detail in (
            (one, two, VERSIONS.format("v1a2b3c4d", "v5e6f7a8b")),
            (two, one, VERSIONS.format("v5e6f7a8b", "v1a2b3c4d")),
            (no_folder, one, VERSIONS.format("v9c0d1e2f", "v1a2b3c4d"))):
        response = _compare(v, a, b)
        assert response.status_code == 409
        assert response.json() == {"detail": detail}


def test_wi_m2_03_compare_unlabelled_against_labelled_is_409(v):
    labelled = add_run(v.warehouse, 1, version=DIGEST_1, config=pinned(SHA_1))
    # Still in prepare: a folder and no pin yet (R-09 late), with the file's SHA-256 known.
    preparing = add_run(v.warehouse, 2, version=SHA_1, status="running",
                        config={"schema_version": 1, "experiment_folder": FOLDER})
    for a, b, detail in ((preparing, labelled, VERSIONS.format("an unnamed version", "v1a2b3c4d")),
                         (labelled, preparing, VERSIONS.format("v1a2b3c4d", "an unnamed version"))):
        response = _compare(v, a, b)
        assert response.status_code == 409
        assert response.json() == {"detail": detail}


# ── AC-05 and R-10: different sets ───────────────────────────────────────────

@pytest.mark.parametrize("change", [
    {"scope": None}, {"scope": ""}, {"kinds": ()}, {"kinds": ("target", "must_never_break")}])
def test_wi_m2_03_compare_unknown_scope_or_kind_is_a_different_set(v, change):
    one = add_run(v.warehouse, 1, version=DIGEST_1, config=pinned(SHA_1))
    other = add_run(v.warehouse, 2, version=DIGEST_1, config=pinned(SHA_1), **change)
    for a, b in ((one, other), (other, one)):
        response = _compare(v, a, b)
        assert response.status_code == 409
        assert response.json() == {"detail": DIFFERENT_SETS}


@pytest.mark.parametrize("missing", [{"scope": None}, {"scope": ""}, {"kinds": ()}])
def test_wi_m2_03_compare_both_without_scope_or_kind_is_a_different_set(v, missing):
    # Two unknowns are never the same set.
    one = add_run(v.warehouse, 1, version=DIGEST_1, config=pinned(SHA_1), **missing)
    two = add_run(v.warehouse, 2, version=DIGEST_1, config=pinned(SHA_1), **missing)
    response = _compare(v, one, two)
    assert response.status_code == 409
    assert response.json() == {"detail": DIFFERENT_SETS}


@pytest.mark.parametrize("change", [{"kind": "must_never_break"}, {"scope": "ops"}])
def test_wi_m2_03_compare_different_kind_is_a_different_set(v, change):
    one = add_run(v.warehouse, 1, version=DIGEST_1, config=pinned(SHA_1))
    other = add_run(v.warehouse, 2, version=DIGEST_1, config=pinned(SHA_1), **change)
    response = _compare(v, one, other)
    assert response.status_code == 409
    assert response.json() == {"detail": DIFFERENT_SETS}


@pytest.mark.parametrize("failing", ["MIN(kind)", "cost_json"])
def test_wi_m2_03_compare_read_error_is_502(v, failing):
    one = add_run(v.warehouse, 1, version=DIGEST_1, config=pinned(SHA_1))
    two = add_run(v.warehouse, 2, version=DIGEST_1, config=pinned(SHA_1))
    warehouse = v.warehouse

    def refusing(settings, sql, params=None):
        # The single-run projection now includes cost_json via * so it can
        # preserve publication markers on partially migrated schemas.
        reads_cost = sql.startswith("SELECT *, ") and "WHERE run_id = :run_id" in sql
        if failing in sql or (failing == "cost_json" and reads_cost):
            raise store.StatementError("FAILED: [INSUFFICIENT_PERMISSIONS] no SELECT")
        return warehouse(settings, sql, params)

    v.monkeypatch.setattr(store, "execute", refusing)
    assert _compare(v, one, two).status_code == 502


# ── AC-06: a version's dataset as a question_set_ref ─────────────────────────

@pytest.mark.parametrize("ref", [dataset(SHA_1[:8]), dataset(SHA_1[:8], must_never_break=True)])
def test_wi_m2_03_start_with_a_version_dataset_runs_it_as_a_dataset_set(v, ref):
    response = v.post("/runs", json={"question_set_ref": ref})
    assert response.status_code == 200, response.text
    assert [c["job_parameters"]["question_set_ref"] for c in v.ws.run_now_calls] == [ref]
    assert [r["question_set_ref"] for r in v.warehouse.rows("runs")
            if r["run_id"] == response.json()["run_id"]] == [ref]


@pytest.mark.parametrize("ref", [
    dataset("22222222", written="finance__v11111111"), f"{CATALOG}.{SCHEMA}.dataset___v12345678",
    f"{CATALOG}.{SCHEMA}.dataset_finance_revenue__v1A2B3C4D", dataset(SHA_1[:8], schema="other"),
    f"{CATALOG}.{SCHEMA}.dataset___must_never_break"])
def test_wi_m2_03_start_refuses_an_ambiguous_dataset_name(v, ref):
    response = v.post("/runs", json={"question_set_ref": ref})
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["body", "question_set_ref"]
    assert v.ws.run_now_calls == []
    assert not any(s.startswith("INSERT") for s in v.warehouse.statements)
