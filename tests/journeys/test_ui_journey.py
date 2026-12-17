"""MVP journey (b), the screens: a scope, generate, the review, the benchmark version,
a run, its results, a person's verdict on an answer, and a ground-truth edit saved as a curated version.

Real across every seam it can be: the app's scope, generate, review, benchmark, runs, verdict and drafts routes, the
generate job's phases (store, phrase gate, qualify) and the run job's four phases on Delta, and one local MLflow both
sides use. Stand-ins, each at a boundary only dev can prove: the scope's resolution (UC: the scope row is seeded as
resolve leaves it, the engine suite's p10 scope), UC's table reads and the generate models (the engine suite's p10
fakes), the jobs' declared keys and starts (the fake workspace), the run's Genie One (SPK-06's recorded q13 for every
generated question), its judge (a stand-in under the real Judge), and the copy of Delta's rows into the app's
warehouse. Synthetic data only."""

from __future__ import annotations

import json
from types import SimpleNamespace

import journey_rig as journey
import pytest

from genie_one_eval.scorers import context

from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import ADMIN

SCOPE = "finance-revenue"


class JobMetadata(context.FakeMetadataReader):
    """The run job's Unity Catalog reads (scorers/context.py's reader, on dev the SDK): p10's metric view, its
    comment as its context text, every privilege held, and nothing else exists."""

    def __init__(self):
        from unit import test_wi_m3g_10_phases as p10

        super().__init__(tables={p10.MV: context.TableMeta(full_name=p10.MV, kind="metric_view",
                                                             comment=p10.mv_info().comment)})

    def context_text(self, full_name):
        meta = self.table(full_name)
        return None if meta is None else context.context_text(meta.comment, [])

    def agent_context_text(self, agent_id):
        return None

    def privileges(self, securable_type, full_name, principal):
        return frozenset({"ALL_PRIVILEGES"})


@pytest.fixture
def app(g1e, monkeypatch, tmp_path):
    from genie_one_eval.generate.scope import readiness
    from genie_one_eval.store.ddl import SCOPES
    from unit import test_wi_m3g_10_phases as p10

    rig = journey.app_rig(g1e, monkeypatch, tmp_path, user="42", engine=p10.Warehouse())
    monkeypatch.setenv("G1E_GENERATE_JOB_ID", "555")
    monkeypatch.setenv("G1E_ROUND_TRIP_ENDPOINT", "databricks-gpt-oss-120b")
    from databricks.sdk.service.catalog import TableType

    # UC's table reads, as the app's service principal and the job: p10's metric view, with the fields TableInfo
    # carries that the run's checks read (its type, full name and last change).
    info = SimpleNamespace(**vars(p10.mv_info()), table_type=TableType.METRIC_VIEW, full_name=p10.MV, updated_at=None)
    uc = p10.Tables({p10.MV: info})
    rig.ws.tables = SimpleNamespace(get=lambda full_name, **kw: uc.get(full_name))  # (the SDK's keywords, too)
    monkeypatch.setattr(context, "SdkMetadataReader", lambda w: JobMetadata())  # the run job's UC reads
    rig.delta.current_user = SimpleNamespace(me=lambda: SimpleNamespace(  # the job's identity, the app SP
        id="7", user_name="app-sp", application_id="00000000-0000-4000-8000-0000000000a1", display_name="app"))
    monkeypatch.setattr(scopes, "_declared", lambda ws, job_id: set(scopes.GENERATE_JOB_KEYS) if job_id == 555
                        else set(rig.ws.job_parameters))  # the generate job as deployed (job_params.yaml)
    # The scope as resolve leaves it (UC, on dev): p10's definition, resolution and plan, and the readiness resolve
    # writes beside them (generate/scope.py readiness, which the app's row check requires with a resolution).
    ready = readiness(SimpleNamespace(resolution=p10.resolution_doc(), curated_sql=0), cells=p10.plan_doc()["cells"])
    rig.engine_store.merge(SCOPES, [p10.scope_row(readiness_json=json.dumps(ready))])
    journey.sync(rig)
    yield rig
    rig.restore()


def test_ui_journey_scope_generate_review_run_verdict_and_curated_edit(app):
    # 1. The scope, read back as the scope page reads it.
    scope = app.get(f"/scopes/{SCOPE}", headers=journey.HEADERS)
    assert scope.status_code == 200, scope.text
    plan_version = scope.json()["plan"]["plan_version"]

    # 2. Generate from the saved plan: the job writes benchmark version 1.
    started = app.post(f"/scopes/{SCOPE}/generate", json={"plan_version": plan_version}, headers=journey.HEADERS)
    assert started.status_code == 202, started.text
    assert journey.generate_job(app, started.json()["generate_run_id"]) == 0
    latest = app.get(f"/scopes/{SCOPE}/generate/latest", headers=journey.HEADERS).json()
    # partial: p10's plan holds cells of kinds the route doesn't build yet; the version is written either way.
    assert latest["status"] in ("succeeded", "partial") and latest["benchmark_version"] == 1, latest

    # 3. The benchmark version and its items.
    (version,) = app.get(f"/scopes/{SCOPE}/benchmarks", headers=journey.HEADERS).json()
    items = app.get(f"/scopes/{SCOPE}/benchmarks/{version['benchmark_version']}/items", headers=journey.HEADERS).json()
    assert items, "generate stored questions"

    # 4. Approve visible patterns against the exact version shown; hidden-only evidence stays out.
    patterns = app.get(f"/scopes/{SCOPE}/patterns", headers=journey.HEADERS).json()["patterns"]
    assert patterns
    for pattern in patterns:
        if pattern["section"] == "ready":
            assert pattern["waiting_count"] == 0
            continue
        if pattern.get("approval_blocked"):
            assert pattern["section"] == "needs_approval" and pattern["waiting_count"] > 0
            continue
        decided = journey.put(app, f"/scopes/{SCOPE}/patterns/{pattern['pattern_id']}/decision",
                              {"decision": "approve", "benchmark_version": version["benchmark_version"]})
        assert decided.status_code == 200, decided.text

    # 5. A run of the version, and its results.
    run = app.post("/runs", json={"question_set_ref": version["dataset_ref"]}, headers=ADMIN)
    assert run.status_code == 200, run.text
    run_id = run.json()["run_id"]
    journey.run_job(app, run_id, answers_from={i["question"]: "q13" for i in items})
    detail = app.get(f"/runs/{run_id}", headers=journey.HEADERS)
    assert detail.status_code == 200, detail.text
    questions = detail.json()["questions"]
    assert {q["question_id"] for q in questions} <= {i["item_id"] for i in items} and questions

    # 6. A person's verdict on one of the run's answers, read back with the run's verdicts.
    first = questions[0]["question_id"]
    ref = f"{run_id}:{first}:1"
    graded = app.post(f"/ask/{ref}/verdict", json={"verdict": "wrong"}, headers=journey.HEADERS)
    assert graded.status_code == 200, graded.text
    verdicts = app.get(f"/runs/{run_id}/verdicts", headers=journey.HEADERS).json()["verdicts"]
    assert {"ref": ref, "verdict": "wrong"} in verdicts

    # 7. A ground-truth edit on the generated benchmark, saved as its curated version 2.
    key = SCOPE.replace("-", "_")
    draft = app.post("/question-sets/drafts", json={"name": SCOPE, "benchmark_id": key}, headers=journey.HEADERS)
    assert draft.status_code == 201, draft.text
    body = journey.edit(app, draft.json(), draft.json()["revision"],
                        {"op": "edit", "question_id": first, "expected_answer": "Net revenue was 120.5 in EMEA."})
    saved = journey.save_curated(app, draft.json(), body["revision"])
    assert saved["version"] == version["benchmark_version"] + 1
    after = app.get(f"/benchmarks/{key}/versions/{saved['version']}/items", headers=journey.HEADERS)
    assert after.status_code == 200, after.text
    corrected = {i["question_id"]: i for i in after.json()}[first]
    assert corrected["expected_answer"] == "Net revenue was 120.5 in EMEA." and corrected["correction"]
    one = app.get(f"/runs/{run_id}/questions/{first}", headers=journey.HEADERS)
    assert one.status_code == 200, one.text
    journey.record(app, "ui", {"run": detail.json(), "question": one.json(), "verdicts": {"run_id": run_id,
                                                                                         "verdicts": verdicts},
                               "items": after.json()})

    # 8. Lane B20: the same run, as a non-owner who can read none of its assets (the Redactor's view).
    _non_owners_view(app, run_id, one.json(), first)


def _non_owners_view(app, run_id: str, whole: dict, first: str) -> None:
    """The run detail, a question, the map, the report and the recommendations, as an evaluator who doesn't own the
    scope and whose own read check refuses every asset. No body names any asset the run cites or its scope holds."""
    from unit import test_wi_m3g_10_phases as p10

    from backend.services import genie_one_eval_redaction as redaction
    from backend.tests._g1e_fakes import MEMBER

    # The asset names, from the question as its owner sees it: each repeat's cited assets, and the scope's metric view.
    names = {p10.MV}
    for r in whole.get("repeats") or []:
        for c in r.get("citations") or []:
            names |= {v for v in (c.get("ref"), c.get("label")) if v and c.get("kind") in redaction.CHECKED_KINDS}
    assert len(names) > 1, "the owner's view cites assets, so the check below reads real names"
    app.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")  # MEMBER's group; MEMBER owns nothing here
    app.monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: False)
    headers = {**MEMBER, "X-Journey-Token": journey.TOKEN}
    bodies = {}
    for path in (f"/runs/{run_id}", f"/runs/{run_id}/questions/{first}", f"/runs/{run_id}/map?scope=run",
                 f"/runs/{run_id}/report", f"/runs/{run_id}/recommendations"):
        response = app.get(path, headers=headers)
        assert response.status_code in (200, 404, 409, 501), (path, response.status_code, response.text)
        leaked = sorted(n for n in names if n in response.text)
        assert not leaked, (path, leaked)
        bodies[path] = response
    shown = bodies[f"/runs/{run_id}"]
    assert shown.status_code == 200, shown.text
    assert all(q.get("redaction") for q in shown.json()["questions"]), "every question cites what the viewer can't read"
    journey.record(app, "ui-non-owner", {"run": shown.json(), "question": bodies[f"/runs/{run_id}/questions/{first}"].json(),
                                         "verdicts": {"run_id": run_id, "verdicts": []}, "names": sorted(names)})
