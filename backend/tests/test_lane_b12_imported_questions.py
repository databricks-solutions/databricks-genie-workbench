"""listImportedQuestions (api 1.38) answers, where it said 501.

The questions of the sets a benchmark version's GenerateSummary.imported_sets names, as each set's file holds them,
target first, then in the file's order; empty with none; 404 for a version the scope never generated. A set's file
is read as the app service principal, from the question-set volume only. Synthetic data only."""

from __future__ import annotations

import json
from types import SimpleNamespace

import io
import yaml

from backend.tests._g1e_fakes import CATALOG, SCHEMA, g1e  # noqa: F401
from backend.tests._g1e_scopes_rig import SCOPE, rig  # noqa: F401

DIR = f"/Volumes/{CATALOG}/{SCHEMA}/question_sets"
TARGET = {"kind": "target", "file": "want.yaml", "ref": f"{DIR}/want.yaml", "version": "b" * 64, "question_count": 2}
MNB = {"kind": "must_never_break", "file": "keep.yaml", "ref": f"{DIR}/keep.yaml", "version": "c" * 64,
       "question_count": 1}


def _file(*questions) -> bytes:
    return yaml.safe_dump({"schema_version": 1, "scope": SCOPE, "kind": "target", "questions": list(questions)}).encode()


def _version(rig, sets):  # noqa: F811
    rig.resolved()
    rig.warehouse.create_contract_tables("generate_runs")
    rig.warehouse.insert("generate_runs", generate_run_id="00000000-0000-4000-8000-0000000000b1", scope_id=SCOPE,
                         scope_version=1, plan_version=1, benchmark_version=1, status="succeeded", triggered_by="x",
                         started_at="2026-12-05T09:00:00+00:00",
                         summary_json=json.dumps({"imported_sets": sets} if sets else {}))


def _serve(rig, files: dict[str, bytes]):  # noqa: F811
    rig.ws.files = SimpleNamespace(download=lambda path: SimpleNamespace(contents=io.BytesIO(files[path])))


def test_a_versions_imported_questions_target_first_in_file_order(rig):  # noqa: F811
    _version(rig, {"target": TARGET, "must_never_break": MNB})
    _serve(rig, {TARGET["ref"]: _file({"id": "w-2", "question": "Second?", "reference_sql": "SELECT 2"},
                                      {"id": "w-1", "question": "First?"}),
                 MNB["ref"]: _file({"id": "k-1", "question": "Kept?", "reference_sql": " "})})
    got = rig.get(f"/scopes/{SCOPE}/benchmarks/1/imported-questions")
    assert got.status_code == 200, got.text
    assert got.json() == [
        {"set_kind": "target", "question_id": "w-2", "question": "Second?", "has_reference_sql": True},
        {"set_kind": "target", "question_id": "w-1", "question": "First?", "has_reference_sql": False},
        {"set_kind": "must_never_break", "question_id": "k-1", "question": "Kept?", "has_reference_sql": False},
    ]


def test_a_version_with_no_imported_set_has_none_and_an_unknown_version_is_404(rig):  # noqa: F811
    _version(rig, None)
    assert rig.get(f"/scopes/{SCOPE}/benchmarks/1/imported-questions").json() == []
    assert rig.get(f"/scopes/{SCOPE}/benchmarks/7/imported-questions").status_code == 404


def test_a_set_outside_the_question_set_volume_is_never_read(rig):  # noqa: F811
    _version(rig, {"target": {**TARGET, "ref": "/Volumes/other/place/want.yaml"}, "must_never_break": None})
    _serve(rig, {})
    assert rig.get(f"/scopes/{SCOPE}/benchmarks/1/imported-questions").status_code == 502
