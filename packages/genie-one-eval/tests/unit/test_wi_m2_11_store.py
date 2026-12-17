"""WI-M2-11 AC-WI-M2-11.1 to .4: diagnoses and recommendations are stored idempotently in
the engine's schema, and read back strictly (uc/genie_one_eval.yaml@1, package/diagnosis.yaml@1,
package/recommendation.yaml@1). Synthetic data only."""

import hashlib
import json
import re

import pytest

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.recommendation import Recommendation, recommendation_id
from genie_one_eval.store import Store, ensure_tables
from genie_one_eval.store.fake import FakeSqlEngine
from genie_one_eval.store.guard import OutsideSchemaError, SchemaGuard

RUN = "00000000-0000-4000-8000-0000000000a1"
CATALOG, SCHEMA = "main", "genie_one_eval"
_NAME = re.compile(r"(`[^`]+`(?:\.`[^`]+`)+)")


def _engine():
    engine = FakeSqlEngine()
    ensure_tables(engine, CATALOG, SCHEMA)
    engine.statements.clear()
    return engine


def _diagnosis(question_id="q-synthetic-1", **over):
    return Diagnosis.model_validate({
        "run_id": RUN, "question_id": question_id, "step": 2, "category": "missing_context",
        "owner_role": "curator", "asset_ref": "table:main.synthetic.orders",
        "reason": "The expected table main.synthetic.orders was not cited.", "confidence": "exact",
        "provisional": True, "inconsistent": False,
        "secondary": [{"step": 4, "category": "wrong_query_in_agent", "check_id": "rows_match", "repeat": 1}],
        **over,
    })


def _recommendation(proposed="-- add a comment\nCOMMENT ON TABLE main.synthetic.orders IS 'Orders.';\n", confidence="Likely"):
    """What publish builds from the run's diagnosis; a re-run builds it again from the same inputs."""
    lever, target, category = "comment", "table:main.synthetic.orders", "missing_context"
    return Recommendation.model_validate({
        "recommendation_id": recommendation_id(RUN, lever, target, category),
        "run_id": RUN, "theme_id": None, "category": category, "lever": lever, "action": "add_comment",
        "target_ref": target, "owner_role": "source_owner", "owner_ref": "synthetic-owners",
        "proposed_content": proposed,
        "evidence": {"schema_version": 1, "category": category, "step": 2, "question_ids": ["q-synthetic-1"],
                     "items": [{"kind": "expected_source", "ref": target, "detail": "Expected, not cited."}]},
        "expected_effect": {"schema_version": 1, "question_ids": ["q-synthetic-1"]},
        "reach": "asset", "prerequisites": {"schema_version": 1, "items": []},
        "confidence": confidence, "verification_status": "pending", "rank_score": None,
    })


def test_wi_m2_11_a_diagnosis_written_twice_is_one_row_and_a_rewrite_replaces_it():
    engine = _engine()
    store = Store(engine, CATALOG, SCHEMA)
    store.upsert_diagnoses([_diagnosis()])
    store.upsert_diagnoses([_diagnosis()])
    assert len(engine.table("diagnoses").rows) == 1
    rewritten = _diagnosis(reason="The expected table main.synthetic.orders was cited on no repeat.", inconsistent=True)
    store.upsert_diagnoses([rewritten])
    store.upsert_diagnoses([_diagnosis("q-synthetic-2")])  # another question is its own row
    rows = engine.table("diagnoses").rows
    assert sorted((r["run_id"], r["question_id"]) for r in rows) == [(RUN, "q-synthetic-1"), (RUN, "q-synthetic-2")]
    assert store.diagnoses(RUN)[0] == rewritten


def test_wi_m2_11_a_recommendation_rewritten_on_a_publish_rerun_keeps_its_derived_id():
    engine = _engine()
    store = Store(engine, CATALOG, SCHEMA)
    first = _recommendation()
    store.upsert_recommendations([first])
    rerun = _recommendation(proposed="-- add a comment\nCOMMENT ON TABLE main.synthetic.orders IS 'One row per order.';\n")
    store.upsert_recommendations([rerun])
    expected = hashlib.sha256(f"{RUN}|comment|table:main.synthetic.orders|missing_context".encode()).hexdigest()
    rows = engine.table("recommendations").rows
    assert [r["recommendation_id"] for r in rows] == [expected]  # one row, the derived ID
    assert first.recommendation_id == rerun.recommendation_id == expected
    assert store.recommendations(RUN) == [rerun]  # the re-run's content won


def test_wi_m2_11_every_m2_write_goes_to_diagnoses_or_recommendations_in_the_engine_schema():
    engine = _engine()
    store = Store(SchemaGuard(engine, CATALOG, SCHEMA), CATALOG, SCHEMA)
    store.upsert_diagnoses([_diagnosis(), _diagnosis("q-synthetic-2")])
    store.upsert_recommendations([_recommendation()])
    store.diagnoses(RUN), store.recommendations(RUN)
    writes = [sql for sql, _ in engine.statements if not sql.startswith("SELECT")]
    assert len(writes) == 2 and all(sql.startswith("MERGE INTO ") for sql in writes)
    targets = [_NAME.search(sql).group(1) for sql in writes]
    assert targets == [f"`{CATALOG}`.`{SCHEMA}`.`diagnoses`", f"`{CATALOG}`.`{SCHEMA}`.`recommendations`"]
    named = {n for sql, _ in engine.statements for n in _NAME.findall(sql)}
    assert named <= {f"`{CATALOG}`.`{SCHEMA}`.`diagnoses`", f"`{CATALOG}`.`{SCHEMA}`.`recommendations`"}


def test_wi_m2_11_the_guard_refuses_m2_writes_outside_the_engine_schema():
    engine = FakeSqlEngine()
    ensure_tables(engine, CATALOG, "elsewhere")
    engine.statements.clear()
    store = Store(SchemaGuard(engine, CATALOG, SCHEMA), CATALOG, "elsewhere")
    with pytest.raises(OutsideSchemaError, match="outside"):
        store.upsert_diagnoses([_diagnosis()])
    with pytest.raises(OutsideSchemaError, match="outside"):
        store.upsert_recommendations([_recommendation()])
    assert engine.statements == []  # nothing reached the warehouse


def test_wi_m2_11_rows_read_back_parse_into_the_contracts_with_schema_version():
    engine = _engine()
    store = Store(engine, CATALOG, SCHEMA)
    store.upsert_diagnoses([_diagnosis()])
    store.upsert_recommendations([_recommendation()])
    (drow,), (rrow,) = engine.table("diagnoses").rows, engine.table("recommendations").rows
    assert json.loads(drow["secondary_json"])["schema_version"] == 1
    for column in ("evidence_json", "expected_effect_json", "prerequisites_json"):
        assert json.loads(rrow[column])["schema_version"] == 1
    (d,), (r,) = store.diagnoses(RUN), store.recommendations(RUN)
    assert isinstance(d, Diagnosis) and d.schema_version == 1 and d == _diagnosis()
    assert isinstance(r, Recommendation) and r.schema_version == 1 and r == _recommendation()
    assert r.evidence.schema_version == r.expected_effect.schema_version == r.prerequisites.schema_version == 1
    assert r.category == "missing_context"  # kept in evidence_json, not a column


@pytest.mark.parametrize("table, column", [
    ("diagnoses", "secondary_json"),
    ("recommendations", "evidence_json"),
    ("recommendations", "expected_effect_json"),
    ("recommendations", "prerequisites_json"),
])
@pytest.mark.parametrize("version", [2, 0, None, "1"])
def test_wi_m2_11_an_unknown_schema_version_raises_naming_the_column(table, column, version):
    engine = _engine()
    store = Store(engine, CATALOG, SCHEMA)
    store.upsert_diagnoses([_diagnosis()])
    store.upsert_recommendations([_recommendation()])
    row = engine.table(table).rows[0]
    doc = json.loads(row[column])
    if version is None:
        doc.pop("schema_version")
    else:
        doc["schema_version"] = version
    row[column] = json.dumps(doc)
    read = store.diagnoses if table == "diagnoses" else store.recommendations
    with pytest.raises(ValueError, match=rf"{column}\.schema_version"):
        read(RUN)
