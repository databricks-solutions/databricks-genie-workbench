"""Two facts, each with one source. diagnosis.yaml's owner_role names who reads a cause; the catalogue row a
cause resolves to names who applies its fix. A cause's diagnosis owner must be among the owner roles of its catalogue
rows, or the cause has no row yet. rules.py keeps reading diagnosis.yaml; nothing here changes an owner."""

from __future__ import annotations

from pathlib import Path

import yaml

from genie_one_eval.contracts import fix_catalogue as cat

ROOT = Path(__file__).resolve().parents[4]
DIAGNOSIS = ROOT / "contracts/package/diagnosis.yaml"


def _categories() -> list[dict]:
    return yaml.safe_load(DIAGNOSIS.read_text())["categories"]


def test_each_causes_diagnosis_owner_is_among_its_rows_owner_roles():
    problems = []
    for c in _categories():
        rows = [r for r in cat.ROWS if r.cause == c["id"]]
        if rows and c["owner_role"] not in {r.owner_role for r in rows}:
            problems.append(f'{c["id"]}: diagnosis owner {c["owner_role"]}, rows {sorted({r.owner_role for r in rows})}')
    assert problems == []


def test_unsupported_claim_has_a_designed_row_with_its_diagnosis_owner():
    rows = [r for r in cat.ROWS if r.cause == "unsupported_claim"]
    assert [(r.id, r.status, r.owner_role) for r in rows] == [("source.unsupported_claim", "designed", "source_owner")]
    owner = {c["id"]: c["owner_role"] for c in _categories()}["unsupported_claim"]
    assert owner == "source_owner"


def test_every_diagnosis_cause_with_a_row_has_its_row_in_the_yaml_too():
    doc = yaml.safe_load((ROOT / "contracts/package/fix_catalogue.yaml").read_text())
    yaml_causes = {r["cause"] for r in doc["rows"]}
    assert {r.cause for r in cat.ROWS} == yaml_causes
