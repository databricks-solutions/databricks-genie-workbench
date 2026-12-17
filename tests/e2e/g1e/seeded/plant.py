"""The seeded twin's plant and reset statements (WI-M3G-24, ADR-054 stage 1; package/seeded_defects.yaml ``twin``).

Prints the SQL a person runs on the twin, one statement per line; it runs nothing and calls no workspace. The plan
is the lead's local file, outside the repo: per plantable seed its target table (``twin_<name>.<table>``), its
question_ids in the frozen benchmark, and for vague_context the table's comment as it was. The twin's catalog is
given at run time, never written in the repo.

    python3 -I tests/e2e/g1e/seeded/plant.py --plan <plan.json> --catalog <twin catalog> plant
    python3 -I tests/e2e/g1e/seeded/plant.py --plan <plan.json> --catalog <twin catalog> reset

Every statement names a table inside the twin's ``twin_*`` schemas; none is a GRANT, a REVOKE or anything at
catalog level (the human, 2026-12-02: the catalog is shared). A plan off the contract is refused before any statement.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[4]
CONTRACT = ROOT / "contracts" / "package" / "seeded_defects.yaml"
IDENT = re.compile(r"^[A-Za-z0-9_]{1,255}$")
TWIN_SCHEMA = re.compile(r"^twin_[A-Za-z0-9_]{1,250}$")
CERT_TAG = "system.certification_status"
STALE_SUFFIX = "_stale"


class PlanRefused(ValueError):
    """A plan the contract doesn't allow: nothing is printed."""


def contract() -> dict:
    return yaml.safe_load(CONTRACT.read_text())


def _quoted(catalog: str, target: str, suffix: str = "") -> str:
    """`catalog`.`twin_schema`.`table` for a target ``twin_<name>.<table>``; refused off the twin's schemas."""
    schema, _, table = target.partition(".")
    if not TWIN_SCHEMA.match(schema) or not IDENT.match(table) or "." in table:
        raise PlanRefused(f"target {target!r}: must be twin_<name>.<table>, plain identifiers")
    return f"`{catalog}`.`{schema}`.`{table}{suffix}`"


def _literal(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _seed_statements(seed: str, entry: dict, catalog: str, mode: str) -> list[str]:
    table = _quoted(catalog, entry["target"])
    if seed == "vague_context":
        comment = entry.get("comment")
        if not isinstance(comment, str) or not comment.strip():
            raise PlanRefused("vague_context: the plan needs the table's comment as it was, for the reset")
        return [f"COMMENT ON TABLE {table} IS NULL;"] if mode == "plant" else [f"COMMENT ON TABLE {table} IS {_literal(comment)};"]
    if seed == "deprecated_cited":
        if mode == "plant":
            return [f"ALTER TABLE {table} SET TAGS ('{CERT_TAG}' = 'deprecated');"]
        return [f"ALTER TABLE {table} UNSET TAGS ('{CERT_TAG}');"]
    if seed == "stale_context":
        stale = _quoted(catalog, entry["target"], STALE_SUFFIX)
        if mode == "plant":
            return [f"CREATE TABLE {stale} AS SELECT * FROM {table} WHERE false;"]
        return [f"DROP TABLE IF EXISTS {stale};"]
    raise PlanRefused(f"{seed}: the contract plants it, but this script has no statement for it")


def statements(plan: dict, catalog: str, mode: str) -> list[str]:
    """The plan's statements for ``mode`` (plant or reset), seeds in id order. Refused (PlanRefused) when a seed
    isn't the contract's or isn't plantable on the twin, a target is off the twin's schemas, or the catalog name
    isn't a plain identifier."""
    if mode not in ("plant", "reset"):
        raise PlanRefused("mode: plant or reset")
    if not IDENT.match(catalog or ""):
        raise PlanRefused("catalog: a plain identifier")
    seeds = {s["id"]: s for s in contract()["seeds"]}
    entries = (plan or {}).get("seeds") or {}
    if not entries:
        raise PlanRefused("seeds: the plan names none")
    out: list[str] = []
    for seed in sorted(entries):
        if seed not in seeds:
            raise PlanRefused(f"{seed}: no seed of that id in package/seeded_defects.yaml")
        if seeds[seed].get("twin") != "plantable":
            raise PlanRefused(f"{seed}: not plantable on the twin ({seeds[seed].get('twin')})")
        entry = entries[seed]
        if not isinstance(entry, dict) or not isinstance(entry.get("target"), str):
            raise PlanRefused(f"{seed}: target required")
        out += _seed_statements(seed, entry, catalog, mode)
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--plan", required=True, type=Path)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("mode", choices=("plant", "reset"))
    args = parser.parse_args(argv)
    try:
        for sql in statements(json.loads(args.plan.read_text()), args.catalog, args.mode):
            print(sql)
    except PlanRefused as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
