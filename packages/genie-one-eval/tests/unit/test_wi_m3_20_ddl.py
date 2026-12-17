"""WI-M3-20 AC-WI-M3-20.2, under its own pattern (qa's request 2026-11-05-qa-ai-engineer-m3-test-names.md):
`ensure_tables` on the schema creates `personas` and `memory_results`, appends `persona` and `run_as` as
nullable columns, issues no DROP or RENAME, and a second run changes nothing. The full proofs are in
test_wi_m3g_01_ddl.py (F-074 shares the DDL); these run them under F-097's name, plus qa's item 2: a contract column
that is NOT NULL, appended to a table that already exists, is added without NOT NULL."""

from dataclasses import replace

from genie_one_eval.store import ensure_tables
from genie_one_eval.store.ddl import Col, Table
from genie_one_eval.store.fake import FakeSqlEngine

from .test_wi_m3g_01_ddl import CAT, SCH, needs_contract
from .test_wi_m3g_01_ddl import test_wi_m3g_01_ensure_tables_m2_schema_gets_personas_memory_results_and_observation_columns as _m2_proof
from .test_wi_m3g_01_ddl import test_wi_m3g_01_ensure_tables_second_run_issues_no_alter as _second_run_proof


@needs_contract
def test_wi_m3_20_ensure_tables_on_the_m2_schema_creates_personas_and_memory_results_and_appends_persona_and_run_as():
    _m2_proof()


def test_wi_m3_20_ensure_tables_run_twice_changes_nothing_the_second_time():
    _second_run_proof()


class _ChecksAlter(FakeSqlEngine):
    """Judge the statement before either the fake or the readback refuses it."""

    def execute(self, sql, params=()):
        if sql.strip().startswith("ALTER"):
            assert "NOT NULL" not in sql
        return super().execute(sql, params)


def test_wi_m3_20_a_not_null_contract_column_appended_to_an_existing_table_is_added_nullable():
    # qa's item 2: on uc 1.16 every appended column is nullable, so nothing pinned the rule for a later NOT NULL one.
    before = Table("widgets", ("widget_id",), (Col("widget_id", "STRING", False, "Key."),), "A test table.")
    after = replace(before, columns=before.columns + (Col("owner", "STRING", False, "Required in the contract."),))
    engine = _ChecksAlter()
    ensure_tables(engine, CAT, SCH, (before,))
    created = [s for s, _ in engine.statements if s.startswith("CREATE TABLE")]
    assert created and "`widget_id` STRING NOT NULL" in created[0]  # the control: a new table keeps NOT NULL
    engine.statements.clear()

    assert ensure_tables(engine, CAT, SCH, (after,)) == ["widgets.owner"]
    (alter,) = [s for s, _ in engine.statements if s.startswith("ALTER")]
    assert "`owner` STRING" in alter and "NOT NULL" not in alter
    assert [(c.name, c.nullable) for c in engine.table("widgets").columns] == [("widget_id", False), ("owner", True)]
