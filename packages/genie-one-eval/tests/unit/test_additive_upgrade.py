"""The app, runner and generator share the same additive upgrade boundary."""

import pytest
from genie_one_eval.store import ddl
from genie_one_eval.store.fake import FakeSqlEngine
from genie_one_eval.store.sql import SqlError, SqlResult

CATALOG, SCHEMA = "fixture", "genie_one_eval"


class Upgrade(FakeSqlEngine):
    def __init__(self):
        super().__init__()
        self.changes = []
        self.fault = None
        self.readbacks = 0
        self.footer = []
        ddl.ensure_tables(self, CATALOG, SCHEMA, ddl.RUNTIME_TABLES)
        for name, missing in (("benchmark_decisions", "coverage_json"), ("fix_applications", "proposal_hash")):
            table = self.table(name)
            table.columns = [col for col in table.columns if col.name != missing]
            table.rows.append({"before": name})
        self.table("runs").rows.append({"run_id": "historical", "status": "succeeded"})
        self.statements.clear()

    def execute(self, sql, params=()):
        if sql.startswith("ALTER TABLE"):
            name = sql.split("`")[5]
            self.changes.append(name)
            if self.fault == "ignored":
                return SqlResult()
            result = super().execute(sql, params)
            if self.fault == "lost_ack":
                raise SqlError("lost acknowledgement")
            if self.fault == "retyped":
                self.table(name).columns[-1].type = "BIGINT"
            return result
        result = super().execute(sql, params)
        if sql.startswith("DESCRIBE TABLE") and self.changes and sql.endswith(f"`{self.changes[-1]}`"):
            self.readbacks += 1
            if self.fault == "truncated":
                result.incomplete = "truncated"
            if self.fault == "missing_old":
                result.rows.pop(0)
        if sql.startswith("DESCRIBE TABLE"):
            result.rows.extend(self.footer)
        return result

    def upgrade(self):
        return ddl.ensure_tables(self, CATALOG, SCHEMA, ddl.RUNTIME_TABLES)


@pytest.mark.parametrize("fault", ["ignored", "truncated", "retyped", "missing_old"])
def test_upgrade_never_advances_on_an_unconfirmed_change(fault):
    engine = Upgrade()
    engine.fault = fault
    with pytest.raises(ddl.DdlError):
        engine.upgrade()
    assert engine.changes == ["benchmark_decisions"]
    assert "proposal_hash" not in engine.table("fix_applications").names()


@pytest.mark.parametrize("fault", [None, "lost_ack", "truncated", "ignored"])
def test_restart_only_adds_outstanding_columns_and_keeps_customer_data(fault):
    engine = Upgrade()
    engine.fault = fault
    if fault:
        with pytest.raises((ddl.DdlError, SqlError)):
            engine.upgrade()
    engine.fault = None
    engine.changes.clear()
    engine.readbacks = 0
    missing = ["fix_applications.proposal_hash"]
    if fault in (None, "ignored"):
        missing.insert(0, "benchmark_decisions.coverage_json")
    assert engine.upgrade() == missing
    assert engine.changes == [key.split(".")[0] for key in missing]
    assert engine.readbacks == len(missing)
    assert engine.table("runs").rows == [{"run_id": "historical", "status": "succeeded"}]
    for name in ("benchmark_decisions", "fix_applications"):
        assert engine.table(name).rows == [{"before": name}]
        assert engine.table(name).columns[-1].nullable
    assert not any("publication_" in name for name in engine.table("runs").names())
    assert len(engine.tables) == len(ddl.RUNTIME_TABLES)
    before = engine.snapshot()
    engine.statements.clear()
    assert engine.upgrade() == []
    assert engine.snapshot() == before
    assert sum(sql.startswith("DESCRIBE TABLE") for sql, _ in engine.statements) == len(ddl.RUNTIME_TABLES)
    assert not any(sql.startswith("ALTER TABLE") for sql, _ in engine.statements)


@pytest.mark.parametrize("bad", [None, "", "  ", "# unexpected"])
def test_interrupted_metadata_is_not_a_list_of_missing_columns(bad):
    engine = Upgrade()
    engine.table("runs").columns[1].name = bad
    with pytest.raises(ddl.DdlError):
        engine.upgrade()
    assert not engine.changes


_CLUSTERING = [["# Clustering Information", "", ""], ["# col_name", "data_type", "comment"]]


@pytest.mark.parametrize("fault", [None, "truncated", "missing_old"])
def test_managed_delta_clustering_footer_preserves_upgrade_and_readback_checks(fault):
    engine = Upgrade()
    engine.footer = _CLUSTERING
    engine.fault = fault
    if fault:
        with pytest.raises(ddl.DdlError):
            engine.upgrade()
        assert engine.changes == ["benchmark_decisions"]
    else:
        assert engine.upgrade() == ["benchmark_decisions.coverage_json", "fix_applications.proposal_hash"]
        assert engine.upgrade() == []
        assert engine.table("runs").rows == [{"run_id": "historical", "status": "succeeded"}]


@pytest.mark.parametrize("suffix", [
    _CLUSTERING[:1], _CLUSTERING[1:], _CLUSTERING * 2,
    [*_CLUSTERING, ["trailing", "bigint", ""]],
    [["# Clustering Information", "string", ""], _CLUSTERING[1]],
    [_CLUSTERING[0], ["# col_name", "data_type", "unexpected"]],
])
def test_clustering_footer_must_be_complete_exact_and_terminal(suffix):
    engine = Upgrade()
    engine.footer = suffix
    with pytest.raises(ddl.DdlError):
        engine.upgrade()
    assert not engine.changes
