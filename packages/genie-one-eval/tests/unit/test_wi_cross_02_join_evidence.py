"""Cross-asset family 1, join evidence (decision (b)): a join is backed by a Unity Catalog primary
or foreign key on the two views' source tables (through the resolver's existing table reads); a shared name alone is a
name match. Owner join edges are not read. Synthetic data only; the SP client is a fake."""

from types import SimpleNamespace

from genie_one_eval.contracts.scope import JoinKey, SemanticSource
from genie_one_eval.generate import join_evidence as je
from genie_one_eval.generate import semantics as sem
from genie_one_eval.generate import semantics_read as sr
from . import crossfixture as fx


def _key(columns, parent_table, parent_columns):
    return JoinKey(kind="foreign", columns=columns, parent_table=parent_table, parent_columns=parent_columns,
                   source=SemanticSource(kind="table_columns", id=fx.ORDERS_SOURCE))


def _inputs(constraints=None):
    return je.JoinInputs(sources={fx.REVENUE: fx.REVENUE_SOURCE, fx.ORDERS: fx.ORDERS_SOURCE},
                         constraints=constraints or {})


def test_a_shared_name_with_no_key_or_edge_is_a_name_match_only():
    assert je.evidence(_inputs(), fx.REVENUE, fx.ORDERS, "region") == ["name_match"]


def test_a_uc_foreign_key_on_the_shared_column_backs_the_join_from_either_side():
    fk = _key(["region"], fx.REVENUE_SOURCE, ["region"])
    assert je.evidence(_inputs({fx.ORDERS_SOURCE: (fk,)}), fx.REVENUE, fx.ORDERS, "region") == ["uc_key", "name_match"]
    assert je.evidence(_inputs({fx.ORDERS_SOURCE: (fk,)}), fx.ORDERS, fx.REVENUE, "region") == ["uc_key", "name_match"]


def test_a_uc_key_on_another_column_does_not_back_the_shared_dimension():
    fk = _key(["order_id"], fx.REVENUE_SOURCE, ["line_id"])
    assert je.evidence(_inputs({fx.ORDERS_SOURCE: (fk,)}), fx.REVENUE, fx.ORDERS, "region") == ["name_match"]


def test_a_key_between_other_tables_does_not_back_the_join():
    fk = _key(["region"], "main.demo.other", ["region"])
    assert je.evidence(_inputs({fx.ORDERS_SOURCE: (fk,)}), fx.REVENUE, fx.ORDERS, "region") == ["name_match"]


def test_a_view_without_a_read_source_table_has_only_the_name_match():
    inputs = je.JoinInputs(sources={fx.ORDERS: fx.ORDERS_SOURCE})
    assert je.evidence(inputs, fx.REVENUE, fx.ORDERS, "region") == ["name_match"]


def test_the_metric_view_source_table_is_read_from_its_yaml():
    assert sem.metric_view_source(fx.REVENUE_YAML) == fx.REVENUE_SOURCE
    assert sem.metric_view_source("version: 1.1\ndimensions: []\n") is None


class _Table:
    def __init__(self, view_definition=None, columns=(), constraints=()):
        self.view_definition = view_definition
        self.columns = [SimpleNamespace(name=n, type_text="STRING", type_json=None) for n in columns]
        self.table_constraints = list(constraints)


def _fk_constraint(child_cols, parent, parent_cols):
    fk = SimpleNamespace(child_columns=child_cols, parent_table=parent, parent_columns=parent_cols, name="fk_region")
    return SimpleNamespace(primary_key_constraint=None, foreign_key_constraint=fk, named_table_constraint=None)


class _Tables:
    def __init__(self, tables):
        self.tables = tables
        self.asked: list[str] = []

    def get(self, *, full_name):
        self.asked.append(full_name)
        return self.tables[full_name]


def test_the_join_inputs_are_read_through_the_existing_table_reads():
    tables = _Tables({
        fx.REVENUE: _Table(view_definition=fx.REVENUE_YAML),
        fx.ORDERS: _Table(view_definition=fx.ORDERS_YAML),
        fx.REVENUE_SOURCE: _Table(columns=["region", "amount"]),
        fx.ORDERS_SOURCE: _Table(columns=["region", "order_id"],
                                 constraints=[_fk_constraint(["region"], fx.REVENUE_SOURCE, ["region"])]),
    })
    resolution = {"scope_version": 1, "error": None, "assets": [
        {"ref": fx.REVENUE, "kind": "metric_view", "status": "ok"},
        {"ref": fx.ORDERS, "kind": "metric_view", "status": "ok"}]}
    inputs = sr.read_join_inputs(SimpleNamespace(tables=tables), resolution, list(fx.semantics().values()))
    assert inputs.sources == {fx.REVENUE: fx.REVENUE_SOURCE, fx.ORDERS: fx.ORDERS_SOURCE}
    assert je.evidence(inputs, fx.REVENUE, fx.ORDERS, "region") == ["uc_key", "name_match"]
    assert set(tables.asked) >= {fx.REVENUE, fx.ORDERS, fx.REVENUE_SOURCE, fx.ORDERS_SOURCE}


def test_a_source_table_that_cannot_be_read_gives_only_the_name_match():
    tables = _Tables({fx.REVENUE: _Table(view_definition=fx.REVENUE_YAML),
                      fx.ORDERS: _Table(view_definition=fx.ORDERS_YAML)})  # the source tables are not there
    resolution = {"scope_version": 1, "error": None, "assets": [
        {"ref": fx.REVENUE, "kind": "metric_view", "status": "ok"},
        {"ref": fx.ORDERS, "kind": "metric_view", "status": "ok"}]}
    inputs = sr.read_join_inputs(SimpleNamespace(tables=tables), resolution, list(fx.semantics().values()))
    assert je.evidence(inputs, fx.REVENUE, fx.ORDERS, "region") == ["name_match"]
