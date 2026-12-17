"""One semantics record per table from every source's entries (package/scope.yaml 1.8).

Pure over the records it's handed: a table's own (``table_semantics``: COUNT(*) from its columns) and each Genie
Agent's (``agent_semantics``). The rules:

- precedence, highest first: a metric view's catalog; Genie snippets and dashboard fields; comments; columns. A
  name defined at a higher tier takes the measure; a lower tier's entry for that name is set aside. A comment never
  defines, so it adds no measure at any tier;
- two definitions of the same measure (its name, case-insensitively) at the same tier are one definition with every
  source when their normalised expressions match, and a conflict when they don't: the measure gets no definition, so
  its cells go to the two writers (Inferred), and the record names both sources and their owner roles, with no
  expression text;
- a normalised expression reads as Databricks does: names and keywords case-insensitively, a qualifier that is the
  table's own name dropped, whitespace ignored, string literals as written.

Each entry keeps its source; the table's COUNT(*) stays first.
"""

from __future__ import annotations

from collections.abc import Sequence

from genie_one_eval.contracts.scope import (
    AgentSemantics,
    DashboardSemantics,
    DefinitionConflict,
    SemanticSource,
    TableMeasure,
    TableSemantics,
)
from genie_one_eval.sqlcheck import SqlParseError, tokenize

TIERS = {"metric_view": 0, "genie_snippet": 1, "dashboard_field": 1, "comment": 2, "table_columns": 3}
OWNER_ROLE = {"metric_view": "metric_view_author", "genie_snippet": "agent_author", "dashboard_field": "source_owner",
              "table_columns": "source_owner", "comment": "source_owner"}


def normalised(expr: str, asset_ref: str) -> tuple[str, ...] | None:
    """The expression's tokens as Databricks compares them; None when it doesn't tokenize."""
    try:
        tokens = tokenize(expr)
    except SqlParseError:
        return None
    ref = [p.casefold() for p in asset_ref.split(".")]
    out: list[str] = []
    i = 0
    while i < len(tokens):
        t = tokens[i]
        if t.kind in ("word", "ident"):
            parts, j = [t.value.casefold()], i + 1
            while j + 1 < len(tokens) and tokens[j].text == "." and tokens[j + 1].kind in ("word", "ident"):
                parts.append(tokens[j + 1].value.casefold())
                j += 2
            if len(parts) > 1 and ref[-(len(parts) - 1):] == parts[:-1]:
                parts = parts[-1:]
            out.append(".".join(parts))
            i = j
            continue
        out.append(t.text)
        i += 1
    return tuple(out)


def _entries(table: TableSemantics, agents: Sequence[AgentSemantics],
             dashboards: Sequence[DashboardSemantics]) -> list[TableMeasure]:
    out = list(table.measures)
    for agent in agents:
        out += [TableMeasure(name=m.name, type=None, expr=m.expr, source=m.source)
                for m in agent.measures if m.asset_ref == table.asset_ref]
    for dashboard in dashboards:  # A dashboard field is tier 1 with the Genie snippets
        out += [TableMeasure(name=m.name, type=None, expr=m.expr, source=m.source)
                for m in dashboard.measures if m.asset_ref == table.asset_ref]
    return out


def merge_table(table: TableSemantics, agents: Sequence[AgentSemantics] = (),
                dashboards: Sequence[DashboardSemantics] = ()) -> TableSemantics:
    """``table`` with every agent's and dashboard's measure definitions on it merged in, per the rules above."""
    by_name: dict[str, list[TableMeasure]] = {}
    for entry in _entries(table, agents, dashboards):
        if entry.source.kind != "comment":
            by_name.setdefault(entry.name.casefold(), []).append(entry)
    measures: list[TableMeasure] = []
    conflicts: list[DefinitionConflict] = []
    for group in by_name.values():
        top = min(TIERS[e.source.kind] for e in group)
        winners = [e for e in group if TIERS[e.source.kind] == top]
        forms = {normalised(e.expr, table.asset_ref) for e in winners}
        if len(forms) == 1 and None not in forms:
            first = winners[0]
            more = [*first.more_sources, *(s for e in winners[1:] for s in (e.source, *e.more_sources))]
            measures.append(first.model_copy(update={"more_sources": more}))
        else:
            sources: list[SemanticSource] = [e.source for e in winners]
            conflicts.append(DefinitionConflict(code="conflicting_definitions", name=winners[0].name, sources=sources,
                                                owner_roles=[OWNER_ROLE[s.kind] for s in sources]))
    return table.model_copy(update={"measures": measures, "conflicts": [*table.conflicts, *conflicts]})
