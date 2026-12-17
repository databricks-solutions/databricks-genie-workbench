"""GQ-5 (scope 1.46, benchmark 1.60): the rules that decide a cell can't make a question, each in
one place, read by the planner (which then never plans the cell) and by qualify (which sets such a candidate aside).

- ``count_of_everything``: a measure that counts every row, asked with no group_by, no filter and no time grain: a total
  count across the asset, which quality v4 already calls no business question. A count of some rows (a FILTER, a CASE,
  DISTINCT) is a business quantity, and an ungrouped SUM keeps its total.
- ``per_identifier`` (scope 1.56): a dimension that is an identifier is never a cell's breakdown or filter.
- ``single_valued``: a dimension with exactly one distinct value among the values read (NULL counting as a value) asks
  nothing the data varies on. The planner reads the values read (non-NULL, scope 1.29); qualify reads the key's rows.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence

from genie_one_eval.generate.semantics import counts_every_row_expr  # noqa: F401 - the reader's rule, read here too


def counts_every_row(sem, measure: str | None) -> bool:
    """Whether ``measure`` counts every row of the asset ``sem`` describes: a metric view's measure whose expression is a
    bare COUNT (``AssetSemantics.counts_all``, read once by the semantics reader), a table's row count, or (JL-2,
    benchmark 1.73) a table measure an owner defines whose expression is a bare COUNT (``AssetSemantics.exprs``)."""
    if measure is None or sem is None:
        return False
    if sem.kind == "table":
        # local: table_semantics imports semantics, which imports this module
        from genie_one_eval.generate.levels import OWNER_DEFINITIONS
        from genie_one_eval.generate.table_semantics import COUNT_ALL

        if measure == COUNT_ALL:  # a table's row count measure, whose name is its expression
            return True
        source = dict(sem.sources).get(measure)
        return (source is not None and source.kind in OWNER_DEFINITIONS
                and counts_every_row_expr(dict(sem.exprs).get(measure)))
    return measure in sem.counts_all


def per_identifier(dimension: str) -> bool:
    """scope 1.56: whether a dimension is an identifier
    (``table_semantics.identifier_like``, G4's one rule: an id, a code, a number, a ticket, a reference), which a cell
    never groups, compares, ranks, filters or drills down by, nor a ratio shares."""
    from genie_one_eval.generate.table_semantics import identifier_like  # local: as above

    return identifier_like(dimension)


def asks_count_of_everything(every_row: bool, *, group_by: Sequence = (), filters: Sequence = (),
                             time_grain: str | None = None) -> bool:
    """scope 1.46 count_of_everything, given whether the measure counts every row: asked with no group, no filter and
    no grain. Qualify reads it with the candidate's ``counts_every_row``; the planner through ``count_of_everything``."""
    return every_row and not group_by and not filters and time_grain is None


def count_of_everything(sem, measure: str | None, *, group_by: Sequence = (), filters: Sequence = (),
                        time_grain: str | None = None) -> bool:
    """scope 1.46 count_of_everything over an asset's semantics: the planner's reading of the one rule."""
    return asks_count_of_everything(counts_every_row(sem, measure), group_by=group_by, filters=filters,
                                    time_grain=time_grain)


def single_valued(values: Iterable[object]) -> bool:
    """scope 1.46 single_valued_dimension and benchmark 1.47 single_value: exactly one distinct value (NULL counting as
    a value). No values read is no evidence, never single-valued."""
    return len({repr(v) for v in values}) == 1
