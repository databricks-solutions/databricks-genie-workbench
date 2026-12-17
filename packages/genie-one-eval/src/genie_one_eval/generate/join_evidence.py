"""The evidence a cross-asset join rests on (benchmark 1.31).

A cross-asset pair of views (metric views or tables) is joined on a shared dimension. A table is its own source
table, so its own keys and edges back the join. The join's evidence is a Unity Catalog primary or
foreign key on the two views' source tables, on the shared column (the key's child and parent columns carry the shared
name, at the same position): ``uc_key``. An owner's agent join edge between the same two source tables, on the shared
column at the same position, is ``owner_join_edge`` (AC-WI-M3G-31.3 restated: join
evidence for a cross cell, never a route). A shared name alone is ``name_match``. ``levels.join_level`` reads the list:
a UC key or an owner's edge makes the join Defined, a name match alone Inferred.

Pure: ``JoinInputs`` holds what the resolver read (``semantics_read.read_join_inputs``); nothing here calls a client.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

from genie_one_eval.contracts.scope import JoinEdge, JoinKey
from genie_one_eval.generate.levels import JOIN_EVIDENCE


@dataclass(frozen=True)
class JoinInputs:
    """What the resolver read for the join evidence: each metric view's source table (by view ref), each source
    table's primary and foreign keys (by table), and every owner's agent join edge read over those source tables."""

    sources: Mapping[str, str] = field(default_factory=dict)
    constraints: Mapping[str, Sequence[JoinKey]] = field(default_factory=dict)
    edges: Sequence[JoinEdge] = ()


def _fold(name: str | None) -> str:
    return (name or "").strip().strip("`").casefold()


def _uc_key_backs(inputs: JoinInputs, child: str, parent: str, shared: str) -> bool:
    """A foreign key on ``child`` that names ``parent`` as its parent table, with the shared column at the same
    position in its child and its parent columns."""
    for key in inputs.constraints.get(child, ()):
        if key.kind != "foreign" or _fold(key.parent_table) != _fold(parent):
            continue
        for i, column in enumerate(key.columns):
            if _fold(column) == shared and i < len(key.parent_columns) and _fold(key.parent_columns[i]) == shared:
                return True
    return False


def _edge_backs(inputs: JoinInputs, a: str, b: str, shared: str) -> bool:
    """An owner's join edge between the two source tables, with the shared column at the same position on both sides."""
    for edge in inputs.edges:
        if {_fold(edge.left_table), _fold(edge.right_table)} != {_fold(a), _fold(b)}:
            continue
        for i, left in enumerate(edge.left_columns):
            if _fold(left) == shared and i < len(edge.right_columns) and _fold(edge.right_columns[i]) == shared:
                return True
    return False


def same_source(inputs: JoinInputs, first: str, second: str) -> bool:
    """Both views read one source table (two metric views over it, or a view over a table in scope): one grain."""
    a, b = inputs.sources.get(first), inputs.sources.get(second)
    return bool(a and b) and _fold(a) == _fold(b)


def declared_relationship(inputs: JoinInputs, first: str, second: str) -> bool:
    """The owner declared that the two views' source tables relate: a Unity Catalog foreign key on one naming the
    other as its parent, or an owner's agent join edge between them, on any column. Unread sources relate nothing."""
    a, b = inputs.sources.get(first), inputs.sources.get(second)
    if not (a and b) or _fold(a) == _fold(b):
        return False
    for child, parent in ((a, b), (b, a)):
        if any(k.kind == "foreign" and _fold(k.parent_table) == _fold(parent) for k in inputs.constraints.get(child, ())):
            return True
    return any({_fold(e.left_table), _fold(e.right_table)} == {_fold(a), _fold(b)} for e in inputs.edges)


def evidence(inputs: JoinInputs, first: str, second: str, shared: str) -> list[str]:
    """The join's evidence for the shared dimension ``shared`` between two metric views, strongest first. A view with
    no read source table, or a source table with no key or edge, gives the name match alone."""
    words = {"name_match"}
    a, b = inputs.sources.get(first), inputs.sources.get(second)
    if a and b and _fold(a) != _fold(b):
        column = _fold(shared)
        if _uc_key_backs(inputs, a, b, column) or _uc_key_backs(inputs, b, a, column):
            words.add("uc_key")
        if _edge_backs(inputs, a, b, column):
            words.add("owner_join_edge")
    return [w for w in JOIN_EVIDENCE if w in words]
