"""The comment lever: a Unity Catalog comment, extended and never replaced.

``COMMENT ON TABLE <t> IS '…'`` for a table or metric view, ``ALTER TABLE <t> ALTER COLUMN <c>
COMMENT '…'`` for a column. The current comment, read from Unity Catalog through
``ctx.metadata``, is kept whole at the start of the new text (``extend_comment``); with none, or
one that can't be read, the action is ``add_comment``. ``current_spans`` is where the current text
sits in ``content``, in the escaped form the SQL literal writes it (F-049 r2). A column
comment carries A-34's keep-existing-text warning as a prerequisite, which no draft rewrites.
The ``comment_diff`` evidence item is built from the text that ships (``diff_item``). Every
statement parses with the engine's tokenizer (``sqlcheck``); ``valid`` is the check, bound to the
diagnosed target, and W-11 runs it on drafts too.
"""

from __future__ import annotations

import json

from genie_one_eval import sqlcheck
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.recommend.artifact import Artifact, LeverContext
from genie_one_eval.recommend.levers.refs import kind_name, parts, sql_name, sql_string
from genie_one_eval.recommend.templates import KEEP_EXISTING_TEXT

EXTENSION = "<extension to be written by the source owner>"
WHY = {
    "stale_context": "The cited description is older than the expected source, or changed.",
    "vague_context": "The cited description wasn't enough to answer.",
    "unsupported_claim": "The answer stated something the description doesn't support.",
    # recommendation 1.10: the in-scope source the answer should have read
    "out_of_scope_source": "The answer read a source outside this scope instead of this one.",
}
REVIEW = (("review", "The source owner writes the description; nothing here is applied."),)


def current_comment(ctx: LeverContext, table_name: str) -> str | None:
    """The asset's comment as Unity Catalog holds it, or None when it has none or can't be read."""
    if ctx.metadata is None:
        return None
    try:
        meta = ctx.metadata.table(table_name)
    except Exception:  # noqa: BLE001 -- unreadable is "no current comment": add_comment
        return None
    comment = meta.comment if meta is not None else None
    return comment if isinstance(comment, str) and comment.strip() else None


def build(d: Diagnosis, ctx: LeverContext) -> Artifact | None:
    """The comment for a table, metric view or column target; None for any other target."""
    kind, name = kind_name(d)
    if kind in ("table", "metric_view"):
        table, column = parts(name, 3), None
    elif kind == "column":
        full = parts(name, 4)
        table, column = (full[:3], full[3]) if full else (None, None)
    else:
        return None
    if table is None:
        return None
    table_sql, ids = sql_name(table)
    # A column's own comment isn't in MetadataReader (TableMeta holds the table's): unread, so add.
    current = current_comment(ctx, ".".join(table)) if column is None else None
    proposed = f"{current}\n\n{EXTENSION}" if current is not None else EXTENSION
    if current is not None:
        how = "Extend the existing comment; never replace it silently."
    elif column is None:
        how = "The table has no comment yet: this adds one."
    else:  # a column's own comment can't be read (A-34): applied as written, it would replace one
        how = KEEP_EXISTING_TEXT[1]
    head = f"-- {WHY.get(d.category, WHY['vague_context'])}\n-- {how}\n"
    if column is None:
        lead = f"COMMENT ON TABLE {table_sql} IS "
    else:
        column_sql, column_ids = sql_name([column])
        ids = (*ids, *column_ids)
        lead = f"ALTER TABLE {table_sql} ALTER COLUMN {column_sql} COMMENT "
    content = head + lead + sql_string(proposed) + ";\n"
    spans: tuple[tuple[int, int], ...] = ()
    if current is not None:  # the literal's escaped form of the current text, just after its opening quote
        start = len(head) + len(lead) + 1
        spans = ((start, start + len(sql_string(current)) - 2),)
    prerequisites = REVIEW if column is None else (*REVIEW, KEEP_EXISTING_TEXT)
    return Artifact(
        lever="comment",
        action="extend_comment" if current is not None else "add_comment",
        content=content,
        identifiers=tuple(dict.fromkeys(ids)),
        current_text=current,
        prerequisites=prerequisites,
        reach="asset",
        current_spans=spans,
    )


def diff_item(artifact: Artifact, final_text: str, ref: str | None) -> tuple[str, str | None, str]:
    """The ``comment_diff`` evidence item of the text that ships: the current text and the comment
    ``final_text`` sets (its last statement's). Raises ValueError when ``final_text`` sets none."""
    stmts = sqlcheck.statements(final_text)
    found = [p for p in (parse(s) for s in stmts) if p is not None]
    if not found or len(found) != len(stmts):
        raise ValueError("final_text: not a comment statement")
    proposed = found[-1][2]
    return "comment_diff", ref, json.dumps({"current": artifact.current_text, "proposed": proposed},
                                           ensure_ascii=False)


# --- the check ---------------------------------------------------------------------------------


def _name(tokens: list[sqlcheck.Token], i: int, most: int) -> int | None:
    """The index after a dotted name of 1 to ``most`` parts starting at ``i``, or None."""
    count = 0
    while True:
        if i >= len(tokens) or tokens[i].kind not in ("word", "ident"):
            return None
        i, count = i + 1, count + 1
        if i < len(tokens) and tokens[i].kind == "punct" and tokens[i].text == ".":
            if count == most:
                return None
            i += 1
            continue
        return i


def _words(tokens: list[sqlcheck.Token], i: int, *words: str) -> int | None:
    for w in words:
        if i >= len(tokens) or tokens[i].kind != "word" or tokens[i].value != w:
            return None
        i += 1
    return i


def _parts(tokens: list[sqlcheck.Token], start: int, end: int) -> tuple[str, ...]:
    """The name parts between ``start`` and ``end`` as Unity Catalog compares them: a word as
    written, a back-quoted part unquoted, each case-folded."""
    return tuple((t.value if t.kind == "ident" else t.text).casefold()
                 for t in tokens[start:end] if t.kind in ("word", "ident"))


def parse(tokens: list[sqlcheck.Token]) -> tuple[tuple[str, ...], str | None, str] | None:
    """(the table's name parts, the column or None, the comment it sets) of a statement that is
    exactly COMMENT ON TABLE <t> IS '…' or ALTER TABLE <t> ALTER COLUMN <c> COMMENT '…'; else None."""
    column = None
    i = _words(tokens, 0, "COMMENT", "ON", "TABLE")
    if i is not None:
        j = _name(tokens, i, 3)
        table = _parts(tokens, i, j) if j is not None else ()
        i = _words(tokens, j, "IS") if j is not None else None
    else:
        i = _words(tokens, 0, "ALTER", "TABLE")
        j = _name(tokens, i, 3) if i is not None else None
        table = _parts(tokens, i, j) if j is not None else ()
        i = _words(tokens, j, "ALTER", "COLUMN") if j is not None else None
        k = _name(tokens, i, 1) if i is not None else None
        if k is not None:
            [column] = _parts(tokens, i, k)
        i = _words(tokens, k, "COMMENT") if k is not None else None
    if i is None or i != len(tokens) - 1 or tokens[i].kind != "string":
        return None
    return table, column, tokens[i].value


def comment_text(tokens: list[sqlcheck.Token]) -> str | None:
    """The comment a statement sets, when it is exactly one of the two comment forms; else None."""
    parsed = parse(tokens)
    return parsed[2] if parsed is not None else None


def target_parts(target: str | None) -> tuple[tuple[str, ...], str | None] | None:
    """The diagnosed target as (its table's name parts, its column or None), folded as Unity
    Catalog compares names; None for any target a comment can't be on."""
    if not isinstance(target, str):
        return None
    kind, _, name = target.partition(":")
    if kind in ("table", "metric_view"):
        full = parts(name, 3)
        return (tuple(p.casefold() for p in full), None) if full else None
    if kind == "column":
        full = parts(name, 4)
        return (tuple(p.casefold() for p in full[:3]), full[3].casefold()) if full else None
    return None


def valid(text: str, current_text: str | None = None, target: str | None = None) -> bool:
    """Every statement is a comment statement on exactly the diagnosed ``target``, at least one, and
    each keeps ``current_text`` whole at the start of the text it sets. With no target a comment
    can be checked against, nothing is valid (fail closed)."""
    bound = target_parts(target)
    if bound is None:
        return False
    try:
        stmts = sqlcheck.statements(text)
    except sqlcheck.SqlParseError:
        return False
    if not stmts:
        return False
    for tokens in stmts:
        parsed = parse(tokens)
        if parsed is None or (parsed[0], parsed[1]) != bound:
            return False
        if current_text is not None and not parsed[2].startswith(current_text):
            return False
    return True
