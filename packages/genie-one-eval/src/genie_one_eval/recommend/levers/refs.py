"""The small pieces every lever shares: a diagnosis's target as (kind, name), and Unity Catalog
names written into SQL."""

from __future__ import annotations

import re

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.recommend.templates import target_ref

_PLAIN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
PLACEHOLDER_PRINCIPAL = "<evaluation-identity>"


def kind_name(d: Diagnosis) -> tuple[str, str]:
    """("table", "main.sales.orders"), ("page", "<id>"), or ("question", "<question id>")."""
    kind, _, name = target_ref(d).partition(":")
    return kind, name


def parts(name: str, count: int) -> list[str] | None:
    """The dotted parts of a name, when it has exactly ``count`` non-empty ones."""
    out = name.split(".")
    return out if len(out) == count and all(out) else None


def sql_name(name_parts: list[str]) -> tuple[str, tuple[str, ...]]:
    """(the name as SQL, the identifiers it copies). A plain name is written as is and is its own
    identifier; any other part is back-quoted (a back-quote doubled), and each part is one."""
    if all(_PLAIN.fullmatch(p) for p in name_parts):
        return ".".join(name_parts), (".".join(name_parts),)
    quoted = ".".join(p if _PLAIN.fullmatch(p) else "`" + p.replace("`", "``") + "`" for p in name_parts)
    return quoted, tuple(dict.fromkeys(name_parts))


def quoted_principal(principal: str | None) -> tuple[str, tuple[str, ...]]:
    """The evaluation identity as a back-quoted principal, or the placeholder when it isn't known."""
    if not isinstance(principal, str) or not principal.strip():
        return f"`{PLACEHOLDER_PRINCIPAL}`", ()
    return "`" + principal.replace("`", "``") + "`", (principal,)


def sql_string(text: str) -> str:
    """A SQL string literal holding ``text`` exactly (backslash and quote escaped, as the engine's
    tokenizer reads them back)."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"
