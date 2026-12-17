"""The domain lever (A-26): a plan that puts an asset in a domain.

For a ``missing_context`` diagnosis on a table or metric view that no domain tag names. Domains
are tags whose key is the domain's ``tag_key`` (a key the Domains API lists, or any key when it
gives no names); ``Parent/Child`` keys are sub-domains. Only rows of the asset's own catalog and
schema are read (R-29 wrong owner).

- Another table in the schema carries a domain tag: ``assign_domain``, naming the asset and that
  tag's key and value (the most used one; a tie goes to the first in sort order).
- None does: ``create_subdomain``, ``create sub-domain <Parent>/<schema>`` with the asset (no
  parent is known in scope, so it is a placeholder for the curator).
- The domain's name and description are the Domains API's when the names reader gives them,
  else the tag name. They are content, never ``identifiers`` (F-049 r2): only
  identifier-shaped values (the asset's name, the tag key and value, each one token) are listed,
  so the gate checks the copied prose like any text.
- F-049 r2: a draft fills only the plan's ``**Why:**`` field (``Artifact.prose``); the asset,
  domain, tag key and value, and the sub-domain's parent and child stay the template's, and the
  selected domain and tag are ``Artifact.selected``, never read back from text.

``build`` returns None when the lever isn't offered (another target, an asset already in a
domain, ``table_tags`` unreadable, or no reader): the diagnosis keeps its page lever.
"""

from __future__ import annotations

import re
from collections import Counter

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.recommend.artifact import Artifact, LeverContext
from genie_one_eval.recommend.levers.page import valid_prose
from genie_one_eval.recommend.levers.refs import kind_name, parts

PARENT = "<Parent>"
NO_VALUE = "(no value)"
WHY_IT_BELONGS = "<why the asset belongs here: for the curator>"
REVIEW = (("review", "A domain curator sets the tag; nothing here is applied."),)
# An identifier's shape here: one token of a Unity Catalog name or a tag key, no whitespace (the
# broadest of the gate's IDENTIFIER_SHAPES). Anything else the plan copies is content.
_IDENTIFIER = re.compile(r"[A-Za-z0-9_./-]+")


def _identifiers(*values: str) -> tuple[str, ...]:
    return tuple(dict.fromkeys(v for v in values if v and _IDENTIFIER.fullmatch(v)))


def _fold(value) -> str | None:
    return value.casefold() if isinstance(value, str) else None


def _tags(rows: list[dict], catalog: str, schema: str) -> list[tuple[str, str, str]]:
    """(table, tag key, tag value) of the rows naming the asset's catalog and schema."""
    out = []
    for r in rows:
        if not isinstance(r, dict):
            continue
        key, value, table = r.get("tag_name"), r.get("tag_value"), r.get("table_name")
        if (_fold(r.get("catalog_name")) != catalog.casefold() or _fold(r.get("schema_name")) != schema.casefold()
                or not isinstance(table, str) or not isinstance(key, str) or not key.strip()):
            continue
        out.append((table, key, value if isinstance(value, str) else ""))
    return out


def build(d: Diagnosis, ctx: LeverContext) -> Artifact | None:
    kind, name = kind_name(d)
    if d.category != "missing_context" or kind not in ("table", "metric_view") or ctx.domains is None:
        return None
    full = parts(name, 3)
    if full is None:
        return None
    catalog, schema, table = full
    try:
        rows = ctx.domains.table_tags()
    except (PermissionError, OSError):  # refused, failed or incomplete (R-29): keep the page lever
        return None
    if not isinstance(rows, list):
        return None
    names = ctx.domains.domain_names()
    tags = _tags(rows, catalog, schema)
    domain_keys = (lambda k: k in names) if names else (lambda k: True)
    if any(t.casefold() == table.casefold() and domain_keys(k) for t, k, _ in tags):
        return None  # already in a domain: the page lever
    counts = Counter((k, v) for t, k, v in tags if t.casefold() != table.casefold() and domain_keys(k))
    if counts:
        (key, value), _ = min(counts.items(), key=lambda kv: (-kv[1], kv[0]))
        return _assign(name, key, value, names.get(key))
    return _create(name, schema)


def _assign(asset: str, key: str, value: str, named: tuple[str, str | None] | None) -> Artifact:
    display, description = named if named is not None else (key, None)
    about = f"{description}\n\n" if description else ""
    content = (f"# Assign to a domain\n\n**Domain:** {display}\n\n{about}"
               "| Asset | Tag key | Tag value |\n|---|---|---|\n"
               f"| {asset} | {key} | {value or NO_VALUE} |\n\n"
               f"**Why:** {WHY_IT_BELONGS}\n\n"
               "Set the domain's tag on the asset.\n")
    return Artifact(lever="domain", action="assign_domain", content=content,
                    identifiers=_identifiers(asset, key, value), prerequisites=REVIEW, reach="domain",
                    prose=WHY_IT_BELONGS, selected=(("domain", display), ("tag_key", key), ("tag_value", value)))


def _create(asset: str, schema: str) -> Artifact:
    content = (f"# Create a sub-domain\n\ncreate sub-domain {PARENT}/{schema}\n\n"
               f"No domain in this schema fits. Choose the parent domain, then add:\n\n"
               f"| Asset |\n|---|\n| {asset} |\n\n"
               f"**Why:** {WHY_IT_BELONGS}\n")
    return Artifact(lever="domain", action="create_subdomain", content=content,
                    identifiers=_identifiers(asset, schema), prerequisites=REVIEW, reach="domain",
                    prose=WHY_IT_BELONGS, selected=(("parent", PARENT), ("child", schema)))


def valid(text: str) -> bool:
    """A domain draft is the prose of the plan's ``**Why:**`` field (``page.valid_prose``), never a plan."""
    return valid_prose(text)
