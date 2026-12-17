"""The access lever (ADR-120 step 2): for Hidden from this identity, to the platform admin.

``GRANT <the exact missing privilege> ON <securable> <name> TO <principal>``, where the securable is the one the
privilege is held on (``USE CATALOG`` on the catalog, ``USE SCHEMA`` on the schema, ``SELECT`` on the table), and the
statement is written by the one generator ``levers/grant_sql`` (shared with ADR-119's "Run these grants as me").

The principal is the persona's asking group: each grouped diagnosis names its own persona's group, and
one GRANT per distinct group, so a persona's access fix never names ``<evaluation-identity>``. The base identity keeps
``ctx.eval_principal`` (or its placeholder when it isn't known). A persona with no group known gets ``<asking-group>``.

When the privilege isn't known (or isn't one of those three, or the target isn't a table, metric view or column), the
action is ``confirm_intent``, naming the principals. The owner role stays the diagnosis's (``platform_admin``); the
reach says what the grant opens.
"""

from __future__ import annotations

from collections.abc import Sequence

from genie_one_eval import sqlcheck
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.recommend.artifact import Artifact, LeverContext
from genie_one_eval.recommend.levers import grant_sql
from genie_one_eval.recommend.levers.comment import _name, _words
from genie_one_eval.recommend.levers.refs import kind_name, parts, quoted_principal

CONFIRM = (("access", "Confirm the evaluation identity should see this asset."),)
BASE = "base"


def _table(kind: str, name: str) -> list[str] | None:
    if kind in ("table", "metric_view"):
        return parts(name, 3)
    if kind == "column":
        full = parts(name, 4)
        return full[:3] if full else None
    return None


def principal_of(d: Diagnosis, ctx: LeverContext) -> tuple[str, tuple[str, ...]]:
    """(the principal as a back-quoted SQL name, the identifiers it copies) for one diagnosis: its persona's asking
    group, or the base identity's evaluation principal."""
    if d.persona == BASE:
        return quoted_principal(ctx.eval_principal)
    return grant_sql.principal((ctx.asking_groups or {}).get(d.persona), grant_sql.ASKING_GROUP)


def distinct_principals(members: Sequence[Diagnosis], ctx: LeverContext) -> list[tuple[str, tuple[str, ...]]]:
    """One (principal SQL, identifiers) per distinct principal, in member order."""
    seen: dict[str, tuple[str, ...]] = {}
    for m in members:
        principal_sql, ids = principal_of(m, ctx)
        seen.setdefault(principal_sql, ids)
    return list(seen.items())


def build(d, missing_privilege: str | None, ctx: LeverContext) -> Artifact:
    """The access artifact for one diagnosis, or for a group of them (``d`` a sequence, members[0] the primary)."""
    members = (d,) if isinstance(d, Diagnosis) else tuple(d)
    first = members[0]
    kind, name = kind_name(first)
    table = _table(kind, name)
    privilege = " ".join(missing_privilege.split()).upper() if isinstance(missing_privilege, str) else None
    principals = distinct_principals(members, ctx)
    principal_ids = tuple(i for _, ids in principals for i in ids)
    if table is not None and privilege in grant_sql.SECURABLE:
        securable = grant_sql.SECURABLE[privilege][0]
        statements, ids = [], []
        for principal_sql, _ in principals:
            made = grant_sql.statement("GRANT", privilege, table, principal_sql)
            statements.append(made[0])
            ids += list(made[1])
        content = "-- Grant access, or confirm it's intentional.\n" + "".join(f"{s}\n" for s in statements)
        return Artifact(lever="access", action="grant_access", content=content,
                        identifiers=tuple(dict.fromkeys((*ids, *principal_ids))),
                        prerequisites=(*CONFIRM, ("reach", grant_sql.REACH[securable])), reach="asset")
    if kind == "page":
        what, ids = f"Page {name}", (name,)
    elif kind == "question":
        what, ids = f"what question {name} needed", ()
    else:
        what, ids = name, (name,)
    who = ", ".join(principal_sql for principal_sql, _ in principals)
    subject = "the evaluation identity" if all(m.persona == BASE for m in members) else "the asking group"
    content = f"-- Confirm it's intentional that {subject} {who} can't see {what}, or grant access.\n"
    return Artifact(lever="access", action="confirm_intent", content=content,
                    identifiers=tuple(dict.fromkeys((*ids, *principal_ids))), prerequisites=CONFIRM, reach="asset")


def grant_parts(tokens: list[sqlcheck.Token]) -> tuple[str, str] | None:
    """(privilege, securable) when a statement is exactly GRANT <privilege> ON <securable> <name>
    TO <principal> with the privilege on its own securable; else None."""
    for privilege, (securable, depth) in grant_sql.SECURABLE.items():
        i = _words(tokens, 0, "GRANT", *privilege.split(), "ON", securable)
        i = _name(tokens, i, depth) if i is not None else None
        i = _words(tokens, i, "TO") if i is not None else None
        if i is not None and i == len(tokens) - 1 and tokens[i].kind in ("ident", "word"):
            return privilege, securable
    return None


def valid(text: str) -> bool:
    """One or more GRANTs in the shape above, or only SQL comments (a confirmation)."""
    try:
        stmts = sqlcheck.statements(text)
    except sqlcheck.SqlParseError:
        return False
    if not stmts:
        return bool(text.strip())
    return all(grant_parts(s) is not None for s in stmts)
