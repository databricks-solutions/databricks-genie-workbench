"""The too-much-access lever (ADR-116 section 5.5 row, ADR-120 section 2.2; FX-1 step 2).

A persona's answer used an asset its scope or expectations say it shouldn't see (persona_outcome's ``access_leak``).
The fix is a drafted ``REVOKE SELECT ON TABLE <asset> FROM <the persona's asking group>`` for the asset's owner to apply.
The app never runs it: ADR-119 excludes REVOKE from the person's grants, and the app's service principal never grants or
revokes. So this lever writes text and names identifiers, and ``valid`` checks the text is only that shape.

Destination ``asset_owner`` (gated, never AI-drafted). A persona with no asset the answer used gets a confirmation that
names no asset, never a guessed one. The module is ``revoke_sql``, not ``revoke``: the levers guard reads that name as a
write verb (the write-call guard names ``grant`` and ``revoke`` in every form).
"""

from __future__ import annotations

from collections.abc import Sequence

from genie_one_eval import sqlcheck
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.recommend.artifact import Artifact, LeverContext
from genie_one_eval.recommend.levers import access, grant_sql
from genie_one_eval.recommend.levers.comment import _name, _words
from genie_one_eval.recommend.levers.refs import kind_name

LEVER = "access_removal"  # the catalogue's lever (package/fix_catalogue.yaml)
PRIVILEGE = "SELECT"
REVIEW = (("review", "The asset's owner applies this REVOKE, or decides the persona should keep the access; the app "
                     "never runs it."),)
REACH = (("reach", "The revoke stops the persona reading this one asset."),)


def build(d: Diagnosis | Sequence[Diagnosis], ctx: LeverContext) -> Artifact:
    """The REVOKE artifact for a too-much-access group (members[0] the primary); one REVOKE per distinct persona group."""
    members = (d,) if isinstance(d, Diagnosis) else tuple(d)
    kind, name = kind_name(members[0])
    table = access._table(kind, name)
    if table is None:
        content = "-- The persona's answer used an asset outside its scope. Name that asset, then revoke the access.\n"
        return Artifact(lever=LEVER, action="revoke_access", content=content, prerequisites=REVIEW, reach="asset")
    statements, ids, principal_ids = [], [], []
    for principal_sql, p_ids in access.distinct_principals(members, ctx):
        made = grant_sql.statement("REVOKE", PRIVILEGE, table, principal_sql)
        statements.append(made[0])
        ids += list(made[1])
        principal_ids += list(p_ids)
    content = ("-- The persona's answer used this asset outside its scope. Its owner revokes the access; the app never "
               "runs this.\n") + "".join(f"{s}\n" for s in statements)
    return Artifact(lever=LEVER, action="revoke_access", content=content,
                    identifiers=tuple(dict.fromkeys((*ids, *principal_ids))), prerequisites=(*REVIEW, *REACH),
                    reach="asset")


def revoke_parts(tokens: list[sqlcheck.Token]) -> bool:
    """True when a statement is exactly REVOKE SELECT ON TABLE <name> FROM <principal>."""
    i = _words(tokens, 0, "REVOKE", PRIVILEGE, "ON", "TABLE")
    i = _name(tokens, i, 3) if i is not None else None
    i = _words(tokens, i, "FROM") if i is not None else None
    return i is not None and i == len(tokens) - 1 and tokens[i].kind in ("ident", "word")


def valid(text: str) -> bool:
    """One or more REVOKEs in the shape above, or only SQL comments."""
    try:
        stmts = sqlcheck.statements(text)
    except sqlcheck.SqlParseError:
        return False
    if not stmts:
        return bool(text.strip())
    return all(revoke_parts(s) for s in stmts)
