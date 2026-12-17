"""The one GRANT and REVOKE generator (ADR-120 step 2): the statements a person runs and a lever drafts.

ADR-119's "Run these grants as me" step runs the statements this module writes, and the access lever (``levers/access``)
and the too-much-access lever (``levers/revoke``) draft them. One generator, so the GRANT a lever drafts and the GRANT a
person runs are the same text. Nothing here runs a statement or touches a workspace: it writes SQL text and names the
identifiers the gate compares whole (recommendation 1.2).

Unity Catalog names are written the way ``levers/refs.sql_name`` writes them. A principal is a back-quoted group or
user name; its placeholder is named where the principal isn't known, never a guess.
"""

from __future__ import annotations

from genie_one_eval.recommend.levers.refs import sql_name

# privilege -> (securable keyword, how many leading parts of a table's name it is on)
SECURABLE = {"USE CATALOG": ("CATALOG", 1), "USE SCHEMA": ("SCHEMA", 2), "SELECT": ("TABLE", 3)}
REACH = {"CATALOG": "The grant opens the catalog to the identity, not its tables.",
         "SCHEMA": "The grant opens the schema to the identity, not its tables.",
         "TABLE": "The grant lets the identity read this one asset."}
ASKING_GROUP = "<asking-group>"  # a persona whose asking group isn't known: never <evaluation-identity>
EVALUATION_IDENTITY = "<evaluation-identity>"  # the base identity's placeholder (unchanged)


def principal(name: str | None, placeholder: str) -> tuple[str, tuple[str, ...]]:
    """(the principal as a back-quoted SQL name, the identifiers it copies). ``placeholder`` when no name is known."""
    if not isinstance(name, str) or not name.strip():
        return f"`{placeholder}`", ()
    return "`" + name.replace("`", "``") + "`", (name,)


def statement(verb: str, privilege: str, table: list[str], principal_sql: str) -> tuple[str, tuple[str, ...]] | None:
    """(``GRANT``/``REVOKE`` statement, the table identifiers it copies), or None when the privilege isn't one the
    generator writes or the table name isn't the privilege's depth. ``principal_sql`` is ``principal()``'s first part."""
    if verb not in ("GRANT", "REVOKE"):
        raise ValueError("verb: GRANT or REVOKE")
    key = " ".join(privilege.split()).upper()
    if key not in SECURABLE:
        return None
    securable, depth = SECURABLE[key]
    if len(table) < depth:
        return None
    target, ids = sql_name(table[:depth])
    word = "TO" if verb == "GRANT" else "FROM"
    return f"{verb} {key} ON {securable} {target} {word} {principal_sql};", ids
