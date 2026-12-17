"""E-54's scope (the human's ruling F): the pattern a statement's text matches when it is one
statement whose target is in the engine's own schema, such as prepare's ADD COLUMNS. A Java regex for Databricks SQL
RLIKE; Python's re reads these constructs the same way, so it's tested offline. Anything else, a second statement, a
RENAME anywhere (a comment can split RENAME from TO), or a leading comment, doesn't match, so E-54 counts it."""
import re


def _name(name: str) -> str:
    return f"(`{re.escape(name)}`|{re.escape(name)})"


def engine_target(catalog: str, schema: str) -> str:
    return (r"(?is)^(?!.*\bRENAME\b)\s*(ALTER\s+(TABLE|VIEW)|COMMENT\s+ON\s+(TABLE|VIEW|COLUMN))\s+"
            + _name(catalog) + r"\." + _name(schema) + r"\.[^;]*;?\s*$")
