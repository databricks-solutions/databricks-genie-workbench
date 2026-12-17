"""Shared FastAPI path-parameter validators for routers."""

from __future__ import annotations

import re
import unicodedata
from typing import Annotated

from fastapi import Path
from pydantic import AfterValidator

# run_id is always uuid4 — enforce strictly
RUN_ID_PATTERN = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"

RunId = Annotated[str, Path(pattern=RUN_ID_PATTERN)]

# Genie One Eval: a question set's question id, and a recommendation's SHA-256 id
QUESTION_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$"
QuestionId = Annotated[str, Path(pattern=QUESTION_ID_PATTERN)]
RECOMMENDATION_ID_PATTERN = r"^[0-9a-f]{64}$"
RecommendationId = Annotated[str, Path(pattern=RECOMMENDATION_ID_PATTERN)]

# Genie One Eval (api 1.15). A scope slug: question_set.yaml's scope pattern, and the
# contract's `not` rule keeps a dataset's __v<sha8> and a benchmark dataset's __b<N>
# suffix out; a JSON Schema `not` has no FastAPI form, so it's a validator here.
SCOPE_ID_PATTERN = r"^[a-z0-9][a-z0-9_-]{0,63}$"
SCOPE_ID_NOT_PATTERN = r"[_-]{2}(v[0-9a-f]{8}|b[0-9]+$)"
_SCOPE_ID_NOT = re.compile(SCOPE_ID_NOT_PATTERN)
RESERVED_SCOPE_ID = "assets"  # GET /scopes/assets, declared before /scopes/{scope_id}
RESERVED_PERSONA_ID = "base"  # the evaluation identity's own role
PERSONA_ID_PATTERN = r"^[a-z0-9][a-z0-9_-]{0,63}$"
PATTERN_ID_PATTERN = r"^[a-z0-9_.]{1,200}:(aggregation|lookup|comparison|time_filter|top_n)$"


def scope_id_without_version_suffix(value: str) -> str:
    """The contract's ``not`` rule on a scope_id, in a path or a body."""
    if _SCOPE_ID_NOT.search(value):
        raise ValueError("scope_id must not carry a dataset (__v<sha8>) or benchmark (__b<N>) suffix")
    return value


def _path_scope_id(value: str) -> str:
    if value == RESERVED_SCOPE_ID:
        raise ValueError(f"scope_id {RESERVED_SCOPE_ID} is reserved")
    return scope_id_without_version_suffix(value)


def _path_persona_id(value: str) -> str:
    if value == RESERVED_PERSONA_ID:
        raise ValueError(f"persona_id {RESERVED_PERSONA_ID} is reserved")
    return value


# (AC-06 of requirements-f098.md): persona text is user text. A role group is
# printed into SQL a person runs, so it's held to a plain name; a name and a description
# carry nothing unprintable. Checked as validators; api 1.17 states the allow-lists in
# PersonaUpsertRequest's schema (the *_SCHEMA constants below).
ROLE_GROUP_PATTERN = r"[A-Za-z0-9][A-Za-z0-9 ._-]{0,127}"
_ROLE_GROUP = re.compile(ROLE_GROUP_PATTERN)
PERSONA_NAME_LENGTH = 100
PERSONA_DESCRIPTION_LENGTH = 2000
# unprintable is every Unicode category C character (Cc control, Cf format
# such as bidi overrides and zero-width joiners, Cs surrogate, Co private use, Cn
# unassigned), not only ASCII's; a description's one allowance is tab and newline.
DESCRIPTION_ALLOWED = frozenset("\t\n")


def _unprintable(value: str, allowed: frozenset[str] = frozenset()) -> bool:
    return any(unicodedata.category(ch).startswith("C") and ch not in allowed for ch in value)


def checked_role_group(value: str) -> str:
    if not _ROLE_GROUP.fullmatch(value):
        raise ValueError("role_group: letters, digits, space, '.', '_' or '-', starting with a "
                         "letter or digit, at most 128 characters")
    return value


def checked_persona_name(value: str) -> str:
    if not value or len(value) > PERSONA_NAME_LENGTH or _unprintable(value):
        raise ValueError(f"name: 1 to {PERSONA_NAME_LENGTH} characters, no control characters")
    return value


def checked_persona_description(value: str | None) -> str | None:
    if value is not None and (len(value) > PERSONA_DESCRIPTION_LENGTH
                              or _unprintable(value, DESCRIPTION_ALLOWED)):
        raise ValueError(f"description: at most {PERSONA_DESCRIPTION_LENGTH} characters, no "
                         "control characters but tab and newline")
    return value


# api 1.17's PersonaUpsertRequest bounds, schema only: the validators above stay the check, so
# a 422 keeps their messages. The patterns name ASCII controls only; the validators also refuse
# every other category C character, which the contract's descriptions state.
PERSONA_NAME_SCHEMA = {"maxLength": PERSONA_NAME_LENGTH,
                       "pattern": rf"^[^\x00-\x1F\x7F]{{1,{PERSONA_NAME_LENGTH}}}$"}
ROLE_GROUP_SCHEMA = {"maxLength": 128, "pattern": f"^{ROLE_GROUP_PATTERN}$"}
PERSONA_DESCRIPTION_SCHEMA = {"maxLength": PERSONA_DESCRIPTION_LENGTH,
                              "pattern": r"^[^\x00-\x08\x0B-\x1F\x7F]*$"}


ScopeId = Annotated[str, Path(pattern=SCOPE_ID_PATTERN), AfterValidator(_path_scope_id)]
PersonaId = Annotated[str, Path(pattern=PERSONA_ID_PATTERN), AfterValidator(_path_persona_id)]
PatternId = Annotated[str, Path(pattern=PATTERN_ID_PATTERN)]
GenerateRunId = Annotated[str, Path(pattern=RUN_ID_PATTERN)]
OwnerEntryId = Annotated[str, Path(pattern=RUN_ID_PATTERN)]  # api 1.70: scope_owner_entries.entry_id, a uuid4
BenchmarkVersion = Annotated[int, Path(ge=1)]

# space_id is a Databricks Genie Agent ID — alphanumeric + hyphens/underscores
SpaceId = Annotated[
    str,
    Path(pattern=r"^[0-9a-zA-Z_-]{1,128}$"),
]
