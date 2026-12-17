"""Diagnosis, schema_version 1 (contract package/diagnosis.yaml@1).

One per missed, evaluable question per run, stored as a row of ``diagnoses``
(``secondary`` -> ``secondary_json`` as ``{schema_version: 1, items}``). A question
no rule places gets no Diagnosis: it is not evaluable, with the reason.

``confidence`` is the tier that decided the step (exact or ai). The Likely and
Possible labels live on the Recommendation.
"""

from __future__ import annotations

import json
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, PrivateAttr

# The value lists are the contract's; tests/unit/test_wi_m2_28_shapes.py compares them with it.
Category = Literal[
    "hidden_from_identity",
    "missing_context",
    "uncertified_source",  # diagnosis 1.26: a cited source less certified than an expected one
    "stale_context",
    "conflicting_definitions",
    "vague_context",
    "wrong_agent",
    "wrong_query_in_agent",
    "benchmark_fix",
    "unsupported_claim",
    "out_of_scope_agent",  # diagnosis 1.19
    "out_of_scope_source",
    "too_much_access",  # diagnosis 1.24: a persona's answer used an asset outside its scope
    "ambiguous_repeatable",  # diagnosis 1.22
]
OwnerRole = Literal[
    "curator",
    "metric_view_author",
    "domain_curator",
    "source_owner",
    "platform_admin",
    "agent_author",
    "question_set_author",
    "admin",
]
REF_KINDS = ("table", "column", "metric_view", "page", "agent", "domain", "question", "view", "dashboard")  # diagnosis 1.19: the last two
Ref = Annotated[str, Field(pattern=rf"^({'|'.join(REF_KINDS)}):.+$")]  # "<kind>:<ref>"


def json_column(name: str, text: str | None) -> dict:
    """A JSON column's document; any schema_version but 1 is an error naming the column."""
    doc = json.loads(text) if text else {"schema_version": 1}
    if doc.get("schema_version") != 1:
        raise ValueError(f"{name}.schema_version: must be 1, got {doc.get('schema_version')!r}")
    return doc


class SecondaryFinding(BaseModel):
    model_config = ConfigDict(extra="forbid")

    step: int = Field(ge=1, le=6)
    category: str
    check_id: str
    repeat: int = Field(ge=0)


class Diagnosis(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = 1
    run_id: str
    question_id: str
    step: int = Field(ge=1, le=6)
    category: Category
    owner_role: OwnerRole
    asset_ref: Ref | None
    reason: str = Field(min_length=1)
    confidence: Literal["exact", "ai"]
    provisional: bool  # always true
    inconsistent: bool
    secondary: list[SecondaryFinding]
    # uc 1.41: whose asks this diagnosis reads. A row-only key, not a field of the document (package/diagnosis.yaml
    # and the api mirror don't carry it), so it's a private attribute: set with as_persona, read with persona.
    _persona: str = PrivateAttr(default="base")

    @property
    def persona(self) -> str:
        return self._persona

    def as_persona(self, persona: str | None) -> "Diagnosis":
        """A copy of this diagnosis for ``persona`` (None is base)."""
        copy = self.model_copy()
        copy._persona = persona or "base"
        return copy

    def to_json(self) -> str:
        return self.model_dump_json()

    @classmethod
    def from_json(cls, text: str | bytes) -> "Diagnosis":
        return cls.model_validate_json(text)

    def to_row(self) -> dict:
        """The ``diagnoses`` row (uc/genie_one_eval.yaml)."""
        row = self.model_dump(mode="json", exclude={"schema_version", "secondary"})
        row["persona"] = self.persona or "base"  # uc 1.41: written explicitly; a legacy null reads as base too
        row["secondary_json"] = json.dumps(
            {"schema_version": 1, "items": [s.model_dump(mode="json") for s in self.secondary]}, sort_keys=True
        )
        return row

    @classmethod
    def from_row(cls, row: dict) -> "Diagnosis":
        fields = {k: v for k, v in row.items() if k not in ("secondary_json", "persona")}
        secondary = json_column("secondary_json", row.get("secondary_json")).get("items", [])
        return cls.model_validate({**fields, "secondary": secondary}).as_persona(row.get("persona"))
