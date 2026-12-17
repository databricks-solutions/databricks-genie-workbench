"""Recommendation, schema_version 1 (contract package/recommendation.yaml@1).

One per Diagnosis, stored as a row of ``recommendations``: ``evidence``,
``expected_effect`` and ``prerequisites`` go to their ``*_json`` columns. ``category``
isn't a column; it is kept in ``evidence_json.category`` and in the ID hash.

The label rule: construction fails, naming the field, unless
``confidence`` is Likely or Possible and ``verification_status`` is pending.
"""

from __future__ import annotations

import hashlib
import json
import typing
from dataclasses import dataclass
from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_serializer,
    model_validator,
)

from genie_one_eval.contracts.diagnosis import Category, OwnerRole, Ref, json_column
from genie_one_eval.contracts.fix_catalogue import LEVERS as CATALOGUE_LEVERS

Lever = Literal["comment", "page", "domain", "access", "auto_optimize_seeds", "benchmark_fix", "access_removal",
                "gso_handoff", "repeatability_note"]
Action = Literal[
    "extend_comment",
    "add_comment",
    "create_page",
    "update_page",
    "consolidate_pages",
    "point_to_certified",  # P0 (uncertified_source): the Page names the certified source; a template, never drafted
    "assign_domain",
    "create_subdomain",
    "grant_access",
    "confirm_intent",
    "seed_benchmark",
    "fix_reference",
    "revoke_access",  # FX-1 (ADR-120 step 2): a drafted REVOKE for the asset's owner; the app never runs it
    "update_instruction_section",  # FX-2 (ADR-120 step 3): GSO lever 5, the agent's instructions; never started by the app
    "review_repeatability",  # FX-2 (ADR-120 step 5): the note for the agent's author; the app changes nothing
]
# lever -> (media type, file extension, actions), as the contract's levers list.
LEVERS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "comment": ("application/sql", "sql", ("extend_comment", "add_comment")),
    "page": ("text/markdown", "md", ("create_page", "update_page", "consolidate_pages", "point_to_certified")),
    "domain": ("text/markdown", "md", ("assign_domain", "create_subdomain")),
    "access": ("application/sql", "sql", ("grant_access", "confirm_intent")),
    "auto_optimize_seeds": ("application/json", "json", ("seed_benchmark",)),
    "benchmark_fix": ("text/markdown", "md", ("fix_reference",)),
    "access_removal": ("application/sql", "sql", ("revoke_access",)),
    "gso_handoff": ("application/json", "json", ("update_instruction_section",)),
    "repeatability_note": ("text/markdown", "md", ("review_repeatability",)),
}
_JSON_COLUMNS = {"evidence": "evidence_json", "expected_effect": "expected_effect_json", "prerequisites": "prerequisites_json"}


# --- 1.3: destinations and the draft outcome -----------------------


@dataclass(frozen=True)
class Destination:
    """One of the contract's ``destinations``: whether its text is gated, whether it may be
    AI-drafted (``allowed`` or ``never``), and the owner roles it is ungated for (benchmark_owner)."""

    gated: bool
    drafted: Literal["allowed", "never"]
    owner_roles: tuple[str, ...] = ()


# lever -> destination, as the contract's levers[].destination (set by lever type, never in code). FX-1 (ADR-120
# step 1): read from the fix catalogue's built levers (package/fix_catalogue.yaml), the one source; a test holds the
# recommendation.yaml levers equal to these.
LEVER_DESTINATION: dict[str, str] = {lever.id: lever.destination for lever in CATALOGUE_LEVERS if lever.status == "built"}
# lever -> the owner role a recommendation of that lever goes to, as levers[].owner_role (F-049 r1
# The selected lever decides the emitted role, and the owner lookup follows it). From the catalogue too.
LEVER_OWNER_ROLE: dict[str, str] = {lever.id: lever.owner_role for lever in CATALOGUE_LEVERS if lever.status == "built"}
# The closed set of destinations; any other (or none) is gated.
DESTINATIONS: dict[str, Destination] = {
    "genie_context": Destination(gated=True, drafted="allowed"),
    "genie_one": Destination(gated=True, drafted="allowed"),
    "asset_owner": Destination(gated=True, drafted="never"),
    "benchmark_owner": Destination(gated=False, drafted="never", owner_roles=("question_set_author",)),
    "agent_author": Destination(gated=True, drafted="never"),  # 1.11
    "gso_gate": Destination(gated=True, drafted="never"),  # recommendation 1.12: GSO's handoff, shape only
}
DraftReason = Literal[
    "drafted", "no_llm_endpoint", "not_drafted_lever", "drafter_error", "drafter_timeout", "drafter_refused", "gate_refused"
]
DRAFT_REASONS: tuple[str, ...] = typing.get_args(DraftReason)


def recommendation_id(run_id: str, lever: str, target_ref: str, category: str) -> str:
    """Lowercase SHA-256 hex of ``<run_id>|<lever>|<target_ref>|<category>``, so a publish re-run
    overwrites by key."""
    return hashlib.sha256("|".join((run_id, lever, target_ref, category)).encode()).hexdigest()


class _Part(BaseModel):
    model_config = ConfigDict(extra="ignore")


class EvidenceItem(_Part):
    kind: str  # for example citation, expected_source, reference_sql, rows_diff, missing_privilege
    ref: str | None
    detail: str


class DraftOutcome(_Part):
    """``evidence.draft``: what happened to the AI draft. ``drafted``: proposed_content is the
    gated draft; ``template``: it is the template, and ``reason`` says why. ``prompt`` is
    ``<prompt_id>@<version>`` when a draft was attempted."""

    status: Literal["drafted", "template"]
    reason: DraftReason
    prompt: str | None = None


class Evidence(_Part):
    schema_version: Literal[1] = 1
    category: str
    step: int
    question_ids: list[str]
    items: list[EvidenceItem]
    draft: DraftOutcome | None = None  # absent on rows written before 1.1

    @model_serializer(mode="wrap")
    def _without_absent_draft(self, handler):
        # The schema's draft is an object when present, never null: a row with no draft keeps the
        # shape it had before 1.1.
        out = handler(self)
        if isinstance(out, dict) and out.get("draft") is None:
            out.pop("draft", None)
        return out


Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


class PredictionLink(BaseModel):
    """Internal only: an individual attempt, never a combined verdict or a raw answer."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    question_id: str = Field(min_length=1)
    repeat: int = Field(ge=1)
    check_id: Literal["rows_match", "citation_match"]
    grader_ref: str = Field(min_length=1)
    expectation_hash: Digest
    evidence_hash: Digest
    requirement_hash: Digest | None = Field(default=None, exclude_if=lambda value: value is None)

    @field_validator("requirement_hash")
    @classmethod
    def _digest_when_present(cls, value):
        if value is None:
            raise ValueError("prediction: omit an absent requirement hash")
        return value


class Prediction(BaseModel):
    """The pre-application promise (recommendation 1.15), not an authorization."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    schema_version: Literal[1]
    kind: Literal["agent_calculation", "required_citation"]
    binding: Digest
    links: list[PredictionLink] = Field(min_length=1)

    @field_validator("schema_version", mode="before")
    @classmethod
    def _integer_version(cls, value):
        if type(value) is not int:  # Literal[1] alone also accepts True
            raise ValueError("prediction: integer schema_version required")
        return value

    @field_validator("links")
    @classmethod
    def _by_attempt(cls, links):
        return sorted(links, key=lambda link: (link.question_id, link.repeat))

    @model_validator(mode="after")
    def _consistent(self) -> Prediction:
        citation = self.kind == "required_citation"
        if any((link.check_id == "citation_match") != citation or (link.requirement_hash is not None) != citation
               for link in self.links):
            raise ValueError("prediction: each link must describe the promised check")
        if len({(link.grader_ref, link.requirement_hash) for link in self.links}) != 1:
            raise ValueError("prediction: mixed graders or requirements")
        slots = {(link.question_id, link.repeat) for link in self.links}
        members = {(link.question_id, link.expectation_hash) for link in self.links}
        if len(slots) != len(self.links) or len(slots) != len(members) * max(link.repeat for link in self.links):
            raise ValueError("prediction: incomplete or conflicting attempts")
        return self


class ExpectedEffect(_Part):
    schema_version: Literal[1] = 1
    question_ids: list[str]
    prediction: Prediction | None = Field(default=None, exclude_if=lambda value: value is None)

    @field_validator("prediction", mode="wrap")
    @classmethod
    def _read_optional_prediction(cls, value, handler, info):
        # A newer or damaged optional observation must not suppress historical RT-1 membership.
        try:
            prediction = handler(value)
        except ValueError:
            return None
        if prediction and sorted({link.question_id for link in prediction.links}) != sorted(info.data.get("question_ids", [])):
            return None
        return prediction


class Prerequisite(_Part):
    kind: str
    text: str


class Prerequisites(_Part):
    schema_version: Literal[1] = 1
    items: list[Prerequisite]


class Recommendation(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = 1
    recommendation_id: str = Field(pattern=r"^[0-9a-f]{64}$")
    run_id: str
    theme_id: None = None  # themes are M4
    category: Category
    lever: Lever
    action: Action
    target_ref: Ref
    owner_role: OwnerRole
    owner_ref: str = Field(min_length=1)
    proposed_content: str = Field(min_length=1)
    evidence: Evidence
    expected_effect: ExpectedEffect
    reach: Literal["asset", "domain", "workspace"]
    prerequisites: Prerequisites
    confidence: Literal["Likely", "Possible"]  # the label rule
    verification_status: Literal["pending"]  # the label rule
    rank_score: None = None  # ranking is M3

    @model_validator(mode="after")
    def _consistent(self) -> "Recommendation":
        if self.action not in LEVERS[self.lever][2]:
            raise ValueError(f"action: {self.action} is not an action of lever {self.lever}")
        if self.evidence.category != self.category:
            raise ValueError(f"evidence.category: must equal category {self.category}, got {self.evidence.category}")
        expected = recommendation_id(self.run_id, self.lever, self.target_ref, self.category)
        if self.recommendation_id != expected:
            raise ValueError(f"recommendation_id: must be the hash of run_id|lever|target_ref|category ({expected})")
        return self

    @property
    def filename(self) -> str:
        """The artifact download name, ``<lever>-<id first 12>.<ext>``."""
        return f"{self.lever}-{self.recommendation_id[:12]}.{LEVERS[self.lever][1]}"

    def to_json(self) -> str:
        return self.model_dump_json()

    @classmethod
    def from_json(cls, text: str | bytes) -> "Recommendation":
        return cls.model_validate_json(text)

    def to_row(self) -> dict:
        """The ``recommendations`` row (uc/genie_one_eval.yaml)."""
        row = self.model_dump(mode="json", exclude={"schema_version", "category", *_JSON_COLUMNS})
        parts = {"evidence": self.evidence, "expected_effect": self.expected_effect, "prerequisites": self.prerequisites}
        for field, column in _JSON_COLUMNS.items():
            row[column] = json.dumps(parts[field].model_dump(mode="json"), sort_keys=True)
        return row

    @classmethod
    def from_row(cls, row: dict) -> "Recommendation":
        fields = {k: v for k, v in row.items() if k not in _JSON_COLUMNS.values()}
        docs = {field: json_column(column, row.get(column)) for field, column in _JSON_COLUMNS.items()}
        return cls.model_validate({**fields, **docs, "category": docs["evidence"].get("category")})
