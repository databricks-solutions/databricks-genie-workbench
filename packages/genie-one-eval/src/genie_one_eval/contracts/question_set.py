"""Question set, schema_version 1 (contract package/question_set.yaml@1.7).

Loading fails on the first invalid entry with a message naming the field path,
for example ``questions[2].id: required``. Unknown keys are errors too, so typos
don't pass silently. The messages name fields and allowed values, never a value.

The fields are optional: a set without them loads unchanged, each None. adds
``owners``, ``personas_ref``, ``user_timezone`` and per-question ``domains``, ``personas`` and
``memory_scenario``. adds the generated item's ``golden_route``, ``key_strength``,
``provenance``, ``qualification``, ``pattern_id``, ``holdout`` and ``review``, in
package/benchmark.yaml's closed shapes.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from typing import Annotated, Literal

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)
from pydantic_core import PydanticCustomError

from genie_one_eval.contracts.benchmark import (
    EXPECTS,
    KEY_STRENGTHS,
    PATTERN_ID_PATTERN,
    REVIEWS,
    GoldenRoute,
    IanaZone,
    Provenance,
    Qualification,
)
from genie_one_eval.contracts.benchmark import field_path as _path
from genie_one_eval.contracts.benchmark import field_problem as _problem
from genie_one_eval.contracts.checkable import checkable_fact
from genie_one_eval.contracts.persona import (
    PERSONA_GROUND_TRUTH,
    PERSONA_ID_PATTERN,
    PersonaExpectation,
)
from genie_one_eval.rules.citations import names_a_source

SCOPE_PATTERN = r"^[a-z0-9][a-z0-9_-]{0,63}$"
# A dataset name's version suffix, __v<sha8> (question_set 1.3). A scope may not hold it once - is
# written as _, so neither __v, --v, -_v nor _-v before 8 hex: a name's scope is always unambiguous.
VERSIONED_SCOPE = re.compile(r"[_-]{2}v[0-9a-f]{8}")
QUESTION_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$"


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class ExpectedSource(_Strict):
    kind: Literal["page", "table_or_metric_view", "agent", "snippet", "dashboard", "mcp_server", "skill"]  # 1.12: dashboard; 1.32: mcp_server, skill
    ref: str
    # 1.108: the asset's display name, kept as written; display only (nothing matches on it). Left out when
    # absent, so a source with none is stored byte for byte as before and no pinned digest moves.
    name: Annotated[str, Field(default=None, min_length=1, exclude_if=lambda name: name is None)]  # optional, never null


TOOL_NAME_PATTERN = r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,254}$"  # the gateway join's plain-identifier names (tool or server)
TOOL_KINDS = ("mcp", "skill", "tool")


class ExpectedTool(_Strict):
    """question_set 1.20: a tool Genie One should use. A tool or skill matches a call by its tool name; an mcp
    server matches any call to it (the call's service). display_name is display only, as an expected source's name."""

    name: Annotated[str, Field(pattern=TOOL_NAME_PATTERN)]
    kind: Literal[TOOL_KINDS]
    display_name: Annotated[str, Field(default=None, min_length=1, exclude_if=lambda name: name is None)]


class ExpectedRoute(_Strict):
    kind: Literal["agent", "table_or_metric_view"]
    ref: str


class MemoryScenario(_Strict):
    """Setup turns in one conversation, the probe in a new conversation of the same role."""

    setup: Annotated[list[str], Field(min_length=1)]
    probe: Annotated[str, Field(min_length=1)]
    expected_recall: Annotated[list[str], Field(min_length=1)]


def _absent(value) -> bool:
    return value is None


class QuestionTurn(_Strict):
    """question_set 1.27: one turn of a conversation, with its own ground truth. Each optional field
    is left out when absent, so a turn stores only what it holds."""

    turn: Annotated[int, Field(ge=1)]
    question: Annotated[str, Field(min_length=1)]
    expected_answer: Annotated[str | None, Field(default=None, exclude_if=_absent)]
    expected_facts: Annotated[list[str] | None, Field(default=None, exclude_if=_absent)]
    expected_sources: Annotated[list[ExpectedSource] | None, Field(default=None, exclude_if=_absent)]
    expected_tools: Annotated[list[ExpectedTool] | None, Field(default=None, min_length=1, exclude_if=_absent)]
    reference_sql: Annotated[str | None, Field(default=None, exclude_if=_absent)]

    def as_question(self, question_id: str, persona: str = "default") -> Question:
        """The turn as the single question its checks grade: its own text and ground truth, on its question's ID."""
        return Question(id=question_id, question=self.question, expected_answer=self.expected_answer,
                        expected_facts=list(self.expected_facts or []),
                        expected_sources=list(self.expected_sources or []), expected_tools=self.expected_tools,
                        reference_sql=self.reference_sql, persona=persona)


class QuestionPersonaExpectation(PersonaExpectation):
    """question_set 1.21: a persona's entry may carry its own ground truth, each field overriding
    the question's for that persona's checks only (``for_persona``). Each is left out when absent, so a set without
    them is stored byte for byte as before and no digest moves."""

    expected_answer: Annotated[str | None, Field(default=None, exclude_if=_absent)]
    expected_facts: Annotated[list[str] | None, Field(default=None, exclude_if=_absent)]
    expected_sources: Annotated[list[ExpectedSource] | None, Field(default=None, exclude_if=_absent)]


FACT_NOT_CHECKABLE ="must name a number or a double-quoted value (the kinds facts_match checks, question_set 1.11)"
# Every expected-source kind names a source now (a snippet does), so no contract kind
# meets this refusal; it stays for a kind that names none.
SOURCE_NOT_CITABLE = "names no source a citation can match; question_set 1.12 refuses it (the lead's CD2a)"


class QuestionProvenance(Provenance):
    """question_set 1.11: benchmark.yaml's Provenance with origin ``chat`` added (a question typed in Chat). The
    benchmark's own origins are unchanged; a generated item's provenance is a Provenance, as before."""

    origin: Literal["generated", "real", "chat", "csv"]  # 1.97: csv, a row of a CSV upload


class Question(_Strict):
    id: Annotated[str, Field(pattern=QUESTION_ID_PATTERN)]
    question: Annotated[str, Field(min_length=1)]
    expected_facts: list[str] = Field(default_factory=list)
    # 1.11: the ideal answer; 1.15: graded by the correctness judge, beside facts_match on the facts.
    expected_answer: str | None = None
    reference_sql: str | None = None
    order_sensitive: bool = False
    rows_match: Literal["projection", "exact"] = "projection"  # 1.1
    expected_sources: list[ExpectedSource] = Field(default_factory=list)
    expected_route: ExpectedRoute | None = None
    # 1.112: None when not declared (right_tool writes no row); a declaration names at least one tool.
    expected_tools: Annotated[list[ExpectedTool], Field(min_length=1)] | None = None
    key_terms: list[str] = Field(default_factory=list)
    persona: str = "default"
    # 1.7, M3-A: None when absent.
    domains: list[str] | None = None
    personas: dict[Annotated[str, Field(pattern=PERSONA_ID_PATTERN)], QuestionPersonaExpectation] | None = None
    memory_scenario: MemoryScenario | None = None
    # question_set 1.27: a conversation's turns, turn 1 first (its question is this one's), and its goal.
    turns: Annotated[list[QuestionTurn], Field(min_length=2)] | None = None
    goal: Annotated[str, Field(min_length=1)] | None = None
    # 1.7, M3-G: set only on a generated benchmark item; None when absent.
    golden_route: GoldenRoute | None = None
    key_strength: Literal[KEY_STRENGTHS] | None = None
    provenance: QuestionProvenance | None = None
    qualification: Qualification | None = None
    pattern_id: Annotated[str, Field(pattern=PATTERN_ID_PATTERN)] | None = None
    holdout: bool | None = None
    review: Literal[REVIEWS] | None = None
    # 1.30: the stored item's expect (benchmark §5), set by run_keys.with_stored_item; None reads as
    # answer. clarify and no_data are graded by intent_clarify and data_unavailable, never by the row check.
    expect: Literal[EXPECTS] | None = None

    @field_validator("personas", mode="before")
    @classmethod
    def _entries_as_documents(cls, personas):
        # A caller's PersonaExpectation (1.7's entry) reads as its document, so it validates as the 1.112 entry.
        if isinstance(personas, dict):
            return {k: v.model_dump() if isinstance(v, PersonaExpectation) else v for k, v in personas.items()}
        return personas

    @model_validator(mode="after")
    def _turns_in_order(self):
        """question_set 1.27: turns numbered 1, 2, ... with no gap, turn 1's question this question's own."""
        if self.turns is None:
            if self.goal is not None:
                raise PydanticCustomError("goal_without_turns", "a goal is set only on a conversation, with turns")
            return self
        if [t.turn for t in self.turns] != list(range(1, len(self.turns) + 1)):
            raise PydanticCustomError("turns_out_of_order", "turns are numbered 1, 2, ... in order, with no gap")
        if self.turns[0].question != self.question:
            raise PydanticCustomError("turn_one_differs", "turns[0].question must be the question's own text")
        return self

    @property
    def is_conversation(self) -> bool:
        """question_set 1.27: a question with turns, kind conversation in a run's questions row."""
        return bool(self.turns)

    def expectations(self) -> dict:
        """The expectations as stored in ``questions.expectations_json``."""
        # CD2d: the ideal answer is kept for display; left out when absent, so an existing set's record doesn't change.
        answer = {"expected_answer": self.expected_answer} if self.expected_answer is not None else {}
        # 1.112: left out when not declared, so a question without them stores as before.
        tools = ({"expected_tools": [t.model_dump(mode="json") for t in self.expected_tools]}
                 if self.expected_tools is not None else {})
        # question_set 1.27: a conversation's turns and goal, left out on every other question.
        conversation = ({"turns": [t.model_dump(mode="json") for t in self.turns]} if self.turns else {})
        if self.goal is not None:
            conversation["goal"] = self.goal
        return {
            "schema_version": 1,
            **answer,
            **tools,
            **conversation,
            **self.model_dump(
                mode="json",
                include={
                    "expected_facts",
                    "reference_sql",
                    "order_sensitive",
                    "rows_match",
                    "expected_sources",
                    "expected_route",
                    "key_terms",
                    # The persona expectations and domains the grade and the matrix read (1.7, not facts)
                    "domains",
                    "personas",
                },
            ),
            # RT-1 (uc 1.64): a generated item's key level and held-out flag, each only when set (a curated question's
            # record is unchanged, so a must-never-break reading still matches an earlier run's expectations).
            **({"key_strength": self.key_strength} if self.key_strength is not None else {}),
            **({"holdout": self.holdout} if self.holdout is not None else {}),
        }


def turn_from_route(turn: int, question: str, route) -> QuestionTurn:
    """question_set 1.27: a generated follow_up's turn as a conversation turn: its
    golden route's SQL as its key, the route's accepted sources as its expected sources. The one mapping, for prepare
    and for grading a routed follow_up alike."""
    from genie_one_eval.contracts.source_kinds import ASSET_SOURCE_KIND

    sources = [ExpectedSource(kind=ASSET_SOURCE_KIND[a.kind], ref=a.ref) for a in route.accepted_sources
               if a.kind in ASSET_SOURCE_KIND]
    return QuestionTurn(turn=turn, question=question, reference_sql=route.sql, expected_sources=sources or None)


def for_persona(question, persona: str):
    """question_set 1.21: the question as ``persona``'s asks are graded: its persona entry's own
    expected_answer, expected_facts and expected_sources in place of the question's, each where the entry gives one.
    The question itself when the entry gives none (the base and any persona without ground truth of its own)."""
    entry = (question.personas or {}).get(persona)
    if entry is None:
        return question
    # Each field by name, never by reflection; the typed values pass through unchanged.
    given = {"expected_answer": entry.expected_answer, "expected_facts": entry.expected_facts,
             "expected_sources": entry.expected_sources}
    update = {field: given[field] for field in PERSONA_GROUND_TRUTH if given[field] is not None}
    return question.model_copy(update=update) if update else question


class QuestionSet(_Strict):
    schema_version: Literal[1]
    scope: Annotated[str, Field(pattern=SCOPE_PATTERN)]
    kind: Literal["target", "must_never_break"]
    description: str | None = None
    questions: Annotated[list[Question], Field(min_length=1)]
    # 1.7, M3-A: None when absent. user_timezone is checked here, before any run starts.
    owners: list[str] | None = None
    personas_ref: Annotated[str, Field(pattern=SCOPE_PATTERN)] | None = None
    user_timezone: IanaZone | None = None
    # 1.11: a file that declares 1.11 has every expected fact checked (parse_question_set); absent, an older file.
    contract_version: Literal["1.11", "1.12"] | None = None

    @field_validator("scope")
    @classmethod
    def _no_version_suffix(cls, scope: str) -> str:
        if VERSIONED_SCOPE.search(scope):
            raise PydanticCustomError("scope_version", "must not contain __v and 8 hex characters")
        return scope

    @field_validator("questions")
    @classmethod
    def _unique_ids(cls, questions: list[Question]) -> list[Question]:
        # "Unique in the set" (question_set.yaml@1): ids key the Delta rows and the User-Agent marker.
        seen: set[str] = set()
        for i, q in enumerate(questions):
            if q.id in seen:
                raise PydanticCustomError("duplicate_id", "duplicate id '{id}'", {"index": i, "id": q.id})
            seen.add(q.id)
        return questions


class QuestionSetError(ValueError):
    """A question set that doesn't match the contract. ``path`` names the field."""

    def __init__(self, path: str, problem: str):
        self.path = path
        self.problem = problem
        super().__init__(f"{path}: {problem}" if path else problem)


@dataclass(frozen=True)
class LoadedQuestionSet:
    question_set: QuestionSet
    version: str  # SHA-256 of the file bytes


def parse_question_set(document: object) -> QuestionSet:
    """Validate a parsed YAML document; raise QuestionSetError on the first problem."""
    if not isinstance(document, dict):
        raise QuestionSetError("", "a question set must be a mapping")
    try:
        qs = QuestionSet.model_validate(document)
    except ValidationError as exc:
        first = exc.errors(include_url=False)[0]
        if first["type"] == "duplicate_id":
            raise QuestionSetError(f"questions[{first['ctx']['index']}].id", first["msg"]) from None
        raise QuestionSetError(_path(first["loc"]), _problem(first)) from None
    # 1.113: a persona's own facts and sources are checked as the question's, at their own paths.
    def ground_truths(i: int, question: Question):
        yield f"questions[{i}]", question.expected_facts, question.expected_sources
        for persona, entry in sorted((question.personas or {}).items()):
            yield f"questions[{i}].personas.{persona}", entry.expected_facts or [], entry.expected_sources or []
        for k, turn in enumerate(question.turns or []):  # api 1.127: each turn's own ground truth, the same rule
            yield f"questions[{i}].turns[{k}]", turn.expected_facts or [], turn.expected_sources or []

    if qs.contract_version in ("1.11", "1.12"):  # the one rule both faces share: a fact must be one facts_match can check
        for i, question in enumerate(qs.questions):
            for at, facts, _ in ground_truths(i, question):
                for j, fact in enumerate(facts):
                    if not checkable_fact(fact):
                        raise QuestionSetError(f"{at}.expected_facts[{j}]", FACT_NOT_CHECKABLE)
    if qs.contract_version == "1.12":  # CD2a: a source kind that names no source can never be cited, so it is refused
        for i, question in enumerate(qs.questions):
            for at, _, sources in ground_truths(i, question):
                for j, source in enumerate(sources):
                    if not names_a_source(source.kind):
                        raise QuestionSetError(f"{at}.expected_sources[{j}].kind", SOURCE_NOT_CITABLE)
    return qs


def load_question_set(data: bytes | str) -> LoadedQuestionSet:
    """Load a question-set YAML file. The version is the SHA-256 of its bytes."""
    raw = data.encode() if isinstance(data, str) else data
    try:
        document = yaml.safe_load(raw)
    except yaml.YAMLError as exc:
        raise QuestionSetError("", f"not valid YAML: {exc}") from None
    return LoadedQuestionSet(parse_question_set(document), hashlib.sha256(raw).hexdigest())
