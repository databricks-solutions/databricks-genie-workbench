"""Question-set files in the ``question_sets`` volume, for GET /question-sets.

Validates each YAML file against package/question_set.yaml@1 without importing the
engine: the first invalid entry wins, and the message names its field path, for
example ``questions[0].id: required``. An invalid file is listed with that error, never
hidden. ``version`` is the SHA-256 of the file bytes, the value ``prepare`` records.
"""

from __future__ import annotations

import hashlib
import logging
import re
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any

import yaml

from backend.models import QuestionSetInfo
from backend.services import genie_one_eval_store as store
from backend.services.auth import get_service_principal_client
from backend.services.genie_one_eval_settings import EvalSettings
from genie_one_eval.contracts import run as run_contract
from genie_one_eval.contracts.checkable import checkable_fact
from genie_one_eval.contracts.question_set import FACT_NOT_CHECKABLE, SOURCE_NOT_CITABLE
from genie_one_eval.rules.citations import names_a_source

logger = logging.getLogger(__name__)

MAX_FILE_BYTES = 5 * 1024 * 1024

_SCOPE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
# question_set 1.3: a version's dataset suffix, which a scope may not contain once - is _.
_VERSION_PART = re.compile(r"[_-]{2}v[0-9a-f]{8}")
_VERSIONED = re.compile(r"(.+)__v([0-9a-f]{8})")
_MUST_NEVER_BREAK = "__must_never_break"
_FILE_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*\.yaml$")
_QUESTION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_SET_KINDS = ("target", "must_never_break")
_SOURCE_KINDS = ("page", "table_or_metric_view", "agent", "snippet", "dashboard")  # 1.12: dashboard
_CONTRACT_VERSIONS = ("1.11", "1.12")
_ROUTE_KINDS = ("agent", "table_or_metric_view")
_ROWS_MATCH_MODES = ("projection", "exact")  # question_set 1.1; default projection

# question_set 1.7 adds keys at both levels. The backend accepts them so
# an set isn't refused before it runs; the engine's loader checks their values.
_TOP_KEYS = ("schema_version", "scope", "kind", "description", "questions",
             "owners", "personas_ref", "user_timezone", "contract_version")  # contract_version: 1.11
_TOP_REQUIRED = ("schema_version", "scope", "kind", "questions")
# question_set 1.11: a question's origin list, its benchmark pair and chat (Chat's typed questions); 1.13: csv.
_PROVENANCE_ORIGINS = ("generated", "real", "chat", "csv")
_PROVENANCE_KEYS = ("schema_version", "origin", "source")
_QUESTION_KEYS = (
    "id", "question", "expected_facts", "expected_answer", "reference_sql", "order_sensitive", "rows_match",
    "expected_sources", "expected_route", "key_terms", "persona",
    "domains", "personas", "memory_scenario", "golden_route", "key_strength", "provenance",
    "qualification", "pattern_id", "holdout", "review",
    "expected_tools",  # question_set 1.20
    "turns", "goal",  # question_set 1.27
    "expect",  # question_set 1.30: a generated item's expect, from its stored item
)


class QuestionSetError(ValueError):
    """The first validation error, as ``<field path>: <message>``."""


def _fail(path: str, message: str):
    raise QuestionSetError(f"{path}: {message}")


def _one_of(values: tuple[str, ...]) -> str:
    return "must be " + " or ".join(values) if len(values) == 2 else (
        "must be one of " + ", ".join(values))


def _string(value: Any, path: str, *, non_empty: bool = False) -> None:
    if not isinstance(value, str):
        _fail(path, "must be a string")
    if non_empty and not value.strip():
        _fail(path, "must not be empty")


def _strings(value: Any, path: str) -> None:
    if not isinstance(value, list):
        _fail(path, "must be a list of strings")
    for i, item in enumerate(value):
        _string(item, f"{path}[{i}]")


def _closed_object(value: Any, path: str, keys: tuple[str, ...], kinds: tuple[str, ...]) -> None:
    """A ``{kind, ref}`` object (expected_sources items, expected_route)."""
    if not isinstance(value, dict):
        _fail(path, "must be a mapping")
    for key in ("kind", "ref"):
        if key not in value:
            _fail(f"{path}.{key}", "required")
    for key in value:
        if key not in keys:
            _fail(f"{path}.{key}", "unknown key")
    if value["kind"] not in kinds:
        _fail(f"{path}.kind", _one_of(kinds))
    _string(value["ref"], f"{path}.ref", non_empty=True)
    if "name" in value:  # 1.108: an expected source's display name, only where keys allow it
        _string(value["name"], f"{path}.name", non_empty=True)


def _provenance(value: Any, path: str) -> None:
    """question_set 1.11: the question-set copy of benchmark.yaml's Provenance, origin generated, real or chat."""
    if not isinstance(value, dict):
        _fail(path, "must be a mapping")
    for key in _PROVENANCE_KEYS:
        if key not in value:
            _fail(f"{path}.{key}", "required")
    for key in value:
        if key not in _PROVENANCE_KEYS:
            _fail(f"{path}.{key}", "unknown key")
    version = value["schema_version"]
    if isinstance(version, bool) or version != 1:
        _fail(f"{path}.schema_version", "must be 1")
    if value["origin"] not in _PROVENANCE_ORIGINS:
        _fail(f"{path}.origin", _one_of(_PROVENANCE_ORIGINS))
    if value["source"] is not None:
        _string(value["source"], f"{path}.source")


def _question(value: Any, path: str) -> str:
    if not isinstance(value, dict):
        _fail(path, "must be a mapping")
    for key in ("id", "question"):
        if key not in value:
            _fail(f"{path}.{key}", "required")
    for key in value:
        if key not in _QUESTION_KEYS:
            _fail(f"{path}.{key}", "unknown key")
    qid = value["id"]
    if not isinstance(qid, str) or not _QUESTION_ID.match(qid):
        _fail(f"{path}.id", f"must match {_QUESTION_ID.pattern}")
    _string(value["question"], f"{path}.question", non_empty=True)
    for key in ("expected_facts", "key_terms"):
        if key in value:
            _strings(value[key], f"{path}.{key}")
    for key in ("reference_sql", "persona"):
        if key in value:
            _string(value[key], f"{path}.{key}")
    if "order_sensitive" in value and not isinstance(value["order_sensitive"], bool):
        _fail(f"{path}.order_sensitive", "must be true or false")
    if "rows_match" in value and value["rows_match"] not in _ROWS_MATCH_MODES:
        _fail(f"{path}.rows_match", _one_of(_ROWS_MATCH_MODES))
    if "expected_answer" in value:  # 1.11: the ideal answer; 1.15: graded by the correctness judge
        _string(value["expected_answer"], f"{path}.expected_answer")
    if "provenance" in value:  # 1.11: origin gains chat
        _provenance(value["provenance"], f"{path}.provenance")
    if "expected_sources" in value:
        sources = value["expected_sources"]
        if not isinstance(sources, list):
            _fail(f"{path}.expected_sources", "must be a list")
        for i, source in enumerate(sources):
            _closed_object(source, f"{path}.expected_sources[{i}]", ("kind", "ref", "name"), _SOURCE_KINDS)
    if "expected_route" in value:
        _closed_object(value["expected_route"], f"{path}.expected_route", ("kind", "ref"),
                       _ROUTE_KINDS)
    if "expected_tools" in value:  # question_set 1.20
        _expected_tools(value["expected_tools"], f"{path}.expected_tools")
    if "personas" in value:
        _personas(value["personas"], f"{path}.personas")
    if "turns" in value:  # question_set 1.27: a conversation
        _turns(value["turns"], value["question"], f"{path}.turns")
    if "goal" in value:
        if "turns" not in value:
            _fail(f"{path}.goal", "set only on a conversation, with turns")
        _string(value["goal"], f"{path}.goal", non_empty=True)
    return qid


_TURN_KEYS = ("turn", "question", "expected_answer", "expected_facts", "expected_sources", "expected_tools",
              "reference_sql")


def _turns(turns: Any, question: Any, path: str) -> None:
    """question_set 1.27: two or more turns, numbered 1, 2, ... in order, turn 1's question the question's
    own, each with its own ground truth in the question's shapes."""
    if not isinstance(turns, list) or len(turns) < 2:
        _fail(path, "must be a list of two or more turns")
    for k, turn in enumerate(turns):
        at = f"{path}[{k}]"
        if not isinstance(turn, dict):
            _fail(at, "must be a mapping")
        for key in turn:
            if key not in _TURN_KEYS:
                _fail(f"{at}.{key}", "unknown key")
        if turn.get("turn") != k + 1 or isinstance(turn.get("turn"), bool):
            _fail(path, "turns are numbered 1, 2, ... in order, with no gap")
        _string(turn.get("question"), f"{at}.question", non_empty=True)
        if k == 0 and turn["question"] != question:
            _fail(f"{at}.question", "must be the question's own text (turn 1)")
        if "expected_facts" in turn:
            _strings(turn["expected_facts"], f"{at}.expected_facts")
        for key in ("expected_answer", "reference_sql"):
            if key in turn:
                _string(turn[key], f"{at}.{key}")
        if "expected_sources" in turn:
            if not isinstance(turn["expected_sources"], list):
                _fail(f"{at}.expected_sources", "must be a list")
            for i, source in enumerate(turn["expected_sources"]):
                _closed_object(source, f"{at}.expected_sources[{i}]", ("kind", "ref", "name"), _SOURCE_KINDS)
        if "expected_tools" in turn:
            _expected_tools(turn["expected_tools"], f"{at}.expected_tools")


_PERSONA_ID = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_PERSONA_EXPECTS = ("answer", "partial", "refusal")
# 1.7's entry, and question_set 1.21: a persona's own expected answer, facts and sources.
_PERSONA_KEYS = ("expect", "facts", "outside_access", "expected_answer", "expected_facts", "expected_sources")


def _personas(value: Any, path: str) -> None:
    """question_set 1.7 personas, persona_id -> expectation; 1.21 adds the persona's own ground truth."""
    if not isinstance(value, dict):
        _fail(path, "must be a mapping")
    for persona, entry in value.items():
        at = f"{path}.{persona}"
        if not isinstance(persona, str) or not _PERSONA_ID.match(persona):
            _fail(path, f"a persona_id must match {_PERSONA_ID.pattern}")
        if not isinstance(entry, dict):
            _fail(at, "must be a mapping")
        for key in entry:
            if key not in _PERSONA_KEYS:
                _fail(f"{at}.{key}", "unknown key")
        if entry.get("expect") not in _PERSONA_EXPECTS:
            _fail(f"{at}.expect", _one_of(_PERSONA_EXPECTS))
        for key in ("facts", "outside_access", "expected_facts"):
            if key in entry:
                _strings(entry[key], f"{at}.{key}")
        if "expected_answer" in entry:
            _string(entry["expected_answer"], f"{at}.expected_answer")
        if "expected_sources" in entry:
            if not isinstance(entry["expected_sources"], list):
                _fail(f"{at}.expected_sources", "must be a list")
            for i, source in enumerate(entry["expected_sources"]):
                _closed_object(source, f"{at}.expected_sources[{i}]", ("kind", "ref", "name"), _SOURCE_KINDS)


def _ground_truths(i: int, question: dict):
    """The question's facts and sources, then each persona's own, each with the path it is named by."""
    yield f"questions[{i}]", question.get("expected_facts", []), question.get("expected_sources", [])
    for persona, entry in sorted((question.get("personas") or {}).items()):
        if isinstance(entry, dict):
            yield f"questions[{i}].personas.{persona}", entry.get("expected_facts", []), entry.get("expected_sources", [])
    for k, turn in enumerate(question.get("turns") or []):  # api 1.127: each turn's own, the same rule
        if isinstance(turn, dict):
            yield f"questions[{i}].turns[{k}]", turn.get("expected_facts", []), turn.get("expected_sources", [])


_TOOL_KINDS = ("mcp", "skill", "tool")
_TOOL_NAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,254}")  # the gateway join's plain-identifier names


def _expected_tools(tools: Any, path: str) -> None:
    """question_set 1.20: a non-empty list of {name, kind, display_name?}."""
    if not isinstance(tools, list) or not tools:
        _fail(path, "must be a non-empty list")
    for i, tool in enumerate(tools):
        at = f"{path}[{i}]"
        if not isinstance(tool, dict):
            _fail(at, "must be a mapping")
        for key in ("name", "kind"):
            if key not in tool:
                _fail(f"{at}.{key}", "required")
        for key in tool:
            if key not in ("name", "kind", "display_name"):
                _fail(f"{at}.{key}", "unknown key")
        if not isinstance(tool["name"], str) or not _TOOL_NAME.fullmatch(tool["name"]):
            _fail(f"{at}.name", "must be a tool or server name (letters, digits, _ . -)")
        if tool["kind"] not in _TOOL_KINDS:
            _fail(f"{at}.kind", _one_of(_TOOL_KINDS))
        if "display_name" in tool:
            _string(tool["display_name"], f"{at}.display_name", non_empty=True)


def validate(document: Any) -> dict:
    """Check one parsed document; raise ``QuestionSetError`` on the first invalid entry."""
    if not isinstance(document, dict):
        _fail("document", "must be a mapping")
    for key in _TOP_REQUIRED:
        if key not in document:
            _fail(key, "required")
    for key in document:
        if key not in _TOP_KEYS:
            _fail(str(key), "unknown key")
    version = document["schema_version"]
    if isinstance(version, bool) or version != 1:
        _fail("schema_version", "must be 1")
    scope = document["scope"]
    if not isinstance(scope, str) or not _SCOPE.match(scope):
        _fail("scope", f"must match {_SCOPE.pattern}")
    if _VERSION_PART.search(scope):
        _fail("scope", "must not contain __v and 8 hex characters")
    if document["kind"] not in _SET_KINDS:
        _fail("kind", _one_of(_SET_KINDS))
    if "description" in document:
        _string(document["description"], "description")
    if "contract_version" in document and document["contract_version"] not in _CONTRACT_VERSIONS:
        _fail("contract_version", 'must be "1.11" or "1.12"')
    questions = document["questions"]
    if not isinstance(questions, list) or not questions:
        _fail("questions", "must be a non-empty list")
    seen: dict[str, int] = {}
    for i, question in enumerate(questions):
        qid = _question(question, f"questions[{i}]")
        if qid in seen:
            _fail(f"questions[{i}].id", f"duplicate of questions[{seen[qid]}].id")
        seen[qid] = i
    if document.get("contract_version") in _CONTRACT_VERSIONS:  # the one rule both faces share (package contracts/checkable.py)
        for i, question in enumerate(questions):
            for at, facts, _ in _ground_truths(i, question):
                for j, fact in enumerate(facts):
                    if not checkable_fact(fact):
                        _fail(f"{at}.expected_facts[{j}]", FACT_NOT_CHECKABLE)
    if document.get("contract_version") == "1.12":  # CD2a: a kind that names no source can never be cited; refused
        for i, question in enumerate(questions):
            for at, _, sources in _ground_truths(i, question):
                for j, source in enumerate(sources):
                    if isinstance(source, dict) and not names_a_source(source.get("kind")):
                        _fail(f"{at}.expected_sources[{j}].kind", SOURCE_NOT_CITABLE)
    return document


def describe(ref: str, content: bytes) -> QuestionSetInfo:
    """One file's listing entry: its counts and version, or its first error."""
    name = ref.rsplit("/", 1)[-1].removesuffix(".yaml")
    try:
        try:
            document = yaml.safe_load(content.decode("utf-8"))
        except UnicodeDecodeError:
            raise QuestionSetError("file: must be UTF-8 text") from None
        except yaml.YAMLError as exc:
            mark = getattr(exc, "problem_mark", None)
            where = f" at line {mark.line + 1}" if mark is not None else ""
            problem = getattr(exc, "problem", None) or "invalid YAML"
            raise QuestionSetError(f"file: {problem}{where}") from None
        validate(document)
    except QuestionSetError as exc:
        return describe_error(ref, str(exc))
    return QuestionSetInfo(
        ref=ref,
        name=name,
        scope=document["scope"],
        kind=document["kind"],
        question_count=len(document["questions"]),
        version=hashlib.sha256(content).hexdigest(),
        error=None,
    )


@dataclass(frozen=True)
class DatasetRef:
    """An evaluation dataset name in this catalog and schema, parsed as question_set 1.3
    says: ``dataset_<s>[__v<sha8>][__must_never_break]``."""

    ref: str
    written_scope: str  # <s>: the scope with - written as _
    sha8: str | None  # a YAML version's dataset; None for a plain name
    kind: str
    benchmark: bool = False  # A benchmark version's dataset (benchmark_<s>__b<N>), a target set's

    @property
    def plain_name(self) -> str:
        """The name after ``dataset_``: QuestionSetInfo.name for a plain-named dataset."""
        return self.ref.rsplit(".", 1)[-1].removeprefix("dataset_")

    def versioned_name(self, scope: str | None) -> str:
        """api 1.13: ``<scope> (v<sha8>)``, with ``<s>`` when no run recorded the scope."""
        return f"{scope or self.written_scope} (v{self.sha8})"


def parse_dataset_ref(settings: EvalSettings, ref: object) -> DatasetRef | None:
    """``<catalog>.<schema>.dataset_<s>[__v<sha8>][__must_never_break]`` in this catalog
    and schema (job_params, uc 1.12, question_set 1.3), else None. Drop a trailing
    ``__must_never_break``, then a trailing ``__v`` and 8 lower-case hex. A name whose
    ``<s>`` is empty or still holds ``__v`` and 8 hex is ambiguous, so it's no dataset ref."""
    if not (settings.catalog and settings.schema and isinstance(ref, str)):
        return None
    prefix = f"{settings.catalog}.{settings.schema}.dataset_"
    if not ref.startswith(prefix):
        return None
    rest = ref[len(prefix):]
    if not re.fullmatch(r"[a-z0-9_]+", rest):
        return None
    kind = "target"
    if rest.endswith(_MUST_NEVER_BREAK):
        rest, kind = rest[: -len(_MUST_NEVER_BREAK)], "must_never_break"
    versioned = _VERSIONED.fullmatch(rest)
    written, sha8 = (versioned[1], versioned[2]) if versioned else (rest, None)
    if not written or _VERSION_PART.search(written):
        return None
    return DatasetRef(ref=ref, written_scope=written, sha8=sha8, kind=kind)


def is_dataset_ref(settings: EvalSettings, ref: str) -> bool:
    """An evaluation dataset name in this catalog and schema, plain or a YAML version's
    (``parse_dataset_ref``): the refs POST /runs takes as a dataset set."""
    return parse_dataset_ref(settings, ref) is not None


def is_benchmark_ref(settings: EvalSettings, ref: object) -> bool:
    """A generated benchmark version's dataset in this catalog and schema, ``<catalog>.<schema>.benchmark_<s>__b<N>``
    (mlflow_conventions 1.7): the refs POST /runs takes as a benchmark run (api 1.15). Read by the package's one
    parse, genie_one_eval.contracts.run.is_dataset_ref, never a second regex here."""
    if not (settings.catalog and settings.schema and isinstance(ref, str)):
        return False
    return (ref.startswith(f"{settings.catalog}.{settings.schema}.benchmark_")
            and run_contract.is_dataset_ref(ref, settings.catalog, settings.schema))


def benchmark_key_of(ref: object) -> str | None:
    """api 1.104: the benchmark key a benchmark version's dataset names (an authored benchmark's
    benchmark_id, a generated one's scope key), by the package's one parse, contracts.run.benchmark_parts; None for any
    other ref. Here, not in the results reader, which imports no engine module."""
    parts = run_contract.benchmark_parts(ref) if isinstance(ref, str) and ref else None
    return parts[0] if parts is not None else None


def is_file_ref(settings: EvalSettings, ref: object) -> bool:
    """A ``.yaml`` file directly in this schema's question_sets volume (a YAML set)."""
    prefix = settings.question_sets_dir + "/"
    return (isinstance(ref, str) and ref.startswith(prefix)
            and _FILE_NAME.match(ref[len(prefix):]) is not None)


def _pinned_ref(settings: EvalSettings, ref: object) -> DatasetRef | None:
    """One ref as a pinned dataset: a dataset_<s> name (``parse_dataset_ref``), or a benchmark version's dataset
    (``benchmark_<s>__b<N>``, what a scope's Run benchmark pins), a target set's, with ``benchmark`` set."""
    found = parse_dataset_ref(settings, ref)
    if found is not None:
        return found
    parts = run_contract.benchmark_parts(ref) if is_benchmark_ref(settings, ref) else None
    if parts is None:
        return None
    return DatasetRef(ref=ref, written_scope=parts[0], sha8=None, kind="target", benchmark=True)


def pinned_dataset(settings: EvalSettings, row: dict) -> DatasetRef | None:
    """api 1.13, 1.145: the one reader of the dataset a run pinned, for every caller:
    ``config_json.dataset_ref`` (uc 1.12), else ``question_set_ref`` when it's a dataset name. Either may be a
    dataset_<s> name or a benchmark version's dataset (before 1.145 only the first was read, so every run a scope
    started read as pinning none). None when the run pinned neither."""
    return _pinned_ref(settings, row.get("dataset_ref")) or _pinned_ref(settings, row.get("question_set_ref"))


def list_datasets(settings: EvalSettings) -> list[QuestionSetInfo]:
    """Each evaluation dataset a run has used, once, from Delta, with the
    digest and question count of its newest run that has a version. No MLflow call
   . api 1.13: a YAML version's dataset is ``<scope> (v<sha8>)``;
    grouped by the scope key ``<s>`` (question_set 1.4) then kind (target first), versions
    newest first by the first run that pinned each, then the group's plain-named datasets
    under today's name. ``<scope>`` is the form the newest YAML run of that ``<s>`` recorded,
    else ``<s>``."""
    forms, dataset_runs, summaries = store.together(lambda: scope_forms(settings),
                                                    lambda: store.dataset_runs(settings),
                                                    lambda: store.dataset_run_summaries(settings))
    runs: dict[str, list[dict]] = {}
    parsed: dict[str, DatasetRef] = {}
    for row in dataset_runs:  # newest first
        dataset = pinned_dataset(settings, row)
        if dataset is None or dataset.benchmark:
            continue  # A benchmark version is listed under its scope or benchmark, never as a question set
        parsed[dataset.ref] = dataset
        runs.setdefault(dataset.ref, []).append(row)
    newest = {ref: next((r for r in rows if r.get("question_set_version")), None)
              for ref, rows in runs.items()}
    entries = []
    for ref, rows in runs.items():
        dataset, row = parsed[ref], newest[ref]
        summary = summaries.get(row["run_id"], {}) if row else {}
        kind = summary.get("kind")
        scope = next((r["scope"] for r in rows if isinstance(r.get("scope"), str) and r["scope"]),
                     None)
        first_pinned = min((store.as_datetime(r.get("started_at")) for r in rows
                            if r.get("started_at") is not None), default=None)
        info = QuestionSetInfo(
            ref=ref,
            name=(dataset.versioned_name(forms.get(dataset.written_scope)) if dataset.sha8
                  else dataset.plain_name),
            scope=scope,
            kind=kind if kind in _SET_KINDS else None,
            question_count=summary.get("n"),
            version=row["question_set_version"] if row else None,
            error=None, source="dataset")
        entries.append((_list_order(dataset, first_pinned), info))
    return [info for _, info in sorted(entries, key=lambda e: e[0])]


def _list_order(dataset: DatasetRef, first_pinned) -> tuple:
    """The scope key ``<s>`` (a dataset name holds it), then kind (target first), then versions
    newest first by their first pinning run, then plain-named datasets; ties by ref."""
    newest_first = -first_pinned.timestamp() if first_pinned is not None else float("inf")
    return (dataset.written_scope, _SET_KINDS.index(dataset.kind), dataset.sha8 is None,
            newest_first if dataset.sha8 else 0.0, dataset.ref)


def scope_key(scope: str) -> str:
    """question_set 1.4: the scope key ``<s>``, the scope with ``-`` written as ``_``."""
    return scope.replace("-", "_")


def scope_forms(settings: EvalSettings) -> dict[str, str]:
    """question_set 1.4: per scope key ``<s>``, the scope form the newest YAML run of it
    recorded (``runs.scope`` keeps the YAML's own form on a YAML run, ``<s>`` on a dataset run).
    A reader shows that form where it shows the scope, else ``<s>``. A form serves only the key
    it maps to exactly, so a malformed scope (another case, a space) never names another key."""
    forms: dict[str, str] = {}
    for scope in store.yaml_run_scopes(settings):  # newest first
        if isinstance(scope, str) and scope:
            forms.setdefault(scope_key(scope), scope)
    return forms


def list_question_sets(settings: EvalSettings) -> list[QuestionSetInfo]:
    """Every ``.yaml`` file in the volume, sorted by name, read as the app SP, then the
    evaluation datasets runs have used.

    A volume that doesn't exist yet lists no files; any other listing error raises.
    """
    if not (settings.catalog and settings.schema):
        return []
    files, datasets = store.together(lambda: _list_files(settings), lambda: list_datasets(settings))
    return files + datasets


def _list_files(settings: EvalSettings) -> list[QuestionSetInfo]:
    from databricks.sdk.errors import NotFound

    ws = get_service_principal_client()
    try:
        entries = [
            entry for entry in ws.files.list_directory_contents(settings.question_sets_dir)
            if not entry.is_directory and (entry.name or "").endswith(".yaml")
        ]
    except NotFound:
        return []
    entries.sort(key=lambda entry: entry.name)
    return list(store.together(*(lambda e=entry: _described(settings, ws, e) for entry in entries)))


# (BH-1 phase 1): a file's listing entry is read once per version of the file, so a list (GET /question-sets,
# GET /benchmarks) downloads only a file that changed. Keyed by the file's path, its modified time and its size, as the
# Files API's directory listing gives them; bounded, the oldest dropped first. A listing with no modified time is
# kept for DESCRIBED_TTL_S only.
DESCRIBED_MAX = 512
DESCRIBED_TTL_S = 300.0
_described_cache: "OrderedDict[tuple, tuple[float | None, QuestionSetInfo]]" = OrderedDict()
_described_lock = threading.Lock()


def clear_described_cache() -> None:
    with _described_lock:
        _described_cache.clear()


def modified_of(ref: str):
    """When the listing last said the file changed (its modified time, milliseconds since the epoch), as a
    UTC datetime; None when the listing gave none or the file wasn't listed."""
    from datetime import UTC, datetime

    with _described_lock:
        for (path, modified, _size) in reversed(list(_described_cache)):
            if path == ref and isinstance(modified, (int, float)):
                return datetime.fromtimestamp(modified / 1000, tz=UTC)
    return None


def _described(settings: EvalSettings, ws, entry) -> QuestionSetInfo:
    ref = entry.path or f"{settings.question_sets_dir}/{entry.name}"
    modified = getattr(entry, "last_modified", None)
    key = (ref, modified, getattr(entry, "file_size", None))
    now = time.monotonic()
    with _described_lock:
        held = _described_cache.get(key)
        if held is not None and (held[0] is None or held[0] > now):
            _described_cache.move_to_end(key)
            return held[1]
    info = _describe_file(settings, ws, entry)
    if info.error is None or not info.error.startswith("file: could not be read"):  # a failed read is tried again
        with _described_lock:
            _described_cache[key] = (None if modified is not None else now + DESCRIBED_TTL_S, info)
            _described_cache.move_to_end(key)
            while len(_described_cache) > DESCRIBED_MAX:
                _described_cache.popitem(last=False)
    return info


def _describe_file(settings: EvalSettings, ws, entry) -> QuestionSetInfo:
    ref = entry.path or f"{settings.question_sets_dir}/{entry.name}"
    if (entry.file_size or 0) > MAX_FILE_BYTES:
        return describe_error(ref, f"file: larger than {MAX_FILE_BYTES // 1048576} MB")
    try:
        content = ws.files.download(ref).contents.read()
    except Exception as exc:  # noqa: BLE001 - one unreadable file doesn't hide the rest
        logger.warning("Could not read question set %s (%s)", ref, type(exc).__name__)
        return describe_error(ref, f"file: could not be read ({type(exc).__name__})")
    if len(content) > MAX_FILE_BYTES:
        return describe_error(ref, f"file: larger than {MAX_FILE_BYTES // 1048576} MB")
    return describe(ref, content)


def describe_error(ref: str, error: str) -> QuestionSetInfo:
    name = ref.rsplit("/", 1)[-1].removesuffix(".yaml")
    return QuestionSetInfo(ref=ref, name=name, scope=None, kind=None, question_count=None,
                           version=None, error=error)
