"""MLflow evaluation datasets backed by Unity Catalog, one per YAML version and set kind (MLflow
practices §3, package/question_set.yaml 1.3).

``import_question_set`` turns a YAML question set into its version's dataset, written once and
never deleted; only prepare calls it, so every dataset has a run. ``read_pinned`` reads a dataset once and returns its ID, digest
and records as Questions, so the run's ``questions`` snapshot is the pin: later edits make a new
digest, and a run that started on the old one finishes on it.

Records carry ``set_kind``, ``persona`` and ``owner`` as record tags: dataset-level tags aren't
supported on Databricks in 3.11.1, so ``create_dataset`` gets none.

A generated benchmark version (mlflow_conventions 1.7) has its own dataset, ``benchmark_<s>__b<N>``:
``benchmark_state`` checks it before anything is written, and ``write_benchmark`` creates it with all its
records in one write. generate/store.py calls these and no mlflow name itself.
"""

from __future__ import annotations

import json
import math
import time
from dataclasses import dataclass, field

import mlflow.genai
import numpy as np
import pandas as pd
from mlflow.data.digest_utils import compute_pandas_digest

from genie_one_eval.contracts.question_set import Question, QuestionSet
from genie_one_eval.contracts.run import benchmark_parts, dataset_kind, dataset_ref, scope_key

# The owner role a question routes to when nothing else names one (package/diagnosis.yaml
# owner_roles). question_set 1.1 has no per-question owner.
DEFAULT_OWNER = "question_set_author"
_EXPECTATIONS = ("expected_facts", "reference_sql", "expected_sources", "expected_route", "order_sensitive",
                 "rows_match", "key_terms")


def record(question: Question, set_kind: str) -> dict:
    """One dataset record. ``expected_facts`` keeps MLflow's reserved name."""
    e = question.expectations()
    return {
        "inputs": {"question": question.question, "question_id": question.id},
        "expectations": {
            "expected_facts": list(question.expected_facts),
            "reference_sql": question.reference_sql,
            "expected_sources": e.get("expected_sources", []),
            "expected_route": e.get("expected_route"),
            "order_sensitive": question.order_sensitive,
            "rows_match": question.rows_match,
            "key_terms": list(question.key_terms),
        },
        "tags": {"set_kind": set_kind, "persona": question.persona or "default", "owner": DEFAULT_OWNER},
    }


def records(question_set: QuestionSet) -> list[dict]:
    return [record(q, question_set.kind) for q in question_set.questions]


def _in_experiment(dataset, experiment_id: str):
    """MX-1 G1 (mlflow_conventions datasets.experiment_link): the dataset is associated with the experiment its set runs
    in. A dataset an earlier import made under another experiment is added to this one; an association is no record."""
    experiment_id = str(experiment_id)
    if experiment_id not in [str(e) for e in dataset.experiment_ids]:
        mlflow.genai.datasets.add_dataset_to_experiments(dataset_id=dataset.dataset_id, experiment_ids=[experiment_id])
    return dataset  # the records are the same dataset's; the association is what changed


def import_question_set(question_set: QuestionSet, catalog: str, schema: str, experiment_id: str, *,
                        version: str):
    """The YAML version's dataset, ``dataset_<scope>__v<sha8>[__must_never_break]`` with ``version``
    the file's SHA-256, written once (question_set 1.3, the human's option (c)). Raises whatever
    MLflow raises, or ValueError for a refusal; prepare then stops the run
    (``mlflow_unavailable:dataset_import``). Never deletes: not a record, not a dataset.

    - Absent: created in the set's experiment (its benchmark key's), and the YAML's records merged in.
    - Present: associated with the set's experiment when it isn't yet (_in_experiment), after the checks below pass;
      no record is written for that.
    - Present, every record in it one of this YAML's (``same_record``): only the records it lacks
      are merged (a partial earlier import is completed); with none lacking, nothing is written, so
      its digest and ID stay.
    - Present, holding any record that isn't one of this YAML's (an edit by hand, a record of the
      other kind, or another file with the same ``<sha8>``): refused, with nothing written.

    A plain-named dataset is never written: the name always carries the version. The name implies
    the kind: a target name ending in ``__must_never_break`` is refused before any
    call."""
    name = dataset_ref(catalog, schema, question_set.scope, question_set.kind, version=version)
    wanted = records(question_set)
    try:
        dataset = mlflow.genai.get_dataset(name=name)
    except Exception:  # absent (MLflow raises, not None); a real failure resurfaces on create
        dataset = mlflow.genai.create_dataset(name=name, experiment_id=experiment_id)
        return dataset.merge_records(wanted)
    held = _rows(dataset.to_df())
    _refuse_other_kind(held, name, dataset_kind(name))  # a refusal writes nothing, not even the association
    lacking = written_once(held, wanted, name)
    dataset = _in_experiment(dataset, experiment_id)
    if not lacking:
        return dataset  # complete: no record is written
    return dataset.merge_records(lacking)


def same_record(row: dict) -> str:
    """A record's identity for written-once and the benchmark's comparison: its inputs, expectations and tags as
    canonical JSON, the same on the write and on the read-back. Left out on both sides: MLflow's own ``mlflow.*``
    tags (the store adds ``mlflow.user``) and every key whose value is empty: null, NaN, or an empty list, dict or
    string, which is an expectation that isn't checked (question_set 1.11). A read may return any of those for such
    a key (no key, None, NaN or an empty list), so they all read the same. Nothing else is left out: a different
    value, or an extra tag or expectation, is another record."""
    return _canonical(row, normal=True)


def _canonical(row: dict, *, normal: bool) -> str:
    """``same_record`` when ``normal``. Otherwise the form ``pin_version`` has always hashed: an empty value stays in it,
    so a version pinned before the normalisation still matches the same records (question_set 1.9, the golden value)."""

    def part(doc: dict, *, mlflow_tags: bool = False) -> dict:
        out = {}
        for k, v in doc.items():
            if mlflow_tags and str(k).startswith("mlflow."):
                continue
            v = _as_read(v)
            if v is None or (normal and _empty(v)):
                continue
            out[k] = v
        return out

    inputs = _doc(row.get("inputs"))
    return json.dumps({"inputs": part(inputs) if normal else inputs, "expectations": part(_doc(row.get("expectations"))),
                       "tags": part(_doc(row.get("tags")), mlflow_tags=True)},
                      sort_keys=True, default=_json_value, allow_nan=False)


def _as_read(value):
    """A cell as a read gives it: numpy as its Python value, and a NaN (how a pandas frame shows a null) as None.
    Top level only: a NaN inside a list is still refused by json (pin_version, question_set 1.9)."""
    if isinstance(value, np.ndarray):
        value = value.tolist()
    elif isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def _empty(value) -> bool:
    """Null, or an empty list, dict or string: the value of an expectation that isn't checked."""
    return value is None or (isinstance(value, (list, dict, str)) and not value)


def _json_value(value):
    """A cell value json can't write: numpy's as their Python values; anything else refuses (question_set 1.9).
    Never ``str()``: numpy's repr elides a long array, so a changed record would keep its version."""
    if isinstance(value, np.ndarray):
        return value.tolist()
    if isinstance(value, np.generic):
        return value.item()
    raise TypeError("a record holds a value that isn't JSON")


def pin_version(rows: list[dict]) -> str:
    """A pinned dataset's version (``runs.question_set_version``): MLflow's content digest over its records'
    pin forms (``_canonical``, normal=False), so it moves only when a record does. Never ``dataset.digest``: on
    Databricks every read re-syncs the dataset's table, so that moves on every read (question_set 1.6)."""
    # One text cell: the helper drops columns that aren't text or numbers, and hashes only its first 10,000 rows.
    return compute_pandas_digest(pd.DataFrame({"records": [json.dumps(sorted(_canonical(r, normal=False) for r in rows))]}))


def written_once(held: list[dict], wanted: list[dict], name: str) -> list[dict]:
    """The records of ``wanted`` the version's dataset lacks, or ValueError naming the dataset when it
    holds any record that isn't one of ``wanted`` (never the record's text)."""
    ours = {same_record(r) for r in wanted}
    held_ids = [same_record(r) for r in held]
    if any(h not in ours for h in held_ids):
        raise ValueError(f"dataset_import: dataset {name} holds a record that isn't this YAML's; a version is written once")
    have = set(held_ids)
    return [r for r in wanted if same_record(r) not in have]


def refuse_other_kind(dataset, name: str, kind: str) -> None:
    """Raise ValueError naming ``kind`` and the dataset when any record's ``tags.set_kind`` isn't
    ``kind``. A record with no or an unknown set kind counts as another kind: it can't be shown to
    match."""
    _refuse_other_kind(_rows(dataset.to_df()), name, kind)


def _refuse_other_kind(rows: list[dict], name: str, kind: str) -> None:
    found = {_doc(r.get("tags")).get("set_kind") for r in rows}
    other = found - {kind}
    if other:
        shown = sorted({k if k in SET_KINDS else "unknown-kind" for k in other})  # never a record's raw text
        raise ValueError(f"kind: dataset {name} holds {', '.join(shown)} records; a {kind} set is never merged into it")


@dataclass(frozen=True)
class PinnedDataset:
    name: str
    dataset_id: str
    digest: str
    kind: str  # target | must_never_break, from the records' set_kind
    questions: list[Question]
    # The EvaluationDataset read, logged as the MLflow run's input (mlflow_conventions 1.3 run.input).
    # The input carries MLflow's own digest, which on Databricks isn't ``digest``.
    dataset: object = field(default=None, compare=False, repr=False)


def _doc(value) -> dict:
    if isinstance(value, str):
        return json.loads(value) if value else {}
    return dict(value or {})


def _rows(frame) -> list[dict]:
    # A list of records as is; anything else is the frame MLflow returns (no reflection: WI-M2-27).
    return list(frame) if isinstance(frame, (list, tuple)) else frame.to_dict("records")


SET_KINDS = ("target", "must_never_break")  # package/question_set.yaml kind


def question_from_record(row: dict, untagged: str | None = None) -> tuple[Question, str]:
    """One record as a Question and its set kind, validated against the question-set contract.
    A record with no or another ``set_kind`` is an error, never a default: prepare stops the run,
    naming the step and the class only. ``untagged`` is the kind a record with no set_kind
    has: given only for a benchmark version's dataset, whose records carry none and whose name implies
    the kind (mlflow_conventions 1.25a); a question-set record must still carry its own."""
    inputs, expectations, tags = _doc(row.get("inputs")), _doc(row.get("expectations")), _doc(row.get("tags"))
    kind = tags.get("set_kind", untagged)
    if kind not in SET_KINDS:
        raise ValueError(f"question_set_ref: a dataset record's tags.set_kind must be target or must_never_break, got {kind!r}")
    # An unchecked expectation reads back as null, NaN or an empty value, or not at all: each is the field's default.
    fields = {k: v for k, v in expectations.items() if k in _EXPECTATIONS and not _empty(_as_read(v))}
    # ADR-112 (mlflow_conventions datasets.benchmark 1.31): an authored record's answer and origin come back.
    answer = _as_read(expectations.get(EXPECTED_RESPONSE))
    if not _empty(answer):
        fields["expected_answer"] = answer
    tools = _as_read(expectations.get(EXPECTED_TOOL_CALLS))  # 1.112: MLflow's key, the question's expected_tools
    if not _empty(tools):
        fields["expected_tools"] = tools
    personas = record_persona_fields(row)  # 1.114: an authored record's per-persona expectations
    if personas:
        fields["personas"] = personas
    origin = record_origin(row)
    if origin in AUTHORED_ORIGINS:
        fields["provenance"] = {"schema_version": 1, "origin": origin, "source": None}
    turns = _record_turns(inputs, expectations)  # mlflow_conventions 1.41: a conversation's turns and goal
    if turns:
        fields["turns"] = turns
        goal = _as_read(expectations.get(CONVERSATION_GOAL))
        if not _empty(goal):
            fields["goal"] = goal
    question = Question(id=inputs["question_id"], question=inputs["question"], persona=tags.get("persona") or "default", **fields)
    return question, kind


# --- authored benchmark records (mlflow_conventions datasets.benchmark 1.31) ----------------------------

EXPECTED_RESPONSE = "expected_response"  # MLflow's name for the expected answer
EXPECTED_TOOL_CALLS = "expected_tool_calls"  # 1.112: MLflow's name for the expected tools (entries {name, ...})
AUTHORED_ORIGINS = ("chat", "csv")
GRADING_TAGS = ("graded_by", "verdict_trace_id", "verdict_assessment_id")
GRADED_WRONG_BY = "graded_wrong_by"  # Who graded the answer Wrong and saved the question with facts


def saved_grade_of(row: dict) -> tuple[str, str] | None:
    """The grade a person gave an authored record when saving it, as (right | wrong, the grader's
    Databricks user id): right when a Right verdict kept the answer (graded_by with its verdict trace), wrong when it
    was graded Wrong and saved with facts (graded_wrong_by); None for an ungraded or a generated record."""
    if record_origin(row) not in AUTHORED_ORIGINS:
        return None
    tags = _doc(row.get("tags"))
    if tags.get("graded_by") and tags.get("verdict_trace_id"):
        return "right", str(tags["graded_by"])
    if tags.get(GRADED_WRONG_BY):
        return "wrong", str(tags[GRADED_WRONG_BY])
    return None


def authored_record(question: Question, *, origin: str, graded_by: str | None = None,
                    verdict_trace_id: str | None = None, verdict_assessment_id: str | None = None,
                    graded_wrong_by: str | None = None) -> dict:
    """One authored benchmark item as its record: the expected answer as ``expected_response``, its facts and sources,
    and the tags origin plus, when a Right verdict kept the answer, who graded it and the verdict's IDs. Empty values
    are left out (same_record reads them as absent). No set_kind: a benchmark name implies target (1.25a). Lane B9
   : ``graded_wrong_by``, who graded the answer Wrong and saved the question with its facts."""
    if origin not in AUTHORED_ORIGINS:
        raise ValueError("origin: an authored record's origin is chat or csv")
    expectations = {
        EXPECTED_RESPONSE: question.expected_answer,
        "expected_facts": list(question.expected_facts),
        "expected_sources": [s.model_dump(mode="json") for s in question.expected_sources],
        "reference_sql": question.reference_sql,
        EXPECTED_TOOL_CALLS: ([t.model_dump(mode="json") for t in question.expected_tools]
                              if question.expected_tools is not None else None),  # 1.112
        PERSONAS: _persona_expectations(question),  # 1.114
    }
    grading = {"graded_by": graded_by, "verdict_trace_id": verdict_trace_id,
               "verdict_assessment_id": verdict_assessment_id, GRADED_WRONG_BY: graded_wrong_by}
    inputs = {"question": question.question, "question_id": question.id}
    tags = {"origin": origin, **{k: str(v) for k, v in grading.items() if v}}
    if question.turns:  # mlflow_conventions 1.41: one record, its turns inside it; turn 1's question stays the question
        inputs["turns"] = [{"turn": t.turn, "question": t.question} for t in question.turns]
        expectations = {CONVERSATION_TURNS: [e for e in (_turn_expectations(t) for t in question.turns) if len(e) > 1],
                        CONVERSATION_GOAL: question.goal}
        tags[ITEM_KIND] = CONVERSATION_KIND
        if question.persona and question.persona != "default":
            tags["persona"] = question.persona
    return {
        "inputs": inputs,
        "expectations": {k: v for k, v in expectations.items() if not _empty(v)},
        "tags": tags,
    }


CONVERSATION_TURNS = "turns"  # mlflow_conventions 1.41: inputs.turns and expectations.turns
CONVERSATION_GOAL = "goal"
ITEM_KIND = "item_kind"
CONVERSATION_KIND = "conversation"


def _turn_expectations(turn) -> dict:
    """One turn's ground truth in MLflow's names (mlflow_conventions authored_record.conversation), empty values out."""
    doc = {"turn": turn.turn, EXPECTED_RESPONSE: turn.expected_answer, "expected_facts": turn.expected_facts,
           "expected_sources": [s.model_dump(mode="json") for s in turn.expected_sources or []],
           EXPECTED_TOOL_CALLS: [t.model_dump(mode="json") for t in turn.expected_tools or []],
           "reference_sql": turn.reference_sql}
    return {k: v for k, v in doc.items() if not _empty(v)}


def _record_turns(inputs: dict, expectations: dict) -> list[dict] | None:
    """mlflow_conventions 1.41: a conversation record's turns as question_set turns, each with its own ground truth."""
    asked = _plain(inputs.get(CONVERSATION_TURNS))
    if not isinstance(asked, list) or not asked:
        return None
    truth = {e.get("turn"): e for e in _plain(expectations.get(CONVERSATION_TURNS)) or [] if isinstance(e, dict)}
    out = []
    for entry in asked:
        t = truth.get(entry.get("turn"), {})
        turn = {"turn": entry.get("turn"), "question": entry.get("question"),
                "expected_answer": t.get(EXPECTED_RESPONSE), "expected_facts": t.get("expected_facts"),
                "expected_sources": t.get("expected_sources"), "expected_tools": t.get(EXPECTED_TOOL_CALLS),
                "reference_sql": t.get("reference_sql")}
        out.append({k: v for k, v in turn.items() if not _empty(v)})
    return out


PERSONAS = "personas"  # 1.114 (F-105's seam): an authored record's per-persona expectations


def _persona_expectations(question: Question) -> dict | None:
    """1.114: each persona's expectation as the record keeps it, {expect, expected_response,
    expected_facts, expected_sources}, its empty values left out; None when the question has none."""
    out = {}
    for persona, entry in sorted((question.personas or {}).items()):
        doc = {"expect": entry.expect, "facts": entry.facts, "outside_access": entry.outside_access,
               EXPECTED_RESPONSE: entry.expected_answer, "expected_facts": entry.expected_facts,
               "expected_sources": ([s.model_dump(mode="json") for s in entry.expected_sources]
                                    if entry.expected_sources else None)}
        out[persona] = {k: v for k, v in doc.items() if not _empty(v)}
    return out or None


def _plain(value):
    """A read cell's nested value as plain Python: numpy arrays and scalars at any depth (a frame's nested lists)."""
    value = _as_read(value)
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    return value


def record_personas(expectations: dict) -> dict:
    """1.114: a record's per-persona expectations as written ({} when it has none), plain Python."""
    personas = _plain(expectations.get(PERSONAS))
    if not isinstance(personas, dict):
        return {}
    return {p: {k: v for k, v in e.items() if not _empty(v)} for p, e in personas.items() if isinstance(e, dict)}


def record_origin(row: dict) -> str:
    """A benchmark record's origin: its tags.origin, or ``generated`` for a record that carries none (every generated
    record written before 1.97)."""
    origin = _doc(row.get("tags")).get("origin")
    return origin if isinstance(origin, str) and origin else "generated"


def record_fields(row: dict) -> dict:
    """A benchmark record as the Benchmark screen's item reads it (api BenchmarkRecordItem): its question, expected
    answer, facts and sources, origin, and grading tags (None when absent)."""
    inputs, expectations, tags = _doc(row.get("inputs")), _doc(row.get("expectations")), _doc(row.get("tags"))
    answer = _as_read(expectations.get(EXPECTED_RESPONSE))
    facts = _as_read(expectations.get("expected_facts"))
    sources = _as_read(expectations.get("expected_sources"))
    tools = _as_read(expectations.get(EXPECTED_TOOL_CALLS))  # 1.112
    return {
        "question_id": inputs["question_id"],
        "question": inputs["question"],
        "expected_answer": None if _empty(answer) else answer,
        "expected_facts": [] if _empty(facts) else list(facts),
        # 1.108: each source's name, when it has one, comes back with it.
        "expected_sources": [] if _empty(sources) else [
            {"kind": s["kind"], "ref": s["ref"], **({"name": s["name"]} if s.get("name") else {})} for s in sources],
        "expected_tools": [] if _empty(tools) else [
            {"name": t["name"], "kind": t["kind"], **({"display_name": t["display_name"]} if t.get("display_name") else {})}
            for t in tools],
        "origin": record_origin(row),
        **{k: (tags.get(k) or None) for k in GRADING_TAGS},
    }


def record_conversation_fields(row: dict) -> dict:
    """lane Q23 (ADR-113 increment 4, api BenchmarkRecordItem.turns): a conversation record's turns, each
    {turn, question, expected_answer, expected_facts, expected_sources}, and its goal; {} for a single question."""
    inputs, expectations = _doc(row.get("inputs")), _doc(row.get("expectations"))
    turns = _record_turns(inputs, expectations)
    if not turns:
        return {}
    goal = _as_read(expectations.get(CONVERSATION_GOAL))
    return {
        "turns": [{"turn": t["turn"], "question": t.get("question") or "", "expected_answer": t.get("expected_answer"),
                   "expected_facts": list(t.get("expected_facts") or []),
                   "expected_sources": [{"kind": s["kind"], "ref": s["ref"], **({"name": s["name"]} if s.get("name") else {})}
                                        for s in t.get("expected_sources") or []]} for t in turns],
        "goal": None if _empty(goal) else goal,
    }


def record_persona_fields(row: dict) -> dict:
    """1.114: a record's per-persona expectations as a draft question holds them, expected_response read as
    expected_answer ({} when none)."""
    return {p: {("expected_answer" if k == EXPECTED_RESPONSE else k): v for k, v in e.items()}
            for p, e in record_personas(_doc(row.get("expectations"))).items()}


def benchmark_records(name: str, timings: dict | None = None) -> list[dict] | None:
    """The records of a benchmark version's dataset, read once, or None when it doesn't exist (a recognized not-found
    only; any other failed read raises). PF3b: ``timings``, when given, gets each stage's seconds: ``get_dataset`` (the
    whole call) and ``to_df`` (the records and the dataset's versions), for the reader's timing line."""
    started = time.monotonic()
    try:
        dataset = mlflow.genai.get_dataset(name=name)
    except Exception as exc:  # MLflow raises when there's none
        if not_found(exc):
            return None
        raise
    finally:
        if timings is not None:
            timings["get_dataset"] = time.monotonic() - started
    started = time.monotonic()
    try:
        return _rows(dataset.to_df())
    finally:
        if timings is not None:
            timings["to_df"] = time.monotonic() - started


def benchmark_exists(name: str) -> bool:
    """Whether the benchmark version's dataset exists: a recognized not-found is False, any other failure raises."""
    try:
        mlflow.genai.get_dataset(name=name)
    except Exception as exc:
        if not_found(exc):
            return False
        raise
    return True


# --- generated benchmark versions (mlflow_conventions 1.7 datasets.benchmark) ---------------


def benchmark_ref(catalog: str, schema: str, scope_id: str, version: int) -> str:
    """``<catalog>.<schema>.benchmark_<s>__b<N>``, ``<s>`` the scope key (``-`` written as ``_``). The inverse of
    contracts/run.benchmark_parts (the one parse): a name the parse wouldn't read back to (scope key, version) is
    refused here, so a benchmark dataset is never named that no run can read."""
    if not isinstance(version, int) or isinstance(version, bool) or version < 1:
        raise ValueError("benchmark_version: must be an integer of at least 1")
    key = scope_key(scope_id)
    name = f"{catalog}.{schema}.benchmark_{key}__b{version}"
    if benchmark_parts(name) != (key, version):
        raise ValueError(f"benchmark_ref: scope {scope_id!r} has no benchmark dataset name the parse reads")
    return name


NOT_FOUND_CODES = ("RESOURCE_DOES_NOT_EXIST", "NOT_FOUND")


def not_found(exc: BaseException) -> bool:
    """A read that found no dataset: the SDK's ``NotFound`` (on Databricks ``get_dataset`` reads the dataset's
    table through the SDK) or an error whose ``error_code`` is a not-found code (MLflow's off Databricks). Any
    other failure is a failed read, never an absent dataset."""
    from databricks.sdk.errors import NotFound

    if isinstance(exc, NotFound):
        return True
    try:
        code = exc.error_code
    except Exception:  # no code: not a recognized not-found
        return False
    return type(code) is str and code in NOT_FOUND_CODES


def benchmark_state(name: str, wanted: list[dict]) -> str:
    """``absent``, ``same`` (it holds exactly ``wanted``, by ``same_record``: never by digest, which moves
    on every read, question_set 1.6) or ``different`` (anything else: a subset, other records, a read that
    came back short). Only a recognized not-found is ``absent`` (``not_found``); any other failed read raises."""
    try:
        dataset = mlflow.genai.get_dataset(name=name)
    except Exception as exc:  # MLflow raises when there's none, never returns None
        if not_found(exc):
            return "absent"
        raise
    held = sorted(same_record(r) for r in _rows(dataset.to_df()))
    return "same" if held == sorted(same_record(r) for r in wanted) else "different"


def write_benchmark(name: str, experiment_id: str, records: list[dict]) -> None:
    """Create the version's dataset with all its records in one write (written once: never merged into,
    edited or deleted afterwards). The caller checks ``benchmark_state`` first; a create that finds the
    name taken raises, as MLflow does."""
    if not records:
        raise ValueError(f"dataset_write: dataset {name} would be empty; a version is never empty")
    dataset = mlflow.genai.create_dataset(name=name, experiment_id=experiment_id)
    dataset.merge_records(records)


def read_pinned(name: str) -> PinnedDataset:
    """Read the dataset once: its ID, version (``pin_version``) and records, in question-id order. The
    kind is the one the name implies; a record of any other kind refuses the pin, naming the dataset
   ."""
    implied = dataset_kind(name)
    untagged = implied if benchmark_parts(name) is not None else None  # 1.25a: a benchmark record carries no set_kind
    dataset = mlflow.genai.get_dataset(name=name)
    rows = _rows(dataset.to_df())
    parsed = [question_from_record(r, untagged) for r in rows]
    kinds = {k for _, k in parsed}
    if len(kinds) > 1:
        raise ValueError(f"question_set_ref: dataset {name} mixes set kinds {sorted(kinds)}")
    if kinds - {implied}:
        raise ValueError(f"kind: dataset {name} holds {kinds.pop()} records; its name implies {implied}")
    ids = [q.id for q, _ in parsed]
    if len(ids) != len(set(ids)):
        raise ValueError(f"question_set_ref: dataset {name} repeats a question_id")
    return PinnedDataset(
        name=name,
        dataset_id=str(dataset.dataset_id),
        digest=pin_version(rows),
        kind=implied,
        questions=sorted((q for q, _ in parsed), key=lambda q: q.id),
        dataset=dataset,
    )
