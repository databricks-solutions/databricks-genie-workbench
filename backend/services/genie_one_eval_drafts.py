"""The draft, the edit area of an authored benchmark (api 1.86).

A draft is the one editable set of questions a person is building: in Lakebase only, in the app's genie schema,
created at startup by ``ensure_table`` (additive DDL, as agent_sessions is). Each edit and each save names the revision
it read; a different current revision is a stale one. Only the draft's owner reads or edits it: anyone else gets
404, as for an unknown draft (the owner rule). With no Lakebase every function refuses with 503 and nothing falls back to
memory.

A draft targets an authored benchmark (``benchmark_id``, ``base_version``). One opened from a benchmark holds
its newest version's records; one with no target starts a new benchmark at its first save. Save is the only crossing:
it validates the draft as a question set (question_set 1.12, which every draft declares) and writes the benchmark's
version base_version + 1 as one MLflow dataset, written once (genie_one_eval_benchmarks.write_version). The dataset's
name is the lock: an existing next version is 409 and nothing is written. Questions that wait for facts (needs_facts,
no facts) are left out and counted. No YAML file is written; files earlier runs pinned stay readable.

``accept_answer`` runs on the server: the verdict route's own access rule, the caller's own Right verdict, then
the stored answer and its citable sources become the question's expected answer and sources, with who graded it.

Public names, for the Chat track's calls_into: create_draft, read_draft, edit_draft, save_draft, DraftError, ensure_table.
list_drafts (api 1.89) is the caller's own drafts; it's a public reader for Chat too, but Chat's calls_into
is not changed by it. accept_resolver builds edit_draft's ``accept`` for a caller's token.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, Protocol

from genie_one_eval.contracts.benchmark import BenchmarkItem, Correction
from genie_one_eval.contracts.observation import answer_text
from genie_one_eval.contracts.question_set import ExpectedSource, ExpectedTool, Question
from genie_one_eval.datasets import mlflow_uc
from genie_one_eval.generate import recurring
from genie_one_eval.rules.citations import UNSTABLE_CITATION_KINDS, names_a_source
from genie_one_eval.scope_ownership import Viewer

from backend.models import (
    DRAFT_QUESTIONS_MAX,
    EXPECTED_ANSWER_MAX_CHARS,
    FACT_MAX_CHARS,
    FACTS_MAX,
    QUESTION_MAX_CHARS,
    CsvRowReport,
    Draft,
    DraftCsvResult,
    DraftEdit,
    DraftEditResult,
    DraftSummary,
    DroppedCitation,
    SavedVersion,
)
from backend.services import genie_one_eval_benchmarks as benchmarks
from backend.services import genie_one_eval_keys as keys
from backend.services import genie_one_eval_question_sets as question_sets
from backend.services import lakebase
from backend.services.genie_one_eval_settings import EvalSettings

logger = logging.getLogger(__name__)

TABLE = "genie.question_set_drafts"
CONTRACT_VERSION = "1.12"  # question_set 1.12: every draft save declares it, so a snippet source is refused
UNAVAILABLE_DETAIL = "Drafts need Lakebase, which isn't connected"
NOT_FOUND_DETAIL = "Draft not found"
STALE_DETAIL = "stale_revision"
_COLUMNS = ("draft_id", "name", "owner", "revision", "questions", "created_at", "updated_at", "benchmark_id",
            "base_version", "saved_revision", "experiment_key")  # experiment_key: mlflow_conventions experiment.key.draft
_SOURCE_KINDS = ("page", "table_or_metric_view", "agent", "snippet", "dashboard", "mcp_server", "skill")  # 1.160
_GRADING = ("graded_by", "verdict_trace_id", "verdict_assessment_id")


class DraftError(Exception):
    """A refusal with its HTTP status and its detail (the router's HTTPException). The detail names a field, never a
    value from the draft. The public refusals are its subclasses, which is what callers catch."""

    def __init__(self, status: int, detail: str):
        self.status = status
        self.detail = detail
        super().__init__(f"{status} {detail}")


class DraftNotFound(DraftError):
    """404: an unknown draft, or one the caller doesn't own (the same answer, the owner rule)."""

    def __init__(self):
        super().__init__(404, NOT_FOUND_DETAIL)


class StaleRevision(DraftError):
    """409: the revision the caller read isn't the draft's current one, or (stale_version) the benchmark's next
    version already exists; nothing was written."""

    def __init__(self, detail: str = STALE_DETAIL):
        super().__init__(409, detail)


class DraftInvalid(DraftError):
    """422: a question doesn't meet question_set 1.12, or an edit names no question. ``field`` names where."""

    def __init__(self, field: str, message: str):
        self.field = field
        super().__init__(422, f"{field}: {message}")


class DraftsUnavailable(DraftError):
    """503: Lakebase isn't connected. Drafts never fall back to memory."""

    def __init__(self):
        super().__init__(503, UNAVAILABLE_DETAIL)


class DraftForbidden(DraftError):
    """403: no caller identity was forwarded, so there is no owner for a new draft."""

    def __init__(self, detail: str):
        super().__init__(403, detail)


class DraftUpstream(DraftError):
    """502: MLflow's write or read failed; the detail names the step and the class only."""

    def __init__(self, detail: str):
        super().__init__(502, detail)


class DraftStore(Protocol):
    async def insert(self, row: dict) -> None: ...

    async def get(self, draft_id: str) -> dict | None: ...

    async def list_for(self, owner: str, limit: int) -> list[dict]:
        """The owner's drafts, newest first, as summaries: draft_id, name, revision, question_count, updated_at,
        benchmark_id, base_version and saved_revision."""
        ...

    async def replace(self, draft_id: str, expected_revision: int, questions: list[dict], updated_at: datetime) -> bool:
        """Write the questions and the next revision where the stored revision is ``expected_revision``."""
        ...

    async def set_target(self, draft_id: str, benchmark_id: str, base_version: int, saved_revision: int | None,
                         selection: dict | None = None) -> None:
        """Acknowledge only the saved revision on its original base, including its refreshed preview if generated."""
        ...

    async def experiment_keys(self, except_draft: str | None) -> set[str]:
        """Every draft's experiment key, the one named draft's excepted (MX-1 gap 4: the one check reads them)."""
        ...

    async def set_experiment_key(self, draft_id: str, key: str) -> None:
        """Record the draft's experiment key (mlflow_conventions experiment.key.draft)."""
        ...


def _json(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


class LakebaseDraftStore:
    """The draft's rows in Lakebase (``genie.question_set_drafts``)."""

    def __init__(self, pool):
        self._pool = pool

    async def insert(self, row: dict) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute(
                f"INSERT INTO {TABLE} (draft_id, name, owner, revision, questions, created_at, updated_at, "
                "benchmark_id, base_version, experiment_key) VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8, $9, $10)",
                row["draft_id"], row["name"], row["owner"], row["revision"], json.dumps(row["questions"]),
                row["created_at"], row["updated_at"], row.get("benchmark_id"), row.get("base_version"),
                row.get("experiment_key"))

    async def get(self, draft_id: str) -> dict | None:
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(f"SELECT {', '.join(_COLUMNS)} FROM {TABLE} WHERE draft_id = $1", draft_id)
        if row is None:
            return None
        return {**dict(row), "questions": _json(row["questions"])}

    async def list_for(self, owner: str, limit: int) -> list[dict]:
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                f"SELECT draft_id, name, revision, jsonb_array_length(questions) AS question_count, updated_at, "
                f"benchmark_id, base_version, saved_revision "
                # The owner as one person, case and surrounding space aside (same_person's rule)
                f"FROM {TABLE} WHERE lower(btrim(owner)) = lower(btrim($1)) ORDER BY updated_at DESC LIMIT $2",
                owner, limit)
        return [dict(row) for row in rows]

    async def replace(self, draft_id: str, expected_revision: int, questions: list[dict], updated_at: datetime) -> bool:
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                f"UPDATE {TABLE} SET questions = $3::jsonb, revision = revision + 1, updated_at = $4 "
                "WHERE draft_id = $1 AND revision = $2 RETURNING revision",
                draft_id, expected_revision, json.dumps(questions), updated_at)
        return row is not None

    async def targets_of(self, draft_ids: list[str]) -> dict[str, str | None]:
        """The drafts' recorded benchmark_id, in one statement."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(f"SELECT draft_id, benchmark_id FROM {TABLE} WHERE draft_id = ANY($1::text[])", draft_ids)
        return {row["draft_id"]: row["benchmark_id"] for row in rows}

    async def set_target(self, draft_id: str, benchmark_id: str, base_version: int, saved_revision: int | None,
                         selection: dict | None = None) -> None:
        # Publishing and acknowledging are separate transactions. A delayed duplicate must not
        # replace a newer base, receipt or edit, even if it read the old revision before either.
        guard = preview = ""
        args = []
        if selection is not None:  # generated only; authored drafts may also change targets
            guard = (" AND benchmark_id = $2 AND base_version = $3 - 1 AND revision = $4"
                     " AND (saved_revision IS NULL OR saved_revision < $4)")
            if "questions" in selection:
                preview = ", questions = $5::jsonb"
                args = [json.dumps(selection["questions"])]
            else:
                preview = ", questions = jsonb_set(questions, '{0,_saved_calculation}', $5::jsonb)"
                args = [json.dumps(selection)]
        async with self._pool.acquire() as conn:
            await conn.execute(
                f"UPDATE {TABLE} SET benchmark_id = $2, base_version = $3, saved_revision = $4{preview} "
                f"WHERE draft_id = $1{guard}",
                draft_id, benchmark_id, base_version, saved_revision, *args)

    async def experiment_keys(self, except_draft: str | None) -> set[str]:
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                f"SELECT experiment_key FROM {TABLE} WHERE experiment_key IS NOT NULL AND draft_id <> $1",
                except_draft or "")
        return {row["experiment_key"] for row in rows}

    async def set_experiment_key(self, draft_id: str, key: str) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute(f"UPDATE {TABLE} SET experiment_key = $2 WHERE draft_id = $1", draft_id, key)


async def draft_targets(draft_ids: list[str]) -> dict[str, str | None] | None:
    """api 1.155: Each draft's recorded benchmark_id, the benchmark its saves went into (None for a draft that has none
    or isn't stored); None when the store can't be read. Read as the app, for the one reader's grouping only: nothing of
    a draft but its target leaves here."""
    try:
        store = _lakebase_store()
    except DraftsUnavailable:
        return None
    batch = getattr(store, "targets_of", None)
    try:
        if batch is not None:
            found = await batch(sorted(set(draft_ids)))
            return {d: found.get(d) for d in draft_ids}
        rows = [await store.get(d) for d in sorted(set(draft_ids))]
        return {row["draft_id"]: row.get("benchmark_id") for row in rows if row is not None} | {
            d: None for d in draft_ids if not any(r is not None and r["draft_id"] == d for r in rows)}
    except Exception as exc:  # noqa: BLE001 - the grouping falls back to listing the files plainly; class logged
        logger.warning("Drafts: the drafts' targets weren't read (%s)", type(exc).__name__)
        return None


def _lakebase_store() -> DraftStore:
    """The one store. Without Lakebase it refuses: a draft never lives in memory."""
    pool = lakebase.connected_pool()
    if pool is None:
        raise DraftsUnavailable()
    return LakebaseDraftStore(pool)


async def ensure_table() -> None:
    """Create the draft table if it's missing, and add target columns (additive, at startup, as
    agent_sessions is). A no-op without Lakebase."""
    pool = lakebase.connected_pool()
    if pool is None:
        return
    try:
        async with pool.acquire() as conn:
            await conn.execute(f"""
                CREATE TABLE IF NOT EXISTS {TABLE} (
                    draft_id   TEXT PRIMARY KEY,
                    name       TEXT NOT NULL,
                    owner      TEXT NOT NULL,
                    revision   INTEGER NOT NULL,
                    questions  JSONB NOT NULL DEFAULT '[]'::jsonb,
                    created_at TIMESTAMPTZ NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL
                )
            """)
            for column, kind in (("benchmark_id", "TEXT"), ("base_version", "INTEGER"), ("saved_revision", "INTEGER"),
                                 ("experiment_key", "TEXT")):
                await conn.execute(f"ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS {column} {kind}")
        logger.info("question_set_drafts table ready")
    except Exception as exc:  # noqa: BLE001 - startup continues; the routes refuse until the table exists
        logger.warning("Failed to ensure question_set_drafts table (%s)", type(exc).__name__)


def _lasting(kind: str | None, ref: str | None) -> bool:
    """question_set 1.31: a source a later run can match: an expected source's kind
    that names a source, is stable (a knowledge snippet isn't: Genie One gives it no lasting ID, and its ref is the
    answer's own source anchor), and carries a ref."""
    return kind in _SOURCE_KINDS and names_a_source(kind) and kind not in UNSTABLE_CITATION_KINDS and bool(ref)


def _unkept(questions: list[dict]) -> tuple[list[dict], list[DroppedCitation]]:
    """question_set 1.31: the questions without the expected sources a draft still
    holds with no lasting identity (a snippet kept before 1.157, or opened from a version that has one), its own,
    each persona's and each turn's, and those sources named, so none is dropped silently."""
    dropped: list[DroppedCitation] = []

    def kept(sources, question_id):
        out = []
        for s in sources or []:
            if _lasting(s.get("kind"), s.get("ref")):
                out.append(s)
            else:
                dropped.append(DroppedCitation(question_id=question_id, kind=str(s.get("kind")), ref=str(s.get("ref") or "")))
        return out

    out = []
    for q in questions:
        q = dict(q)
        if q.get("expected_sources"):
            q["expected_sources"] = kept(q["expected_sources"], q["id"])
        if q.get("personas"):
            q["personas"] = {pid: ({**entry, "expected_sources": kept(entry["expected_sources"], q["id"])}
                                   if entry and entry.get("expected_sources") else entry)
                             for pid, entry in q["personas"].items()}
        if q.get("turns"):
            q["turns"] = [{**t, "expected_sources": kept(t["expected_sources"], q["id"])}
                          if t.get("expected_sources") else t for t in q["turns"]]
        out.append(q)
    return out, dropped


def _held(row: dict) -> tuple[dict, list[DroppedCitation]]:
    """The stored row with its unkept sources left out, and those sources (``_unkept``)."""
    questions, dropped = _unkept(row.get("questions") or [])
    return {**row, "questions": questions}, dropped


def _draft(row: dict) -> Draft:
    clean, dropped = _held(row)
    first = clean["questions"][0] if clean["questions"] else {}
    pin = first.get("_calculation_pin") or {}
    for q in clean["questions"]:
        q.pop("_calculation_pin", None)
        q.pop("_saved_calculation", None)
        if not pin or pin.get("version") != row.get("base_version"):
            q.pop("calculation_options", None)  # older saved drafts still hold their former preview
    return Draft.model_validate({**{key: clean.get(key) for key in (
        "draft_id", "name", "owner", "revision", "questions", "created_at", "updated_at", "benchmark_id",
        "base_version")}, "revision_saved": row.get("saved_revision") == row["revision"], "dropped_citations": dropped})


def _fields(draft: Draft) -> dict:
    """A draft's fields for a reply that names its own dropped citations."""
    return draft.model_dump(exclude={"dropped_citations"})


def _refuse_snippets(edit: DraftEdit, index: int) -> None:
    """question_set 1.31: an add or edit naming a source with no lasting identity (a
    knowledge snippet) is refused, naming its field, so the person learns why it can't be kept."""
    why = "a knowledge snippet has no lasting ID a later run can match, so it can't be an expected source"
    for j, s in enumerate(edit.expected_sources or []):
        if s.kind == "snippet":
            raise DraftInvalid(f"edits[{index}].expected_sources[{j}].kind", why)
    for pid, entry in (edit.personas or {}).items():
        for j, s in enumerate((entry.expected_sources if entry else None) or []):
            if s.kind == "snippet":
                raise DraftInvalid(f"edits[{index}].personas.{pid}.expected_sources[{j}].kind", why)


async def _owned(draft_id: str, caller: str | None) -> dict:
    """The stored row when the caller owns it; 404 otherwise (an unknown draft, or someone else's)."""
    store = _lakebase_store()
    row = await store.get(draft_id) if caller else None
    if row is None or not same_person(row["owner"], caller):
        raise DraftNotFound()
    return row


def same_person(owner: str | None, caller: str | None) -> bool:
    """The draft's owner and the caller are one person when their names match, case and surrounding space
    aside: Chat names its caller by the forwarded email lowercased, the eval router by the header as sent."""
    return bool(owner) and bool(caller) and owner.strip().lower() == caller.strip().lower()


def _check_revision(row: dict, revision: int) -> None:
    if revision != row["revision"]:
        raise StaleRevision()


def _as_draft_error(exc: benchmarks.BenchmarkError) -> DraftError:
    if exc.status == 409 and exc.detail == "stale_version":
        return StaleRevision("stale_version")
    return DraftError(exc.status, exc.detail)


def _checked_items(questions: list[dict]) -> tuple[list[dict], list[str]]:
    """The questions as the check reads them, and each item's path in the draft. A conversation is
    checked turn by turn, each turn as a question of its own ground truth, at ``questions[i].turns[k]``, so a turn's
    facts and sources meet the same rules as a question's."""
    items, paths = [], []
    for i, q in enumerate(questions):
        if q.get("turns"):
            for k, t in enumerate(q["turns"]):
                items.append({**t, "id": f"t{k + 1}.{q['id']}"[:128], "origin": q.get("origin")})
                paths.append(f"questions[{i}].turns[{k}]")
        else:
            items.append(q)
            paths.append(f"questions[{i}]")
    return items, paths


def _document(name: str, questions: list[dict]) -> dict:
    """The draft as a question set, for its validation: each question's expected answer when set, its facts,
    its sources and its own provenance origin. The scope is a placeholder the version never carries."""
    out = []
    for q in questions:
        item: dict[str, Any] = {"id": q["id"], "question": q["question"]}
        if q.get("expected_answer") is not None:
            item["expected_answer"] = q["expected_answer"]
        if q.get("expected_facts"):
            item["expected_facts"] = list(q["expected_facts"])
        if q.get("expected_sources"):
            item["expected_sources"] = [dict(s) for s in q["expected_sources"]]
        if q.get("expected_tools"):  # question_set 1.20
            item["expected_tools"] = [dict(t) for t in q["expected_tools"]]
        if q.get("personas"):  # 1.114: checked as a question's, at the persona's own path
            item["personas"] = {p: dict(e) for p, e in q["personas"].items()}
        item["provenance"] = {"schema_version": 1, "origin": q.get("origin") or "chat", "source": None}
        out.append(item)
    return {"schema_version": 1, "scope": "chat-draft", "kind": "target", "contract_version": CONTRACT_VERSION,
            "description": name, "questions": out}


def _invalid_from(exc: question_sets.QuestionSetError) -> DraftInvalid:
    """The validator's first error (``<field path>: <message>``) as the draft's refusal, naming the field."""
    field, _, message = str(exc).partition(": ")
    return DraftInvalid(field, message) if message else DraftInvalid("document", str(exc))


_ITEM_PATH = re.compile(r"^questions\[(\d+)\](.*)$", re.DOTALL)


def _check_document(name: str, questions: list[dict]) -> None:
    """Validate the draft as question set 1.12: the same refusal the volume's own files get, naming the field (a
    conversation turn's at its own path)."""
    items, paths = _checked_items(questions)
    try:
        question_sets.validate(_document(name, items))
    except question_sets.QuestionSetError as exc:
        refused = _invalid_from(exc)
        at = _ITEM_PATH.match(refused.field)
        if at and int(at.group(1)) < len(paths):
            raise DraftInvalid(paths[int(at.group(1))] + at.group(2), refused.detail.partition(": ")[2]) from None
        raise refused from None


def _within(field: str, text: str | None, limit: int) -> None:
    if isinstance(text, str) and len(text) > limit:
        raise DraftInvalid(field, f"at most {limit:,} characters (this one has {len(text):,})")


def _facts_within(field: str, facts: list | None) -> None:
    facts = list(facts or [])
    if len(facts) > FACTS_MAX:
        raise DraftInvalid(field, f"at most {FACTS_MAX:,} facts (this one has {len(facts):,})")
    for k, fact in enumerate(facts):
        _within(f"{field}[{k}]", fact, FACT_MAX_CHARS)


def _check_bounds(questions: list[dict], edits: list[DraftEdit], before: int) -> None:
    """The draft's input bounds, the one place they're held, after
    the edits are applied (edit_draft, and each CSV row in import_csv). A change that adds questions keeps the draft at
    DRAFT_QUESTIONS_MAX; each edit's own fields (the ones it set: an add's, an edit's named ones, accept_answer's answer)
    keep their bounds, so a stored value over one never blocks an edit of another field. A refusal names the field and
    the limit."""
    if len(questions) > DRAFT_QUESTIONS_MAX and len(questions) > before:
        raise DraftInvalid("questions", f"a draft holds at most {DRAFT_QUESTIONS_MAX:,} questions (this change makes {len(questions):,})")
    by_id = {q["id"]: q for q in questions}
    for index, edit in enumerate(edits):
        question = by_id.get(edit.question_id)
        if question is None or edit.op == "remove":
            continue
        at = f"edits[{index}]"
        if edit.op == "edit" and edit.turn is not None:  # CV1 (G): a turn's own ground truth, at the turn's path
            turns = question.get("turns") or []
            if 1 <= edit.turn <= len(turns):
                if "expected_answer" in edit.model_fields_set:
                    _within(f"{at}.expected_answer", turns[edit.turn - 1].get("expected_answer"), EXPECTED_ANSWER_MAX_CHARS)
                if "expected_facts" in edit.model_fields_set:
                    _facts_within(f"{at}.expected_facts", turns[edit.turn - 1].get("expected_facts"))
            continue
        if edit.op in ("add_conversation", "add_turn"):  # Each turn holds a question's bounds, at its own path
            for k, turn in enumerate(question.get("turns") or []):
                _within(f"{at}.turns[{k}].question", turn.get("question"), QUESTION_MAX_CHARS)
                _within(f"{at}.turns[{k}].expected_answer", turn.get("expected_answer"), EXPECTED_ANSWER_MAX_CHARS)
                _facts_within(f"{at}.turns[{k}].expected_facts", turn.get("expected_facts"))
            continue
        fields = ({"question", "expected_answer", "expected_facts", "personas"} if edit.op == "add"
                  else {"expected_answer"} if edit.op == "accept_answer" else edit.model_fields_set)
        if "question" in fields:
            _within(f"{at}.question", question.get("question"), QUESTION_MAX_CHARS)
        if "expected_answer" in fields:
            _within(f"{at}.expected_answer", question.get("expected_answer"), EXPECTED_ANSWER_MAX_CHARS)
        if "expected_facts" in fields:
            _facts_within(f"{at}.expected_facts", question.get("expected_facts"))
        if "personas" in fields:
            for persona in sorted(edit.personas or {}):
                entry = (question.get("personas") or {}).get(persona) or {}
                _within(f"{at}.personas.{persona}.expected_answer", entry.get("expected_answer"), EXPECTED_ANSWER_MAX_CHARS)
                _facts_within(f"{at}.personas.{persona}.expected_facts", entry.get("expected_facts"))


def _ungraded(question: dict) -> None:
    for key in _GRADING:
        question[key] = None


def _proposals(edits: list[DraftEdit], answers: dict[int, dict], draft: Draft) -> dict[str, list[str]]:
    """api 1.228: for each question an accept_answer kept, facts proposed from that answer's own prose (the text
    _accepted saved), leaving out facts the question already holds. Proposals only: nothing here is saved."""
    from genie_one_eval.contracts.fact_proposals import propose_facts

    held = {q.id: set(q.expected_facts) for q in draft.questions}
    out: dict[str, list[str]] = {}
    for index, edit in enumerate(edits):
        answer = answers.get(index)
        if edit.op != "accept_answer" or not answer or edit.question_id not in held:
            continue
        facts = [f for f in propose_facts(answer_text(answer["final_answer"]) or "") if f not in held[edit.question_id]]
        if facts:
            out[edit.question_id] = facts
    return out


def _accepted(question: dict, answer: dict) -> list[DroppedCitation]:
    """The Right answer as the question's expected answer, its citable citations as the expected sources (each
    once), who graded it and the verdict's IDs. Returns the citations it dropped: a kind that isn't an expected source's,
    or one that names no source (SOURCE_NOT_CITABLE). question_set 1.31: and one with
    no lasting identity a later run can match (``_lasting``): a knowledge snippet, or a source with no ref."""
    kept: list[dict] = []
    dropped: list[DroppedCitation] = []
    for kind, ref, label in answer["citations"]:
        if _lasting(kind, ref):
            if not any(s["kind"] == kind and s["ref"] == ref for s in kept):
                # 1.108: the citation's label is the kept source's name.
                kept.append({"kind": kind, "ref": ref, **({"name": label} if label else {})})
        else:
            dropped.append(DroppedCitation(question_id=question["id"], kind=kind, ref=ref or ""))
    # CV1 (problem B): the answer's prose, not its source anchors, heading and type lines: the sources are kept above.
    question.update(expected_answer=answer_text(answer["final_answer"]) or None, expected_sources=kept, needs_facts=False,
                    graded_by=answer["graded_by"], verdict_trace_id=answer["trace_id"],
                    verdict_assessment_id=answer.get("assessment_id"))
    # Observed calls only; unobserved leaves them as they were. A generated item's correction holds no
    # tools yet (question_set 1.20), so a generated question keeps none, as an edit naming them is refused.
    if answer.get("tool_calls") is not None and question.get("origin") != "generated":
        question["expected_tools"] = _expected_tools(answer["tool_calls"]) or None
    return dropped


_UNRECOGNISED = "unrecognised"  # the gateway join's word for a name off the plain-identifier pattern (observation 1.8)
_TOOL_NAME = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,254}$")  # question_set 1.20 expected_tools name


def _expected_tools(calls: list[dict]) -> list[dict]:
    """Each call as the right_tool check names it, once: by its tool, else by its MCP server; neither, skipped."""
    out: list[dict] = []
    for call in calls:
        tool, service = call.get("tool"), call.get("service")
        named = ({"name": tool, "kind": "tool"} if _plain(tool)
                 else {"name": service, "kind": "mcp"} if _plain(service) else None)
        if named is not None and named not in out:
            out.append(named)
    return out


def _plain(name) -> bool:
    return isinstance(name, str) and name != _UNRECOGNISED and bool(_TOOL_NAME.match(name))


def _apply(questions: list[dict], edit: DraftEdit, index: int, answer: dict | None = None) -> list[DroppedCitation]:
    """One edit applied to the questions (in place), its refusals naming ``edits[index]``. Absent fields are unchanged.
    ``answer`` is accept_answer's, already read. Returns the citations accept_answer dropped."""
    current = next((k for k, q in enumerate(questions) if q["id"] == edit.question_id), None)
    if edit.op in ("add", "edit"):
        _refuse_snippets(edit, index)
    if edit.op == "add_conversation":
        if current is not None:
            raise DraftInvalid(f"edits[{index}].question_id", "already in the draft")
        return _add_conversation(questions, edit, answer or [])
    if edit.op == "add":
        if current is not None:
            raise DraftInvalid(f"edits[{index}].question_id", "already in the draft")
        if not edit.question:
            raise DraftInvalid(f"edits[{index}].question", "required for add")
        questions.append({
            "id": edit.question_id,
            "question": edit.question,
            "expected_answer": edit.expected_answer,
            "expected_facts": list(edit.expected_facts or []),
            "expected_sources": [s.model_dump() for s in (edit.expected_sources or [])],
            "expected_tools": [t.model_dump() for t in (edit.expected_tools or [])],  # 1.112
            "origin": edit.origin or "chat",
            "needs_facts": bool(edit.needs_facts),
            **{key: None for key in _GRADING},
            "personas": _personas_after({}, edit.personas),  # 1.114
        })
        return []
    if current is None:
        raise DraftInvalid(f"edits[{index}].question_id", "no such question in the draft")
    if edit.op == "remove":
        del questions[current]
        return []
    question = questions[current]
    if edit.op == "edit" and edit.turn is not None:
        return _edit_turn(question, edit, index)
    if edit.op == "add_turn":
        return _add_turn(question, edit, index, answer)
    if edit.op == "accept_answer":
        return _accepted(question, answer)
    fields = edit.model_fields_set
    if "question" in fields:
        if not edit.question:
            raise DraftInvalid(f"edits[{index}].question", "must not be empty")
        question["question"] = edit.question
    if "expected_answer" in fields:
        question["expected_answer"] = edit.expected_answer
        _ungraded(question)  # a person's own answer: no verdict kept it
    if "expected_facts" in fields:
        question["expected_facts"] = list(edit.expected_facts or [])
    if "expected_sources" in fields:
        question["expected_sources"] = [s.model_dump() for s in (edit.expected_sources or [])]
        _ungraded(question)
    if "expected_tools" in fields:  # 1.112: ground truth of its own; the answer's verdict stays
        question["expected_tools"] = [t.model_dump() for t in (edit.expected_tools or [])]
    if "needs_facts" in fields:
        question["needs_facts"] = bool(edit.needs_facts)
    if "personas" in fields:  # 1.114: each named persona replaced whole, or removed with null
        question["personas"] = _personas_after(question.get("personas") or {}, edit.personas)
    return []


def _add_conversation(questions: list[dict], edit: DraftEdit, held: list[dict]) -> list[DroppedCitation]:
    """The held turns (turn_resolver's, already read and checked as one conversation) as
    one conversation question. Each turn's ground truth is set as accept_answer sets a question's: a Right verdict keeps
    the answer, its citable sources and observed tools, who graded it and the verdict's IDs; a Wrong one marks the turn
    needs_facts; no verdict leaves it ungraded. The question's own question is turn 1's, its own ground truth empty."""
    turns, dropped = [], []
    for k, held_turn in enumerate(held, 1):
        turn, kept_out = _held_turn(edit.question_id, k, held_turn)
        dropped += kept_out
        turns.append(turn)
    questions.append({
        "id": edit.question_id, "question": turns[0]["question"], "expected_answer": None, "expected_facts": [],
        "expected_sources": [], "expected_tools": [], "origin": "chat", "needs_facts": False,
        **{key: None for key in _GRADING}, "personas": {}, "turns": turns, "goal": edit.goal,
    })
    return dropped


def _held_turn(question_id: str, k: int, held_turn: dict) -> tuple[dict, list[DroppedCitation]]:
    """One held turn as a conversation's turn k: a Right verdict keeps its answer, sources and tools,
    a Wrong one waits for facts, no verdict leaves it ungraded. Returns the turn and the citations accept_answer dropped."""
    turn = {"id": question_id, "origin": "chat", "turn": k, "question": held_turn["question"],
            "expected_answer": None, "expected_facts": [], "expected_sources": [], "expected_tools": [],
            "needs_facts": held_turn.get("verdict") == "wrong", **{key: None for key in _GRADING}}
    dropped = _accepted(turn, held_turn["answer"]) if held_turn.get("answer") else []
    turn["expected_tools"] = turn.get("expected_tools") or []
    return {key: value for key, value in turn.items() if key not in ("id", "origin")}, dropped


_TURN_GROUND_TRUTH = ("expected_answer", "expected_facts", "expected_sources")


def _edit_turn(question: dict, edit: DraftEdit, index: int) -> list[DroppedCitation]:
    """api 1.204: An edit naming a conversation's turn changes that turn's expected answer, facts
    and sources, as a person's edit does (no verdict kept it). api 1.230: and its expected tools, the whole list (empty
    clears it), which leave its verdict as an item's do. A single question has no turns; a turn's question and personas
    are not its ground truth, so an edit naming them is refused, naming its field. The item's own fields and the other
    turns are untouched."""
    turns = question.get("turns") or []
    if not turns:
        raise DraftInvalid(f"edits[{index}].turn", "a single question has no turns; edit its own fields")
    if not 1 <= edit.turn <= len(turns):
        raise DraftInvalid(f"edits[{index}].turn", f"the item has {len(turns)} turn{'s' if len(turns) != 1 else ''}")
    named = edit.model_fields_set - {"op", "question_id", "turn", "expected_tools", *_TURN_GROUND_TRUTH}
    if named:
        field = min(named)
        raise DraftInvalid(f"edits[{index}].{field}", "a turn's ground truth is its expected answer, facts, sources and tools")
    turn = turns[edit.turn - 1]
    if "expected_answer" in edit.model_fields_set:
        turn["expected_answer"] = edit.expected_answer
        _ungraded(turn)
    if "expected_facts" in edit.model_fields_set:
        turn["expected_facts"] = list(edit.expected_facts or [])
    if "expected_sources" in edit.model_fields_set:
        turn["expected_sources"] = [s.model_dump() for s in (edit.expected_sources or [])]
        _ungraded(turn)
    if "expected_tools" in edit.model_fields_set:  # 1.230: ground truth of its own; the turn's verdict stays
        turn["expected_tools"] = [t.model_dump() for t in (edit.expected_tools or [])]
    return []


def _add_turn(question: dict, edit: DraftEdit, index: int, held: dict) -> list[DroppedCitation]:
    """The held live turn as the item's next turn, in place. A plain item becomes a conversation whose turn
    1 is its own question and ground truth, as they stand; the held turn is turn ``edit.turn``, and it must be the next
    one. The item's question is turn 1's; its own ground truth moves into turn 1. A goal, when named, is the item's."""
    if not held.get("question"):
        raise DraftInvalid(f"edits[{index}].observation_ref", "a turn's question wasn't recorded, so it can't be replayed")
    turns = list(question.get("turns") or [])
    if not turns:
        turns = [{"turn": 1, "question": question["question"], "expected_answer": question.get("expected_answer"),
                  "expected_facts": list(question.get("expected_facts") or []),
                  "expected_sources": list(question.get("expected_sources") or []),
                  "expected_tools": list(question.get("expected_tools") or []),
                  "needs_facts": bool(question.get("needs_facts")), **{key: question.get(key) for key in _GRADING}}]
    if edit.turn != len(turns) + 1:
        raise DraftInvalid(f"edits[{index}].turn", f"the item's next turn is {len(turns) + 1}")
    turn, dropped = _held_turn(question["id"], len(turns) + 1, held)
    turns.append(turn)
    question.update(question=turns[0]["question"], turns=turns, expected_answer=None, expected_facts=[],
                    expected_sources=[], expected_tools=[], needs_facts=False, **{key: None for key in _GRADING})
    if edit.goal:
        question["goal"] = edit.goal
    return dropped


def _one_conversation(held: list[dict], index: int) -> None:
    """The turns are one live conversation of one role: one interactive run, one Genie One conversation,
    the same run_as and persona on every turn, and each turn's asked text recorded. Else 422 naming edits[i].turns."""
    field = f"edits[{index}].turns"
    if any(not t.get("question") for t in held):
        raise DraftInvalid(field, "a turn's question wasn't recorded, so it can't be replayed")
    if len({t.get("run_id") for t in held}) != 1:
        raise DraftInvalid(field, "the turns come from more than one chat session")
    conversations = {t.get("conversation_id") for t in held}
    if len(conversations) != 1 or None in conversations:
        raise DraftInvalid(field, "the turns aren't one Genie One conversation")
    if len({(t.get("run_as"), t.get("persona")) for t in held}) != 1:
        raise DraftInvalid(field, "the conversation switched role between turns")


class _TurnNotHeld(Exception):
    """A turn ref that names a run's answer, not a held live conversation's turn."""


def turn_resolver(settings: EvalSettings, user_token: str, viewer: Viewer | None = None) -> Callable[[str], dict]:
    """edit_draft's ``turns`` for the caller: the live module's turn read, under accept_answer's access rule,
    its refusals as the draft's (accept_resolver's words): 404 an answer the caller may not see, 401 no identity, 502
    MLflow's read; a run's answer is _TurnNotHeld, which edit_draft names at its turn."""
    from backend.services import genie_one_eval_live_ask as live

    def read(ref: str) -> dict:
        try:
            return live.conversation_turn_for_caller(settings, user_token, ref, viewer=viewer)
        except live.LiveAskNotFound:
            raise DraftError(404, "answer_not_found") from None
        except live.LiveAskNotConversation:
            raise _TurnNotHeld() from None
        except live.LiveAskUnauthorized:
            raise DraftError(401, "Sign in again to grade this answer") from None
        except (live.LiveAskUpstream, live.LiveAskReadFailed) as exc:
            raise DraftUpstream(f"Reading the verdict failed: {getattr(exc, 'error_class', 'Exception')}") from None
        except ValueError:
            raise DraftError(422, "turns: not an answer's ref") from None

    return read


def _personas_after(current: dict, change: dict | None) -> dict:
    """1.114: the question's personas after an edit's: each named persona's entry replaced whole (its unset
    fields left out), null removing it; a persona the edit doesn't name stays as it was."""
    out = {p: dict(e) for p, e in current.items()}
    for persona, entry in sorted((change or {}).items()):
        if entry is None:
            out.pop(persona, None)
        else:
            out[persona] = entry.model_dump(mode="json")
    return out


def accept_resolver(settings: EvalSettings, user_token: str, viewer: Viewer | None = None) -> Callable[[str], dict]:
    """edit_draft's ``accept`` for the caller: the live module's read (the verdict route's rule and the caller's own
    Right verdict), its refusals as the draft's: 404 an answer the caller may not see (one redacted for them
    included), 409 no Right verdict or no trace, 401 no identity, 502 MLflow's read."""
    from backend.services import genie_one_eval_live_ask as live

    def accept(ref: str) -> dict:
        try:
            return live.accepted_answer_for_caller(settings, user_token, ref, viewer=viewer)
        except live.LiveAskNotFound:
            raise DraftError(404, "answer_not_found") from None
        except live.LiveAskNotRight:
            raise DraftError(409, "verdict_not_right") from None
        except live.LiveAskNoTrace:
            raise DraftError(409, "answer_has_no_trace") from None
        except live.LiveAskUnauthorized:
            raise DraftError(401, "Sign in again to grade this answer") from None
        except (live.LiveAskUpstream, live.LiveAskReadFailed) as exc:
            raise DraftUpstream(f"Reading the verdict failed: {getattr(exc, 'error_class', 'Exception')}") from None
        except ValueError:
            raise DraftError(422, "observation_ref: not an answer's ref") from None

    return accept


def _seed(record: dict) -> dict:
    """A benchmark record as a draft question (the draft opened from a version)."""
    fields = mlflow_uc.record_fields(record)
    # A new draft must round-trip the other questions too. The screen projection omits
    # per-turn tools, so read them through the same MLflow adapter the runner uses.
    conversation = mlflow_uc.record_conversation_fields(record) if fields["origin"] in ("chat", "csv") else {}
    if conversation:
        item, _ = mlflow_uc.question_from_record(record, untagged="target")
        for turn, saved in zip(conversation["turns"], item.turns, strict=True):
            turn["expected_tools"] = [tool.model_dump(exclude_none=True) for tool in saved.expected_tools or []]
            # Only an all-Right conversation carries a common grader. Never infer a
            # verdict for an individual turn from facts or an answer alone.
            turn["graded_by"] = fields["graded_by"]
    return {"id": fields["question_id"], "question": fields["question"], "expected_answer": fields["expected_answer"],
            "expected_facts": fields["expected_facts"], "expected_sources": fields["expected_sources"],
            "expected_tools": fields["expected_tools"],  # 1.112
            **conversation,
            "origin": fields["origin"] if fields["origin"] in ("chat", "csv", "generated") else "chat",
            # A question saved graded Wrong reopens as one (its facts given), so the grade carries.
            "needs_facts": (mlflow_uc.saved_grade_of(record) or ("",))[0] == "wrong",
            **{key: fields[key] for key in _GRADING},
            "personas": mlflow_uc.record_persona_fields(record)}  # 1.39


def _calculation_pin(items: dict[str, BenchmarkItem], records: list[dict]) -> dict:
    """MLflow's content pin plus the scope and version, which aren't dataset fields."""
    first = next(iter(items.values()))  # matching_items requires one nonempty version
    return {"scope": first.scope_id, "scope_version": first.scope_version, "version": first.benchmark_version,
            "records": mlflow_uc.pin_version(records)}


def _option(items: dict[str, BenchmarkItem], target: str, source: str) -> dict:
    return {"item_id": source, "label": recurring.label(items[target].golden_route, items[source].golden_route)}


def _preview(questions: list[dict], items: dict[str, BenchmarkItem], records: list[dict]) -> None:
    """Replace, never carry, the preview when a draft moves onto a published version."""
    options = recurring.options(items.values())
    for q in questions:
        q.pop("_calculation_pin", None)
        q.pop("calculation_options", None)
        q.pop("_saved_calculation", None)
        if q["id"] in options:
            q["calculation_options"] = [_option(items, q["id"], source) for source in sorted(options[q["id"]])]
    if options:
        questions[0]["_calculation_pin"] = _calculation_pin(items, records)


def _opened_from(settings: EvalSettings, benchmark_id: str, viewer: Viewer | None = None) -> tuple[int, list[dict]]:
    """The newest version of a benchmark and its records as draft questions. 1.39: a generated
    benchmark's, for an owner of its scope (403 otherwise); its questions are origin generated."""
    try:
        benchmark = benchmarks.read(settings, benchmark_id, for_draft=True)
        benchmarks.require_owner(settings, benchmark, viewer)
        version = benchmarks.latest_version(settings, benchmark)
        records = (benchmarks.version_records(settings, benchmark, version) or []) if version else []
        items = benchmarks.matching_items(settings, benchmark, version, records)
    except benchmarks.BenchmarkError as exc:
        raise _as_draft_error(exc) from None
    questions = sorted((_seed(r) for r in records), key=lambda q: q["id"])
    _preview(questions, items, records)
    return version, questions


async def create_draft(settings: EvalSettings, owner: str | None, name: str,
                       benchmark_id: str | None = None, viewer: Viewer | None = None) -> Draft:
    """A new draft at revision 1, owned by ``owner``: empty with no target, or holding ``benchmark_id``'s newest
    version. No owner means no draft. ``viewer`` is the caller, for a generated benchmark's owner rule."""
    if not owner:
        raise DraftForbidden("Drafts belong to a named caller; none was forwarded")
    store = _lakebase_store()
    base, questions = (None, [])
    if benchmark_id is not None:
        base, questions = await asyncio.to_thread(_opened_from, settings, benchmark_id, viewer)
    now = datetime.now(UTC)
    draft_id = uuid.uuid4().hex
    # mlflow_conventions experiment.key.draft: the key is fixed now. A draft opened from a benchmark takes its key.
    key = benchmark_id or await _fresh_draft_key(settings, store, name, draft_id)
    row = {"draft_id": draft_id, "name": name.strip(), "owner": owner, "revision": 1, "questions": questions,
           "created_at": now, "updated_at": now, "benchmark_id": benchmark_id, "base_version": base,
           "experiment_key": key}
    await store.insert(row)
    return _draft(row)


async def held_keys(except_draft: str | None = None) -> set[str]:
    """Every draft's experiment key, for the one check every key creator calls (genie_one_eval_keys.key_holder). The
    drafts' store is the one source of draft keys. Lakebase not configured (no LAKEBASE_HOST): no draft can exist, since
    drafts never live in memory, so no key is held by one. Configured but not connected, or failing: the drafts' 503."""
    try:
        store = _lakebase_store()
    except DraftsUnavailable:
        if lakebase.configured():
            raise
        return set()
    try:
        return await store.experiment_keys(except_draft)
    except DraftError:
        raise
    except Exception as exc:  # noqa: BLE001 - the store is down: the drafts' own 503, the class logged
        logger.warning("Drafts: the drafts' keys weren't read (%s)", type(exc).__name__)
        raise DraftsUnavailable() from None


async def _fresh_draft_key(settings: EvalSettings, store, name: str, draft_id: str) -> str:
    """The experiment key a draft takes (mlflow_conventions experiment.key.draft): the name rule's key, or its suffixed
    one, the first the one check (genie_one_eval_keys.key_holder) finds free; this draft's own key excepted. Both held
    is a 409 naming the holder of the suffixed key: the name is refused, not guessed."""
    draft_keys = await store.experiment_keys(draft_id)
    last, holder = "", "a draft"
    for key in benchmarks.draft_key_candidates(name.strip(), draft_id):
        if not benchmarks.valid_key(key):
            continue
        found = await asyncio.to_thread(keys.key_holder, settings, key, draft_keys)
        if found is None:
            return key
        last, holder = key, found
    raise DraftError(409, f"benchmark_exists: {holder} already holds the key {last}")


async def experiment_key_for_ask(settings: EvalSettings, draft_id: str, caller: str | None) -> str:
    """The experiment key a Chat ask with this draft is asked under (mlflow_conventions experiment.key.draft): the draft's
    own key, or its benchmark's when a row predates the column. A draft from before both takes a key at its first ask,
    once. Owner-checked: 404 for anyone else, as the draft routes are."""
    store = _lakebase_store()
    row = await _owned(draft_id, caller)
    key = row.get("experiment_key") or row.get("benchmark_id")
    if key:
        return key
    key = await _fresh_draft_key(settings, store, row["name"], draft_id)
    await store.set_experiment_key(draft_id, key)
    return key


ALREADY_SAVED_DETAIL = "already_saved"


def _seeded_ids(settings: EvalSettings, benchmark_id: str, version: int | None) -> set[str]:
    """The IDs of the questions a draft was opened with: its target's records at its base version (none at 0)."""
    if not version:
        return set()
    try:
        benchmark = benchmarks.read(settings, benchmark_id)
        records = benchmarks.version_records(settings, benchmark, version) or []
    except benchmarks.BenchmarkError as exc:
        raise _as_draft_error(exc) from None
    return {mlflow_uc.record_fields(r)["question_id"] for r in records}


async def retarget_draft(settings: EvalSettings, draft_id: str, revision: int, benchmark_id: str | None,
                         caller: str | None, viewer: Viewer | None = None) -> Draft:
    """Chat's request y (question_set draft.retarget): change where the owner's draft saves before its first
    save, and write the next revision. To an authored benchmark: its newest version's questions join the draft as
    opening one does (create_draft's ownership), the draft's own on top, and an ID in both is 422 naming it. To a new
    benchmark (None): the draft's own questions are kept. Moving away from a benchmark drops the questions it was
    opened with (IDs in its base version). The bounds hold. 409 already_saved after the first save; 422 a generated
    benchmark or a draft on one; 404 an unknown benchmark; 409 stale_revision."""
    row = await _owned(draft_id, caller)
    _check_revision(row, revision)
    if row.get("saved_revision") is not None:
        raise StaleRevision(ALREADY_SAVED_DETAIL)
    if _generated_draft(row):
        raise DraftInvalid("benchmark_id", "a draft on a generated benchmark keeps its target: its questions are the "
                                           "benchmark's items")
    old = row.get("benchmark_id")
    seeded = await asyncio.to_thread(_seeded_ids, settings, old, row.get("base_version")) if old else set()
    own = [dict(q) for q in row["questions"] if q["id"] not in seeded]
    base, joined = None, []
    if benchmark_id is not None:
        try:
            target = await asyncio.to_thread(benchmarks.read, settings, benchmark_id)
        except benchmarks.BenchmarkError as exc:
            raise _as_draft_error(exc) from None
        if target.source == "generated":
            raise DraftInvalid("benchmark_id", "a generated benchmark's questions are its items: open a draft from "
                                               "it to correct them")
        base, joined = await asyncio.to_thread(_opened_from, settings, benchmark_id, viewer)
        clash = sorted({q["id"] for q in joined} & {q["id"] for q in own})
        if clash:
            raise DraftInvalid("questions", f"{clash[0]} is in both the benchmark's version {base} and the draft; "
                                            "remove or rename it in the draft first")
    questions = joined + own
    _check_bounds(questions, [], len(row["questions"]))
    if questions:
        _check_document(row["name"], questions)
    store = _lakebase_store()
    if not await store.replace(draft_id, revision, questions, datetime.now(UTC)):
        raise StaleRevision()
    await store.set_target(draft_id, benchmark_id, base, None)
    # mlflow_conventions experiment.key.draft: a retarget moves the key for later asks only (earlier asks keep theirs)
    await store.set_experiment_key(draft_id, benchmark_id or await _fresh_draft_key(settings, store, row["name"], draft_id))
    return _draft(await _owned(draft_id, caller))


async def list_drafts(settings: EvalSettings, caller: str | None, limit: int) -> list[DraftSummary]:
    """api 1.89: the caller's own drafts, newest first, never anyone else's. No caller identity is
    403, as create_draft refuses one. ``settings`` is the app's, as every draft function takes it."""
    if not caller:
        raise DraftForbidden("No caller identity was forwarded, so there are no drafts to list")
    store = _lakebase_store()
    rows = await store.list_for(caller, limit)
    return [DraftSummary.model_validate({**{key: row[key] for key in (
        "draft_id", "name", "revision", "question_count", "updated_at")},
        "revision_saved": row.get("saved_revision") == row["revision"],
        # api 1.104: the draft's target; a store row without them (an older fake) lists them as null
        "benchmark_id": row.get("benchmark_id"), "base_version": row.get("base_version")}) for row in rows]


async def read_draft(settings: EvalSettings, draft_id: str, caller: str | None) -> Draft:
    """The draft, for its owner. 404 for anyone else, as for an unknown draft."""
    return _draft(await _owned(draft_id, caller))


async def edit_draft(settings: EvalSettings, draft_id: str, revision: int, edits: list[DraftEdit],
                     caller: str | None, accept: Callable[[str], dict] | None = None,
                     turns: Callable[[str], dict] | None = None) -> DraftEditResult:
    """Apply the edits in order, all or none, and write the next revision. ``revision`` is the one the caller read:
    any other current revision is 409 and nothing is written. A question that doesn't meet question_set 1.12 is 422.
    An accept_answer edit reads its answer through ``accept`` (accept_resolver), and an add_conversation edit (lane
    B22) each of its turns through ``turns`` (turn_resolver), before anything is applied. question_set 1.31 (lane
    B28m): the sources the stored draft held with no lasting identity are dropped by this write and named."""
    row, unkept = _held(await _owned(draft_id, caller))
    _check_revision(row, revision)
    if _generated_draft(row):  # 1.102: a generated item's ground truth is corrected; the item stays generate's
        for index, edit in enumerate(edits):
            if edit.op in ("add", "remove", "add_conversation", "add_turn"):
                raise DraftInvalid(f"edits[{index}].op", "a generated benchmark's questions are its items: correct them, "
                                                         "don't add or remove them")
            if "expected_tools" in edit.model_fields_set:  # question_set 1.20: a correction holds no tools yet
                raise DraftInvalid(f"edits[{index}].expected_tools", "a generated item's expected tools can't be set yet")
            if "personas" in edit.model_fields_set:  # 1.114: a correction holds no persona expectations yet
                raise DraftInvalid(f"edits[{index}].personas", "a generated item's persona expectations can't be set yet")
            text = next((q["question"] for q in row["questions"] if q["id"] == edit.question_id), None)
            if edit.op == "edit" and "question" in edit.model_fields_set and edit.question != text:
                raise DraftInvalid(f"edits[{index}].question", "a generated item's question is generate's")
    answers: dict[int, dict] = {}
    for index, edit in enumerate(edits):
        if edit.op != "accept_answer":
            continue
        if not edit.observation_ref:
            raise DraftInvalid(f"edits[{index}].observation_ref", "required for accept_answer")
        if accept is None:
            raise DraftInvalid(f"edits[{index}].op", "accept_answer needs the caller's sign-in")
        answers[index] = await asyncio.to_thread(accept, edit.observation_ref)
    for index, edit in enumerate(edits):  # Every turn read as the caller, then checked as one
        if edit.op != "add_conversation":
            continue
        if not edit.turns:
            raise DraftInvalid(f"edits[{index}].turns", "required for add_conversation")
        if len(set(edit.turns)) != len(edit.turns):
            raise DraftInvalid(f"edits[{index}].turns", "a turn is named twice")
        if turns is None:
            raise DraftInvalid(f"edits[{index}].op", "add_conversation needs the caller's sign-in")
        held = []
        for k, ref in enumerate(edit.turns):
            try:
                held.append(await asyncio.to_thread(turns, ref))
            except _TurnNotHeld:
                raise DraftInvalid(f"edits[{index}].turns[{k}]", "a run's answer, not a turn of a conversation held "
                                                                 "live in Chat") from None
        _one_conversation(held, index)
        answers[index] = held
    for index, edit in enumerate(edits):  # The one held turn read as the caller, as add_conversation reads each
        if edit.op != "add_turn":
            continue
        if not edit.observation_ref:
            raise DraftInvalid(f"edits[{index}].observation_ref", "required for add_turn")
        if edit.turn is None:
            raise DraftInvalid(f"edits[{index}].turn", "required for add_turn")
        if turns is None:
            raise DraftInvalid(f"edits[{index}].op", "add_turn needs the caller's sign-in")
        try:
            answers[index] = await asyncio.to_thread(turns, edit.observation_ref)
        except _TurnNotHeld:
            raise DraftInvalid(f"edits[{index}].observation_ref", "a run's answer, not a turn of a conversation held "
                                                                  "live in Chat") from None
    questions = [dict(q) for q in row["questions"]]
    dropped: list[DroppedCitation] = list(unkept)
    for index, edit in enumerate(edits):
        dropped += _apply(questions, edit, index, answers.get(index))
    _check_bounds(questions, edits, len(row["questions"]))
    if questions:
        _check_document(row["name"], questions)
    if not await _lakebase_store().replace(draft_id, revision, questions, datetime.now(UTC)):
        raise StaleRevision()  # another write landed between the read and the compare-and-set
    draft = _draft(await _owned(draft_id, caller))
    return DraftEditResult(**_fields(draft), dropped_citations=dropped, proposed_facts=_proposals(edits, answers, draft))


async def import_csv(settings: EvalSettings, draft_id: str, revision: int, content: bytes,
                     caller: str | None) -> DraftCsvResult:
    """Each CSV row as an add edit with origin csv, at the revision the caller read,
    through the draft's own check. A row that fails is refused alone, its reason in words; the rest are added in one
    write of the next revision (none added: nothing written). A file that can't be read as a whole is 422."""
    from backend.services import genie_one_eval_benchmark_csv as benchmark_csv

    stored = await _owned(draft_id, caller)
    row, held = _held(stored)  # question_set 1.31: a held snippet goes with this import's write
    _check_revision(row, revision)
    try:
        parsed = benchmark_csv.parse(content)
    except benchmark_csv.CsvRefused as exc:
        raise DraftError(422, exc.detail) from None
    questions = [dict(q) for q in row["questions"]]
    reports: list[CsvRowReport] = []
    for line in parsed:
        reason = line.reason
        if reason is None:
            edit = DraftEdit(op="add", question_id=line.question_id, question=line.question,
                             expected_answer=line.expected_answer, expected_sources=line.expected_sources,
                             expected_tools=line.expected_tools, origin="csv")
            candidate = [dict(q) for q in questions]
            try:
                _apply(candidate, edit, 0)
                _check_bounds(candidate, [edit], len(questions))
                _check_document(row["name"], candidate)
            except DraftInvalid as exc:
                reason = _row_reason(exc)
            else:
                questions = candidate
        reports.append(CsvRowReport(row=line.row, status="refused" if reason else "added",
                                    question_id=None if reason else line.question_id, reason=reason))
    if any(r.status == "added" for r in reports):
        if not await _lakebase_store().replace(draft_id, revision, questions, datetime.now(UTC)):
            raise StaleRevision()
        row = await _owned(draft_id, caller)
        reply = _draft(row)  # the write dropped the held sources: name them
        return DraftCsvResult(**_fields(reply), dropped_citations=held, rows=reports)
    return DraftCsvResult(**_draft(stored).model_dump(), rows=reports)  # nothing written: the read's own naming


def _row_reason(exc: DraftInvalid) -> str:
    """The draft check's refusal of one CSV row, in words naming the column (never the cell's text). A row
    the full draft can't take says so, with the limit."""
    if exc.field == "questions":
        return f"the draft is full: {exc.detail.partition(': ')[2]}"
    if exc.field.endswith(".question_id"):
        return "question: the same question is already in the draft or earlier in the file"
    column = "expected_sources" if ".expected_sources" in exc.field else "expected_answer" if ".expected_answer" in exc.field \
        else "expected_tools" if ".expected_tools" in exc.field else "question"
    _, _, message = exc.detail.partition(": ")
    return f"{column}: {message or exc.detail}"


def _waits(question: dict) -> bool:
    """Graded Wrong and not yet given facts, so save leaves it out. A conversation waits
    while any of its turns does."""
    if question.get("turns"):
        return any(_waits(turn) for turn in question["turns"])
    return bool(question.get("needs_facts")) and not question.get("expected_facts")


ITEM_KIND_TAG = "item_kind"  # mlflow_conventions authored_record.conversation: tags.item_kind
CONVERSATION_KIND = "conversation"  # question_set question_kinds


def _conversation_record(question: dict, saver: str | None = None) -> dict:
    """One record for a conversation. inputs.turns
    [{turn, question}]; expectations.turns, each turn's ground truth in the record's own names, its empty values left
    out and a turn with none left out; goal; tags.item_kind conversation. The question-level ground truth is left out.
    tags.graded_by only when one person's Right verdict kept every turn; graded_wrong_by the saver when a
    needs_facts turn is saved with its facts."""
    turns = question["turns"]
    base = mlflow_uc.authored_record(Question(id=question["id"], question=turns[0]["question"]),
                                     origin=question.get("origin") or "chat")
    expected = []
    for turn in turns:
        entry = {mlflow_uc.EXPECTED_RESPONSE: turn.get("expected_answer"),
                 "expected_facts": list(turn.get("expected_facts") or []),
                 "expected_sources": [dict(s) for s in turn.get("expected_sources") or []],
                 mlflow_uc.EXPECTED_TOOL_CALLS: [dict(t) for t in turn.get("expected_tools") or []]}
        kept = {key: value for key, value in entry.items() if value}
        if kept:
            expected.append({"turn": turn["turn"], **kept})
    graders = {turn.get("graded_by") for turn in turns}
    tags = {**base["tags"], ITEM_KIND_TAG: CONVERSATION_KIND}
    if len(graders) == 1 and None not in graders:
        tags["graded_by"] = str(graders.pop())
    if saver and any(turn.get("needs_facts") and turn.get("expected_facts") for turn in turns):
        tags[mlflow_uc.GRADED_WRONG_BY] = str(saver)
    expectations = {key: value for key, value in (("turns", expected), ("goal", question.get("goal"))) if value}
    return {"inputs": {**base["inputs"], "turns": [{"turn": t["turn"], "question": t["question"]} for t in turns]},
            "expectations": expectations, "tags": tags}


def _record(question: dict, saver: str | None = None) -> dict:
    """A draft question as its benchmark record (mlflow_conventions datasets.benchmark 1.31). A question
    graded Wrong (needs_facts) and saved with its facts records its saver as who graded it Wrong (graded_wrong_by)."""
    if question.get("turns"):  # A conversation is one record, its turns inside it
        return _conversation_record(question, saver)
    as_question = Question(id=question["id"], question=question["question"],
                           expected_answer=question.get("expected_answer"),
                           expected_facts=list(question.get("expected_facts") or []),
                           expected_sources=[ExpectedSource(**s) for s in question.get("expected_sources") or []],
                           # 1.112: none is "not declared", never an empty declaration
                           expected_tools=[ExpectedTool(**t) for t in question["expected_tools"]]
                           if question.get("expected_tools") else None,
                           personas=question.get("personas") or None)  # 1.114
    wrong = saver if question.get("needs_facts") and question.get("expected_facts") else None
    return mlflow_uc.authored_record(as_question, origin=question.get("origin") or "chat",
                                     graded_wrong_by=wrong, **{key: question.get(key) for key in _GRADING})


def _wrong_conversation(question: dict) -> bool:
    """Live drafts know which turn was Wrong. A draft seeded from MLflow only knows the aggregate grade."""
    turns = question.get("turns")
    return bool(turns) and (bool(question.get("needs_facts")) or any(turn.get("needs_facts") for turn in turns))


def _carry_conversation_grades(records: list[dict], prior: list[dict] | None) -> None:
    """A saved Wrong is a conversation-level tag. Never guess a turn or attribute it to a new saver."""
    if not prior:
        raise benchmarks.StaleVersion()
    by_id = {mlflow_uc.record_fields(r)["question_id"]: r for r in prior}
    if len(by_id) != len(prior):
        raise benchmarks.StaleVersion()
    for record in records:
        tags = record["tags"]
        if tags.get(ITEM_KIND_TAG) != CONVERSATION_KIND:
            continue
        old = by_id.get(mlflow_uc.record_fields(record)["question_id"])
        grade = mlflow_uc.saved_grade_of(old) if old else None
        if grade and grade[0] == "wrong":
            restored = {**tags, mlflow_uc.GRADED_WRONG_BY: grade[1]}
            if mlflow_uc.same_record({**record, "tags": restored}) == mlflow_uc.same_record(old):
                record["tags"] = restored


def _generated_draft(row: dict) -> bool:
    """1.39: a draft opened on a generated benchmark: its questions are the version's items."""
    return any(q.get("origin") == "generated" for q in row["questions"])


def _ground_truth(question: dict) -> tuple:
    return (question.get("expected_answer") or None, list(question.get("expected_facts") or []),
            [{"kind": s["kind"], "ref": s["ref"]} for s in question.get("expected_sources") or []])


def _unavailable_calculation() -> DraftInvalid:
    return DraftInvalid("calculation_replacements", "the selected calculation is unavailable; review the benchmark")


def _corrections(row: dict, records: list[dict], caller: str, *, replacements: dict[str, str] | None = None,
                 items: dict[str, BenchmarkItem] | None = None) -> dict[str, Correction]:
    """A changed expectation or an explicit selection. Text and facts never imply a calculation."""
    before = {f["question_id"]: f for f in (mlflow_uc.record_fields(r) for r in records)}
    questions = {q["id"]: q for q in row["questions"]}
    if (before.keys() != questions.keys() or len(before) != len(row["questions"])
            or any(q["question"] != before[k]["question"] for k, q in questions.items())):
        raise benchmarks.StaleVersion()
    selected = {}
    if replacements:
        if (not items or row["questions"][0].get("_calculation_pin") != _calculation_pin(items, records)
                or set(replacements) & set(replacements.values())):
            raise _unavailable_calculation()
        options = recurring.options(items.values())
        for target, source in replacements.items():
            if (source not in options.get(target, {})
                    or _option(items, target, source) not in questions[target].get("calculation_options", [])):
                raise _unavailable_calculation()
            selected[target] = options[target][source]
    now = datetime.now(UTC)
    out = {}
    for q in row["questions"]:
        was = before.get(q["id"])
        calc = selected.get(q["id"])
        if was is None or (not calc and _ground_truth(q) == _ground_truth(was)):
            continue
        answer, facts, refs = _ground_truth(q)  # compared by kind and ref; the correction keeps each name
        sources = [dict(s) for s in q.get("expected_sources") or []]
        if calc and refs == _ground_truth(was)[2]:
            previous = items[q["id"]].correction
            if previous is None or previous.expected_sources is None:
                sources = None  # leave accepted_sources in force; [] explicitly removes them
        # The draft and revision saved, so the version names its save.
        out[q["id"]] = Correction(expected_answer=answer, expected_facts=facts, expected_sources=sources,
                                  corrected_by=caller, corrected_at=now, draft_id=row["draft_id"],
                                  draft_revision=row["revision"], **({"calculation": calc} if calc else {}))
    return out


def _saved_by_this_draft(settings: EvalSettings, benchmark, row: dict, replacements: dict | None) -> tuple[int, str]:
    """A lost acknowledgement is not a lost dataset write. Require the complete version and the exact save."""
    written = row["base_version"] + 1
    records, items = benchmarks.published_version(settings, benchmark, written)
    ours = {k: i.correction for k, i in items.items() if i.correction and i.correction.draft_id == row["draft_id"]
            and i.correction.draft_revision == row["revision"]}
    selections = {k: c.calculation.source_item_id for k, c in ours.items()
                  if c.calculation and c.calculation.base_version == row["base_version"]}
    if not ours or set(items) != {q["id"] for q in row["questions"]} or selections != (replacements or {}):
        raise benchmarks.StaleVersion()
    _preview(row["questions"], items, records)
    return written, benchmarks.dataset_name(settings, row["benchmark_id"], written)


def _write_curated(settings: EvalSettings, row: dict, viewer: Viewer | None,
                   replacements: dict[str, str] | None = None) -> tuple[int, str]:
    """api 1.39: The generated benchmark's curated version base_version + 1, the draft's edits
    as the items' corrections. 409 while a generate run holds the scope or when base_version isn't the newest."""
    benchmark = benchmarks.read(settings, row["benchmark_id"], for_draft=True)
    if benchmark.source != "generated" or not benchmark.scope_id:
        raise benchmarks.StaleVersion()
    benchmarks.require_owner(settings, benchmark, viewer)
    base = row["base_version"] or 0
    # The scope is held for the check and the write, so a generate start in between is refused in words
    with benchmarks.curated_hold(settings, benchmark.scope_id, row["owner"]):
        latest = benchmarks.latest_version(settings, benchmark)
        if latest == base + 1:
            return _saved_by_this_draft(settings, benchmark, row, replacements)
        if latest != base:
            raise benchmarks.StaleVersion()
        records, items = benchmarks.published_version(settings, benchmark, base)
        clean, _ = _held(row)
        corrections = _corrections(clean, records, row["owner"], replacements=replacements, items=items)
        if not corrections:
            raise DraftInvalid("questions", "no question's expected answer, facts or sources changed; nothing to save")
        benchmarks.store_curated(settings, benchmark.scope_id, base + 1, corrections)
        return _saved_by_this_draft(settings, benchmark, row, replacements)


def _check_receipt(row: dict, key: str, version: int, revision: int, replacements: dict | None) -> None:
    """The read-back after a conditional acknowledgement and a repeated Save require the same proof."""
    _check_revision(row, revision)
    receipt = row["questions"][0].get("_saved_calculation") or {}
    saved = receipt.get("selection") if receipt.get("revision") == revision else None
    if (row.get("benchmark_id") != key or row.get("base_version") != version
            or row.get("saved_revision") != revision or saved != replacements):
        raise StaleRevision("stale_version")


def benchmark_name(typed: str | None, draft_name: str, today) -> str:
    """api 1.120: the name a new benchmark takes at a draft's first save, the one rule: the
    name typed at the save, else the dated default "<draft name> <YYYY-MM-DD>" (the save's UTC date), so two saves of
    Chat's drafts on two days never share a name."""
    if isinstance(typed, str) and typed.strip():
        return typed.strip()
    return f"{draft_name.strip()} {today.isoformat()}"


async def save_draft(settings: EvalSettings, draft_id: str, revision: int, caller: str | None,
                     viewer: Viewer | None = None, saver_id: Callable[[], str | None] | None = None,
                     name: str | None = None, *, calculation_replacements: dict[str, str] | None = None) -> SavedVersion:
    """Validate the draft as question set 1.12 and write its benchmark's next version. The reply's
    question_set_ref is the version's dataset, the ref POST /runs takes. Save makes no run and changes no question.
    api 1.39: A draft on a generated benchmark writes its curated version (``viewer``: the owner rule).
   : ``saver_id`` reads the caller's Databricks user id, recorded on each question they graded Wrong.
    question_set 1.31: the version is written without the sources the draft held with no lasting
    identity (a snippet), and the reply names them."""
    stored = await _owned(draft_id, caller)
    row, held = _held(stored)
    _check_revision(row, revision)
    if calculation_replacements is not None and (
            not _generated_draft(row) or not isinstance(calculation_replacements, dict) or not calculation_replacements
            or not all(isinstance(k, str) and isinstance(v, str) for k, v in calculation_replacements.items())):
        raise _unavailable_calculation()
    if row["questions"] and _generated_draft(row):
        key, base = row["benchmark_id"], row.get("base_version") or 0
        if row.get("saved_revision") == revision:
            _check_receipt(row, key, base, revision, calculation_replacements)
            return SavedVersion(benchmark_id=key, version=base,
                                question_set_ref=benchmarks.dataset_name(settings, key, base), skipped=0,
                                dropped_citations=held)
        _check_document(row["name"], row["questions"])
        try:
            # Refresh metadata on the original questions, not the projection with dropped citations.
            version, ref = await asyncio.to_thread(_write_curated, settings, stored, viewer, calculation_replacements)
        except benchmarks.BenchmarkError as exc:
            raise _as_draft_error(exc) from None
        if calculation_replacements:
            stored["questions"][0]["_saved_calculation"] = {"revision": revision, "selection": calculation_replacements}
        await _lakebase_store().set_target(draft_id, key, version, revision, {"questions": stored["questions"]})
        _check_receipt(await _owned(draft_id, caller), key, version, revision, calculation_replacements)
        return SavedVersion(benchmark_id=key, version=version, question_set_ref=ref, skipped=0, dropped_citations=held)
    if not row["questions"]:
        raise DraftInvalid("questions", "a draft needs at least one question to save")
    kept = [q for q in row["questions"] if not _waits(q)]
    skipped = len(row["questions"]) - len(kept)
    if not kept:
        raise DraftInvalid("questions", "every question waits for facts; add facts to save")
    _check_document(row["name"], kept)
    key, base = row.get("benchmark_id"), row.get("base_version") or 0
    if key and row.get("saved_revision") == revision:  # this revision is saved: the same reply, nothing written
        return SavedVersion(benchmark_id=key, version=base, question_set_ref=benchmarks.dataset_name(settings, key, base),
                            skipped=skipped, dropped_citations=held)
    store = _lakebase_store()
    try:
        if not key:  # the draft starts its benchmark; the target is kept at once, so a retry writes into the same one
            started = await asyncio.to_thread(benchmarks.create_for_draft, settings,
                                              benchmark_name(name, row["name"], datetime.now(UTC).date()),
                                              row["owner"], draft_id, row.get("experiment_key"),
                                              await _lakebase_store().experiment_keys(draft_id))
            key, base = started.benchmark_id, 0
            await store.set_target(draft_id, key, base, None)
        version = base + 1
        wrong_thread = any(_wrong_conversation(q) for q in kept)
        wrong = wrong_thread or any(q.get("needs_facts") for q in kept)
        saver = await asyncio.to_thread(benchmarks.caller_of, saver_id) if wrong else None
        records = [_record(q, saver) for q in kept]
        if base and wrong_thread:
            prior = await asyncio.to_thread(benchmarks.version_records, settings, key, base)
            _carry_conversation_grades(records, prior)
        ref = await asyncio.to_thread(benchmarks.write_version, settings, key, version, records)
    except benchmarks.BenchmarkError as exc:
        raise _as_draft_error(exc) from None
    await store.set_target(draft_id, key, version, revision)
    return SavedVersion(benchmark_id=key, version=version, question_set_ref=ref, skipped=skipped, dropped_citations=held)
