"""Idempotent writes: every row is upserted by its primary key with MERGE."""

from __future__ import annotations

import json
import posixpath
import re
from datetime import datetime, timezone

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.recommendation import Recommendation
from genie_one_eval.contracts.score import Score
from genie_one_eval.store.ddl import (
    CALIBRATIONS,
    DIAGNOSES,
    MAP_SNAPSHOTS,
    MEMORY_RESULTS,
    OBSERVATIONS,
    QUESTION_EVALUATION_RESULTS,
    QUESTIONS,
    QUESTION_SET_VERSIONS,
    RECOMMENDATIONS,
    RUN_EVALUATION_RESULTS,
    RUNS,
    SCORES,
    LEGACY_VERIFICATIONS,
    VERIFICATIONS,
    Table,
    existing_columns,
    table_name,
)
from genie_one_eval.store.sql import Files, Param, SqlExecutor, ident, literal

MERGE_BATCH = 50
# The tables a run's write replaces: table -> the check_id its rows are limited to.
REPLACED: dict[str, str | None] = {"diagnoses": None, "recommendations": None, "scores": "recommendation"}
# One path segment: a run ID, question ID or file name. No separators, and it can't be "." or "..".
_SEGMENT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")


def safe_segment(value: str) -> str:
    if not isinstance(value, str) or not _SEGMENT.match(value) or value in (".", ".."):
        raise ValueError(f"not a safe path segment: {value!r}")
    return value


def contained(path: str, root: str) -> str:
    """``path`` normalized, if it is strictly inside ``root``; otherwise an error."""
    norm = posixpath.normpath(path)
    if norm != path or not norm.startswith(root.rstrip("/") + "/"):
        raise ValueError(f"path {path!r} is outside {root}")
    return norm


def to_param_value(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat()
    return str(value)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def key_of(table: Table, row: dict) -> tuple:
    """A row's primary key with each key_nulls column read as its value when null (uc 1.40): a null persona is base."""
    return tuple(row.get(k) if row.get(k) is not None or table.null_value(k) is None else table.null_value(k)
                 for k in table.primary_key)


def _match(table: Table, key: str) -> str:
    """One side of a key condition: ``t.`k`` or, for a key_nulls column, ``coalesce(t.`k`, 'value')``."""
    value = table.null_value(key)
    if value is None:
        return f"{{side}}.{ident(key)}"
    return f"coalesce({{side}}.{ident(key)}, {literal(value)})"


class StoreWriter:
    executor: SqlExecutor
    files: Files | None
    catalog: str
    schema: str
    # Only the per-task store used by an installed, opted-in prepare binds a dispatch.
    prepare_dispatch: tuple[str, int] | None = None

    def full(self, table: Table) -> str:
        return table_name(self.catalog, self.schema, table.name)

    def volume_root(self, volume: str) -> str:
        return "/".join(["/Volumes", self.catalog, self.schema, safe_segment(volume)])

    def volume_path(self, volume: str, *parts: str) -> str:
        """A file path inside one of the engine's volumes; every segment is checked, and the
        normalized result must still be inside that volume."""
        root = self.volume_root(volume)
        return contained("/".join([root, *(safe_segment(p) for p in parts)]), root)

    def _merge_sql(self, table: Table, batch: list[dict], *, empty: bool = False,
                   insert_only: bool = False) -> tuple[str, list[Param]]:
        """One MERGE from VALUES. ``empty``: the source is one typed row of nulls filtered out by
        ``WHERE 1 = 0``, a typed empty set. ``insert_only``: no ``WHEN MATCHED`` clause, so a
        row whose key the table already holds is left as it is."""
        names = [c.name for c in table.columns]
        params: list[Param] = []
        tuples = []
        for i, row in enumerate([{}] if empty else batch):
            markers = []
            for c in table.columns:
                p = f"r{i}_{c.name}"
                params.append(Param(p, to_param_value(row.get(c.name)), c.type))
                markers.append(f":{p}")
            tuples.append("(" + ", ".join(markers) + ")")
        on = " AND ".join(
            f"{_match(table, k).format(side='t')} = {_match(table, k).format(side='s')}" for k in table.primary_key)
        sql = (
            f"MERGE INTO {self.full(table)} AS t USING (SELECT * FROM VALUES {', '.join(tuples)} "
            f"AS v({', '.join(ident(n) for n in names)}){' WHERE 1 = 0' if empty else ''}) AS s ON {on} "
            + ("" if insert_only else "WHEN MATCHED THEN UPDATE SET * ") + "WHEN NOT MATCHED THEN INSERT *"
        )
        return sql, params

    def merge(self, table: Table, rows: list[dict]) -> None:
        """Upsert rows keyed by the table's primary key; a later duplicate key in ``rows`` wins."""
        unique = {key_of(table, r): r for r in rows}
        rows = list(unique.values())
        for start in range(0, len(rows), MERGE_BATCH):
            self.executor.execute(*self._merge_sql(table, rows[start : start + MERGE_BATCH]))

    def insert_new(self, table: Table, rows: list[dict]) -> None:
        """Insert the rows whose primary key the table lacks; a key it already holds keeps its row, so a
        concurrent writer's row is never overwritten (the caller re-reads to see whether it won)."""
        keys = [key_of(table, r) for r in rows]
        if len(set(keys)) != len(keys):
            raise ValueError(f"{table.name}: an insert lists a key twice")
        for start in range(0, len(rows), MERGE_BATCH):
            self.executor.execute(*self._merge_sql(table, rows[start : start + MERGE_BATCH], insert_only=True))

    def replace_for_run(self, table: Table, run_id: str, rows: list[dict]) -> None:
        """Replace the run's rows of ``table`` with ``rows``, its full new set, in one MERGE whose
        ``WHEN NOT MATCHED BY SOURCE`` clause deletes the run's rows the set no longer holds.
        One statement, never batched and never skipped: an empty set is a typed empty source, so it
        still removes the old rows. Only for the three tables ADR-108 names; ``scores`` only for
        check ``recommendation``. A row of another run, or another check, is refused before any
        statement runs."""
        if table.name not in REPLACED:
            raise ValueError(f"{table.name}: not a table a run's write replaces (ADR-108)")
        check_id = REPLACED[table.name]
        for r in rows:
            if r.get("run_id") != run_id or (check_id is not None and r.get("check_id") != check_id):
                raise ValueError(f"{table.name}: a replace for run {run_id} holds another run's or check's row")
        unique = list({key_of(table, r): r for r in rows}.values())
        sql, params = self._merge_sql(table, unique, empty=not unique)
        scope = " AND t.`check_id` = 'recommendation'" if check_id is not None else ""
        sql += f" WHEN NOT MATCHED BY SOURCE AND t.`run_id` = :run_id{scope} THEN DELETE"
        self.executor.execute(sql, [*params, Param("run_id", run_id)])

    # --- runs ---------------------------------------------------------------

    def create_run(
        self,
        *,
        run_id: str,
        question_set_ref: str,
        triggered_by: str,
        eval_identity: str,
        repeats: int,
        config_json: str | None = None,
        status: str = "queued",
        started_at: datetime | None = None,
    ) -> None:
        """Write a new run's row. The merge sets every column, so on an existing run it would
        clear what the phases wrote (``question_set_version``, ``scope``); callers check first."""
        self.merge(
            RUNS,
            [
                {
                    "run_id": run_id,
                    "question_set_ref": question_set_ref,
                    "status": status,
                    "triggered_by": triggered_by,
                    "eval_identity": eval_identity,
                    "repeats": repeats,
                    "config_json": config_json,
                    "started_at": started_at or utcnow(),
                }
            ],
        )

    def update_run(self, run_id: str, *, expected_publication_id: str | None = None, **fields) -> int | None:
        """A write that sets ``status`` leaves a cancelled row as it is (uc 1.19): only the
        router's cancel writes ``cancelled``, and the task it stopped mustn't mark it failed.
        A write that sets ``publication_id`` commits conditionally (uc 1.84): when
        ``expected_publication_id`` is given (explicit re-grade supersede), it requires
        ``publication_id = :expected_publication_id``; otherwise it requires
        ``publication_id IS NULL``. Even the same decision digest may have a different report and cost.
        Returns the affected row count when the SQL engine reports ``num_affected_rows``."""
        unknown = set(fields) - {c.name for c in RUNS.columns}
        if unknown:
            raise ValueError(f"not updatable run columns: {sorted(unknown)}")
        sets, params = [], [Param("run_id", run_id)]
        for name, value in fields.items():
            sets.append(f"{ident(name)} = :{name}")
            params.append(Param(name, to_param_value(value), RUNS.col(name).type))
        live = " AND `status` <> 'cancelled'" if "status" in fields else ""
        if self.prepare_dispatch is not None:
            bound_id, job_run_id = self.prepare_dispatch
            if run_id != bound_id or type(job_run_id) is not int or job_run_id <= 0 or "job_run_id" in fields:
                raise ValueError("publication_dispatch_mismatch")
            live += " AND `job_run_id` = :expected_job_run_id"
            params.append(Param("expected_job_run_id", str(job_run_id), RUNS.col("job_run_id").type))
            if "publication_required_version" in fields:
                live += (" AND `phase` IS NULL AND `question_set_version` IS NULL AND `publication_id` IS NULL"
                         " AND `publication_required_version` IS NULL AND `publication_meta_json` IS NULL"
                         " AND `status` IN ('running')")
        pub = ""
        if "publication_id" in fields and fields["publication_id"] is not None:
            if expected_publication_id is not None:
                pub = " AND `publication_id` = :expected_publication_id"
                params.append(Param("expected_publication_id", expected_publication_id))
            else:
                pub = " AND `publication_id` IS NULL"
        result = self.executor.execute(
            f"UPDATE {self.full(RUNS)} SET {', '.join(sets)} WHERE `run_id` = :run_id{live}{pub}", params)
        affected = None
        if result and result.rows and result.columns and result.columns[0].get("name") == "num_affected_rows":
            try:
                affected = int(result.rows[0][0])
            except (TypeError, ValueError, IndexError):
                affected = None
        if self.prepare_dispatch is not None and "publication_required_version" in fields and affected != 1:
            from genie_one_eval.store.publication import PublicationConflictError

            raise PublicationConflictError("publication_prepare_unconfirmed")
        return affected

    def stage_question_results(self, rows: list[dict]) -> None:
        """Stage versioned question_evaluation_results rows insert-only in bounded batches (uc 1.84)."""
        if rows:
            self.insert_new(QUESTION_EVALUATION_RESULTS, rows)

    def stage_run_measures(self, rows: list[dict]) -> None:
        """Stage versioned run_evaluation_results rows insert-only in bounded batches (uc 1.84)."""
        if rows:
            self.insert_new(RUN_EVALUATION_RESULTS, rows)

    # --- questions, observations, scores ------------------------------------

    def upsert_questions(self, run_id: str, kind: str, questions: list[Question]) -> None:
        self.merge(
            QUESTIONS,
            [
                {
                    "run_id": run_id,
                    "question_id": q.id,
                    # uc 1.56: a target set's question with turns is its conversation row
                    "kind": "conversation" if kind == "target" and q.turns else kind,
                    "question": q.question,
                    "expectations_json": json.dumps(q.expectations(), sort_keys=True),
                    "persona": q.persona,
                }
                for q in questions
            ],
        )

    def upsert_observation(self, obs: Observation, created_at: datetime | None = None) -> None:
        self.merge(
            OBSERVATIONS,
            [
                {
                    "run_id": obs.run_id,
                    "question_id": obs.question_id,
                    "repeat": obs.repeat,
                    "status": obs.status,
                    "latency_ms": obs.latency_ms,
                    "persona": obs.persona,
                    "run_as": obs.run_as,
                    "turn": obs.turn,  # uc 1.50: a scripted conversation's turn; null outside one (read as 0)
                    "observation": obs.to_json(),
                    "created_at": created_at or utcnow(),
                }
            ],
        )

    @staticmethod
    def _score_row(s: Score) -> dict:
        return {
            "run_id": s.run_id,
            "question_id": s.question_id,
            "repeat": s.repeat,
            "persona": s.persona or "base",  # uc 1.41: the persona's score is its own key; None is base
            "turn": s.turn,  # uc 1.56: a conversation turn's row; null on every other row (read as 0)
            "check_id": s.check_id,
            "outcome": s.outcome,
            "reason": s.reason,
            "grader_kind": s.grader_kind,
            "probability": s.probability,
            "grader_ref": s.grader_ref,
            "evidence_json": s.evidence_json(),
            "trace_id": s.trace_id,
        }

    def upsert_scores(self, scores: list[Score]) -> None:
        self.merge(SCORES, [self._score_row(s) for s in scores])

    def upsert_memory_results(self, rows: list[dict]) -> None:
        """The memory report's rows (attribution.memory.memory_rows), keyed by (run_id, persona,
        scenario_id): a re-run of publish replaces its own rows and no other run's. Reported, never scored."""
        self.merge(MEMORY_RESULTS, rows)

    def upsert_diagnoses(self, diagnoses: list[Diagnosis]) -> None:
        self.merge(DIAGNOSES, [d.to_row() for d in diagnoses])

    def upsert_recommendations(self, recommendations: list[Recommendation]) -> None:
        self.merge(RECOMMENDATIONS, [r.to_row() for r in recommendations])

    def upsert_verifications(self, rows: list[dict]) -> None:
        """Only legacy verdicts can be replaced, including during a reader-first rollout."""
        if not rows:
            return
        if any(row.get("publication_id") is not None for row in rows):
            raise ValueError("cannot_replace_revision")
        columns = existing_columns(self.executor, self.full(VERIFICATIONS))
        self.merge(VERIFICATIONS if "publication_id" in columns else LEGACY_VERIFICATIONS, rows)

    def stage_verifications(self, rows: list[dict]) -> None:
        if any(not re.fullmatch("[a-f0-9]{64}", row.get("publication_id") or "") for row in rows):
            raise ValueError("verification_revision_missing")
        self.insert_new(VERIFICATIONS, rows)

    # --- the run's reading, replaced on every grade ----------------------------------

    def replace_diagnoses(self, run_id: str, diagnoses: list[Diagnosis]) -> None:
        self.replace_for_run(DIAGNOSES, run_id, [d.to_row() for d in diagnoses])

    def replace_recommendations(self, run_id: str, recommendations: list[Recommendation]) -> None:
        self.replace_for_run(RECOMMENDATIONS, run_id, [r.to_row() for r in recommendations])

    def upsert_calibrations(self, rows: list[dict]) -> None:
        """The run's calibration rows (uc 1.34), upserted by (run_id, judge): a re-grade overwrites each judge's row,
        and nothing is deleted (the guard's run-scoped delete is ADR-108's three tables only)."""
        self.merge(CALIBRATIONS, rows)

    def upsert_map_snapshot(self, row: dict) -> None:
        """The run's map (uc 1.38), upserted by (run_id, scope): a re-grade overwrites it, and nothing is deleted."""
        self.merge(MAP_SNAPSHOTS, [row])

    def record_question_set_version(self, dataset_ref: str, question_set_ref: str, version: str,
                                    owners: list[str] | tuple[str, ...] | None) -> None:
        """uc 1.55: a YAML version's owners, inserted once by its dataset; a row already held keeps
        its owners, as the version is written once (question_set 1.3)."""
        self.insert_new(QUESTION_SET_VERSIONS, [{
            "dataset_ref": dataset_ref, "question_set_ref": question_set_ref, "question_set_version": version,
            "owners_json": json.dumps(list(owners or [])), "recorded_at": utcnow(),
        }])

    def replace_recommendation_scores(self, run_id: str, scores: list[Score]) -> None:
        """The run's ``recommendation`` / ``leakage`` rows (the firewall's), replaced."""
        self.replace_for_run(SCORES, run_id, [self._score_row(s) for s in scores])

    def write_raw(self, run_id: str, question_id: str, repeat: int, payload: dict) -> str:
        """The raw final poll, at the path ``observation.raw_ref`` points to."""
        if self.files is None:
            raise RuntimeError("no files client to write raw payloads with")
        if not isinstance(repeat, int) or isinstance(repeat, bool) or repeat < 1:
            raise ValueError(f"repeat: must be a positive integer, got {repeat!r}")
        path = self.volume_path("raw", run_id, question_id, f"{repeat}.json")
        self.files.write_bytes(contained(path, self.volume_root("raw")), json.dumps(payload, sort_keys=True).encode())
        return path
