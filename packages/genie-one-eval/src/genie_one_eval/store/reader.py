"""Reads of the engine's tables, with values coerced by the DDL column types."""

from __future__ import annotations

import json
from datetime import datetime, timezone

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.live import is_interactive
from genie_one_eval.contracts.recommendation import Recommendation
from genie_one_eval.contracts.run import KIND_GROUP, asking_group_ids
from genie_one_eval.rules.publication_proofs import selected_verification
from genie_one_eval.store.ddl import (
    BENCHMARK_ITEMS,
    CALIBRATIONS,
    DIAGNOSES,
    FIX_APPLICATIONS,
    GENERATE_RUNS,
    OBSERVATIONS,
    QUESTION_EVALUATION_RESULTS,
    QUESTIONS,
    RECOMMENDATIONS,
    RUN_EVALUATION_RESULTS,
    RUNS,
    SCORES,
    VERIFICATIONS,
    Table,
)
from genie_one_eval.store.sql import Param, SqlExecutor


def coerce(value, type_: str):
    if value is None:
        return None
    t = type_.upper()
    if t in ("INT", "BIGINT"):
        return int(value)
    if t == "DOUBLE":
        return float(value)
    if t == "BOOLEAN":
        return value if isinstance(value, bool) else str(value).lower() == "true"
    if t == "TIMESTAMP":
        if isinstance(value, datetime):
            return value
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    return value


RETEST = "retest"  # runs.config_json: the router's record of a retest (uc 1.20)


def _turn_of(row: dict) -> int:
    """A scores row's turn (uc 1.56): 0 for a question's own row (null, or a row from before uc 1.56)."""
    value = row.get("turn")
    return int(value) if value not in (None, "") else 0


def _figure_runs(rows: list[dict]) -> list[dict]:
    """The runs a figure, list, guard or verify reads: every run but a chat session's (uc 1.43). The one Python twin of the
    store's figure source (``_not_interactive``): the same test, on config_json's mode."""
    def interactive(row: dict) -> bool:
        try:
            config = json.loads(row.get("config_json") or "null")
        except ValueError:
            return False
        return is_interactive(config)

    return [row for row in rows if not interactive(row)]


def _config_doc(row: dict) -> object:
    """A run row's ``config_json`` as read, or None when it can't be read (the asking groups are then none)."""
    try:
        return json.loads(row.get("config_json") or "{}")
    except (TypeError, ValueError):
        return None


def _same_asker(run: dict):
    """The predicate of the runs a run's baseline may be (ID-5 item 5): the same kind, and for a group run the
    same asking groups. None when the run is a group run whose asking groups can't be read: it has no baseline."""
    kind = run.get("eval_identity")
    if kind != KIND_GROUP:
        return lambda r: r.get("eval_identity") == kind
    mine = asking_group_ids(_config_doc(run))
    if not mine:
        return None
    return lambda r: r.get("eval_identity") == KIND_GROUP and asking_group_ids(_config_doc(r)) == mine


def may_be_retest(run: dict) -> bool:
    """A run whose config_json records a retest, or can't be read as an object to show it doesn't."""
    try:
        config = json.loads(run.get("config_json") or "{}")
    except ValueError:
        return True
    return not isinstance(config, dict) or RETEST in config


class StoreReader:
    executor: SqlExecutor

    def select(self, table: Table, **where) -> list[dict]:
        """The rows where each column equals its value. Raises OSError on a result not shown
        complete: part of a table's rows is never read as all of them."""
        rows = self._physical_rows(table, **where)
        return _figure_runs(rows) if table is RUNS else rows

    def publication_candidate(self, run_id: str) -> dict:
        """The UPDATE sees every physical row, including rows omitted by the figures reader."""
        row, = self._physical_rows(RUNS, run_id=run_id)
        if not _figure_runs([row]) or row.get("run_id") != run_id:
            raise ValueError("publication_run_unconfirmed")
        return row

    def _physical_rows(self, table: Table, **where) -> list[dict]:
        cond = " AND ".join(f"`{k}` = :{k}" for k in where)
        params = [Param(k, str(v), table.col(k).type) for k, v in where.items()]
        result = self.executor.execute(f"SELECT * FROM {self.full(table)} WHERE {cond}", params)
        if result.incomplete is not None:
            raise OSError(f"{table.name}: read incomplete")
        types = {c.name: c.type for c in table.columns}
        return [{k: coerce(v, types.get(k, "STRING")) for k, v in r.items()} for r in result.dicts()]

    def get_run(self, run_id: str) -> dict | None:
        rows = self.select(RUNS, run_id=run_id)
        return rows[0] if rows else None

    def baseline_run(self, run_id: str) -> dict | None:
        """The run's baseline: the latest earlier run of the same question set
        (``question_set_ref``) that finished ``succeeded`` or ``partial``; None for a first run. A
        run with no start time is never a baseline, and neither is anything when this run has none.
        Nor is a retest (uc 1.20), or a run whose config_json can't show it isn't one.

        ADR-118 (ID-5 item 5): the baseline keys on the run's kind (``eval_identity``), so a group run never compares
        with an app or eval_sp run; a group run's baseline also asked as the same asking groups (the same group IDs)."""
        run = self.get_run(run_id)
        if not run or not run.get("question_set_ref") or run.get("started_at") is None:
            return None
        same_asker = _same_asker(run)
        if same_asker is None:
            return None
        earlier = [
            r for r in self.select(RUNS, question_set_ref=run["question_set_ref"])
            if r["run_id"] != run_id and r.get("status") in ("succeeded", "partial")
            and r.get("started_at") is not None and r["started_at"] < run["started_at"]
            and not may_be_retest(r) and same_asker(r)
        ]
        return max(earlier, key=lambda r: r["started_at"], default=None)

    def runs_sharing_asker(self, run: dict) -> list[dict]:
        """ADR-118 (ID-5 item 5): the other runs whose conversations this run's joins read: the same kind, and for a group
        run, a run that asked as one of the same asking groups (a conversation belongs to one group). A group run with no
        readable asking group shares with none. Each ``runs`` row, by run ID."""
        kind = run.get("eval_identity")
        if not kind:
            return []
        rows = self.select(RUNS, eval_identity=kind)
        if kind == KIND_GROUP:
            mine = asking_group_ids(_config_doc(run))
            rows = [r for r in rows if mine & asking_group_ids(_config_doc(r))]
        return sorted((r for r in rows if r.get("run_id") != run.get("run_id")), key=lambda r: r["run_id"])

    def previous_finished_run(self, run_id: str) -> dict | None:
        """What says which questions are hand-off-prone: ``baseline_run``'s rule,
        kept to runs of this run's ``eval_identity`` and ``question_set_version``, and for a group run its asking
        groups. None when this run has neither, or nothing matches."""
        run = self.get_run(run_id)
        keys = ("question_set_ref", "eval_identity", "question_set_version")
        if not run or run.get("started_at") is None or not all(run.get(k) for k in keys):
            return None
        same_asker = _same_asker(run)
        if same_asker is None:
            return None
        earlier = [
            r for r in self.select(RUNS, **{k: run[k] for k in keys})
            if r["run_id"] != run_id and r.get("status") in ("succeeded", "partial")
            and r.get("started_at") is not None and r["started_at"] < run["started_at"]
            and not may_be_retest(r) and same_asker(r)
        ]
        return max(earlier, key=lambda r: r["started_at"], default=None)

    def runs_in_progress(self, eval_identity: str, *, since: datetime, exclude_run_id: str) -> list[dict]:
        """``runs`` rows of that evaluation identity with status ``running`` and ``started_at >=
        since``, other than ``exclude_run_id``, by run ID (the history guard). A
        running row with no start time can't be shown old, so it counts as in progress."""
        rows = self.select(RUNS, eval_identity=eval_identity, status="running")
        return sorted(
            (r for r in rows if r["run_id"] != exclude_run_id and (r.get("started_at") is None or r["started_at"] >= since)),
            key=lambda r: r["run_id"],
        )

    def runs_in_progress_for_groups(self, group_ids, *, since: datetime, exclude_run_id: str) -> list[dict]:
        """ADR-118 (ID-5 item 4): the ``runs`` rows with status ``running``, ``started_at >= since`` and other than
        ``exclude_run_id``, that ask as one of ``group_ids``. The asking groups are read from each row's
        ``config_json.asking_groups``, so a row that names no group (or whose config can't be read) never matches
        a group, and an unreadable row is refused by the caller's ``except``, never read as "nothing running"."""
        wanted = set(group_ids)
        out = []
        for r in self.select(RUNS, status="running"):
            if r["run_id"] == exclude_run_id:
                continue
            if r.get("started_at") is not None and r["started_at"] < since:
                continue
            doc = json.loads(r["config_json"]) if r.get("config_json") else {}
            groups = doc.get("asking_groups") if isinstance(doc, dict) else None
            if any(isinstance(g, dict) and g.get("group_id") in wanted for g in (groups or [])):
                out.append(r)
        return sorted(out, key=lambda r: r["run_id"])

    def generate_runs_in_progress(self, *, since: datetime) -> list[dict]:
        """``generate_runs`` rows with status ``running`` and ``started_at >= since`` (review B P1-1): generate asks as
        eval_sp from its own job, so an evaluation run of that identity must see it. A running row with no start time
        counts as in progress, as ``runs_in_progress`` counts one."""
        rows = self.select(GENERATE_RUNS, status="running")
        return sorted(  # uc 1.51: a curated save's hold (kind curate) asks nothing, so it isn't in progress
            (r for r in rows if (r.get("started_at") is None or r["started_at"] >= since) and r.get("kind") is None),
            key=lambda r: r["generate_run_id"],
        )

    def eval_sp_runs(self) -> list[dict]:
        """Every ``runs`` row that asks as ``eval_sp`` (report/cost.py: another run of the same
        evaluation identity makes its Genie hours shared, uc 1.15). Raises OSError on a read not
        shown complete: a run missed would let shared usage count as this run's."""
        rows = self.executor.execute(f"SELECT * FROM {self.full(RUNS)} WHERE `eval_identity` = :eval_identity",
                                     [Param("eval_identity", "eval_sp")])
        if rows.incomplete is not None:
            raise OSError("runs: read incomplete")
        types = {c.name: c.type for c in RUNS.columns}
        return _figure_runs([{k: coerce(v, types.get(k, "STRING")) for k, v in r.items()} for r in rows.dicts()])

    def benchmark_items_at(self, benchmark_version: int) -> list[dict]:
        """Every benchmark_items row at this benchmark_version, of any scope: a dataset name holds the version and
        not the scope (its key isn't reversible), so the caller reads each row's scope (run_keys.benchmark_scope).
        Whole or OSError (select)."""
        return self.select(BENCHMARK_ITEMS, benchmark_version=benchmark_version)

    def generate_runs_of_version(self, scope_id: str, benchmark_version: int) -> list[dict]:
        """The generate runs that stored this benchmark_version of the scope (generate_runs.benchmark_version): the
        one whose summary_json holds the version's rubric items (benchmark 1.26). Whole or OSError (select)."""
        return self.select(GENERATE_RUNS, scope_id=scope_id, benchmark_version=benchmark_version)

    def questions(self, run_id: str) -> list[dict]:
        return sorted(self.select(QUESTIONS, run_id=run_id), key=lambda r: r["question_id"])

    def observations(self, run_id: str) -> list[Observation]:
        """The run's plain asks only: a scripted conversation's turn (turn 1 to n, uc 1.50) is never one of a
        question's repeats, so no base reader counts it as one. ``scripted_turns`` reads those."""
        return sorted((o for o in self.all_attempts(run_id) if not o.turn),
                      key=lambda o: (o.question_id, o.repeat))

    def scripted_turns(self, run_id: str) -> list[Observation]:
        """The run's scripted-conversation turns (turn 1 or more), in order: the simulator's own reads."""
        return sorted((o for o in self.all_attempts(run_id) if o.turn),
                      key=lambda o: (o.question_id, o.repeat, o.turn or 0))

    def all_attempts(self, run_id: str) -> list[Observation]:
        """One snapshot of plain asks and scripted turns for trace ownership checks."""
        return [Observation.from_json(r["observation"]) for r in self.select(OBSERVATIONS, run_id=run_id)]

    def diagnoses(self, run_id: str) -> list[Diagnosis]:
        rows = self.select(DIAGNOSES, run_id=run_id)
        return sorted((Diagnosis.from_row(r) for r in rows), key=lambda d: d.question_id)

    def recommendations(self, run_id: str) -> list[Recommendation]:
        rows = self.select(RECOMMENDATIONS, run_id=run_id)
        return sorted((Recommendation.from_row(r) for r in rows), key=lambda r: r.recommendation_id)

    def calibrations(self, run_id: str) -> list[dict]:
        """The run's judge calibration rows (uc 1.34), by judge."""
        return sorted(self.select(CALIBRATIONS, run_id=run_id), key=lambda r: r["judge"])

    def scores(self, run_id: str) -> list[dict]:
        """The run's question rows only: a conversation turn's rows (turn 1 or more, uc 1.56) count in no
        figure, so no figure reader sees them; ``turn_scores`` reads those."""
        return sorted(
            (r for r in self.select(SCORES, run_id=run_id) if not _turn_of(r)),
            key=lambda r: (r["question_id"], r["repeat"], r["check_id"]),
        )

    def turn_scores(self, run_id: str) -> list[dict]:
        """The run's conversation turn rows (uc 1.56), by question, turn, repeat and check."""
        return sorted(
            (r for r in self.select(SCORES, run_id=run_id) if _turn_of(r)),
            key=lambda r: (r["question_id"], _turn_of(r), r["repeat"], r["check_id"]),
        )

    # --- verify after apply (uc 1.20) ---------------------------------------------

    def runs_of_identity(self, eval_identity: str) -> list[dict]:
        """Every ``runs`` row that asks as ``eval_identity``, by run ID; what verify filters."""
        return sorted(self.select(RUNS, eval_identity=eval_identity), key=lambda r: r["run_id"])

    def questions_of_kind(self, kind: str) -> list[dict]:
        """Every run's ``questions`` rows of ``kind`` in one read, by run then question."""
        return sorted(self.select(QUESTIONS, kind=kind), key=lambda r: (r["run_id"], r["question_id"]))

    def recommendation_row(self, recommendation_id: str) -> Recommendation | None:
        rows = self.select(RECOMMENDATIONS, recommendation_id=recommendation_id)
        return Recommendation.from_row(rows[0]) if rows else None

    def fix_applications(self, recommendation_id: str) -> list[dict]:
        """The fix's ``fix_applications`` rows, oldest first (the newest applied_at wins)."""
        rows = self.select(FIX_APPLICATIONS, recommendation_id=recommendation_id)
        return sorted(rows, key=lambda r: r["applied_at"])

    def all_fix_applications(self) -> list[dict]:
        """Every ``fix_applications`` row in one read (the table holds a person's clicks), by
        recommendation then applied_at. Raises OSError on a read not shown complete: a missed
        newer row would make an older application look like the newest."""
        result = self.executor.execute(
            f"SELECT * FROM {self.full(FIX_APPLICATIONS)} WHERE `recommendation_id` IS NOT NULL")
        if result.incomplete is not None:
            raise OSError("fix_applications: read incomplete")
        types = {c.name: c.type for c in FIX_APPLICATIONS.columns}
        rows = [{k: coerce(v, types.get(k, "STRING")) for k, v in r.items()} for r in result.dicts()]
        return sorted(rows, key=lambda r: (r["recommendation_id"], r["applied_at"]))

    def verifications(self, recommendation_id: str, *, headers: dict[str, dict] | None = None) -> list[dict]:
        rows = self.select(VERIFICATIONS, recommendation_id=recommendation_id)
        if headers is None:
            headers = {rid: self.get_run(rid) or {} for rid in {r["retest_run_id"] for r in rows}}
        selected = (r for r in rows if r["retest_run_id"] in headers
                    and selected_verification(r, headers[r["retest_run_id"]]))
        return sorted(selected, key=lambda r: (r["verified_at"], r["retest_run_id"]))

    # --- versioned authoritative evaluation publication (Task 2A, uc 1.84) --------------------

    def question_evaluation_results(self, run_id: str, publication_id: str | None = None) -> list[dict]:
        """Committed question_evaluation_results rows for a run (uc 1.84). When ``publication_id`` is
        omitted, resolves ``runs.publication_id`` and returns [] if uncommitted so staged rows never leak."""
        pub_id = publication_id
        if pub_id is None:
            run = self.get_run(run_id)
            pub_id = run.get("publication_id") if run else None
        if not pub_id:
            return []
        return sorted(
            self.select(QUESTION_EVALUATION_RESULTS, run_id=run_id, publication_id=pub_id),
            key=lambda r: (r["question_id"], r["asker_ref"]),
        )

    def run_evaluation_results(self, run_id: str, publication_id: str | None = None) -> list[dict]:
        """Committed run_evaluation_results rows for a run (uc 1.84). When ``publication_id`` is
        omitted, resolves ``runs.publication_id`` and returns [] if uncommitted so staged rows never leak."""
        pub_id = publication_id
        if pub_id is None:
            run = self.get_run(run_id)
            pub_id = run.get("publication_id") if run else None
        if not pub_id:
            return []
        return sorted(
            self.select(RUN_EVALUATION_RESULTS, run_id=run_id, publication_id=pub_id),
            key=lambda r: (r["cohort"], r["asker_ref"], r["measure_id"]),
        )
