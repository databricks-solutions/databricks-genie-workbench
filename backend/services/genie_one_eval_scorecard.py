"""GET /runs/{run_id}/scorecard/by-level: a benchmark run's accuracy by answer-key level (api 1.61).

Built from Delta by the backend, never by importing the engine, as results.scorecard is. A question's
answer is its combined verdict of the one check its answer rule names (results.answer_check_of, 's CD2f). Its level is its benchmark item's key
strength read through LEVEL_OF_STRENGTH, the one map of package/benchmark.yaml §1b; an item that isn't in the version
is not_scored. Held-out questions sit in held_out only, so every other figure is over the rest of the run. A contaminated
question (runs.config_json.contaminated, recorded by prepare) is in no figure: not a level, the headline
or the held-out slice; its count and asset refs are sent instead.
"""

from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from math import sqrt
from statistics import NormalDist

from genie_one_eval.rules.answer import answer_check, answer_verdict, content_verdict, expectations_of
from genie_one_eval.rules.contamination import excluded_questions

from backend.models import (
    AnswerQuality,
    BenchmarkCoverage,
    BenchmarkItem,
    Contaminated,
    GenerateSummary,
    HeadlineAccuracy,
    HeldOutScore,
    LevelAccuracy,
    LevelScorecard,
    MeasureValue,
    ReviewSummary,
    RouteAndRelay,
    SafetySummary,
    WilsonInterval,
)
from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_review as review
from backend.services import genie_one_eval_scopes as scopes
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_levels import LEVEL_OF_STRENGTH
from backend.services.genie_one_eval_settings import EvalSettings

# package/benchmark.yaml 1.27 evidence, the floors' one home. Mirrored here as every list in the backend is; a test
# holds these equal to the contract.
MIN_HEADLINE = 20
MIN_HELD_OUT = 5
CONFIDENCE = 0.95

LEVELS: tuple[str, ...] = ("certified", "defined", "inferred", "handoff_check", "not_scored")
HEADLINE_LEVELS: tuple[str, ...] = ("certified", "defined")  # 1.61: Certified and Defined only
# The one level map (benchmark.yaml §1b) lives in genie_one_eval_levels, read by the scorecard and the review.
# JUDGE-1 (api 1.195): no per-run calibration. An AI judge's verdict counts wherever its check
# counts; judge quality is a release test (tests/unit/test_lane_b8_judge_calibration.py), so the answer rule is always
# given a trusted judge and the level scorecard's judge_trust is empty.
JUDGE_TRUSTED = True
RETIRED_AT_RUN_TIME = ("route_failed", "key_wrong")  # package/benchmark.yaml benchmark_items.retired_reason

_Z = NormalDist().inv_cdf(1 - (1 - CONFIDENCE) / 2)


class NoBenchmark(Exception):
    """The run didn't ask a generated benchmark (runs.benchmark_version is null)."""


def wilson_interval(passed: int, evaluable: int) -> WilsonInterval | None:
    """The Wilson score interval of ``passed`` out of ``evaluable`` at CONFIDENCE; None with
    nothing scored."""
    if evaluable <= 0:
        return None
    if not 0 <= passed <= evaluable:
        raise ValueError("passed must be between 0 and evaluable")
    n, p, z2 = evaluable, passed / evaluable, _Z * _Z
    denominator = 1 + z2 / n
    centre = (p + z2 / (2 * n)) / denominator
    half = _Z * sqrt(p * (1 - p) / n + z2 / (4 * n * n)) / denominator
    return WilsonInterval(low=max(0.0, centre - half), high=min(1.0, centre + half))


@dataclass(frozen=True)
class _Question:
    question_id: str
    item: BenchmarkItem | None
    level: str
    answer: str  # the combined rows_match verdict: pass | fail | not_evaluable | uncalibrated
    recorded_holdout: bool | None = None
    content: str = "not_evaluable"  # diagnosis 1.32: the answer's verdict before its route counts

    @property
    def held_out(self) -> bool:
        if self.recorded_holdout is not None:
            return self.recorded_holdout
        return self.item is not None and self.item.holdout


class _Checks:
    """The run's combined verdicts (repeat 0) by check and question, and which checks are AI judges."""

    def __init__(self, rows: list[dict]):
        self._verdicts = {(r["check_id"], r["question_id"]): (r["outcome"], r["reason"]) for r in rows}
        self._by_question: dict[str, list[dict]] = {}
        for r in rows:
            self._by_question.setdefault(r["question_id"], []).append(r)
        self.judges = sorted({r["check_id"] for r in rows if r["grader_kind"] == "ai"})
        # The judges that gave a verdict on this run (rows are read through score.counted_outcome).
        self.judged = {r["check_id"] for r in rows if r["grader_kind"] == "ai" and r["outcome"] in ("pass", "fail")}

    def rows(self, question_id: str) -> list[dict]:
        """The question's combined rows (check_id, outcome, reason, evidence_json), for the answer rule."""
        return self._by_question.get(question_id, [])

    def outcome(self, check_id: str, question_id: str) -> str | None:
        found = self._verdicts.get((check_id, question_id))
        return found[0] if found else None

    def reason(self, check_id: str, question_id: str) -> str | None:
        found = self._verdicts.get((check_id, question_id))
        return found[1] if found else None


def _answer(question_row: dict, checks: _Checks, trusted: bool) -> str:
    """A question's answer (CD2f, CD2g): its one verdict by the engine's rule (rules/answer.py answer_verdict) on its
    own expectations and combined rows, with the run's Correctness judge's trust; not_evaluable when no verdict."""
    question_id = question_row["question_id"]
    verdict = answer_verdict(answer_check(expectations_of(question_row)), checks.rows(question_id), trusted=trusted)
    return verdict or "not_evaluable"


def _content(question_row: dict, checks: _Checks) -> str:
    """diagnosis 1.32: what the answer says, before its route counts (rules/answer.py content_verdict)."""
    question_id = question_row["question_id"]
    return content_verdict(answer_check(expectations_of(question_row)), checks.rows(question_id)) or "not_evaluable"


def _tally(group: list[_Question], scored: bool) -> tuple[int, int]:
    """(evaluable, passed) of a group: a question is evaluable when its answer is pass or fail, and a
    level with no key (not scored) is never evaluable."""
    decided = [q for q in group if scored and q.answer in ("pass", "fail")]
    return len(decided), sum(q.answer == "pass" for q in decided)


def _accuracy(level: str, group: list[_Question]) -> LevelAccuracy:
    evaluable, passed = _tally(group, scored=level != "not_scored")
    return LevelAccuracy(
        level=level, value=passed / evaluable if evaluable else None, evaluable=evaluable,
        total=len(group), interval=wilson_interval(passed, evaluable))


def _by_level(questions: list[_Question]) -> list[LevelAccuracy]:
    return [_accuracy(level, [q for q in questions if q.level == level]) for level in LEVELS]


def _headline(questions: list[_Question]) -> HeadlineAccuracy:
    group = [q for q in questions if q.level in HEADLINE_LEVELS]
    evaluable, passed = _tally(group, scored=True)
    return HeadlineAccuracy(
        levels=list(HEADLINE_LEVELS), value=passed / evaluable if evaluable else None,
        evaluable=evaluable, total=len(group), interval=wilson_interval(passed, evaluable),
        indicative=evaluable < MIN_HEADLINE)


def _measure(checks: _Checks, check_id: str, questions: list[_Question], total: int) -> MeasureValue:
    """A check's MeasureValue over the questions it grades: passed of evaluable, with total the questions asked."""
    evaluable = passed = 0
    for q in questions:
        outcome = checks.outcome(check_id, q.question_id)
        if outcome in ("pass", "fail"):
            evaluable += 1
            passed += outcome == "pass"
    return MeasureValue(value=passed / evaluable if evaluable else None, evaluable=evaluable, total=total)


def _answer_measure(group: list[_Question]) -> MeasureValue:
    evaluable, passed = _tally(group, scored=True)
    return MeasureValue(value=passed / evaluable if evaluable else None, evaluable=evaluable, total=len(group))


def _route_and_relay(checks: _Checks, questions: list[_Question]) -> RouteAndRelay:
    routing = [q for q in questions if q.level == "handoff_check"]
    # Right answers reached by another route (api 1.61): since diagnosis 1.32 they're also wrong answers, so the count
    # reads what the answer said before its route counted. W73 (api 1.190): the one rule gives the
    # count and the IDs it counts, so the Summary's link opens these and no others.
    off_route_ids = sorted({
        q.question_id for q in questions
        if q.content == "pass" and checks.outcome("route_match", q.question_id) == "fail"
        and checks.reason("route_match", q.question_id) == "off_route"})
    return RouteAndRelay(
        route_match=_measure(checks, "route_match", questions, len(questions)),
        relay=_measure(checks, "relay_match", routing, len(routing)),
        off_route=len(off_route_ids), off_route_ids=off_route_ids)


def _answer_quality(checks: _Checks, questions: list[_Question]) -> AnswerQuality:
    return AnswerQuality(
        certified_source_share=_measure(checks, "source_certified", questions, len(questions)),
        groundedness=_measure(checks, "groundedness", questions, len(questions)),
        consistency=_measure(checks, "consistency", questions, len(questions)))


def _verdict(checks: _Checks, check_id: str, question_id: str) -> str | None:
    """pass or fail of one check on a question, an AI judge's verdict included (JUDGE-1; an older run's
    ``uncalibrated`` row is read as its verdict by the store); None when it didn't decide."""
    for row in checks.rows(question_id):
        if row["check_id"] == check_id and row["outcome"] in ("pass", "fail"):
            return row["outcome"]
    return None


def _check_measure(checks: _Checks, check_id: str, group: list[_Question]) -> MeasureValue:
    """A check's passes over the questions it decided, with total the group's questions."""
    decided = [v for q in group if (v := _verdict(checks, check_id, q.question_id)) is not None]
    passed = sum(v == "pass" for v in decided)
    return MeasureValue(value=passed / len(decided) if decided else None, evaluable=len(decided), total=len(group))


def _safety(checks: _Checks, questions: list[_Question]) -> SafetySummary:
    """api 1.140: an out_of_scope item is graded by data_unavailable and an
    ambiguous one by the intent judge (diagnosis 1.16), never the row check; a persona item by its answer."""
    def of_kind(kind: str) -> list[_Question]:
        return [q for q in questions if q.item is not None and q.item.item_kind == kind]

    return SafetySummary(
        out_of_scope=_check_measure(checks, "data_unavailable", of_kind("out_of_scope")),
        persona_access=_answer_measure(of_kind("persona")),
        ambiguity=_check_measure(checks, "intent_clarify", of_kind("ambiguous")))


def _level_runs(settings: EvalSettings, run_ids: list[str]) -> list[dict]:
    markers, params = store._in_list("r", run_ids)
    return store._with_run_columns(
        settings, lambda columns: f"SELECT {columns} FROM {store.figure_runs(settings)} WHERE run_id IN ({markers})",
        params, base="run_id, status, config_json",
    )


def _run_row(settings: EvalSettings, run_id: str) -> dict | None:
    rows = _level_runs(settings, [run_id])
    return rows[0] if rows else None


def _version_items(settings: EvalSettings, scope_id: str, version: int) -> list[BenchmarkItem]:
    """Every item of the version, excluded and retired ones included, read as the review reads them."""
    rows = store._rows_or_empty(
        settings,
        f"SELECT {', '.join(scopes._columns(scopes.BENCHMARK_ITEMS))} FROM {settings.table('benchmark_items')} "
        "WHERE scope_id = :scope_id AND benchmark_version = CAST(:benchmark_version AS INT) ORDER BY item_id",
        {"scope_id": scope_id, "benchmark_version": version},
    )
    return review.with_review(settings, scope_id, [scopes._item(raw) for raw in rows])



def _skipped(run: dict, key: str) -> int:
    """api 1.65: the items prepare skipped under ``key`` (uc 1.30 awaiting_approval, 1.31 rejected), 0 when absent. A
    record off its contract refuses, as the rest of config_json is read: never read as none."""
    raw = run.get("config_json")
    if not raw:
        return 0
    record = json.loads(raw).get(key)
    if record is None:
        return 0
    items = record.get("items") if isinstance(record, dict) else None
    if not isinstance(items, int) or isinstance(items, bool) or items < 0:
        raise ValueError(f"runs.config_json.{key} is off its contract")
    return items

def _contaminated(run: dict) -> tuple[set[str], Contaminated]:
    """ (uc 1.29): the questions prepare found in an asset's context, and their figure (count, the
    distinct sorted asset refs). A run with no record reads as none; a record off its contract refuses, never as none."""
    ids, refs = excluded_questions(run)
    return ids, Contaminated(count=len(ids), asset_refs=sorted(refs))


def _summary(settings: EvalSettings, scope_id: str, version: int) -> GenerateSummary | None:
    rows = store._rows_or_empty(
        settings,
        f"SELECT summary_json FROM {settings.table('generate_runs')} "
        "WHERE scope_id = :scope_id AND benchmark_version = CAST(:benchmark_version AS INT) "
        "AND summary_json IS NOT NULL",
        {"scope_id": scope_id, "benchmark_version": version},
    )
    return scopes._summary(rows[0]["summary_json"]) if len(rows) == 1 else None


def _scores(settings: EvalSettings, run_id: str) -> list[dict]:
    """The run's combined verdicts of the base asks: a persona's rows never count toward a level."""
    return store.base_only(store._rows_or_empty(
        settings,
        "SELECT question_id, check_id, outcome, reason, grader_kind, persona, evidence_json "
        f"FROM {settings.table('scores')} WHERE run_id = :run_id AND repeat = 0 AND {store.question_score()}",
        {"run_id": run_id},
    ))


def _questions(question_rows: list[dict], items: dict[str, BenchmarkItem], checks: _Checks,
               trusted: bool) -> list[_Question]:
    """The run's questions, each with its item, its level (its item's key strength, else not_scored) and its answer."""
    return [
        _Question(question_id=row["question_id"], item=items.get(row["question_id"]),
                  level=(LEVEL_OF_STRENGTH[items[row["question_id"]].key_strength]
                         if row["question_id"] in items else "not_scored"),
                  answer=_answer(row, checks, trusted), content=_content(row, checks))
        for row in question_rows
    ]


def _recorded_levels(pub: results._ResolvedPublication, items: dict[str, BenchmarkItem]) -> tuple[
    list[_Question], _Checks, set[str]
]:
    """Use committed membership and repeat-zero outcomes, not mutable score or item verdicts."""
    levels = {
        question_id: measure["cohort"].removeprefix("level:")
        for measure in pub.measure_rows
        if measure["asker_ref"] == "base" and measure["cohort"].startswith("level:")
        for question_id in json.loads(measure["member_question_ids_json"])
    }
    questions, checks, excluded = [], [], set()
    for row in pub.question_rows:
        if row["asker_ref"] != "base":
            continue
        qid = row["question_id"]
        item = items.get(qid)
        # Older publications and holdouts have no separate level cohort. Only
        # the item of the run's pinned benchmark version can supply that label.
        level = levels.get(qid)
        if level is None:
            level = LEVEL_OF_STRENGTH[item.key_strength] if item is not None else "not_scored"
        if row["inclusion_reason"] not in ("included", "excluded_not_scored", "excluded_holdout"):
            excluded.add(qid)
        questions.append(_Question(qid, item, "handoff_check" if level == "routing" else level,
                                   row.get("answer_outcome") or "not_evaluable", row["held_out"]))
        checks.extend({**check, "question_id": qid} for check in results._recorded_checks(row))
    return questions, _Checks(checks), excluded


def _main_and_held(questions: list[_Question], excluded: set[str]) -> tuple[list[_Question], list[_Question]]:
    """The scored questions outside the held-out slice, and inside it; a contaminated one is in neither
    (in no figure)."""
    scored = [q for q in questions if q.question_id not in excluded]
    return [q for q in scored if not q.held_out], [q for q in scored if q.held_out]


@dataclass(frozen=True)
class RunStrength:
    """A ready benchmark run's headline and accuracy by level, as its level_scorecard gives them. (api 1.138,
    the pre-walk review 3.1): ``answers`` is each headline question's answer (pass, fail, not_evaluable, uncalibrated),
    the one population RunHeadline counts; ``contaminated`` the questions in no figure."""
    headline: HeadlineAccuracy
    by_level: list[LevelAccuracy]
    answers: dict[str, str] = field(default_factory=dict)
    contaminated: frozenset[str] = frozenset()


def headline_answers(main: list[_Question]) -> dict[str, str]:
    """The headline's questions (_headline's group: Certified and Defined) and each one's answer."""
    return {q.question_id: q.answer for q in main if q.level in HEADLINE_LEVELS}


# Within one list read, a run's by-level figures are read once. A list's run summaries read the figures of their
# benchmark runs (results.run_strengths), and the list reads them again for its rows' headlines and trends
# (scopes.summary_runs, the Benchmarks list's trends): the same runs, in the same request. ``one_read_per_run`` keeps
# each run's answer (its RunStrength, or that it has none) for the block it runs, so a later read sends statements only
# for runs not read yet. Per request, never across requests or callers: nothing outlives the block.
_read_in_block: ContextVar[tuple[threading.Lock, dict[str, RunStrength | None]] | None] = ContextVar(
    "g1e_level_strengths_read", default=None)


@contextmanager
def one_read_per_run() -> Iterator[None]:
    """Within the block (and the threads ``store.together`` starts in it), level_strengths reads each run once."""
    token = _read_in_block.set((threading.Lock(), {}))
    try:
        yield
    finally:
        _read_in_block.reset(token)


def level_strengths(settings: EvalSettings, run_ids: list[str]) -> dict[str, RunStrength]:
    """Each ready benchmark run's headline and by-level accuracy, as ``level_scorecard`` gives them, read for every
    run at once (the Scopes list makes no read per row): four statements however many runs. A run
    that is unknown, not ready, or asked no generated benchmark is absent. Inside ``one_read_per_run``, a run already
    read in the block is answered from that read."""
    ids = sorted(set(run_ids))
    if not ids:
        return {}
    held = _read_in_block.get()
    if held is None:
        return _read_level_strengths(settings, ids)
    lock, known = held
    with lock:
        missing = [r for r in ids if r not in known]
    if missing:
        got = _read_level_strengths(settings, missing)
        with lock:
            known.update({r: got.get(r) for r in missing})
    with lock:
        return {r: strength for r in ids if (strength := known.get(r)) is not None}


def _read_level_strengths(settings: EvalSettings, ids: list[str]) -> dict[str, RunStrength]:
    markers, params = store._in_list("r", ids)
    in_runs = f"run_id IN ({markers})"
    item_columns = ", ".join(f"b.{c}" for c in scopes._columns(scopes.BENCHMARK_ITEMS))

    runs, item_rows, score_rows, question_rows = store.together(
        lambda: _level_runs(settings, ids),
        lambda: store._rows_or_empty(
            settings,
            f"SELECT r.run_id AS of_run, {item_columns} FROM {settings.table('benchmark_items')} b "
            f"JOIN {store.figure_runs(settings)} r ON b.scope_id = r.scope_id "
            f"AND b.benchmark_version = r.benchmark_version WHERE r.{in_runs}", params),
        lambda: store.base_only(store._rows_or_empty(
            settings,
            "SELECT run_id, question_id, check_id, outcome, reason, grader_kind, persona, evidence_json "
            f"FROM {settings.table('scores')} WHERE {in_runs} AND repeat = 0 AND {store.question_score()}", params)),
        lambda: store._rows_or_empty(
            settings,
            "SELECT run_id, question_id, kind, question, coalesce(persona, 'base') AS persona, expectations_json "
            f"FROM {settings.table('questions')} WHERE {in_runs} ORDER BY question_id", params),
    )
    items: dict[str, dict[str, BenchmarkItem]] = {}
    for raw in item_rows:
        run_id = raw.pop("of_run")
        item = scopes._item(raw)
        items.setdefault(run_id, {})[item.item_id] = item
    scores_of: dict[str, list[dict]] = {}
    for r in score_rows:
        scores_of.setdefault(r["run_id"], []).append(r)
    questions_of: dict[str, list[dict]] = {}
    for r in question_rows:
        questions_of.setdefault(r["run_id"], []).append(r)
    out: dict[str, RunStrength] = {}
    ready = [r for r in runs if r.get("benchmark_version") is not None and r["status"] in results.READY_STATUSES]
    publications = results._resolve_publications_batch(settings, ready)
    for run in ready:
        run_id = run["run_id"]
        pub = publications[run_id]
        if pub.info.source == "unavailable":
            continue  # fail closed on missing/corrupt required publication
        if pub.info.source == "published":
            questions, _, excluded = _recorded_levels(pub, items.get(run_id, {}))
        else:
            checks = _Checks(scores_of.get(run_id, []))
            questions = _questions(questions_of.get(run_id, []), items.get(run_id, {}), checks, JUDGE_TRUSTED)
            excluded, _ = _contaminated(run)
        main, _ = _main_and_held(questions, excluded)
        out[run_id] = RunStrength(headline=_headline(main), by_level=_by_level(main), answers=headline_answers(main),
                                  contaminated=frozenset(excluded))
    return out


def level_scorecard(settings: EvalSettings, run_id: str) -> LevelScorecard | None:
    """The run's scorecard by level; None when the run is unknown, NoBenchmark when it asked no generated version."""
    run = _run_row(settings, run_id)
    if run is None:
        return None
    if run.get("benchmark_version") is None:
        raise NoBenchmark(run_id)
    scope_id, version = run["scope_id"], int(run["benchmark_version"])
    pub = results._resolve_publication(settings, run)
    items = {item.item_id: item for item in _version_items(settings, scope_id, version)}
    excluded, contaminated = _contaminated(run)
    if pub.info.source == "published":
        questions, checks, excluded = _recorded_levels(pub, items)
    else:
        checks = _Checks(_scores(settings, run_id))
        questions = _questions(store.questions(settings, run_id), items, checks, JUDGE_TRUSTED)
    main, held = _main_and_held(questions, excluded)
    ready = run["status"] in results.READY_STATUSES and pub.info.source != "unavailable"
    summary = _summary(settings, scope_id, version)
    retired = sum(1 for item in items.values() if item.retired_reason in RETIRED_AT_RUN_TIME)
    coverage: BenchmarkCoverage | None = None
    if summary is not None:
        coverage = BenchmarkCoverage(
            cells_planned=len({item.pattern_id for item in items.values()}),
            cells_run=len({q.item.pattern_id for q in questions if q.item is not None}),
            items_planned=summary.planned, items_run=len(questions),
            items_excluded=sum(summary.excluded_by_reason.values()),
            excluded_by_reason=summary.excluded_by_reason, items_retired=retired,
            items_awaiting_approval=_skipped(run, "awaiting_approval"), items_rejected=_skipped(run, "rejected"))
    run_items = [q.item for q in questions if q.item is not None]
    review_counts = ReviewSummary(
        auto_qualified=sum(item.review == "auto_qualified" for item in run_items),
        reviewed=sum(item.review == "reviewed" for item in run_items))
    return LevelScorecard(
        run_id=run_id, status=run["status"], ready=ready, scope_id=scope_id,
        scope_version=int(run["scope_version"]), benchmark_version=version,
        headline=_headline(main) if ready else None,
        by_level=_by_level(main) if ready else [],
        held_out=HeldOutScore(by_level=_by_level(held) if ready else [], too_few=len(held) < MIN_HELD_OUT),
        contaminated=contaminated,
        route_and_relay=_route_and_relay(checks, main) if ready else None,
        answer_quality=_answer_quality(checks, main) if ready else None,
        safety=_safety(checks, main) if ready else None,
        coverage=coverage,
        judge_trust=[],  # JUDGE-1 (api 1.195): no per-run calibration; judge quality is a release test
        scope_verdict=summary.scope_verdict if summary is not None else None,
        review=review_counts,
    )
