"""Run summaries, results and progress, built from the uc/genie_one_eval.yaml@1 tables.

A question's outcome comes from its combined verdicts (``scores`` with ``repeat = 0``):
``fail`` if any check fails; ``pass`` if none fails and at least one passes; otherwise
``not_evaluable`` (``uncalibrated`` isn't evaluable). Answer accuracy counts only the answer
checks, so a citation pass alone never makes a question accurate. Per-repeat
citations, deep links and statuses come from the Observation documents
(package/observation.yaml@1).

From the same tables give the scorecard, question detail, recommendations,
the report and compare. The backend computes the scorecard itself, without importing the
engine; the value lists below mirror package/diagnosis.yaml and
package/recommendation.yaml, and a wi_m2_13 contract test keeps them equal.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any
from urllib.parse import quote

from genie_one_eval.rules.citations import names_a_source
from genie_one_eval.rules.proposal import pair_hash, proposal_hash
from genie_one_eval.rules.publication_proofs import (
    comparison_observation,
    matches_verification,
    matching_proposals,
    published_flags,
    report_digest,
    report_file,
    unique_fields,
    verification_members,
)
from genie_one_eval.rules.published_results import (
    published_diagnostics,
    published_failures,
    report_heading,
    verify_publication_integrity,
)
from genie_one_eval.rules.review import (
    ADVISORY_NON_MISS_CHECKS,
    AI_DISAGREEMENT_CHECKS,
    CHOICES as REFERENCE_CHOICES,
    QuestionReview,
    ReviewReason as RuleReviewReason,
    is_clean_confirmed,
    project_queue_review,
    promised_check,
    review_findings as compute_review_findings,
    stored_review_step,
    supported_action,
)
from genie_one_eval.rules.target import (
    API,
    MCP,
    TargetRecord,
    switched_words,
    targets_differ_words,
)
from genie_one_eval.rules.answer import answer_check, expectations_of, judge_trusted
from genie_one_eval.rules.answer import answer_status as answer_state
from genie_one_eval.rules.answer import answer_verdict
from genie_one_eval.rules import mlflow_issues
from genie_one_eval.rules.sources import (
    AGENT_KIND, MCP_SERVER, TABLE_CITED, Source, SourceDiff, countable, ref_key, source_diff,
)
from pydantic import Field, ValidationError

from backend.models import (
    QUERY_RESULT_ROWS,
    RECENT_ASKS,
    RESULT_SAMPLE_ROWS,
    AccessBlock,
    Artifact,
    BaselineRun,
    ChangeSummary,
    ConversationTurn,
    ConversationTurnRepeat,
    ConversationVerdict,
    DraftSource,
    PersonaExpected,
    QuestionGroundTruth,
    QuestionSources,
    RepeatSources,
    SavedGrade,
    SourceItem,
    CheckOutcome,
    CheckScore,
    Citation,
    Diagnosis,
    FixApplication,
    HandoffView,
    HistoryClearing,
    QuestionsLeftOut,
    InventoryLine,
    LayerCount,
    LeverGroup,
    Measure,
    MeasureDelta,
    MeasureValue,
    MissingSource,
    ObservationError,
    ObservationView,
    OntologyGraph,
    OntologyGraphLevel,
    OwnerGroup,
    PathEvent,
    QueryItemView,
    QueryResultView,
    QuestionDelta,
    QuestionDetail,
    PersonaCantTell,
    PersonaVerdict,
    PublicationInfo,
    QuestionResult,
    RecentAsk,
    Recommendation,
    ReviewItem,
    ReviewReason,
    RunReview,
    SourceQuestion,
    ReferenceResultView,
    ReferenceView,
    RepeatResult,
    RouteStage,
    RunBaseline,
    RunChanges,
    RunComparison,
    RunComparisonTargets,
    RunTarget,
    RunTargetAt,
    RunCost,
    RunDetail,
    RunHeadline,
    RunMap,
    RunMlflow,
    RunProgress,
    RunRecommendations,
    RunReport,
    RunPersona,
    RunSummary,
    Scorecard,
    SecondaryFinding,
    Verification,
    VerificationControlDetail,
    VerificationCountDetail,
    DirectEffect,
    VerificationDetail,
    VerificationFixDetail,
    VerificationHeldOutDetail,
)
from backend.services.genie_one_eval_verdict_reasons import verdict_reasons
from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_inventory as inventory
from backend.services import genie_one_eval_jobs as jobs
from backend.services import genie_one_eval_question_sets as question_sets
from backend.services import genie_one_eval_review as review
from backend.services import genie_one_eval_run_end as run_end
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings

logger = logging.getLogger(__name__)

FAILED_ASK_STATUSES = frozenset({"failed", "error"})

# ── package/diagnosis.yaml and package/recommendation.yaml, mirrored ──────────────
# (id, label, unit, status), in contract order.
MEASURES: tuple[tuple[str, str, str, str], ...] = (
    ("answer_accuracy", "Answer accuracy", "questions", "computed"),
    ("source_quality", "Source quality", "questions", "computed"),
    ("consistency", "Consistency", "questions", "computed"),
    ("conversation_quality", "Conversation quality", "questions", "not_run"),
    ("fix_confidence", "Fix confidence", "misses", "computed"),
    ("context_readiness", "Context readiness", "questions", "not_run"),
)
# Every check that names a measure: check id -> (check_ids[].measure, check_ids[].in_measure,
# default true). Every one is an exact check. in_measure false (diagnosis 1.2): the check names
# its measure, but none of its outcomes enter it, numerator or denominator; a fail still makes
# the question a miss (through its diagnosis) and fails its outcome.
CHECK_MEASURES: dict[str, tuple[str, bool]] = {
    "rows_match": ("answer_accuracy", True),
    "citation_match": ("source_quality", True),
    "facts_match": ("answer_accuracy", False),
    "defined_term_cited": ("source_quality", True),
    "freshness": ("source_quality", True),
    "consistency": ("consistency", True),
    "source_exists": ("context_readiness", True),
}
# The checks whose outcomes count in each measure: only those with in_measure true.
MEASURE_CHECKS: dict[str, frozenset[str]] = {
    measure: frozenset(c for c, (m, counts) in CHECK_MEASURES.items() if m == measure and counts)
    for measure in dict.fromkeys(m for m, _ in CHECK_MEASURES.values())
}
# Answer accuracy (RunSummary, the scorecard, the measures, the route strip's answered stage) reads the one rule
# Each question's answer check is the rule's, from its expectations, so
# MEASURE_CHECKS' in_measure table isn't the accuracy rule. citation_match feeds Source quality, never accuracy.


def answer_check_of(row: dict) -> str | None:
    """CD2f: the one rule's answer check for a score row's question, from the expectations the read carries
    (store.combined_scores joins them). A row without them is a read that didn't join the questions: KeyError, never a
    silent rows-only count."""
    return answer_check(expectations_of({"expectations_json": row["expectations_json"]}))
# category id -> (label, layer); a null layer counts under no layer.
CATEGORIES: dict[str, tuple[str, str | None]] = {
    "misunderstood_question": ("Misunderstood the question", "routing"),
    "hidden_from_identity": ("Hidden from this identity", "access"),
    "missing_context": ("Missing context", "context"),
    "uncertified_source": ("Cited a less certified source than the expected one", "context"),  # diagnosis 1.26
    "stale_context": ("Stale context", "context"),
    "conflicting_definitions": ("Conflicting definitions", "context"),
    "vague_context": ("Vague context", "context"),
    "wrong_agent": ("Asked the wrong agent", "routing"),
    "wrong_query_in_agent": ("Wrong query inside an agent", "agent"),
    "benchmark_fix": ("Benchmark fix", None),
    "unsupported_claim": ("Unsupported claim", "context"),
    "lost_track": ("Lost track of the conversation", None),
    "access_alert": ("Access alert", None),
    "out_of_scope_source": ("Used a source outside the scope", "context"),  # diagnosis 1.19
    "out_of_scope_agent": ("Handed to an agent outside the scope", "routing"),
    "too_much_access": ("Could see an asset outside its scope", "access"),  # diagnosis 1.24
    "ambiguous_repeatable": ("Genie One isn't sure", "agent"),  # diagnosis 1.22
}
LAYERS: tuple[str, ...] = ("context", "routing", "agent", "access")
CONTEXT_SUBLAYERS: tuple[str, ...] = ("pages", "metric_views", "comments", "domains")
# lever id -> (media type, file extension), in contract order.
LEVERS: dict[str, tuple[str, str]] = {
    "comment": ("application/sql", "sql"),
    "page": ("text/markdown", "md"),
    "domain": ("text/markdown", "md"),
    "access": ("application/sql", "sql"),
    "auto_optimize_seeds": ("application/json", "json"),
    "benchmark_fix": ("text/markdown", "md"),
    "access_removal": ("application/sql", "sql"),  # too_much_access's drafted REVOKE
    "repeatability_note": ("text/markdown", "md"),  # recommendation 1.12: the note for the agent's author
    "gso_handoff": ("application/json", "json"),  # recommendation 1.12: the GSO levers, shape only
}
# The context sublayer of a diagnosis, from its asset_ref kind: package/diagnosis.yaml 1.1
# context_sublayer_by_ref_kind. Mirrored, as every list here is, because the contract files
# don't ship with the app; the wi_m2_13 contract test fails if this differs from the map.
_SUBLAYER_BY_REF_KIND: dict[str, str] = {
    "page": "pages", "metric_view": "metric_views", "table": "comments", "column": "comments",
    "domain": "domains", "view": "comments",  # diagnosis 1.19: view
}
LIKELY = "Likely"  # the label that counts toward Fix confidence, matched exactly
# Grading has finished and results are published.
READY_STATUSES = frozenset({"succeeded", "partial"})
_GRADING_UNFINISHED = frozenset({"queued", "running"})
REFERENCE_NO_ACCESS = "reference_no_access"  # the row check's reason when the app SP can't read
_CITATION_KINDS = frozenset(
    {"agent", "table_or_metric_view", "page", "query_result", "snippet", "unknown", "web",
     "conversation", "dashboard"})  # observation 1.18: dashboard
_REPEAT_STATUSES = frozenset({"completed", "incomplete", "failed", "error"})


def question_outcome(outcomes: list[str]) -> str:
    if "fail" in outcomes:
        return "fail"
    if "pass" in outcomes:
        return "pass"
    return "not_evaluable"


_SHA256 = re.compile(r"[0-9a-f]{64}")


def version_label(settings: EvalSettings, row: dict) -> str | None:
    """api 1.13: a run's ``v<sha8>``, from its runs row alone, or None.

    A registered run (one prepare pinned, uc 1.12) is labelled only by its validated
    ``config_json.dataset_ref``: a YAML version's dataset in this catalog and schema, whose
    ``<s>`` is the run's scope key. On a YAML run the config must also hold its experiment
    folder; on a dataset-set run the pin must be its own ``question_set_ref``. Its
    ``question_set_version`` is the pin's version (question_set 1.8), never the file's SHA-256,
    so it plays no part. A YAML run with no folder and no pin is labelled from
    its ``question_set_version``, the file's SHA-256. Anything else is unlabelled, never a
    guess: an unlabelled run never compares like for like with a labelled one."""
    ref, version, scope = (row.get("question_set_ref"), row.get("question_set_version"),
                           row.get("scope"))
    is_file = question_sets.is_file_ref(settings, ref)
    has_folder = row.get("config_is_object") == 1 and bool(row.get("mlflow_experiment_folder"))
    pinned = row.get("dataset_ref")
    if pinned is not None:
        dataset = question_sets.parse_dataset_ref(settings, pinned)
        if (dataset is None or dataset.sha8 is None or not isinstance(scope, str)
                or question_sets.scope_key(scope) != dataset.written_scope):
            return None
        if is_file and has_folder:
            return f"v{dataset.sha8}"
        if question_sets.is_dataset_ref(settings, ref) and pinned == ref:
            return f"v{dataset.sha8}"
        return None
    if (is_file and row.get("config_is_object") == 1 and not row.get("mlflow_experiment_folder")
            and isinstance(version, str) and _SHA256.fullmatch(version)):
        return f"v{version[:8]}"
    return None


def scope_forms_for(settings: EvalSettings, rows: list[dict]) -> dict[str, str]:
    """question_set 1.4's scope forms, read only when a row's name shows a scope (a run on a
    YAML version's dataset)."""
    if any((d := question_sets.parse_dataset_ref(settings, r.get("question_set_ref"))) is not None
           and d.sha8 for r in rows):
        return question_sets.scope_forms(settings)
    return {}


def question_set_name(settings: EvalSettings, row: dict, forms: dict[str, str]) -> str:
    """api 1.13 RunSummary.question_set_name: the QuestionSetInfo name of the run's set,
    then its version label: ``<name> (v<sha8>)``. A YAML version's dataset is already
    ``<scope> (v<sha8>)``, its label in the name once and ``<scope>`` the form the newest YAML
    run of its ``<s>`` recorded, else ``<s>`` (question_set 1.4), as the list shows it."""
    ref = row["question_set_ref"]
    dataset = question_sets.parse_dataset_ref(settings, ref)
    if dataset is not None:
        return (dataset.versioned_name(forms.get(dataset.written_scope)) if dataset.sha8
                else dataset.plain_name)
    name = ref.rsplit("/", 1)[-1].removesuffix(".yaml")
    label = version_label(settings, row)
    return f"{name} ({label})" if label else name


_ASKING_RUN_FIELDS = ("group_name", "group_id", "asking_run_id", "run_page_url", "status", "error", "submitted_at")


_ASKING_RUN_HISTORY_REASONS = (None, "preview_off", "forbidden", "run_in_progress", "delete_failed", "error")


def _asking_run_history(value: Any) -> dict | None:
    """FX-4 (api, AskingRun.history): an asking run's own clearing from uc 1.65 asking_runs[].history. None when
    it is absent (the asking run never reached its clearing) or of a wrong shape, as _history_clearing reads one."""
    if not isinstance(value, dict):
        return None
    status, reason = value.get("status"), value.get("reason")
    deleted, failed = value.get("deleted"), value.get("failed")
    if status not in ("cleared", "not_cleared") or reason not in _ASKING_RUN_HISTORY_REASONS:
        return None
    if any(c is not None and (type(c) is not int or c < 0) for c in (deleted, failed)):
        return None
    return {"status": status, "reason": reason, "deleted": deleted, "failed": failed}


def _asking_run_id(value: Any) -> str | None:
    """The asking run's ID as the contract's string; an integer ID (the job's own form) is written as its text."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return str(value)
    return value if isinstance(value, str) else None


def _submitted_at(value: Any) -> datetime | None:
    """An asking run's submitted_at as a time, offsets included (+00:00 or Z); None when it isn't one."""
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value)  # 3.11+ reads a Z suffix and a +00:00 offset alike
    except ValueError:
        return None


def _asking_runs(row: dict) -> list[dict]:
    """api 1.158: the asking runs the ask task recorded in config_json.asking_runs, in
    the order submitted, each with the contract's fields only; an entry without a group name is left out. Each
    carries its own clearing (history, api), null when absent or of a wrong shape. The ID and the time
    are read as the contract types them, whatever the record's form."""
    runs = _json(row.get("config_json")).get("asking_runs")
    if not isinstance(runs, list):
        return []
    out = []
    for r in runs:
        if not isinstance(r, dict) or not isinstance(r.get("group_name"), str):
            continue
        fields = {k: r[k] for k in _ASKING_RUN_FIELDS if k in r}
        fields["asking_run_id"] = _asking_run_id(r.get("asking_run_id"))
        fields["submitted_at"] = _submitted_at(r.get("submitted_at"))
        out.append({**fields, "history": _asking_run_history(r.get("history"))})
    return out


def _json(value: Any) -> dict:
    if not value:
        return {}
    try:
        parsed = json.loads(value) if isinstance(value, str) else value
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def coverage(outcomes_by_question: dict[str, list[str]]) -> tuple[int, int, list[str]]:
    """package/diagnosis.yaml's measure rule: a question is evaluable when one of its checks
    for the measure is pass or fail, and passes when every such one passes (combined
    verdicts, so on every repeat); uncalibrated and not_evaluable count in neither.
    Returns (evaluable, passed, the evaluable questions that didn't pass, sorted)."""
    evaluable = passed = 0
    failed = []
    for question_id, outcomes in sorted(outcomes_by_question.items()):
        decided = [o for o in outcomes if o in ("pass", "fail")]
        if not decided:
            continue
        evaluable += 1
        if all(o == "pass" for o in decided):
            passed += 1
        else:
            failed.append(question_id)
    return evaluable, passed, failed


def answer_accuracy(status: str, total: int | None,
                    answers: dict[str, list[str]] | None) -> MeasureValue | None:
    """Questions with an evaluable answer check whose answer checks all pass, over
    questions with an evaluable answer check. Never the citation check. Null until grading
    finishes, and value null when nothing is evaluable."""
    if status in _GRADING_UNFINISHED or not total:
        return None
    evaluable, passed, _ = coverage(answers or {})
    return MeasureValue(value=passed / evaluable if evaluable else None,
                        evaluable=evaluable, total=total)


def trusted_of(row: dict) -> bool:
    """CD2g: the run's Correctness judge is calibrated, by the one trust rule (rules/answer.py judge_trusted), read from
    the calibration fields a combined score row carries (store.combined_scores joins them)."""
    return judge_trusted({"status": row["calibration_status"], "pairs": row["calibration_pairs"],
                          "kappa": row["calibration_kappa"]})


def _answer_by_question(score_rows: list[dict]) -> dict[str, list[str]]:
    """Each question's one answer verdict, pass or fail, by the one rule (rules/answer.py answer_verdict): its check
    (reference SQL or facts), and, for facts, the run's trusted Correctness judge. A question with no verdict has no
    entry, so it counts in no figure."""
    by_question: dict[str, list[dict]] = defaultdict(list)
    for row in score_rows:
        by_question[row["question_id"]].append(row)
    verdicts: dict[str, list[str]] = {}
    for question_id, rows in by_question.items():
        verdict = answer_verdict(answer_check_of(rows[0]), rows, trusted=trusted_of(rows[0]))
        if verdict is not None:
            verdicts[question_id] = [verdict]
    return verdicts


def question_answer(combined_rows: list[dict]) -> str | None:
    """api 1.144: one question's answer verdict, pass or fail, by the one rule
    (rules/answer.py answer_verdict) over its own combined rows, exactly as _answer_by_question counts it for the
    figures; None when it counts in none. QuestionResult and QuestionDetail both read it, so they never differ."""
    if not combined_rows:
        return None
    return answer_verdict(answer_check_of(combined_rows[0]), combined_rows, trusted=trusted_of(combined_rows[0]))


def _answer_outcomes(score_rows: list[dict], run_id: str) -> dict[str, list[str]]:
    return _answer_by_question([row for row in score_rows if row["run_id"] == run_id])


_SET_KINDS = ("target", "must_never_break")
CONVERSATION_KIND = "conversation"  # uc 1.56: a question's kind, in a target set


def api_kind(kind: str) -> str:
    """A questions row's kind as the api names a question's (target | must_never_break): a conversation is its target
    set's question until the conversation view names it."""
    return "target" if kind == CONVERSATION_KIND else kind


def set_kind(run_id: str, kinds: set[str], retest: bool = False) -> str | None:
    """The run's set kind, from its question rows. Null before prepare has
    written them; null and logged when they carry more than one kind or one the contract
    doesn't name, since the loader refuses mixed sets and that run is broken. A retest (uc
    1.20) asks part of a set, often with its must-never-break questions: null, and not broken."""
    if not kinds or retest:
        return None
    if CONVERSATION_KIND in kinds and not kinds & {"must_never_break"}:
        kinds = {"target"}  # uc 1.56: a conversation is a target set's question, never its own set
    if len(kinds) > 1 or not kinds <= set(_SET_KINDS):
        logger.warning("Genie One Eval: run %s has question rows of kinds %s; no set kind shown",
                       run_id, sorted(kinds, key=str))
        return None
    return next(iter(kinds))


def _summary(settings: EvalSettings, row: dict, total: int | None,
             outcomes: dict[str, list[str]] | None,
             answers: dict[str, list[str]] | None = None,
             kind: str | None = None, forms: dict[str, str] | None = None,
             view: _BaselineView | None = None) -> RunSummary:
    verdicts = [question_outcome(o) for o in outcomes.values()] if outcomes else None
    principal = row.get("eval_principal") if row.get("eval_identity") in ("eval_sp", "group") else None
    name = row.get("eval_principal_name") if row.get("eval_identity") in ("eval_sp", "group") else None  # api 1.75
    return RunSummary(
        run_id=row["run_id"],
        status=row["status"],
        phase=row.get("phase"),
        question_set_ref=row["question_set_ref"],
        question_set_name=question_set_name(settings, row, forms or {}),
        question_set_version=row.get("question_set_version"),
        triggered_by=row["triggered_by"],
        eval_identity=row["eval_identity"],
        repeats=int(row["repeats"]),
        started_at=store.as_datetime(row["started_at"]),
        finished_at=store.as_datetime(row.get("finished_at")),
        questions_total=total,
        questions_passed=verdicts.count("pass") if verdicts is not None else None,
        questions_evaluable=(
            sum(v != "not_evaluable" for v in verdicts) if verdicts is not None else None),
        set_kind=kind,
        answer_accuracy=answer_accuracy(row["status"], total, answers),
        mlflow=run_mlflow(row),
        eval_principal=principal if isinstance(principal, str) and principal else None,
        eval_principal_name=name.strip() if isinstance(name, str) and name.strip() else None,
        retest_of=retest_of(row),
        retest_before_run_id=retest_before_run_id(row),
        # api 1.15: read only by the scope_id filter (api 1.73), else null.
        scope_id=row.get("scope_id"),
        scope_version=_int_or_none(row.get("scope_version")),
        benchmark_version=_int_or_none(row.get("benchmark_version")),
        **_benchmark_fields(row),
        **(view.fields() if view is not None else {}),
        follow_ups_held=follow_ups_held(row),
        questions_left_out=questions_left_out(row),
        # api 1.185: RunDetail.error's words, from the row run_end.ended_rows gave.
        error=shown_error(row.get("error")),
    )


def _left_out_count(raw: Any) -> int:
    """One recorded count: a whole number of at least 0, else 0 (never raised)."""
    text = str(raw).strip() if raw is not None else ""
    return int(text) if text.isdigit() else 0


def questions_left_out(row: dict) -> QuestionsLeftOut | None:
    """api 1.143: how many of the pinned version's questions prepare left out of the run, by why, from
    ``config_json.awaiting_approval.items``, ``rejected.items`` (uc 1.30, 1.31) and ``run_keys.retired``'s entries
   . None when it left none out; a count off its record reads as 0, so one bad record doesn't break
    the runs list."""
    retired_raw = row.get("left_out_retired")
    try:
        retired = json.loads(retired_raw) if isinstance(retired_raw, str) else None
    except ValueError:
        retired = None
    left = QuestionsLeftOut(awaiting_approval=_left_out_count(row.get("left_out_awaiting_approval")),
                            rejected=_left_out_count(row.get("left_out_rejected")),
                            retired=len(retired) if isinstance(retired, dict) else 0)
    if left.awaiting_approval or left.rejected or left.retired:
        return left
    return None


def follow_ups_held(row: dict) -> int | None:
    """api 1.125: the count prepare recorded in ``config_json.follow_ups_held.items``. None when the
    run held none; a value off its contract (not a whole number of at least 1) is logged and read as None, so one bad
    record doesn't break the runs list."""
    raw = row.get("follow_ups_held")
    if raw is None:
        return None
    text = str(raw).strip()
    if text.isdigit() and int(text) >= 1:
        return int(text)
    logger.warning("Genie One Eval: run %s has config_json.follow_ups_held.items off its contract", row.get("run_id"))
    return None


def run_benchmark(row: dict) -> tuple[str, str] | None:
    """api 1.104: (the benchmark key, the version's dataset) a run asked, from the dataset it pinned
    (uc 1.12 config_json.dataset_ref, else its question_set_ref) by the one parse of a benchmark dataset's name
    (contracts/run.benchmark_parts, through question_sets.benchmark_key_of). An authored benchmark's key is its
    benchmark_id; a generated one's is its scope key. None for a run of a question set."""
    for ref in (row.get("dataset_ref"), row.get("question_set_ref")):
        key = question_sets.benchmark_key_of(ref)
        if key is not None:
            return key, ref
    return None


def _benchmark_fields(row: dict) -> dict:
    found = run_benchmark(row)
    return {"benchmark_id": found[0], "dataset_ref": found[1]} if found else {}


def _int_or_none(value) -> int | None:
    return None if value is None or value == "" else int(value)


_RECOMMENDATION_ID = re.compile(r"[0-9a-f]{64}")


def is_retest(row: dict) -> bool:
    return bool(row.get("is_retest"))


def retest_of(row: dict) -> list[str] | None:
    """api 1.21 RunSummary.retest_of: the recommendation IDs a retest records (uc 1.20); null
    for a run that isn't one. A record whose IDs can't be read is still a retest: []."""
    if not is_retest(row):
        return None
    try:
        ids = json.loads(row.get("retest_of") or "null")
    except ValueError:
        ids = None
    if isinstance(ids, list) and ids and all(isinstance(i, str) and _RECOMMENDATION_ID.fullmatch(i) for i in ids):
        return sorted(set(ids))
    logger.warning("Genie One Eval: run %s records a retest whose IDs can't be read", row.get("run_id"))
    return []


_RUN_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def retest_before_run_id(row: dict) -> str | None:
    """api 1.147: the run a retest compares with, its fixes' before_run_id (uc 1.20
    config_json.retest.fixes) when every fix names the same run; None for a run that isn't a retest, a record whose
    fixes can't be read, or fixes naming more than one run (the retest routes refuse a mix)."""
    if not is_retest(row):
        return None
    try:
        fixes = json.loads(row.get("retest_fixes") or "null")
    except ValueError:
        return None
    if not isinstance(fixes, list) or not fixes:
        return None
    befores = {f.get("before_run_id") for f in fixes if isinstance(f, dict)}
    if len(befores) != 1:
        return None
    (before,) = befores
    return before if isinstance(before, str) and _RUN_ID.fullmatch(before) else None


MLFLOW_STEPS = ("experiment", "dataset_import", "dataset_pin", "run")

# runs.error's named forms (uc 1.11, 1.12, 1.19), mirroring the engine's reasons; a
# wi_ux2_10 test keeps them equal to the engine's constants and its named stops.
ERROR_PHASES = ("prepare", "ask", "grade", "publish")
HISTORY_REASONS = ("delete_failed", "error", "forbidden", "preview_off", "run_in_progress")
# uc 1.26, 1.28: a run over a generated benchmark version whose items or summary can't name one scope and its rules.
BENCHMARK_ITEMS_REASONS = ("item_not_found", "scope_disagrees", "scope_version_disagrees", "scope_key_mismatch",
                           "calculation_mismatch", "listed_twice", "incomplete_publication",
                           "summary_unreadable", "nothing_ready",  # uc 1.31
                           "context_unreadable")  # uc 1.32: an asset's context can't be read, so its leaks can't be checked
UNRECOGNISED = "unrecognised"
# Letters only: an exception class, never a token, host, table or address.
_CLASS = re.compile(r"[A-Z][A-Za-z]{0,63}")
_NAMED_ERROR = re.compile("|".join((
    rf"mlflow_unavailable:(?:{'|'.join(MLFLOW_STEPS)}) {_CLASS.pattern}",
    rf"genie_one_history (?:{'|'.join(HISTORY_REASONS)})",
    rf"benchmark_items (?:{'|'.join(BENCHMARK_ITEMS_REASONS)})",
    "single_attempt: phase repair or out-of-order delivery refused",
    "single_attempt: persona scope missing",
    "single_attempt: persona registry unreadable",
    "single_attempt: trace repair refused",
    "single_attempt: repeat or conversation refused",
    "genie_one_mcp missing",
    "user_timezone (?:scope_unreadable|unrecorded)",  # 5.2: a dataset's scope zone can't be read; or a run recorded no zone
    "warehouse_id unusable",  # 5.2: the evaluation identity can't use the run's warehouse
    "retest [a-z_]{1,64}",
    "all [0-9]+ repeats errored",
    f"(?:{'|'.join(jobs.JOB_END_WORDS)})",  # A job run that ended unrecorded (run_end.decide)
    _CLASS.pattern,
)))
# The caller as triggered_by holds it (an address, a user name or ``unknown``), then the stopped
# task's own failure, if its write landed first.
_CANCEL = re.compile(r"([A-Za-z0-9._%+@-]{1,254})(?: \(after (.+)\))?", re.DOTALL)


def shown_error(error: object) -> str | None:
    """``runs.error`` as RunDetail and RunProgress give it (D-RUNERR): a named
    form as written; anything else its phase and exception class, never its message; else
    ``<phase>: unrecognised``, or ``unrecognised`` when the phase isn't one either."""
    if error is None:
        return None
    if not isinstance(error, str):
        return UNRECOGNISED
    phase, sep, rest = error.partition(": ")
    if phase != "cancel" or not sep:
        return _shown_failure(error)
    cancel = _CANCEL.fullmatch(rest)
    if cancel is None:
        return f"cancel: {UNRECOGNISED}"
    caller, after = cancel.group(1, 2)
    return f"cancel: {caller}" if after is None else f"cancel: {caller} (after {_shown_failure(after)})"


def _shown_failure(error: str) -> str:
    phase, sep, rest = error.partition(": ")
    if not sep or phase not in (*ERROR_PHASES, "start"):
        return UNRECOGNISED
    if (_CLASS if phase == "start" else _NAMED_ERROR).fullmatch(rest):
        return error
    cls, sep, _ = rest.partition(": ")
    return f"{phase}: {cls}" if sep and _CLASS.fullmatch(cls) else f"{phase}: {UNRECOGNISED}"


def _mlflow_unavailable(error: object) -> tuple[bool, str | None]:
    """uc 1.11: ``prepare: mlflow_unavailable:<step> <exception class>``, parsed field by
    field. (named, step): named only for prepare's mlflow_unavailable; step None when it isn't
    one of the four."""
    if not isinstance(error, str):
        return False, None
    phase, sep, message = error.partition(": ")
    if not sep or phase != "prepare":
        return False, None
    name, sep, step = message.split(" ", 1)[0].partition(":")
    if not sep or name != "mlflow_unavailable":
        return False, None
    return True, (step if step in MLFLOW_STEPS else None)


def run_mlflow(row: dict) -> RunMlflow:
    """api 1.12 RunMlflow, in the contract's order, from the runs row alone."""
    def not_recorded(reason: str, step: str | None = None) -> RunMlflow:
        return RunMlflow(status="not_recorded", reason=reason, step=step)

    if row.get("mlflow_run_id"):
        return RunMlflow(status="recorded", reason=None, step=None)
    if row.get("status") in ("queued", "running"):
        return RunMlflow(status="pending", reason=None, step=None)
    named, step = _mlflow_unavailable(row.get("error"))
    if named:
        return not_recorded("mlflow_unavailable", step) if step else not_recorded("unknown")
    if row.get("config_readable") == 1 and not row.get("mlflow_experiment_folder"):
        return not_recorded("no_experiment_folder")
    if row.get("status") in ("failed", "cancelled"):
        return not_recorded("stopped_before_mlflow")
    return not_recorded("unknown")


def _outcomes_by_run(score_rows: list[dict]) -> dict[str, dict[str, list[str]]]:
    by_run: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
    for row in score_rows:
        by_run[row["run_id"]][row["question_id"]].append(row["outcome"])
    return by_run


def list_runs(settings: EvalSettings, limit: int,
              question_set_ref: str | None = None,
              scope_id: str | None = None) -> list[RunSummary]:
    return _run_summaries(settings, store.list_runs(settings, limit, question_set_ref, scope_id))


def newest_runs_by_scope(settings: EvalSettings, scope_ids: list[str], *, finished_only: bool = False) -> dict[str, RunSummary]:
    """Each listed scope's newest run, as ``list_runs(settings, 1, scope_id=...)`` gives it, read for every scope at
    once (the Scopes list's one read, a constant number of statements however many scopes it lists). A
    scope with no run is absent. ``finished_only``: the newest finished, not a retest (L3-8's last_result)."""
    rows = store.newest_runs_by_scope(settings, scope_ids, finished_only=finished_only)
    if not rows:
        return {}
    return {row["scope_id"]: run for row, run in zip(rows, _run_summaries(settings, rows))}


_EPOCH = datetime.min.replace(tzinfo=UTC)


def list_runs_per_set(settings: EvalSettings) -> list[RunSummary]:
    """Get the Benchmarks tab's runs for every question set in one read (store.newest_runs_per_question_set),
    each set's newest run and its newest finished runs. A set's baseline run is added when those don't hold it,
    so its card's change against the baseline reads as before. Summaries are _run_summaries', the same rule as
    list_runs, in one batch."""
    rows = store.newest_runs_per_question_set(settings)
    if not rows:
        return []
    have = {row["run_id"] for row in rows}
    named = sorted({b.run_id for b in baseline_index(settings, _scope_keys(rows)).values()} - have)
    extra = store.runs_by_id(settings, named) if named else []
    # Newest first by started_at, as list_runs lists them (the SQL's own order is per set, not overall).
    ordered = sorted(rows + extra, key=lambda r: (store.as_datetime(r["started_at"]) or _EPOCH, r["run_id"]), reverse=True)
    return _run_summaries(settings, ordered)


def _resolve_publications_batch(
    settings: EvalSettings,
    rows: list[dict[str, Any]],
) -> dict[str, _ResolvedPublication]:
    """Resolve authoritative publications for a batch of run rows with zero extra queries for legacy runs."""
    pub_pairs = [
        (r["run_id"], r["publication_id"])
        for r in rows
        if isinstance(r.get("publication_id"), str) and r["publication_id"].strip()
    ]
    if pub_pairs:
        q_by_run, m_by_run = store.together(
            lambda: store.question_evaluation_results_for_runs(settings, pub_pairs),
            lambda: store.run_evaluation_results_for_runs(settings, pub_pairs),
        )
    else:
        q_by_run, m_by_run = {}, {}
    out: dict[str, _ResolvedPublication] = {}
    for row in rows:
        run_id = row["run_id"]
        pub_id = row.get("publication_id")
        req_ver = row.get("publication_required_version")
        meta = _json(row.get("publication_meta_json"))
        policy_version = meta.get("policy_version") if isinstance(meta.get("policy_version"), str) else None
        if isinstance(pub_id, str) and pub_id.strip():
            q_rows = q_by_run.get(run_id, [])
            m_rows = m_by_run.get(run_id, [])
            # A partial schema can omit the marker column entirely. A pointer alone is not a commit.
            ok, reason = verify_publication_integrity({**row, "publication_required_version": req_ver}, q_rows, m_rows)
            if ok:
                out[run_id] = _ResolvedPublication(
                    info=PublicationInfo(source="published", publication_id=pub_id, policy_version=policy_version),
                    question_rows=tuple(q_rows),
                    measure_rows=tuple(m_rows),
                )
            else:
                out[run_id] = _ResolvedPublication(
                    info=PublicationInfo(source="unavailable", publication_id=pub_id, policy_version=policy_version, reason=reason),
                )
        elif req_ver is not None or pub_id is not None or row.get("publication_meta_json") is not None:
            reason = "publication_missing" if row.get("status") in READY_STATUSES else "run_in_progress"
            out[run_id] = _ResolvedPublication(
                info=PublicationInfo(source="unavailable", publication_id=None, policy_version=policy_version, reason=reason),
            )
        else:
            out[run_id] = _ResolvedPublication(info=PublicationInfo(source="legacy"))
    return out


def _apply_published_to_summary(
    summary: RunSummary,
    row: dict[str, Any],
    pub: _ResolvedPublication,
) -> RunSummary:
    """All-question status counts are distinct from the main cohort's answer accuracy."""
    if pub.info.source == "published":
        base_pub = [r for r in pub.question_rows if r.get("asker_ref") == "base"]
        verdicts = [r.get("all_checks_outcome") or "not_evaluable" for r in base_pub]
        overall_acc = next(
            (m for m in pub.measure_rows
             if m.get("cohort") == "overall" and m.get("asker_ref") == "base" and m.get("measure_id") == "answer_accuracy"),
            None,
        )
        updates: dict[str, Any] = {
            "questions_total": len(base_pub),
            "questions_passed": verdicts.count("pass") if verdicts else None,
            "questions_evaluable": sum(v != "not_evaluable" for v in verdicts) if verdicts else None,
            "answer_accuracy": None,
        }
        if overall_acc is not None:
            updates["answer_accuracy"] = MeasureValue(
                value=overall_acc.get("value") if overall_acc.get("status") == "computed" else None,
                evaluable=int(overall_acc["denominator"]),
                total=int(overall_acc["total"]),
            )
        return summary.model_copy(update=updates)
    if pub.info.source == "unavailable":
        return summary.model_copy(update={
            "questions_passed": None,
            "questions_evaluable": None,
            "answer_accuracy": None,
            "headline": None,
        })
    return summary


def _run_summaries(settings: EvalSettings, rows: list[dict]) -> list[RunSummary]:
    """RunSummary of each runs row, in order: every read is one statement for all the rows. Each row's status
    through run_end.ended_rows, the one rule for a run whose job run ended unrecorded."""
    rows = run_end.ended_rows(settings, rows)
    run_ids = [row["run_id"] for row in rows]
    summaries, score_rows, forms, reads, pubs = store.together(
        lambda: store.question_summaries(settings, run_ids),
        lambda: store.combined_scores(settings, run_ids),
        lambda: scope_forms_for(settings, rows),
        lambda: baseline_reads(settings, rows),
        lambda: _resolve_publications_batch(settings, rows),
    )
    outcomes = _outcomes_by_run(score_rows)
    no_rows = {"n": None, "kinds": set()}
    kinds = {r["run_id"]: set_kind(r["run_id"], summaries.get(r["run_id"], no_rows)["kinds"], is_retest(r))
             for r in rows}
    views = baseline_views(
        settings, rows, {r: summaries.get(r, no_rows)["n"] for r in run_ids}, kinds, score_rows, reads, pubs)
    built = [
        _apply_published_to_summary(
            _summary(settings, row, summaries.get(row["run_id"], no_rows)["n"],
                     outcomes.get(row["run_id"]),
                     _answer_outcomes(score_rows, row["run_id"]),
                     kinds[row["run_id"]], forms=forms, view=views[row["run_id"]]),
            row,
            pubs[row["run_id"]],
        )
        for row in rows
    ]
    return with_before_starts(settings, built)


def with_before_starts(settings: EvalSettings, runs: list[RunSummary]) -> list[RunSummary]:
    """api 1.148: Each retest's before run's start, read for every listed retest at once, so a screen names that run
    by its date without reading its detail. A before run that can't be read, or isn't found, leaves it null;
    the list still answers."""
    befores = sorted({r.retest_before_run_id for r in runs if r.retest_before_run_id})
    if not befores:
        return runs
    try:
        started = {row["run_id"]: row.get("started_at") for row in store.runs_by_id(settings, befores)}
    except Exception as exc:  # noqa: BLE001 - the dates, never the runs; its class is logged
        logger.warning("Genie One Eval: the retests' before runs weren't read (%s)", type(exc).__name__)
        read_cache.partial()
        return runs
    return [r.model_copy(update={"retest_before_started_at": store.as_datetime(started[r.retest_before_run_id])})
            if r.retest_before_run_id in started and started[r.retest_before_run_id] is not None else r for r in runs]


# ── UX v2's set (api 1.21, uc 1.19) ─────────────────────────────────
# A question set is the run's scope key with its set kind, as compareRuns reads it. A run's
# identity is app (before asking groups), group (the asking group's ID) or
# eval_sp (history: the old evaluation principal, pinned at prepare). A run with no known principal
# has no identity, so it compares with nothing. A group run only ever compares with a run of the
# same group; never with an app or eval_sp run, and the reverse. Right and wrong are Answer
# accuracy's combined verdicts; a question not evaluable in a run is neither.

_IDENTITY_KINDS = frozenset({"app", "eval_sp", "group", "person"})  # person: a Chat run; no key, never compared
NOTHING_EVALUABLE = "nothing_evaluable"
NOT_GRADED = "not_graded"


def identity_key(row: dict) -> tuple[str, ...] | None:
    kind = row.get("eval_identity")
    if kind == "app":
        return ("app",)
    principal = row.get("eval_principal")
    if kind in ("eval_sp", "group") and isinstance(principal, str) and principal.strip():
        return (kind, principal.strip().lower())
    return None


def set_key(row: dict, kind: str | None) -> tuple[str, str] | None:
    scope = row.get("scope")
    if not isinstance(scope, str) or not scope or kind is None:
        return None
    return question_sets.scope_key(scope), kind


def answer_verdicts(score_rows: list[dict], run_id: str) -> dict[str, str]:
    """Each question's Answer accuracy verdict, pass or fail, by coverage()'s rule (pass only
    when every decided answer check passes); a question with none decided is absent."""
    verdicts = {}
    for question_id, outcomes in _answer_outcomes(score_rows, run_id).items():
        decided = [o for o in outcomes if o in ("pass", "fail")]
        if decided:
            verdicts[question_id] = "pass" if all(o == "pass" for o in decided) else "fail"
    return verdicts


def headline(status: str, total: int | None, score_rows: list[dict],
             run_id: str) -> RunHeadline | None:
    """Answer accuracy as counts, null-not-0 when nothing is evaluable."""
    if status not in READY_STATUSES:
        return None
    own = [s for s in score_rows if s["run_id"] == run_id]
    verdicts = answer_verdicts(own, run_id)
    evaluable = len(verdicts)
    right = sum(v == "pass" for v in verdicts.values())
    by_reason: dict[str, int] = defaultdict(int)
    seen: set[str] = set()
    for score in sorted(own, key=lambda s: (s["question_id"], s["check_id"])):
        qid = score["question_id"]
        if score["check_id"] == answer_check_of(score) and qid not in verdicts and qid not in seen:
            seen.add(qid)
            by_reason[score.get("reason") or score["outcome"]] += 1
    # A scored question counts even where its question row is gone (G-JDG-27), so the reasons sum to not_evaluable.
    # CD2f: a scored question with no answer verdict counts in the total, whatever its check (a row-less question names none).
    scored = {s["question_id"] for s in own}
    total = max(total or 0, evaluable + len(scored - set(verdicts)))
    not_evaluable = total - evaluable
    if not_evaluable > len(seen):
        by_reason[NOT_GRADED] += not_evaluable - len(seen)
    consistency_evaluable, consistent, _ = coverage(
        _by_question(own, MEASURE_CHECKS["consistency"]))
    return RunHeadline(
        right=right if evaluable else None, evaluable=evaluable, total=total,
        value=right / evaluable if evaluable else None,
        reason=None if evaluable else NOTHING_EVALUABLE,
        not_evaluable=not_evaluable, not_evaluable_by_reason=dict(sorted(by_reason.items())),
        partial=status == "partial",
        consistent=consistent if consistency_evaluable else None,
        consistency_evaluable=consistency_evaluable,
        wrong_question_ids=sorted(q for q, v in verdicts.items() if v == "fail"))  # api 1.140


HEADLINE_LEVELS = ["certified", "defined"]  # api 1.138 RunHeadline.levels: a benchmark run's by-level headline


def is_benchmark_run(settings: EvalSettings, row: dict) -> bool:
    """A run over a generated benchmark version: its question set is a benchmark dataset (api 1.15)."""
    return question_sets.is_benchmark_ref(settings, row.get("question_set_ref"))


def run_strengths(settings: EvalSettings, rows: list[dict]) -> dict | None:
    """api 1.138: The by-level figures of the ready benchmark runs among ``rows``, read for all of them at once
    (genie_one_eval_scorecard.level_strengths); None when they couldn't be read, so no benchmark run's headline
    falls back to the blend."""
    wanted = sorted({r["run_id"] for r in rows if r["status"] in READY_STATUSES and is_benchmark_run(settings, r)})
    if not wanted:
        return {}
    from backend.services import genie_one_eval_scorecard as scorecard

    try:
        return scorecard.level_strengths(settings, wanted)
    except Exception as exc:  # noqa: BLE001 - the benchmark runs' headlines read null, never the blend
        logger.warning("Genie One Eval: the benchmark runs' by-level figures weren't read (%s)", type(exc).__name__)
        read_cache.partial()
        return None


def level_headline(status: str, strength, score_rows: list[dict], run_id: str) -> RunHeadline:
    """A benchmark run's RunHeadline from its by-level headline (api 1.138): the same questions, the same answers
    (strength.answers, the scorecard's one rule), so every screen reads one figure. The reasons and the consistency
    counts are this file's rules over those questions only."""
    answers = strength.answers
    decided = {q: a for q, a in answers.items() if a in ("pass", "fail")}
    right, evaluable, total = sum(a == "pass" for a in decided.values()), len(decided), len(answers)
    own = [s for s in score_rows if s["run_id"] == run_id and s["question_id"] in answers]
    by_reason: dict[str, int] = defaultdict(int)
    seen: set[str] = set()
    for score in sorted(own, key=lambda s: (s["question_id"], s["check_id"])):
        qid = score["question_id"]
        if score["check_id"] == answer_check_of(score) and qid not in decided and qid not in seen:
            seen.add(qid)
            by_reason[score.get("reason") or score["outcome"]] += 1
    not_evaluable = total - evaluable
    if not_evaluable > len(seen):
        by_reason[NOT_GRADED] += not_evaluable - len(seen)
    consistency_evaluable, consistent, _ = coverage(_by_question(own, MEASURE_CHECKS["consistency"]))
    return RunHeadline(
        right=right if evaluable else None, evaluable=evaluable, total=total,
        value=right / evaluable if evaluable else None, reason=None if evaluable else NOTHING_EVALUABLE,
        not_evaluable=not_evaluable, not_evaluable_by_reason=dict(sorted(by_reason.items())),
        partial=status == "partial", consistent=consistent if consistency_evaluable else None,
        consistency_evaluable=consistency_evaluable, levels=list(HEADLINE_LEVELS),
        wrong_question_ids=sorted(q for q, a in decided.items() if a == "fail"))  # api 1.140


def _recorded_headline(pub: _ResolvedPublication, status: str, level_ids: set[str] | None) -> RunHeadline | None:
    """Build the entire headline at once. Never splice recorded counts into a live ratio or list."""
    base = {r["question_id"]: r for r in pub.question_rows if r["asker_ref"] == "base"}
    if level_ids is None:
        measure = next((m for m in pub.measure_rows if m["asker_ref"] == "base"
                        and m["cohort"] == "overall" and m["measure_id"] == "answer_accuracy"), None)
        if measure is None:
            return None
        ids = set(json.loads(measure["member_question_ids_json"]))
        right, evaluable, value = measure["numerator"], measure["denominator"], measure["value"]
    else:
        ids = level_ids
        decided = [base[q]["answer_outcome"] for q in ids if q in base and base[q]["answer_outcome"] in ("pass", "fail")]
        evaluable = len(decided)
        right = decided.count("pass") if evaluable else None
        value = right / evaluable if right is not None else None
    if not ids <= base.keys():
        return None
    why = Counter(base[q].get("non_verdict_reason") or NOT_GRADED for q in ids
                  if base[q]["answer_outcome"] not in ("pass", "fail"))
    consistency = {
        q: [c["outcome"] for c in _recorded_checks(base[q]) if c["check_id"] in MEASURE_CHECKS["consistency"]]
        for q in ids
    }
    checked, consistent, _ = coverage(consistency)
    return RunHeadline(
        right=right, evaluable=evaluable, total=len(ids), value=value,
        reason=None if evaluable else NOTHING_EVALUABLE,
        not_evaluable=len(ids) - evaluable, not_evaluable_by_reason=dict(sorted(why.items())),
        partial=status == "partial", consistent=consistent if checked else None, consistency_evaluable=checked,
        levels=list(HEADLINE_LEVELS) if level_ids is not None else None,
        wrong_question_ids=sorted(q for q in ids if base[q]["answer_outcome"] == "fail"),
    )


def run_headline(settings: EvalSettings, row: dict, total: int | None, score_rows: list[dict],
                 strengths: dict | None, pub: _ResolvedPublication | None = None) -> RunHeadline | None:
    """The one accuracy figure of a run (api 1.138, the pre-walk review 3.1): a benchmark run's by-level headline
    (level_headline), null when its figures weren't read; a curated run's ``headline``."""
    run_id = row["run_id"]
    if pub is not None and pub.info.source != "legacy":
        if pub.info.source != "published" or row["status"] not in READY_STATUSES:
            return None
        level_ids = None
        if is_benchmark_run(settings, row):
            if strengths is None or run_id not in strengths:
                return None
            level_ids = set(strengths[run_id].answers)
        return _recorded_headline(pub, row["status"], level_ids)
    if not is_benchmark_run(settings, row):
        return headline(row["status"], total, score_rows, run_id)
    if row["status"] not in READY_STATUSES or strengths is None or run_id not in strengths:
        return None
    return level_headline(row["status"], strengths[run_id], score_rows, run_id)


def contaminated_ids(row: dict) -> set[str]:
    """The question IDs a run's prepare recorded contaminated (uc 1.29, the summary column ``contaminated``), in no
    figure. A column that isn't the recorded list reads as none, logged: a list view never fails on it."""
    raw = row.get("contaminated")
    if raw in (None, ""):
        return set()
    try:
        record = json.loads(raw) if isinstance(raw, str) else raw
        return {entry["question_id"] for entry in record if isinstance(entry["question_id"], str)}
    except (TypeError, ValueError, KeyError):
        logger.warning("Genie One Eval: run %s: config_json.contaminated is off its contract", row.get("run_id"))
        return set()


def _only_kind(kinds: set) -> str | None:
    """set_kind() without its warning: a broken run is left out of the first-run choice."""
    return next(iter(kinds)) if len(kinds) == 1 and kinds <= set(_SET_KINDS) else None


def _scope_keys(rows: list[dict]) -> list[str]:
    return sorted({question_sets.scope_key(r["scope"]) for r in rows
                   if isinstance(r.get("scope"), str) and r["scope"]})


def baseline_index(settings: EvalSettings, scope_keys: list[str],
                   of_run: str | None = None) -> dict[tuple[str, str], RunBaseline]:
    """The baseline of each set of ``scope_keys``, or of run ``of_run``'s scope key, read with
    no need of its row first (uc 1.19): its newest baselines row (ties: the larger run_id), else
    its first succeeded run by started_at then run_id, which a repair doesn't move. Read only;
    nothing is written."""
    newest, firsts = store.together(lambda: store.newest_baselines(settings, scope_keys, of_run),
                                    lambda: store.first_succeeded_runs(settings, scope_keys, of_run))
    chosen = {(row["question_set_key"], row["set_kind"]): RunBaseline(
        run_id=row["run_id"], chosen_by="person", set_by=row["set_by"],
        set_at=store.as_datetime(row["set_at"])) for row in newest}
    first: dict[tuple[str, str], tuple] = {}
    for row in firsts:
        key = set_key(row, _only_kind({row["kind"]}))
        started = store.as_datetime(row.get("started_at"))
        if key is None or started is None:
            continue
        if key not in first or (started, row["run_id"]) < first[key]:
            first[key] = (started, row["run_id"])
    for key, (_, run_id) in first.items():
        chosen.setdefault(key, RunBaseline(run_id=run_id, chosen_by="first_run",
                                           set_by=None, set_at=None))
    return chosen


class _Facts:
    """What comparing needs of one run: its row, set key, question IDs and answer verdicts; and,
    for a baseline read here, its headline."""

    def __init__(self, row: dict, key: tuple[str, str] | None, question_ids: set[str],
                 verdicts: dict[str, str], headline_: RunHeadline | None = None,
                 publication: _ResolvedPublication | None = None):
        self.row, self.key, self.question_ids, self.verdicts = row, key, question_ids, verdicts
        self.headline = headline_
        self.publication = publication

    def excluded(self) -> set[str]:
        if self.publication is not None and self.publication.info.source == "published":
            return {r["question_id"] for r in self.publication.question_rows
                    if r["asker_ref"] == "base" and r["inclusion_reason"] == "excluded_contaminated"}
        return contaminated_ids(self.row)

    @property
    def run_id(self) -> str:
        return self.row["run_id"]


def _same_version(settings: EvalSettings, row: dict, other: dict) -> bool:
    """api 1.13's like-for-like version test: equal labels, or neither labelled and equal
    question_set_version. api 1.138: Two benchmark runs are the same version when they pinned the same benchmark
    dataset (benchmark_<s>__b<N>), whatever their question_set_version."""
    if is_benchmark_run(settings, row) and is_benchmark_run(settings, other):
        return row.get("question_set_ref") == other.get("question_set_ref")
    labels = [version_label(settings, r) for r in (row, other)]
    if labels[0] is not None and labels[1] is not None:
        return labels[0] == labels[1]
    if labels[0] is None and labels[1] is None:
        version = row.get("question_set_version")
        return version is not None and version == other.get("question_set_version")
    return False


_ID_LISTS = ("improved_ids", "regressed_ids", "unchanged_ids", "new_ids", "retired_ids")


def _not_comparable(with_run_id: str | None, reason: str) -> tuple[ChangeSummary, dict]:
    return (ChangeSummary(with_run_id=with_run_id, comparable=False, reason=reason,
                          versions_differ=False, shared_questions=None, evaluable_in_both=None,
                          improved=None, regressed=None, unchanged=None, delta_pts=None),
            dict.fromkeys(_ID_LISTS))


def _points(net: int, of: int) -> float | None:
    """net / of x 100 to 0.1, half away from zero (ChangeSummary.delta_pts); None when of is 0."""
    if not of:
        return None
    return float((Decimal(net) * 100 / Decimal(of)).quantize(Decimal("0.1"), ROUND_HALF_UP))


def changes_between(settings: EvalSettings, run: _Facts,
                    other: _Facts | None) -> tuple[ChangeSummary, dict]:
    """Get /runs/{run_id}/changes's rule, in the contract's order.
    Returns the summary and the five ID lists (each None when not comparable)."""
    if other is None:
        return _not_comparable(None, "no_baseline")
    if other.run_id == run.run_id:
        return _not_comparable(run.run_id, "is_baseline")
    if run.key is None or run.key != other.key:
        return _not_comparable(other.run_id, "other_set")
    if any(f.publication is not None and f.publication.info.source == "unavailable" for f in (run, other)):
        return _not_comparable(other.run_id, "not_ready")
    if run.row["status"] not in READY_STATUSES or other.row["status"] not in READY_STATUSES:
        return _not_comparable(other.run_id, "not_ready")
    mine, theirs = identity_key(run.row), identity_key(other.row)
    if mine is None or theirs is None:
        kinds = (run.row.get("eval_identity"), other.row.get("eval_identity"))
        distinct = kinds[0] != kinds[1] and set(kinds) <= _IDENTITY_KINDS
        return _not_comparable(other.run_id, "other_identity" if distinct else "identity_unknown")
    if mine != theirs:
        return _not_comparable(other.run_id, "other_identity")
    # api 1.138: a question either run found contaminated is in no count or list
    excluded = run.excluded() | other.excluded()
    mine_ids, their_ids = run.question_ids - excluded, other.question_ids - excluded
    shared = mine_ids & their_ids
    if not shared:
        return _not_comparable(other.run_id, "nothing_shared")
    both = sorted(q for q in shared if q in run.verdicts and q in other.verdicts)
    improved = [q for q in both if (other.verdicts[q], run.verdicts[q]) == ("fail", "pass")]
    regressed = [q for q in both if (other.verdicts[q], run.verdicts[q]) == ("pass", "fail")]
    unchanged = [q for q in both if other.verdicts[q] == run.verdicts[q]]
    summary = ChangeSummary(
        with_run_id=other.run_id, comparable=True, reason=None,
        versions_differ=not _same_version(settings, run.row, other.row),
        shared_questions=len(shared), evaluable_in_both=len(both), improved=len(improved),
        regressed=len(regressed), unchanged=len(unchanged),
        delta_pts=_points(len(improved) - len(regressed), len(both)))
    return summary, {
        "improved_ids": improved, "regressed_ids": regressed, "unchanged_ids": unchanged,
        "new_ids": sorted(mine_ids - their_ids),
        "retired_ids": sorted(their_ids - mine_ids)}


class _BaselineView:
    """The api 1.21 RunSummary fields of one run."""

    def __init__(self, headline_: RunHeadline | None, baseline: RunBaseline | None,
                 vs_baseline: ChangeSummary, fixes_waiting: dict[str, int] | None,
                 baseline_run: BaselineRun | None = None):
        self.headline, self.baseline = headline_, baseline
        self.vs_baseline, self.fixes_waiting = vs_baseline, fixes_waiting
        self.baseline_run = baseline_run

    def fields(self) -> dict:
        return {"headline": self.headline, "baseline": self.baseline,
                "vs_baseline": self.vs_baseline, "fixes_waiting": self.fixes_waiting}


def baseline_candidate_reads(settings: EvalSettings, run_id: str) -> tuple:
    """What _facts_for reads of a baseline, for every run run ``run_id``'s baseline index can
    choose (``store._runs_in``), so it can be read beside the run's own reads."""
    return store.together(
        lambda: store.runs_by_id(settings, [], candidates_of=run_id),
        lambda: store.question_ids_and_summaries(settings, [], candidates_of=run_id),
        lambda: store.combined_scores(settings, [], candidates_of=run_id))


def _facts_for(settings: EvalSettings, rows: list[dict], kinds: dict[str, str | None],
               score_rows: list[dict], baselines: dict,
               known_ids: dict[str, set[str]] | None = None,
               candidates: tuple | None = None,
               publications: dict[str, _ResolvedPublication] | None = None) -> dict[str, _Facts]:
    """_Facts of ``rows`` and of every baseline they name, reading only what they lack, at once:
    a baseline's summaries, scores and question IDs count only when its runs row is found.
    ``known_ids``: the question IDs of ``rows``, when already read. ``candidates``:
    baseline_candidate_reads, when already read; a baseline it has no runs row of is read here."""
    known = {r["run_id"] for r in rows}
    wanted = sorted({b.run_id for r in rows
                     if (k := set_key(r, kinds[r["run_id"]])) and (b := baselines.get(k))} - known)
    pre_rows, (pre_ids, pre_summaries), pre_scores = candidates or ([], ({}, {}), [])
    covered = {r["run_id"] for r in pre_rows} & set(wanted)
    rest = [r for r in wanted if r not in covered]
    extra, (ids, extra_summaries), extra_scores = store.together(
        lambda: store.runs_by_id(settings, rest),
        lambda: store.question_ids_and_summaries(
            settings, (sorted(known) if known_ids is None else []) + rest),
        lambda: store.combined_scores(settings, rest))
    extra = extra + [r for r in pre_rows if r["run_id"] in covered]
    ids = {**ids, **{r: pre_ids[r] for r in covered if r in pre_ids}}
    extra_summaries = {**extra_summaries, **{r: pre_summaries[r] for r in covered if r in pre_summaries}}
    extra_scores = extra_scores + [s for s in pre_scores if s["run_id"] in covered]
    if known_ids is not None:
        ids = {**known_ids, **ids}
    extra_ids = {r["run_id"] for r in extra}
    kinds = {**kinds, **{r: _only_kind(extra_summaries.get(r, {}).get("kinds", set()))
                         for r in extra_ids}}
    scores = score_rows + [s for s in extra_scores if s["run_id"] in extra_ids]
    pubs = dict(publications or {})
    pubs.update(_resolve_publications_batch(settings, [r for r in rows + extra if r["run_id"] not in pubs]))
    strengths = run_strengths(settings, extra)  # A benchmark baseline's one figure
    facts = {}
    for r in rows + extra:
        run_id = r["run_id"]
        pub = pubs[run_id]
        if pub.info.source == "legacy":
            question_ids, verdicts = ids.get(run_id, set()), answer_verdicts(scores, run_id)
        else:
            # Changes compares shared questions, not the headline's narrower level population.
            base = [q for q in pub.question_rows if q["asker_ref"] == "base"]
            question_ids = {q["question_id"] for q in base}
            verdicts = {q["question_id"]: q["answer_outcome"] for q in base if q["answer_outcome"] in ("pass", "fail")}
        figure = (run_headline(settings, r, extra_summaries.get(run_id, {}).get("n"), scores, strengths, pub)
                  if run_id in extra_ids else None)
        facts[run_id] = _Facts(r, set_key(r, kinds[run_id]), question_ids, verdicts, figure, pub)
    return facts


class BaselineReads:
    """What baseline_views reads of ``rows`` before it knows their set kinds, so a caller can
    read it beside its own reads."""

    def __init__(self, baselines: dict, question_ids: dict[str, set[str]],
                 owners: dict[str, dict[str, int]], candidates: tuple | None = None):
        self.baselines, self.question_ids, self.owners = baselines, question_ids, owners
        self.candidates = candidates


def baseline_reads(settings: EvalSettings, rows: list[dict]) -> BaselineReads:
    ready = [r["run_id"] for r in rows if r["status"] in READY_STATUSES]
    return BaselineReads(*store.together(
        lambda: baseline_index(settings, _scope_keys(rows)),
        lambda: store.question_ids(settings, sorted({r["run_id"] for r in rows})),
        lambda: store.recommendation_owner_counts(settings, ready)))


def baseline_views(settings: EvalSettings, rows: list[dict], totals: dict[str, int | None],
                   kinds: dict[str, str | None], score_rows: list[dict],
                   reads: BaselineReads | None = None,
                   publications: dict[str, _ResolvedPublication] | None = None) -> dict[str, _BaselineView]:
    """Per run in ``rows``: its headline, its set's baseline, what changed against it, and
    its fixes waiting by owner. ``reads``: baseline_reads of
    ``rows``, when already read."""
    if not rows:
        return {}
    reads = reads or baseline_reads(settings, rows)
    baselines, owners = reads.baselines, reads.owners
    # The baselines' facts and the rows' by-level figures need nothing of each other, so they're read at once.
    facts, strengths = store.together(
        lambda: _facts_for(settings, rows, kinds, score_rows, baselines, reads.question_ids, reads.candidates, publications),
        lambda: run_strengths(settings, rows))  # api 1.138: the benchmark runs' one figure
    figures = {row["run_id"]: run_headline(settings, row, totals.get(row["run_id"]), score_rows, strengths,
                                           facts[row["run_id"]].publication)
               for row in rows}
    views = {}
    for row in rows:
        run_id = row["run_id"]
        own = facts[run_id]
        baseline = baselines.get(own.key) if own.key else None
        other = facts.get(baseline.run_id) if baseline else None
        if baseline is not None and other is None:
            baseline = None  # its runs row is gone: no baseline to name or compare with
        summary, _ = changes_between(settings, own, other)
        waiting = None
        if row["status"] in READY_STATUSES and own.publication and own.publication.proposals_bound:
            waiting = (dict(sorted(owners.get(run_id, {}).items()))
                       if own.publication.info.source == "legacy" else {})
        views[run_id] = _BaselineView(
            figures[run_id], baseline, summary, waiting,
            _baseline_run(other, figures) if other and other.run_id != run_id else None)
    return views


def _baseline_run(other: _Facts, figures: dict[str, RunHeadline | None]) -> BaselineRun:
    """api 1.27's RunDetail.baseline_run: the values GET /runs/{run_id} gives for the baseline."""
    run_id = other.run_id
    return BaselineRun(
        run_id=run_id, started_at=store.as_datetime(other.row["started_at"]),
        headline=figures[run_id] if run_id in figures else other.headline)


def run_changes(settings: EvalSettings, run_id: str, with_run_id: str | None) -> RunChanges | None:
    """GET /runs/{run_id}/changes; None when either run is unknown."""
    asked = [run_id] + ([with_run_id] if with_run_id is not None else [])
    try:
        found, summaries, scores = store.together(
            lambda: store.runs_by_id(settings, asked),
            lambda: store.question_summaries(settings, asked),
            lambda: store.combined_scores(settings, asked))
    except Exception:
        if any(store.get_run(settings, r) is None for r in asked):
            return None
        raise
    by_id = {r["run_id"]: r for r in found}
    if any(r not in by_id for r in asked):
        return None
    rows = [by_id[r] for r in dict.fromkeys(asked)]
    kinds = {r["run_id"]: set_kind(r["run_id"], summaries.get(r["run_id"], {}).get("kinds", set()),
                                   is_retest(r))
             for r in rows}
    baselines = baseline_index(settings, _scope_keys(rows))
    facts = _facts_for(settings, rows, kinds, scores, baselines)
    own = facts[run_id]
    baseline = baselines.get(own.key) if own.key else None
    if baseline is not None and baseline.run_id not in facts:
        baseline = None
    other = facts[with_run_id] if with_run_id is not None else (
        facts[baseline.run_id] if baseline else None)
    summary, lists = changes_between(settings, own, other)
    return RunChanges(run_id=run_id, baseline=baseline, summary=summary, **lists)


class BaselineRefused(RuntimeError):
    """The run can't be its set's baseline; nothing is written."""


NOT_FINISHED_FOR_BASELINE = "Only a run that finished can be the baseline"
SET_UNKNOWN_FOR_BASELINE = "This run's question set isn't known yet, so it can't be a baseline"
RETEST_FOR_BASELINE = "A retest asks only some of the set's questions, so it can't be a baseline"


def set_baseline(settings: EvalSettings, run_id: str, set_by: str) -> RunBaseline | None:
    """POST /runs/{run_id}/baseline: append a baselines row; None when the
    run is unknown. A partial run may be set; only a succeeded one is ever the default."""
    row = store.get_run(settings, run_id)
    if row is None:
        return None
    if row["status"] not in READY_STATUSES:
        raise BaselineRefused(NOT_FINISHED_FOR_BASELINE)
    if is_retest(row):
        raise BaselineRefused(RETEST_FOR_BASELINE)
    kinds = store.question_summaries(settings, [run_id]).get(run_id, {}).get("kinds", set())
    key = set_key(row, set_kind(run_id, kinds))
    if key is None:
        raise BaselineRefused(SET_UNKNOWN_FOR_BASELINE)
    now = datetime.now(UTC)
    store.insert_baseline(settings, {"question_set_key": key[0], "set_kind": key[1],
                                     "run_id": run_id, "set_by": set_by, "set_at": now})
    return RunBaseline(run_id=run_id, chosen_by="person", set_by=set_by, set_at=now)


def _citations(doc: dict) -> list[Citation]:
    citations = []
    items = doc.get("citations")
    for item in items if isinstance(items, list) else []:
        if not isinstance(item, dict) or not isinstance(item.get("kind"), str) or item["kind"] not in _CITATION_KINDS:
            continue
        citations.append(Citation(kind=item["kind"], ref=str(item.get("ref", "")),
                                  label=str(item.get("label", "")), url=str(item.get("url", ""))))
    return citations


class RunRead(RunDetail):
    """Server-only proof, before the display reader flattens unavailable citations to []."""

    observed_questions: set[str] = Field(exclude=True, repr=False)
    proposal_attempts: dict[str, str] = Field(default_factory=dict, exclude=True, repr=False)


@dataclass(frozen=True)
class ArtifactProof:
    """The published attempts that must be authorized, not just their question IDs."""

    revision: str
    attempts: dict[str, str]

    def matches(self, detail: RunDetail | None) -> bool:
        return (isinstance(detail, RunRead) and detail.publication is not None
                and detail.publication.source == "published" and detail.publication.publication_id == self.revision
                and bool(self.attempts)
                and all(detail.proposal_attempts.get(qid) == digest for qid, digest in self.attempts.items()))


def _artifact_attempts(asks: list[dict]) -> str:
    # linked_asks embeds origin in the document; the detail projection keeps it separate.
    # Never compare display citations: unavailable and explicitly empty both render as [].
    def evidence(row: dict) -> str:
        doc = row["observation"]
        origin = row.get("origin", doc)
        identity = [origin.get(k) for k in ("run_id", "question_id", "repeat", "turn", "persona", "identity", "run_as")]
        return json.dumps([identity, store.asker_of(row.get("persona")), row.get("run_as"), row["status"],
                           row["repeat"], row.get("trace_id"), doc.get("status"), doc.get("citations")],
                          sort_keys=True, allow_nan=False)

    return hashlib.sha256("\n".join(sorted(evidence(row) for row in asks)).encode()).hexdigest()


def _artifact_proof(revision: str, members: set[str], asks: list[dict]) -> ArtifactProof:
    by_member = defaultdict(list)
    for ask in asks:
        if (ask["question_id"] in members
                and store.asker_of(ask.get("persona")) == store.asker_of(ask.get("member_persona"))):
            by_member[ask["question_id"]].append(ask)
    return ArtifactProof(revision, {qid: _artifact_attempts(by_member[qid]) for qid in members})


def _fix_groups(run: dict) -> dict[str, tuple[str, str]] | None:
    """Run-time group pins by persona. None is a legacy non-group run; {} proves no group.

    Never resolve historical personas through today's registry. A persona may share the
    base group, but membership of a group in the run alone cannot bind it to a persona.
    """
    if run.get("eval_identity") != "group":
        return None
    config = _json(run.get("config_json"))
    principal, name = config.get("eval_principal"), config.get("eval_principal_name")
    if not all(isinstance(s, str) and s.strip() for s in (principal, name)):
        return {}
    pins = {"base": (principal, name)}
    if "asking_groups" not in config:
        return pins  # historical single-group run
    entries = config["asking_groups"]
    if not isinstance(entries, list):
        return {}
    names = {}
    base = []
    for entry in entries:
        if not isinstance(entry, dict) or entry.get("source") not in ("chosen", "default", "persona"):
            return {}
        group, gid = entry.get("group_name"), entry.get("group_id")
        if (not all(isinstance(s, str) and s.strip() for s in (group, gid))
                or group in names or gid in names.values()):
            return {}
        names[group] = gid
        if entry["source"] != "persona":
            base.append((gid, group))
    if not base and names.get(name) == principal:
        # group_ask.start_fields records the first persona on a persona-only run.
        # It is not evidence for a base question.
        pins.clear()
    elif base != [pins["base"]]:
        return {}
    access = config.get("persona_access")
    if isinstance(access, dict):
        for persona, snapshot in access.items():
            role = snapshot.get("role_group") if isinstance(snapshot, dict) else None
            if store.asker_of(persona) != "base" and isinstance(role, str) and role in names:
                pins[persona] = (names[role], role)
    return pins


def _group_matches(groups: dict | None, persona: str | None, row: dict, doc: dict) -> bool:
    if groups is None:
        return True
    expected = groups.get(store.asker_of(persona))
    return (expected is not None and row.get("run_as") == expected[1]
            and (doc.get("identity"), doc.get("run_as")) == expected)


def _disputed_groups(run: dict, asks: list[dict], members: set[str]) -> set[str]:
    """An owner's right to read an answer does not make a crossed group valid evidence."""
    pins = _fix_groups(run)
    if pins is None:
        return set()
    seen: dict[str, list[int | None]] = defaultdict(list)
    disputed = set()
    for ask in asks:
        qid, persona = ask["question_id"], ask["member_persona"]
        if qid not in members or store.asker_of(ask["persona"]) != store.asker_of(persona):
            continue
        seen[qid].append(_int_or_none(ask["repeat"]))
        doc = ask["observation"]
        if (not _group_matches(pins, persona, ask, doc)
                or store.asker_of(doc.get("persona")) != store.asker_of(persona)):
            disputed.add(qid)
    # Old suggestions may predate recorded observations. Once there is evidence, it
    # must cover every repeat; a partial group binding cannot support a shared fix.
    if seen or "asking_groups" in _json(run.get("config_json")):
        planned = _int_or_none(run.get("repeats"))
        for qid in members:
            repeats = seen.get(qid, [])
            if not repeats or len(repeats) != planned or set(repeats) != set(range(1, len(repeats) + 1)):
                disputed.add(qid)
    return disputed


class QuestionRead(QuestionDetail):
    """Server-only evidence for shared links. Group integrity is separate from viewer access."""

    link_peers: dict[str, set[str]] = Field(exclude=True, repr=False)
    planned_repeats: int | None = Field(exclude=True, repr=False)
    group_pins: dict[str, tuple[str, str]] | None = Field(exclude=True, repr=False)

    def peer_citations(self, settings: EvalSettings) -> dict[str, list[Citation]]:
        peers = set().union(*self.link_peers.values())
        grouped: dict[str, list[dict]] = defaultdict(list)
        for row in store.linked_asks(settings, self.run_id, peers):
            grouped[row["question_id"]].append(row)
        proof = {}
        run = {"run_id": self.run_id, "repeats": self.planned_repeats}
        for peer, rows in grouped.items():
            persona = rows[0]["member_persona"]
            asks = store.asked_by(rows, persona)
            readings = [_repeat(o) for o in asks]
            if _fix_coverage(run, peer, persona, asks, readings, self.group_pins):
                proof[peer] = [c for r in readings for c in r.citations]
        return proof


def _fix_coverage(run: dict, qid: str, asker: str | None, asks: list[dict],
                  repeats: list[RepeatResult] | list[ObservationView], groups: dict | None) -> bool:
    """One complete citation list per planned ask. An explicitly empty list is evidence too."""
    planned = _int_or_none(run.get("repeats"))
    if not run.get("run_id") or not repeats or len(repeats) != planned or len(asks) != planned:
        return False
    if {r.repeat for r in repeats} != set(range(1, len(repeats) + 1)):
        return False
    for repeat, ask in zip(repeats, asks, strict=True):
        doc = _json(ask.get("observation"))
        origin = ask.get("origin", doc)
        if (origin.get("run_id") != run["run_id"] or origin.get("question_id") != qid
                or type(origin.get("repeat")) is not int or origin["repeat"] != repeat.repeat
                or origin.get("turn") not in (None, 0, "0")
                or not _group_matches(groups, asker, ask, origin)
                or not isinstance(origin.get("persona"), str | None)
                or store.asker_of(origin.get("persona")) != store.asker_of(asker)):
            return False
        items = doc.get("citations")
        if (repeat.status != "completed" or doc.get("status") != "completed"
                or not isinstance(items, list) or len(items) != len(repeat.citations)
                or any(not isinstance(c.get("ref"), str) or not c["ref"].strip() for c in items)):
            return False
    return True


# String.prototype.trim's whitespace, so a name here is the one the frontend's agentNamesOf gives.
_JS_WHITESPACE = "\t\n\v\f\r \u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000\ufeff"
_NAMED_KINDS = frozenset({"agent", "page"})


def agent_names(citations: Iterable[Citation]) -> dict[str, str]:
    """Each cited agent and Page, by its ref, to the label it's cited by most, the first seen on a
    tie; a label that is the ref names nothing (api 1.29, frontend agentNamesOf)."""
    counts: dict[str, Counter[str]] = {}
    for c in citations:
        label = c.label.strip(_JS_WHITESPACE)
        if c.kind in _NAMED_KINDS and label and label.lower() != c.ref.lower():
            counts.setdefault(c.ref, Counter())[label] += 1
    return {ref: max(labels, key=labels.__getitem__) for ref, labels in counts.items()}


def _repeat(row: dict) -> RepeatResult:
    doc = _json(row.get("observation"))
    status = row.get("status") or doc.get("status")
    error = doc.get("error") if isinstance(doc.get("error"), dict) else None
    citations = _citations(doc)
    return RepeatResult(
        repeat=int(row["repeat"]),
        status=status if status in _REPEAT_STATUSES else "error",
        error_code=error.get("code") if error else None,
        deep_link=doc.get("deep_link"),
        citations=citations,
    )


def _check_outcome(score: dict) -> CheckOutcome:
    """A combined verdict (a repeat-0 scores row). ``object`` comes from that row's
    ``evidence_json.object``, only for ``reference_no_access``: the object as the
    question set's reference_sql names it, never anything from the raw error."""
    reason = score.get("reason")
    unreadable = None
    if reason == REFERENCE_NO_ACCESS:
        value = _json(score.get("evidence_json")).get("object")
        unreadable = value if isinstance(value, str) and value.strip() else None
    return CheckOutcome(check_id=score["check_id"], outcome=score["outcome"], reason=reason,
                        object=unreadable)


# ── deep_links (api 1.10) ─────────────────
# A run's Genie One conversations belong to the principal its own clearing record names
# (uc 1.9 preflight.genie_one_history.principal). They are gone when another run started at
# or after it recorded ``cleared`` by that same principal, with its guard_at after this run
# finished: that clearing deleted everything the principal last updated before guard_at.
# Fail closed both ways: LIVE and EXPIRED each need every record that decides them, read
# and listed; anything else is UNKNOWN_LINKS, and nothing turns it into either. Only Delta
# is read, never the Genie One API.
EXPIRED, LIVE, UNKNOWN_LINKS = "expired", "live", "unknown"
_FINISHED = frozenset({"succeeded", "partial", "failed", "cancelled"})  # not queued or running
_UNREADABLE = object()


def _history_record(config_json: Any) -> Any:
    """The run's ``preflight.genie_one_history``: a dict, None when the run has none, or
    ``_UNREADABLE`` when config_json isn't a JSON object or the record isn't an object."""
    if config_json is None or config_json == "":
        return None
    try:
        config = json.loads(config_json) if isinstance(config_json, str) else config_json
    except (TypeError, ValueError):
        return _UNREADABLE
    if not isinstance(config, dict):
        return _UNREADABLE
    preflight = config.get("preflight")
    if preflight is None:
        return None
    if not isinstance(preflight, dict):
        return _UNREADABLE
    if "genie_one_history" not in preflight:
        return None
    record = preflight["genie_one_history"]
    return record if isinstance(record, dict) else _UNREADABLE


def _principal(record: dict) -> str | None:
    value = record.get("principal")
    return value if isinstance(value, str) and value.strip() == value and value else None


def _deleted_none(record: dict) -> bool:
    deleted = record.get("deleted")
    return type(deleted) is int and deleted == 0


def _guard_at(record: dict):
    try:
        return store.as_datetime(record["guard_at"]) if isinstance(record.get("guard_at"), str) else None
    except ValueError:
        return None


def _later_effect(record: Any, status: Any, owner: str, finished_at) -> str:
    """What one later run (its record and runs.status) did to ``owner``'s conversations from
    a run that finished at ``finished_at``: EXPIRED, LIVE (it deleted none of them) or
    UNKNOWN_LINKS."""
    if record is None or record is _UNREADABLE:
        return UNKNOWN_LINKS  # no record (or not yet): it may still clear, or may have
    state, reason = record.get("status"), record.get("reason")
    if state not in ("cleared", "not_cleared", "skipped") or (state == "cleared" and reason is not None):
        return UNKNOWN_LINKS
    by = _principal(record)
    if state == "cleared" and by == owner:
        # Conversations updated at or after guard_at were kept (kept_recent): only a guard
        # strictly past this run's finish covers every one of them. The record is written
        # once, so it settles it even while that run still asks.
        guard_at = _guard_at(record)
        return EXPIRED if guard_at is not None and guard_at > finished_at else UNKNOWN_LINKS
    if status not in _FINISHED:
        return UNKNOWN_LINKS  # queued or running (or an unlisted status): it may still clear
    if by is not None and by != owner:
        return LIVE  # another principal's history
    if (state, reason) == ("skipped", "opted_out") and _deleted_none(record):
        return LIVE
    if state == "not_cleared" and _deleted_none(record):
        return LIVE  # stopped before any delete
    return UNKNOWN_LINKS


def links_state(own: dict | None, others: list[dict]) -> str:
    """EXPIRED, LIVE or UNKNOWN_LINKS for the run ``own`` (a runs row with status, config_json
    and finished_at), given every other run's row (status, started_at, config_json). An expiry
    by a later run settles it; otherwise any record that can't be read or matched, or a run
    still in flight, leaves it unknown."""
    if own is None:
        return UNKNOWN_LINKS
    try:
        started_at = store.as_datetime(own.get("started_at"))
        finished_at = store.as_datetime(own.get("finished_at"))
    except (TypeError, ValueError):
        return UNKNOWN_LINKS
    record = _history_record(own.get("config_json"))
    if isinstance(record, dict) and record.get("status") == "not_cleared":
        return LIVE  # it stopped before any ask: there are no conversations to expire
    # Its own record must name the owner: absent (a run from before the record), unreadable
    # or opted out (principal null) can't say whose history a later clearing deleted.
    owner = _principal(record) if isinstance(record, dict) else None
    if (owner is None or started_at is None or finished_at is None
            or own.get("status") not in _FINISHED):
        return UNKNOWN_LINKS
    effects = []
    for other in others:
        try:
            other_started = store.as_datetime(other.get("started_at"))
        except (TypeError, ValueError):
            effects.append(UNKNOWN_LINKS)
            continue
        if other_started is None:
            effects.append(UNKNOWN_LINKS)
            continue
        if other_started < started_at:
            continue  # an earlier run's clearing came before these conversations
        effects.append(_later_effect(_history_record(other.get("config_json")), other.get("status"),
                                     owner, finished_at))
    if EXPIRED in effects:
        return EXPIRED
    return UNKNOWN_LINKS if UNKNOWN_LINKS in effects else LIVE


def deep_links(settings: EvalSettings, run_id: str) -> str:
    """api 1.10 ``deep_links``: ``links_state`` as is."""
    own, others = store.history_runs(settings, run_id)
    return links_state(own, others)


def _row_then(settings: EvalSettings, run_id: str, read_row: Callable[[], dict | None],
              *reads: Callable[[], Any]) -> tuple | None:
    """A run's row and reads of it, at once; None when the run is unknown, whatever its other
    reads did, as when the row was read first."""
    try:
        row, *rest = store.together(read_row, *reads)
    except Exception:
        if store.get_run(settings, run_id) is None:
            return None
        raise
    return None if row is None else (row, *rest)


def _persona_verdicts(score_rows: list[dict], question: dict) -> list[PersonaVerdict]:
    """api 1.87: each other persona's combined verdict on the question, from its own combined
    rows (``score_rows`` of every asker, sorted by check). The question's own asker and base are never listed."""
    own = store.asker_of(question.get("persona"))
    by_persona: dict[str, list[dict]] = defaultdict(list)
    for score in score_rows:
        asker = store.asker_of(score.get("persona"))
        if asker not in (own, "base"):
            by_persona[asker].append(score)
    document = _json(question.get("expectations_json"))
    verdicts = []
    for persona in sorted(by_persona):
        rows = by_persona[persona]
        # L5 (benchmark 1.68): the persona's expectation and the assets its group can't read are the ones its
        # persona_outcome row recorded (derived from the run's access at start), never a question-level entry
        outcome_row = next((r for r in rows if r.get("check_id") == PERSONA_OUTCOME_CHECK), None)
        evidence = _json(outcome_row.get("evidence_json")) if outcome_row is not None else {}
        expect = evidence.get("expect")
        unreadable = [str(ref) for ref in evidence.get("unreadable") or []]
        checks = [r for r in rows if r.get("check_id") != PERSONA_OUTCOME_CHECK]  # the persona's checks; its verdict is the outcome
        access_reason, cant_tell = _persona_access_why(evidence)
        verdicts.append(PersonaVerdict(
            persona=persona,
            outcome=outcome_row["outcome"] if outcome_row is not None else question_outcome([r["outcome"] for r in rows]),
            checks=[_check_outcome(r) for r in checks],
            expect=expect if expect in ("answer", "partial", "refusal") else None,
            reason=outcome_row.get("reason") if outcome_row is not None else None,
            unreadable=unreadable,
            access_reason=access_reason,
            cant_tell=cant_tell,
            expected=_persona_expected(document, (document.get("personas") or {}).get(persona) or {}),
        ))
    return verdicts


PERSONA_OUTCOME_CHECK = "persona_outcome"  # scorers/persona.py CHECK_ID (benchmark 1.68)


def _persona_access_why(evidence: dict) -> tuple[str | None, list[PersonaCantTell]]:
    """api 1.209: why the persona's access is unknown, as its persona_outcome row recorded it (the
    persona's code, and each expected asset it couldn't tell with its code). Only codes are carried, never a message."""
    def code(value) -> str | None:
        return value if isinstance(value, str) and _ACCESS_CODE.match(value) else None

    told = [entry for entry in evidence.get("cant_tell") or [] if isinstance(entry, dict)]
    cant_tell = [PersonaCantTell(asset=entry["asset"], reason=reason) for entry in told
                 if isinstance(entry.get("asset"), str) and (reason := code(entry.get("reason"))) is not None]
    return code(evidence.get("access_reason")), cant_tell


# uc 1.81's code shape (the engine's contracts.persona access_code), kept here (no engine import).
_ACCESS_CODE = re.compile(r"^[a-z][a-z_]{0,40}(:[A-Za-z][A-Za-z0-9_]{0,80})?$")
NOT_RECORDED = "not_recorded"  # benchmark 1.72: the run's config holds no access entry for the persona


def _code(value) -> str | None:
    return value if isinstance(value, str) and _ACCESS_CODE.match(value) else None


def run_personas(settings: EvalSettings, row: dict, asked: Iterable[str]) -> list[RunPersona]:
    """api 1.209: RunSummary.personas, each persona that asked in a group run (``asked``, the persona IDs its
    persona rows name) or that the start recorded access for, read from the run's own record: its role group and why
    its access is unknown (uc 1.81 config_json.persona_access and persona_access_reason; codes only), named by the
    scope's personas table where it still holds the persona (else by its ID). Before 1.207 nothing filled it, so the
    run's persona matrix never showed. [] for a run that asked as no group."""
    if row.get("eval_identity") != "group":
        return []
    config = _json(row.get("config_json"))
    access = config.get("persona_access") if isinstance(config.get("persona_access"), dict) else {}
    ids = sorted({p for p in asked if isinstance(p, str) and p != "base"} | {p for p in access if isinstance(p, str)})
    if not ids:
        return []
    names: dict[str, dict] = {}
    if row.get("scope_id"):
        from backend.services import genie_one_eval_personas as personas  # local: personas imports the scopes module

        try:
            names = {r.get("persona_id"): r for r in personas._rows(settings, row["scope_id"])}
        except Exception as exc:  # noqa: BLE001 - the personas are named by their IDs
            logger.info("Genie One Eval: the run's personas' names unread (%s)", type(exc).__name__)
    run_reason = _code(config.get("persona_access_reason"))
    started = store.as_datetime(row.get("started_at")) if row.get("started_at") is not None else None
    out = []
    for persona_id in ids:
        entry = access.get(persona_id) if isinstance(access.get(persona_id), dict) else None
        stored = names.get(persona_id) or {}
        if entry is None:
            reason, cant_tell = run_reason or NOT_RECORDED, []
        else:
            told = entry.get("cant_tell") if isinstance(entry.get("cant_tell"), dict) else {}
            reason = _code(entry.get("reason"))
            cant_tell = [PersonaCantTell(asset=ref, reason=code) for ref, value in sorted(told.items())
                         if isinstance(ref, str) and (code := _code(value)) is not None]
        group = entry.get("role_group") if entry is not None and isinstance(entry.get("role_group"), str) else None
        group = group or (stored.get("role_group") if isinstance(stored.get("role_group"), str) else "") or ""
        name = stored.get("name") if isinstance(stored.get("name"), str) and stored.get("name").strip() else persona_id
        out.append(RunPersona(persona_id=persona_id, name=name, role_group=group,
                              status="ok" if reason is None and not cant_tell else "unknown",
                              checked_at=started if entry is not None else None,
                              access_reason=reason, cant_tell=cant_tell))
    return out


# question_set 1.20's persona ground-truth fields; the engine's PERSONA_GROUND_TRUTH, kept here (no engine import).
_PERSONA_GROUND_TRUTH = ("expected_answer", "expected_facts", "expected_sources")


def _persona_expected(document: dict, entry: dict) -> PersonaExpected | None:
    """api 1.21: the persona's own ground truth (question_set 1.21), each field falling back to the
    question's, as the grade read it (question_set.for_persona); None when the entry gives none of its own."""
    if not isinstance(entry, dict) or not any(entry.get(f) is not None for f in _PERSONA_GROUND_TRUTH):
        return None
    pick = lambda field: entry.get(field) if entry.get(field) is not None else document.get(field)  # noqa: E731
    answer = pick("expected_answer")
    sources = [s for s in (pick("expected_sources") or [])
               if isinstance(s, dict) and isinstance(s.get("kind"), str) and isinstance(s.get("ref"), str)]
    return PersonaExpected(
        expected_answer=answer if isinstance(answer, str) else None,
        expected_facts=[f for f in (pick("expected_facts") or []) if isinstance(f, str)],
        expected_sources=[SourceItem(kind=s["kind"], ref=s["ref"], label=None, name=s.get("name") or None) for s in sources],
    )


def saved_grades(settings: EvalSettings, run: dict, caller_id: Callable[[], str | None] | None) -> dict[str, SavedGrade]:
    """Each question's grade as saved in the authored benchmark version the run pinned, by question_id,
    read once from the version's records (B5's read, mlflow_conventions authored_record tags). A run of anything else
    (a question set, a generated benchmark's version) has none, and its dataset is never read. A failed read shows
    none rather than failing the run's results: the grade is beside them, never part of them."""
    from backend.services import genie_one_eval_benchmarks as benchmarks  # it reads the records (not here)

    try:
        found = benchmarks.saved_grades(settings, run.get("question_set_ref") or "")
    except Exception as exc:  # noqa: BLE001 - the step and the class only
        logger.warning("Genie One Eval: reading the saved grades failed (%s)", type(exc).__name__)
        return {}
    you = benchmarks.caller_of(caller_id) if found else None
    return {qid: SavedGrade(verdict=verdict, graded_by_you=you is not None and grader == you)
            for qid, (verdict, grader) in found.items()}


ACCESS_BLOCKED_REASON = "access_blocked"  # the engine's rows_match reason (packages' exact.ACCESS_BLOCKED)


def access_block_of(rows: list[dict], access: Any, group: str | None) -> AccessBlock | None:
    """The AccessBlock of a question blocked for its asking group, or None. Blocked when no evaluable repeat
    (rows_match pass or fail) escaped the denial and some repeat was graded access_blocked with evidence naming its
    denied assets; then the first denied asset the scope's Access result (``access``, for the run's asking group)
    reads as missing gives the block and its GRANT (scopes._grant_sql, the one source). Else None."""
    if access is None or not group or access.asking_group is None or access.asking_group.name != group:
        return None
    repeats = [r for r in rows if r.get("check_id") == "rows_match" and int(r.get("repeat") or 0) != 0]
    if any(r.get("outcome") in ("pass", "fail") for r in repeats):
        return None
    blocked = [r for r in repeats if r.get("outcome") == "not_evaluable" and r.get("reason") == ACCESS_BLOCKED_REASON]
    denied: list[str] = []
    for r in blocked:
        for ref in _json(r.get("evidence_json")).get("denied_assets") or []:
            if isinstance(ref, str) and ref not in denied:
                denied.append(ref)
    by_ref = {a.ref: a for a in access.assets}
    for ref in denied:
        asset = by_ref.get(ref)
        if asset is not None and asset.status == "missing" and asset.grant_sql:
            return AccessBlock(asset=ref, missing=asset.missing, grant_sql=asset.grant_sql)
    return None


def access_reader(settings: EvalSettings, run: dict) -> Callable[[list[dict], str | None], AccessBlock | None]:
    """The blocked question's AccessBlock, read from the Access result of the group that asked it (L2b, step 4): a
    persona's question reads its persona's role group (personas.role_group_of), a base question the run's own group
    (eval_principal_name). Each group's Access is read at most once per call of the run view
    (scopes.get_access_for_group), and only when a row is access_blocked, so a run with no denials reads nothing new.
    A failed read is None: no block."""
    run = run or {}
    run_group = run.get("eval_principal_name") if isinstance(run.get("eval_principal_name"), str) else None
    memo: dict[str, Any] = {}

    def group_of(persona: str | None) -> str | None:
        if not persona or persona == "base":
            return run_group
        from backend.services import genie_one_eval_personas as personas  # local: personas imports the scopes module
        try:
            return personas.role_group_of(settings, memo["scope"], persona)
        except Exception:  # noqa: BLE001 - a persona that can't be read is no block, never a failed run view
            return None

    def block_for(rows: list[dict], persona: str | None = None) -> AccessBlock | None:
        if not any(r.get("reason") == ACCESS_BLOCKED_REASON for r in rows):
            return None
        if "scope" not in memo:
            from backend.services import genie_one_eval_asking as asking  # local: the scopes read is heavy
            ref = _json(run.get("config_json")).get("question_set_ref")
            memo["scope"] = asking.scope_of(settings, ref) if isinstance(ref, str) else None
        if not memo["scope"]:
            return None
        group = group_of(persona)
        if not group:
            return None
        if group not in memo:
            from backend.services import genie_one_eval_scopes as scopes
            try:
                memo[group] = scopes.get_access_for_group(settings, memo["scope"], group)
            except Exception:  # noqa: BLE001 - an access read that fails is no block, never a failed run view
                memo[group] = None
        return access_block_of(rows, memo[group], group)

    return block_for


def disagrees(grade: SavedGrade | None, verdict: str | None) -> bool:
    """The answer verdict (rules/answer.py, HG1's rule: pass | fail) differs from the saved grade."""
    if grade is None or verdict not in ("pass", "fail"):
        return False
    return (verdict == "pass") != (grade.verdict == "right")


# ── Task 2A / Task 3: authoritative publication routing & review projection ─────────────────────────


@dataclass(frozen=True)
class _ResolvedPublication:
    info: PublicationInfo
    question_rows: tuple[dict[str, Any], ...] = ()
    measure_rows: tuple[dict[str, Any], ...] = ()

    @property
    def proposals_bound(self) -> bool:
        # IDs survive regrading. V1 proves empty membership but not the content
        # hash or owner of an actionable recommendation. Never infer a zero.
        return self.info.source == "legacy" or (
            self.info.source == "published" and bool(self.question_rows)
            and all(q.get("proposal_ids_json") == "[]" for q in self.question_rows)
        )


@dataclass(frozen=True)
class ReviewVisibilityMeta:
    """Server-only per-question visibility/incompleteness proof for Redactor.recommendations."""

    all_question_ids: frozenset[str]
    incomplete_question_ids: frozenset[str]
    unproven_question_ids: frozenset[str]
    extra_citations: dict[str, tuple[Citation, ...]]
    # Never serialized. Only a review turn needs to compare the inputs of successive disclosures.
    input_digest: str | None = None


def _asker_ref(persona: str | None) -> str:
    cleaned = store.asker_of(persona)
    if cleaned == "base":
        return "base"
    return cleaned if cleaned.startswith("persona:") else f"persona:{cleaned}"


def _resolve_publication(settings: EvalSettings, row: dict[str, Any]) -> _ResolvedPublication:
    """Use exactly the list reader's integrity and legacy rules for individual runs."""
    return _resolve_publications_batch(settings, [row])[row["run_id"]]


def _recorded_checks(row: dict, *, attempts: bool = False, turns: bool = False) -> list[dict]:
    """Only question-level repeat zero contributes to a figure, never a conversation turn."""
    return [check for check in _json(row["evidence_refs_json"]).get("checks", ())
            if bool(check.get("turn")) == turns and (attempts or check["repeat"] == 0)]


def _recorded_scores(published: list[dict], raw: list[dict], *, attempts: bool = False,
                     turns: bool = False) -> list[dict]:
    """The publication owns membership and verdicts. Attach detail only from a unique matching score."""
    def key(qid: str, asker: str, check: dict) -> tuple:
        return qid, asker, check["check_id"], int(check.get("repeat") or 0), int(check.get("turn") or 0)

    by_key: dict[tuple, list[dict]] = defaultdict(list)
    for score in raw:
        by_key[key(score["question_id"], _asker_ref(score.get("persona")), score)].append(score)
    out = []
    for row in published:
        qid, asker = row["question_id"], row["asker_ref"]
        for check in _recorded_checks(row, attempts=attempts, turns=turns):
            matches = by_key.get(key(qid, asker, check), ())
            extra = {}
            if len(matches) == 1 and all(matches[0].get(k, v) == v for k, v in check.items()
                                         if k not in ("repeat", "turn")):
                extra = matches[0]
            out.append({**extra, **check, "question_id": qid, "run_id": row["run_id"],
                        "persona": asker.removeprefix("persona:")})
    return out


def _to_api_reason(reason: RuleReviewReason | dict[str, Any]) -> ReviewReason:
    if isinstance(reason, RuleReviewReason):
        return ReviewReason(
            direction=reason.direction,
            code=reason.code,
            check_id=reason.check_id,
            asker_ref=reason.asker_ref,
            repeat=reason.repeat,
            turn=reason.turn,
            answer_passed=reason.answer_passed,
        )
    return ReviewReason.model_validate(reason)


def _to_rule_reason(reason: ReviewReason) -> RuleReviewReason:
    return RuleReviewReason(
        direction=reason.direction,
        code=reason.code,
        check_id=reason.check_id,
        asker_ref=reason.asker_ref,
        repeat=reason.repeat,
        turn=reason.turn,
        answer_passed=reason.answer_passed,
    )


def _parse_published_findings(raw_json: Any) -> list[ReviewReason]:
    if not isinstance(raw_json, str) or not raw_json.strip():
        return []
    try:
        items = json.loads(raw_json)
    except ValueError:
        return []
    if not isinstance(items, list):
        return []
    out: list[ReviewReason] = []
    for item in items:
        if isinstance(item, dict):
            try:
                out.append(ReviewReason.model_validate(item))
            except ValidationError:
                continue
    return out


def _parse_expectations_strict(raw: Any) -> dict[str, Any] | None:
    """Return dict for valid/absent expectations_json, or None on unreadable/corrupt JSON."""
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return {}
    if isinstance(raw, dict):
        return raw
    if not isinstance(raw, str):
        return None
    try:
        parsed = json.loads(raw)
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


def _warehouse_obs_dict(run_id: str, question_id: str, asker_ref: str, row: dict[str, Any]) -> dict[str, Any]:
    """Convert a warehouse observation row (question_observations / turn_observations / review_asks_for_run)
    into the pure Observation dict shape consumed by `genie_one_eval.rules.review.review_findings`."""
    doc = _json(row.get("observation"))
    raw_turn = row.get("turn")
    turn_val: int | None = None
    if raw_turn not in (None, 0, "0"):
        try:
            parsed_turn = int(raw_turn)
            if parsed_turn >= 1:
                turn_val = parsed_turn
        except (TypeError, ValueError):
            turn_val = None
    raw_err = doc.get("error")
    err_obj: dict[str, Any] | None = None
    if isinstance(raw_err, dict) and isinstance(raw_err.get("code"), str):
        err_obj = {
            "code": raw_err["code"],
            "message": str(raw_err.get("message") or ""),
            "retryable": bool(raw_err.get("retryable", False)),
        }
    elif isinstance(raw_err, str) and raw_err.strip():
        err_obj = {"code": "error", "message": raw_err, "retryable": False}
    raw_citations = doc.get("citations")
    citations = [
        c for c in raw_citations
        if isinstance(c, dict) and isinstance(c.get("kind"), str) and isinstance(c.get("ref"), str)
        and isinstance(c.get("label"), str) and isinstance(c.get("url"), str)
    ] if isinstance(raw_citations, list) else []
    raw_results = doc.get("result")
    results_list = [r for r in raw_results if isinstance(r, dict)] if isinstance(raw_results, list) else []
    raw_path_reasons = doc.get("path_reasons")
    path_reasons = [p for p in raw_path_reasons if isinstance(p, str)] if isinstance(raw_path_reasons, list) else None
    trace_status = doc.get("trace_status") if doc.get("trace_status") in ("ok", "failed") else None
    return {
        "run_id": run_id,
        "question_id": question_id,
        "repeat": int(row["repeat"]),
        "identity": str(doc.get("identity") or row.get("run_as") or "legacy"),
        "status": str(row.get("status") or doc.get("status") or "error"),
        "error": err_obj,
        "asked_at": doc.get("asked_at") or datetime(2026, 1, 1, tzinfo=UTC),
        "polls": int(doc["polls"]) if isinstance(doc.get("polls"), int) and doc["polls"] >= 0 else 1,
        "final_answer": doc.get("final_answer") if isinstance(doc.get("final_answer"), str) else None,
        "citations": citations,
        "result": results_list,
        "path_reasons": path_reasons,
        "trace_id": doc.get("trace_id") if isinstance(doc.get("trace_id"), str) else None,
        "trace_status": trace_status,
        "persona": None if asker_ref == "base" else asker_ref.removeprefix("persona:"),
        "run_as": row.get("run_as") if isinstance(row.get("run_as"), str) else None,
        "turn": turn_val,
    }


def _validated_plain_traces(
    run: dict[str, Any],
    question_id: str,
    asker_ref: str,
    plain_obs_rows: list[dict[str, Any]],
) -> dict[int, str | None]:
    """Reuse `_review_step`'s exact origin + trace validation over warehouse observation rows."""
    planned = _int_or_none(run.get("repeats"))
    if planned is None or not plain_obs_rows:
        return {}
    traces: dict[int, str | None] = {}
    for row in plain_obs_rows:
        doc = _json(row.get("observation"))
        rep = int(row["repeat"])
        if (
            row.get("status") == doc.get("status") == "completed"
            and doc.get("error") is None
            and doc.get("trace_status") == "ok"
            and doc.get("run_id") == run.get("run_id")
            and doc.get("question_id") == question_id
            and type(doc.get("repeat")) is int
            and doc["repeat"] == rep
            and doc.get("turn") in (None, 0)
            and _asker_ref(doc.get("persona")) == asker_ref
        ):
            traces[rep] = doc.get("trace_id")
    if len(traces) != len(plain_obs_rows):
        return {}
    return traces


def _legacy_question_review(
    *,
    run: dict[str, Any],
    question: dict[str, Any],
    asker_ref: str,
    score_rows: list[dict[str, Any]],
    obs_rows: list[dict[str, Any]],
    trusted: bool,
    held_out: bool,
    saved_grade_disagrees: bool,
) -> QuestionReview:
    """Derive one QuestionReview from legacy warehouse tables via the shared pure rules."""
    run_id = run["run_id"]
    qid = question["question_id"]
    exp = _parse_expectations_strict(question.get("expectations_json"))
    if exp is None:
        return compute_review_findings(
            question_id=qid,
            asker_ref=asker_ref,
            expectations=None,
            combined_scores=(),
            answer_basis=None,
            answer_outcome=None,
            held_out=held_out,
            run_id=run_id,
        )
    plain_scores = [s for s in score_rows if s.get("turn") in (None, 0, "0")]
    combined = [s for s in plain_scores if int(s["repeat"]) == 0]
    # A turn's repeat-zero check is evidence for that turn, not a combined
    # question verdict. This is the same partition the publication builder uses.
    attempts = [s for s in score_rows if int(s["repeat"]) > 0 or int(s.get("turn") or 0) > 0]
    plain_obs = [o for o in obs_rows if o.get("turn") in (None, 0, "0")]
    checked = answer_check(exp)
    outcome = answer_verdict(checked, combined, trusted=trusted)
    observed_traces = _validated_plain_traces(run, qid, asker_ref, plain_obs)
    obs_dicts = [_warehouse_obs_dict(run_id, qid, asker_ref, o) for o in obs_rows]
    try:
        return compute_review_findings(
            question_id=qid,
            asker_ref=asker_ref,
            expectations=exp,
            combined_scores=combined,
            attempt_scores=attempts,
            observations=obs_dicts,
            question_text=question.get("question"),
            answer_basis=checked,
            answer_outcome=outcome,
            held_out=held_out,
            planned_repeats=_int_or_none(run.get("repeats")),
            observed_traces=observed_traces,
            saved_grade_disagrees=saved_grade_disagrees,
            run_id=run_id,
        )
    except ValidationError:
        return QuestionReview(
            question_id=qid,
            asker_ref=asker_ref,
            primary=None,
            reasons=(),
            coverage="unavailable",
            incomplete=True,
            incomplete_reasons=("unreadable_input",),
            blocked=False,
            held_out=held_out,
        )


def _ask_visibility_proven(
    run: dict[str, Any],
    qid: str,
    asker: str | None,
    asks: list[dict[str, Any]],
    groups: dict[str, tuple[str, str]] | None,
    *,
    expect_turn: bool = False,
) -> bool:
    """True when every completed ask for `(qid, asker)` has valid origin, group pin, and citation list.

    Crucially, errored/missing repeats do NOT make visibility unproven — they are authorized-incomplete,
    not withheld! Only a completed ask with unreadable/corrupt citations or mismatched origin/group fails."""
    for ask in asks:
        doc = _json(ask.get("observation"))
        origin = ask.get("origin", doc)
        repeat_num = int(ask["repeat"])
        if expect_turn:
            turn_ok = type(origin.get("turn")) is int and origin.get("turn") == int(ask.get("turn") or 0)
        else:
            turn_ok = origin.get("turn") in (None, 0, "0")
        origin_ok = (
            origin.get("run_id") == run.get("run_id")
            and origin.get("question_id") == qid
            and type(origin.get("repeat")) is int
            and origin["repeat"] == repeat_num
            and turn_ok
            and _group_matches(groups, asker, ask, origin)
            and isinstance(origin.get("persona"), str | None)
            and store.asker_of(origin.get("persona")) == store.asker_of(asker)
        )
        if not origin_ok:
            return False
        if ask.get("status") == "completed" or doc.get("status") == "completed":
            items = doc.get("citations")
            if not isinstance(items, list) or any(
                not isinstance(c, dict) or not isinstance(c.get("kind"), str) or c["kind"] not in _CITATION_KINDS
                or not isinstance(c.get("ref"), str) or not c["ref"].strip()
                for c in items
            ):
                return False
    return True


def _same_attempts(expected: object, asks: list[dict], *, comparison: bool = False) -> bool:
    """A citation subset cannot authorize a finding merged across repeats."""
    if not isinstance(expected, list) or len(expected) != len(asks):
        return False

    def index(rows: list[dict]) -> dict | None:
        out = {}
        for item in rows:
            if not isinstance(item, dict):
                return None
            repeat, turn = _int_or_none(item.get("repeat")), _int_or_none(item.get("turn"))
            key = (repeat, turn or 0)
            if not repeat or repeat < 1 or key in out:
                return None
            out[key] = (item.get("status"), item.get("trace_id"))
            if comparison:
                out[key] += (item.get("trace_status"), item.get("error_code"))
        return out

    recorded = index(expected)
    return recorded is not None and recorded == index(asks)


def _published_measures(
    measure_rows: tuple[dict[str, Any], ...],
    question_rows: tuple[dict[str, Any], ...],
) -> list[Measure]:
    overall_by_id = {
        r["measure_id"]: r
        for r in measure_rows
        if r.get("cohort") == "overall" and r.get("asker_ref") == "base"
    }
    included_base_rows = [
        r for r in question_rows
        if r.get("asker_ref") == "base" and r.get("inclusion_reason") == "included"
    ]
    base_by_qid = {r["question_id"]: r for r in question_rows if r.get("asker_ref") == "base"}
    out: list[Measure] = []
    for measure_id, label, unit, m2 in MEASURES:
        m_row = overall_by_id.get(measure_id)
        if m_row is None:
            out.append(Measure(
                id=measure_id, label=label, unit=unit,
                status="not_run" if m2 == "not_run" else "no_evaluable",
                value=None, evaluable=0, total=len(included_base_rows), failed_question_ids=[],
            ))
            continue
        out.append(Measure(
            id=measure_id,
            label=label,
            unit=unit,
            status=m_row["status"],
            value=m_row["value"],
            evaluable=int(m_row["denominator"]),
            total=int(m_row["total"]),
            failed_question_ids=published_failures(m_row, base_by_qid),
        ))
    return out


def run_detail(settings: EvalSettings, run_id: str, caller_id: Callable[[], str | None] | None = None) -> RunDetail | None:
    # What baseline_views reads of the run is keyed by its ID, so it's read beside the row.
    read = _row_then(settings, run_id, lambda: store.get_run(settings, run_id),
                     lambda: store.questions(settings, run_id),
                     lambda: store.combined_scores(settings, [run_id], every_asker=True),
                     lambda: store.observations(settings, run_id),
                     lambda: deep_links(settings, run_id),
                     lambda: baseline_index(settings, [], of_run=run_id),
                     lambda: baseline_candidate_reads(settings, run_id),
                     lambda: store.recommendation_owner_counts(settings, [run_id]))
    if read is None:
        return None
    row, question_rows, every_score, observation_rows, links, baselines, candidates, owners = read
    (row,) = run_end.ended_rows(settings, [row])  # The one rule, before anything reads the status
    pub = _resolve_publication(settings, row)
    pub_by_pair = (
        {(r["question_id"], r["asker_ref"]): r for r in pub.question_rows}
        if pub.info.source == "published"
        else {}
    )
    if pub.info.source != "legacy":
        every_score = _recorded_scores(list(pub_by_pair.values()), every_score)
    ids = {run_id: {q["question_id"] for q in question_rows}} if question_rows else {}
    # Run-level figures are base's; each question's own fields take its own asker's rows (uc 1.41).
    score_rows = store.base_only(every_score)

    checks: dict[str, list[dict]] = defaultdict(list)
    for score in sorted(every_score, key=lambda s: s["check_id"]):
        checks[score["question_id"]].append(score)
    observed: dict[str, list[dict]] = defaultdict(list)
    for observation in observation_rows:
        observed[observation["question_id"]].append(observation)
    own_checks: dict[str, list[dict]] = {}
    own_repeats: dict[str, list[RepeatResult]] = {}
    covered: set[str] = set()
    proposal_attempts = {}
    group_pins = _fix_groups(row)
    for question in question_rows:
        qid, asker = question["question_id"], question.get("persona") or "base"
        own_checks[qid] = store.asked_by(checks.get(qid, []), asker)
        asks = store.asked_by(observed.get(qid, []), asker)
        repeats = [_repeat(o) for o in asks]
        if _fix_coverage(row, qid, asker, asks, repeats, group_pins):
            covered.add(qid)
            published = pub_by_pair.get((qid, _asker_ref(asker)))
            if published and json.loads(published["proposal_ids_json"]):
                proposal_attempts[qid] = _artifact_attempts(asks)
        own_repeats[qid] = sorted(repeats, key=lambda r: r.repeat)

    # Each question's saved grade, read once for the run, beside its answer verdict.
    grades = saved_grades(settings, row, caller_id) if question_rows else {}
    access_for = access_reader(settings, row)  # The run's Access result, read only for a blocked question
    questions = []
    for question in question_rows:
        qid = question["question_id"]
        # A kind the contract doesn't name can't be a QuestionResult, and mapping it would be
        # a guess: the row is left out, still counted, and set_kind below logs the broken run.
        if api_kind(question["kind"]) not in _SET_KINDS:
            continue
        q_checks = own_checks[qid]
        q_repeats = own_repeats[qid]
        grade = grades.get(qid)
        # The question's one answer verdict, from its own asker's rows, as the detail
        # reads it; disagrees compares the saved grade with that same verdict, so the list and the detail agree.
        if pub.info.source == "published":
            pub_q = pub_by_pair.get((qid, _asker_ref(question.get("persona"))))
            answer = pub_q["answer_outcome"] if pub_q is not None else None
            q_outcome = (pub_q.get("all_checks_outcome") or "not_evaluable") if pub_q is not None else "not_evaluable"
        elif pub.info.source == "unavailable":
            answer = None
            q_outcome = "not_evaluable"
        else:
            answer = question_answer(q_checks)
            q_outcome = question_outcome([c["outcome"] for c in q_checks])
        questions.append(QuestionResult(
            saved_grade=grade,
            disagrees=disagrees(grade, answer),
            answer_outcome=answer,
            question_id=qid,
            question=question["question"],
            kind=api_kind(question["kind"]),
            outcome=q_outcome,
            inconsistent=any(
                _json(c.get("evidence_json")).get("inconsistent") is True for c in q_checks),
            repeats_errored=sum(r.status in FAILED_ASK_STATUSES for r in q_repeats),
            checks=[_check_outcome(c) for c in q_checks],
            repeats=q_repeats,
            personas=_persona_verdicts(checks.get(qid, []), question),
            conversation=conversation_verdict(question, q_checks),  # api 1.128
            access_blocked=access_for(q_checks, question.get("persona")),  # api 1.198
        ))

    total_for_summary = len(question_rows) or None
    legacy = pub.info.source == "legacy"
    outcomes = _outcomes_by_run(score_rows).get(run_id) if legacy else None
    answers = _answer_outcomes(score_rows, run_id) if legacy else None

    kind = set_kind(run_id, {q["kind"] for q in question_rows}, is_retest(row))
    reads = BaselineReads(baselines, ids, owners if row["status"] in READY_STATUSES else {}, candidates)
    views = baseline_views(settings, [row], {run_id: total_for_summary}, {run_id: kind},
                           score_rows, reads, {run_id: pub})
    forms = scope_forms_for(settings, [row])
    (summary,) = with_before_starts(settings, [_summary(settings, row, total_for_summary, outcomes,
                                                        answers, kind,
                                                        forms=forms, view=views[run_id])])
    summary = _apply_published_to_summary(summary, row, pub)
    # api 1.209: the personas that asked, so the run's persona matrix and its words show (nothing filled it before)
    summary = summary.model_copy(update={"personas": run_personas(
        settings, row, {store.asker_of(s.get("persona")) for s in every_score})})
    return RunRead(
        observed_questions=covered,
        proposal_attempts=proposal_attempts,
        run=summary,
        error=shown_error(row.get("error")),
        job_run_url=jobs.job_run_url(settings, row.get("job_run_id")),
        asks_failed=sum(r.status in FAILED_ASK_STATUSES
                        for q in question_rows for r in own_repeats[q["question_id"]]),
        questions=questions,
        deep_links_expired=links == EXPIRED,  # 1.9 readers: true only when confirmed
        deep_links=links,
        baseline_run=views[run_id].baseline_run,
        asking_runs=_asking_runs(row),  # api 1.158
        # api 1.15: the same values as run.scope_id, run.scope_version and run.benchmark_version, from the one row.
        scope_id=summary.scope_id,
        scope_version=summary.scope_version,
        benchmark_version=summary.benchmark_version,
        target=_run_target(row, observation_rows),  # FD-17 (api 1.183)
        # api 1.182: the run's MLflow step errors, names and counts only (one parser: genie_one_eval.rules.mlflow_issues).
        mlflow_issues=mlflow_issues.parse(_json(row.get("config_json")).get("mlflow_errors")),
        publication=pub.info,
    )


def run_progress(settings: EvalSettings, run_id: str) -> RunProgress | None:
    read = _row_then(settings, run_id, lambda: store.get_run(settings, run_id),
                     lambda: store.question_counts(settings, [run_id]),
                     lambda: store.ask_counts(settings, run_id),
                     lambda: store.graded_count(settings, run_id),
                     lambda: store.run_config(settings, run_id),
                     lambda: store.recent_asks(settings, run_id, RECENT_ASKS))
    if read is None:
        return None
    row, counts, (asks_done, asks_failed), graded, config, recent = read
    (row,) = run_end.ended_rows(settings, [row])  # The one rule, as run_detail and the lists read it
    total = counts.get(run_id)
    return RunProgress(
        status=row["status"],
        phase=row.get("phase"),
        phases=jobs.phase_statuses(row.get("job_run_id"), status=row["status"],
                                   phase=row.get("phase")),
        questions_total=total,
        asks_total=total * int(row["repeats"]) if total is not None else None,
        asks_done=asks_done,
        asks_failed=asks_failed,
        graded=graded,
        job_run_url=jobs.job_run_url(settings, row.get("job_run_id")),
        history=_run_clearing(config),
        error=shown_error(row.get("error")),
        recent=_recent_asks(recent),
    )


# Each clearing status's reasons, as the engine writes them (mirrored by a test): history.py's, the pipeline's
# run_in_progress guard, and opted_out on a run before asking groups. A group run's preflight record is skipped with
# reason asking_run: the app cleared nothing, and each asking run clears as its group (asking_runs[].history, uc
# 1.65), so the run-level record reads as none.
ASKING_RUN_CLEARS = "asking_run"
CLEARING_REASONS = {
    "cleared": frozenset({None}),
    "skipped": frozenset({"opted_out"}),
    "not_cleared": frozenset(HISTORY_REASONS),
}


def _history_clearing(record: Any) -> HistoryClearing | None:
    """api 1.25: the clearing record's status, reason and count. One of the wrong shape, or whose
    reason its status doesn't allow, is none, so the stage shows no count rather than a wrong one;
    the run's status and error still say how prepare ended."""
    if not isinstance(record, dict):
        return None  # none recorded, or _history_record's unreadable
    if (record.get("status"), record.get("reason")) == ("skipped", ASKING_RUN_CLEARS):
        return None  # The asking runs clear, as their groups; the app's record has no clearing of its own
    deleted = record.get("deleted")
    reason = record.get("reason")
    allowed = CLEARING_REASONS.get(record.get("status"), frozenset())
    if ((deleted is not None and (type(deleted) is not int or deleted < 0))
            or not (reason is None or isinstance(reason, str)) or reason not in allowed):
        return None
    return HistoryClearing(status=record["status"], reason=reason, deleted=deleted)


def _run_clearing(config: Any) -> HistoryClearing | None:
    """The run's Clear-history stage. A group run clears as its asking runs (asking_runs[].history), so
    the stage reads them, one source; with none recorded yet, or no asking runs, it is none. A run with no asking
    runs keeps its own record (the app's preflight)."""
    runs = _asking_runs({"config_json": config})
    if not runs:
        return _history_clearing(_history_record(config))
    histories = [r["history"] for r in runs if r.get("history") is not None]
    if not histories:
        return None
    not_cleared = [h for h in histories if h["status"] == "not_cleared"]
    counts = [h["deleted"] for h in histories]
    total = sum(counts) if all(type(c) is int for c in counts) else None
    if not_cleared:
        return HistoryClearing(status="not_cleared", reason=not_cleared[0]["reason"], deleted=total)
    return HistoryClearing(status="cleared", reason=None, deleted=total)


def _recent_asks(rows: list[dict]) -> list[RecentAsk]:
    out = []
    for r in rows:
        try:  # the stored values as they are: nothing truncated or coerced into range
            out.append(RecentAsk(
                question_id=r["question_id"], question=r["question"], repeat=r["repeat"],
                status=r["status"], asked_at=store.as_datetime(r["asked_at"]),
                latency_ms=r.get("latency_ms"), graded=r["graded"]))
        except (ValidationError, KeyError, TypeError, ValueError):
            continue  # a row the contract rejects isn't listed; the counts above still hold it
    return out


# ── M2 ─────────────────────────────────────────────────────────────────

class RowError(RuntimeError):
    """A stored row the contract rejects. The route answers 502 naming it, never a
    silent default."""


class CompareConflict(RuntimeError):
    """The two runs used different question sets or versions."""


DIFFERENT_SETS = "The two runs used different question sets or versions"
UNNAMED_VERSION = "an unnamed version"


def _like_for_like(settings: EvalSettings, row: dict, other: dict) -> None:
    """api 1.13 compareRuns: raise ``CompareConflict`` unless the runs are one set (one scope
    key ``<s>``, question_set 1.4, and one set kind, both known) on one version (equal labels;
    or neither labelled and equal ``question_set_version``). A pair on different versions is
    named as such, with the scope in the form the newest YAML run of its ``<s>`` recorded."""
    summaries = store.question_summaries(settings, [row["run_id"], other["run_id"]])
    kinds = [set_kind(r["run_id"], summaries.get(r["run_id"], {}).get("kinds", set()), is_retest(r))
             for r in (row, other)]
    keys = [question_sets.scope_key(s) if isinstance(s := r.get("scope"), str) and s else None
            for r in (row, other)]
    if not (keys[0] is not None and keys[0] == keys[1]
            and kinds[0] is not None and kinds[0] == kinds[1]):
        raise CompareConflict(DIFFERENT_SETS)
    if not _same_version(settings, row, other):
        named = [version_label(settings, r) or UNNAMED_VERSION for r in (row, other)]
        scope = question_sets.scope_forms(settings).get(keys[0]) or keys[0]
        raise CompareConflict(
            f"These runs used different versions of {scope} ({named[0]} and {named[1]}), "
            "so they aren't compared like for like.")


def context_sublayer(asset_ref: str | None) -> str | None:
    """The context sublayer for a diagnosis's asset, by its ref kind (A-03)."""
    kind = asset_ref.split(":", 1)[0] if asset_ref and ":" in asset_ref else None
    return _SUBLAYER_BY_REF_KIND.get(kind) if kind else None


def _layer(category: str, asset_ref: str | None) -> tuple[str | None, str | None]:
    layer = CATEGORIES.get(category, (category, None))[1]
    return layer, (context_sublayer(asset_ref) if layer == "context" else None)


def _bool(value: Any) -> bool:
    return value is True or value == 1 or (isinstance(value, str) and value.lower() == "true")


def _json_column(row: dict, column: str, what: str) -> dict:
    """A schema_version 1 JSON object column; anything else is a RowError naming it."""
    try:
        parsed = json.loads(row.get(column) or "")
    except (TypeError, ValueError) as exc:
        raise RowError(f"{what}: {column} isn't JSON") from exc
    if not isinstance(parsed, dict):
        raise RowError(f"{what}: {column} isn't a JSON object")
    if type(parsed.get("schema_version")) is not int or parsed["schema_version"] != 1:
        raise RowError(f"{what}: {column} has schema_version {parsed.get('schema_version')!r}")
    return parsed


def _effect_questions(row: dict) -> list[str]:
    effect = _json_column(row, "expected_effect_json",
                          f"recommendation {row.get('recommendation_id')}")
    ids = effect.get("question_ids")
    if not isinstance(ids, list) or not all(isinstance(q, str) for q in ids):
        raise RowError(f"recommendation {row.get('recommendation_id')}: "
                       "expected_effect_json.question_ids isn't a list of IDs")
    return ids


def _by_question(score_rows: list[dict], checks: frozenset[str]) -> dict[str, list[str]]:
    outcomes: dict[str, list[str]] = defaultdict(list)
    for row in score_rows:
        if row["check_id"] in checks:
            outcomes[row["question_id"]].append(row["outcome"])
    return outcomes


def _measures(total: int, score_rows: list[dict], diagnosis_rows: list[dict],
              recommendation_rows: list[dict]) -> list[Measure]:
    """The 6 measures from a run's combined scores, diagnoses and recommendations."""
    misses = sorted({d["question_id"] for d in diagnosis_rows})
    likely = {q for r in recommendation_rows if r.get("confidence") == LIKELY
              for q in _effect_questions(r)}
    measures = []
    for measure_id, label, unit, m2 in MEASURES:
        if m2 == "not_run":
            measures.append(Measure(id=measure_id, label=label, unit=unit, status="not_run",
                                    value=None, evaluable=0, total=total, failed_question_ids=[]))
            continue
        if measure_id == "fix_confidence":
            # A miss passes when a Likely recommendation names it.
            outcomes = {q: ["pass" if q in likely else "fail"] for q in misses}
            measure_total = len(misses)
        elif measure_id == "answer_accuracy":  # CD2f: the one rule's check per question, not the in_measure table
            outcomes = _answer_by_question(score_rows)
            measure_total = total
        else:
            outcomes = _by_question(score_rows, MEASURE_CHECKS[measure_id])
            measure_total = total
        evaluable, passed, failed = coverage(outcomes)
        measures.append(Measure(
            id=measure_id, label=label, unit=unit,
            status="computed" if evaluable else "no_evaluable",
            value=passed / evaluable if evaluable else None,
            evaluable=evaluable, total=measure_total, failed_question_ids=failed))
    return measures


def misses_by_layer(diagnosis_rows: list[dict]) -> list[LayerCount]:
    """Diagnoses counted by their category's layer, and context by sublayer; a category
    with no layer (a Benchmark fix) counts under none. Non-empty entries, contract order."""
    counted: dict[tuple[str, str | None], set[str]] = defaultdict(set)
    for row in diagnosis_rows:
        layer, sublayer = _layer(row["category"], row.get("asset_ref"))
        if layer in LAYERS:
            counted[(layer, sublayer)].add(row["question_id"])
    order = [(layer, sub) for layer in LAYERS
             for sub in ((*CONTEXT_SUBLAYERS, None) if layer == "context" else (None,))]
    return [LayerCount(layer=layer, sublayer=sub, count=len(counted[(layer, sub)]),
                       question_ids=sorted(counted[(layer, sub)]))
            for layer, sub in order if counted.get((layer, sub))]


def _run_cost(value: Any) -> RunCost | None:
    """runs.cost_json as the API's RunCost; null when absent or not the contract's shape."""
    cost = _json(value)
    if not cost:
        return None
    actual = cost.get("actual") if isinstance(cost.get("actual"), dict) else {}
    try:
        return RunCost(
            genie_calls=cost["genie_calls"], warehouse_statements=cost["warehouse_statements"],
            grader_calls=cost["grader_calls"], actual_status=actual["status"],
            actual_reason=actual.get("reason"), dbus=actual.get("dbus"),
            list_cost_usd=actual.get("list_cost_usd"))
    except (KeyError, TypeError, ValidationError):
        logger.warning("Genie One Eval: runs.cost_json isn't the contract's shape; no cost shown")
        return None


def scorecard(settings: EvalSettings, run_id: str) -> Scorecard | None:
    read = _row_then(settings, run_id, lambda: store.run_row(settings, run_id),
                     lambda: store.question_counts(settings, [run_id]),
                     lambda: store.combined_scores(settings, [run_id]),
                     lambda: store.diagnoses(settings, run_id),
                     lambda: store.recommendations(settings, run_id),
                     lambda: store.earlier_conversation_fails(settings, run_id))
    if read is None:
        return None
    row, counts, scores, diagnoses, recommendations, earlier = read
    cost = _run_cost(row.get("cost_json"))
    pub = _resolve_publication(settings, row)
    if row["status"] not in READY_STATUSES:
        return Scorecard(run_id=run_id, status=row["status"], ready=False, provisional=True,
                         measures=[], misses_total=0, misses_by_layer=[],
                         uncalibrated_questions=0, cost=cost, publication=pub.info)
    if pub.info.source == "unavailable":
        return Scorecard(run_id=run_id, status=row["status"], ready=False, provisional=True,
                         measures=[], misses_total=0, misses_by_layer=[],
                         uncalibrated_questions=0, cost=cost, publication=pub.info)
    if pub.info.source == "published":
        measures = _published_measures(pub.measure_rows, pub.question_rows)
        categories, earlier_count = published_diagnostics(pub.question_rows)
        diagnoses = [{"question_id": qid, "category": category} for qid, category in categories.items()]
    else:
        total = counts.get(run_id, 0)
        excluded = contaminated_ids(row)
        if excluded:
            scores = [s for s in scores if s["question_id"] not in excluded]
            diagnoses = [d for d in diagnoses if d["question_id"] not in excluded]
            recommendations = [r for r in recommendations if not set(_effect_questions(r)) <= excluded]
            earlier = [s for s in earlier if s["question_id"] not in excluded]
            total = max(total - len(excluded), 0)
        measures = _measures(total, scores, diagnoses, recommendations)
        earlier_count = len({(s["question_id"], int(s["repeat"])) for s in earlier})
    return Scorecard(
        run_id=run_id, status=row["status"], ready=True, provisional=True,
        measures=measures,
        misses_total=len({d["question_id"] for d in diagnoses}),
        misses_by_layer=misses_by_layer(diagnoses),
        uncalibrated_questions=0,  # JUDGE-1 (api 1.195): an AI verdict counts; kept for older readers
        cost=cost,
        # Answers, so each (question, repeat) once; in no measure.
        earlier_conversation_answers=earlier_count,
        publication=pub.info,
    )


def _diagnosis(row: dict) -> Diagnosis:
    category = row["category"]
    label = CATEGORIES.get(category, (category, None))[0]
    layer, sublayer = _layer(category, row.get("asset_ref"))
    secondary = []
    raw = _json(row.get("secondary_json"))
    if raw and raw.get("schema_version") != 1:
        logger.warning("Genie One Eval: secondary_json schema_version %r; no secondary findings",
                       raw.get("schema_version"))
    elif raw:
        for item in raw.get("items") or []:
            try:
                secondary.append(SecondaryFinding.model_validate(item))
            except ValidationError:
                continue
    try:
        return Diagnosis(
            run_id=row["run_id"], question_id=row["question_id"], step=int(row["step"]),
            category=category, category_label=label,
            layer=layer if layer in LAYERS else None, sublayer=sublayer,
            owner_role=row["owner_role"], asset_ref=row.get("asset_ref"), reason=row["reason"],
            confidence=row["confidence"], provisional=_bool(row["provisional"]),
            inconsistent=_bool(row["inconsistent"]), secondary=secondary)
    except (ValidationError, TypeError, ValueError) as exc:
        raise RowError(f"diagnosis {row.get('question_id')}: {exc}") from exc


def open_asset_url(target_ref: str, host: str | None) -> str | None:
    """A workspace link to the target asset, from the runtime host (never stored). Supported targets: tables and
    columns (Catalog Explorer), metric views, Genie agents, and Pages (/one/discover/pages/<id>).
    Domains and questions have no supported link."""
    if not host or ":" not in target_ref:
        return None
    kind, ref = target_ref.split(":", 1)
    parts = ref.split(".")
    if (kind in ("table", "metric_view") and len(parts) == 3) or (
            kind == "column" and len(parts) == 4):
        return f"{host}/explore/data/" + "/".join(quote(p, safe="") for p in parts[:3])
    if kind == "agent" and ref:
        return f"{host}/genie/rooms/{quote(ref, safe='')}"
    if kind == "page" and ref:
        return f"{host}/one/discover/pages/{quote(ref, safe='')}"
    return None


class EmptyEffect(RowError):
    """An old suggestion without affected questions cannot be applied or compared."""


class UnprovenGroup(RowError):
    """The recorded answers cannot support this action."""


def recommendation_model(row: dict, host: str | None) -> Recommendation:
    rec_id = row.get("recommendation_id") or ""
    what = f"recommendation {rec_id}"
    lever = row.get("lever")
    if lever not in LEVERS:
        raise RowError(f"{what}: unknown lever {lever!r}")
    if not supported_action(lever, row.get("action")):
        raise RowError(f"{what}: unsupported action for this lever")
    evidence = _json_column(row, "evidence_json", what)
    effect = _json_column(row, "expected_effect_json", what)
    prerequisites = _json_column(row, "prerequisites_json", what)
    # The question union is also what the artifact visibility check uses. A newer
    # restriction must not be silently discarded by an older, permissive reader.
    if (effect.keys() - {"schema_version", "question_ids", "prediction"}
            or evidence.keys() - {"schema_version", "question_ids", "category", "step", "items", "draft"}
            or prerequisites.keys() - {"schema_version", "items"}):
        raise RowError(f"{what}: unsupported recommendation document")
    ids = effect.get("question_ids")
    members = evidence.get("question_ids")
    if ids == members == []:
        raise EmptyEffect(f"{what}: no affected questions")
    if (not isinstance(ids, list) or not ids or not isinstance(members, list)
            or not all(isinstance(q, str) and q.strip() for q in (*ids, *members)) or set(ids) != set(members)):
        raise RowError(f"{what}: unconfirmed affected questions")
    if "_group_run" in row and _disputed_groups(row["_group_run"], row["_bindings"], set(ids)):
        raise UnprovenGroup("The asking group could not be confirmed")
    category = evidence.get("category")
    if not isinstance(category, str) or not category:
        raise RowError(f"{what}: evidence_json has no category")
    if "prediction" in effect:
        try:
            check = promised_check(effect, category, lever, row["action"])
        except ValueError as exc:
            raise RowError(f"{what}: invalid prediction") from exc
        # The binding, grader references and source links belong only to the comparison engine.
        effect = {"schema_version": 1, "question_ids": ids, "check": check}
    media_type, ext = LEVERS[lever]
    try:
        rec = Recommendation(
            recommendation_id=rec_id, run_id=row["run_id"], theme_id=row.get("theme_id"),
            category=category, lever=lever, action=row["action"],
            target_ref=row["target_ref"], owner_role=row["owner_role"],
            owner_ref=row["owner_ref"], proposed_content=row["proposed_content"],
            evidence=evidence,
            expected_effect=effect,
            reach=row["reach"],
            prerequisites=prerequisites,
            confidence=row["confidence"], verification_status=row["verification_status"],
            rank_score=row.get("rank_score"),
            artifact=Artifact(media_type=media_type, filename=f"{lever}-{rec_id[:12]}.{ext}"),
            open_asset_url=open_asset_url(row["target_ref"], host))
        rec._proposal_hash = proposal_hash(row)
        return rec
    except (ValidationError, KeyError, TypeError) as exc:
        raise RowError(f"{what}: {exc}") from exc


_GUARD_STATUSES = ("checked", "no_set", "not_read", "unproven")


def _verification_detail(row: dict, what: str) -> VerificationDetail | None:
    """Uc 1.64's detail_json as counts. Null for a row written before uc 1.64; a row whose detail isn't
    that shape is a RowError naming it, as the breaks column is. Question IDs never leave the store."""
    if row.get("detail_json") is None:
        return None
    doc = _json_column(row, "detail_json", what)
    try:
        control, held, fix = doc["control"], doc["held_out"], doc.get("fix")
        direct = None
        if "direct" in doc:
            direct = DirectEffect.model_validate(doc["direct"])
            if type(doc["direct"]["schema_version"]) is not int:
                raise ValueError("invalid direct version")
        return VerificationDetail(
            direct=direct,
            control=VerificationControlDetail(
                read=control["read"], recovered=control["recovered"], not_recovered=control["not_recovered"],
                p_value=control.get("p_value")),
            fix=VerificationFixDetail(read=fix["read"]) if isinstance(fix, dict) else None,
            held_out=VerificationHeldOutDetail(read=held["read"], now_pass=held["now_pass"]),
            inferred=VerificationCountDetail(count=len(doc["inferred"]["question_ids"])),
            repeatability=VerificationCountDetail(count=len(doc["repeatability"]["question_ids"])),
            worse_reason=doc.get("worse_reason"))
    except (ValidationError, KeyError, TypeError, ValueError) as exc:
        raise RowError(f"{what}: detail_json isn't uc 1.64's shape ({exc})") from exc


def _verification(row: dict) -> Verification:
    what = f"verification of {row.get('recommendation_id')} by {row.get('retest_run_id')}"
    breaks = _json_column(row, "must_never_break_breaks", what)
    ids, status = breaks.get("question_ids"), breaks.get("status")
    if not (isinstance(ids, list) and all(isinstance(i, str) for i in ids)) or status not in _GUARD_STATUSES:
        raise RowError(f"{what}: must_never_break_breaks isn't uc 1.20's shape")
    detail = _verification_detail(row, what)
    try:
        return Verification(
            before_run_id=row["before_run_id"], retest_run_id=row["retest_run_id"],
            improved=int(row["improved"]), regressed=int(row["regressed"]), changed=int(row["changed"]),
            p_value=row.get("p_value"), must_never_break_breaks=ids, must_never_break=status,
            result=row["result"], verified_at=store.as_datetime(row["verified_at"]), detail=detail)
    except (ValidationError, KeyError, TypeError, ValueError) as exc:
        raise RowError(f"{what}: {exc}") from exc


def _retesting(settings: EvalSettings) -> dict[str, datetime]:
    """Each recommendation a queued or running retest records, with the newest such start."""
    going: dict[str, datetime] = {}
    for row in store.retests_going(settings):
        started = store.as_datetime(row.get("started_at"))
        if started is None:
            continue
        for rec in retest_of({**row, "is_retest": 1}) or []:
            going[rec] = max(started, going.get(rec, started))
    return going


def _after(started: datetime | None, applied_at: datetime) -> bool:
    return started is not None and started > applied_at


def fix_state_reads(settings: EvalSettings, run_id: str, verification_run_id: str | None = None) -> tuple:
    """Fetch candidates concurrently. Never expose them before resolving the run's publication."""
    if verification_run_id is not None:
        # An older retest cannot be superseded by an in-progress or later run.
        applications, verified = store.together(
            lambda: store.newest_fix_applications(settings, [], of_run=run_id, verification_run_id=verification_run_id),
            lambda: store.verification_candidates(settings, [], of_run=run_id, verification_run_id=verification_run_id))
        return {key: row for key, row in applications.items() if key in verified}, verified, {}
    return store.together(
        lambda: store.newest_fix_applications(settings, [], of_run=run_id),
        lambda: store.verification_candidates(settings, [], of_run=run_id),
        lambda: _retesting(settings))


def _same_retest_fix(candidate: dict, applied: dict, members: set[str], after: dict) -> bool:
    """Full runs have no retest record. A targeted run must name this exact application and its members."""
    if candidate.get("retest_record") is None:
        return not is_retest(after)
    record = _json(candidate["retest_record"])
    key = candidate["recommendation_id"]
    if (not is_retest(after) or key not in (retest_of(after) or []) or record.get("schema_version") != 1
            or record.get("target_version") != after.get("question_set_version")
            or not isinstance(record.get("fixes"), list)):
        return False
    fixes = [f for f in record["fixes"] if isinstance(f, dict) and f.get("recommendation_id") == key]
    try:
        return (len(fixes) == 1 and fixes[0]["before_run_id"] == applied["before_run_id"]
                and fixes[0]["question_ids"] == sorted(members)
                and store.as_datetime(fixes[0]["applied_at"]) == store.as_datetime(applied["applied_at"]))
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


@dataclass(frozen=True)
class ComparisonEvidence:
    """Private inputs to the viewer check; never serialize companion IDs or citations."""

    retest_run_id: str
    same_owner_source: bool
    before: tuple[Citation, ...]
    after: tuple[Citation, ...]


def _comparison_questions(candidate: dict, members: set[str]) -> set[str] | None:
    """RT-1 names companions in the sealed detail, not in the proposal's affected set."""
    try:
        detail = json.loads(candidate["detail_json"], object_pairs_hook=unique_fields)
        guard = json.loads(candidate["must_never_break_breaks"], object_pairs_hook=unique_fields)
        # A checked guard can use a third, earlier run. V2 doesn't pin that
        # baseline, so the pair alone cannot prove access to its evidence.
        if (type(guard["schema_version"]) is not int or guard["schema_version"] != 1
                or guard["status"] not in ("no_set", "not_read")
                or guard["question_ids"] != [] or guard["unproven_ids"] != []
                or type(detail["schema_version"]) is not int or detail["schema_version"] != 1):
            return None
        required = set(members)
        for name in ("control", "held_out", "inferred", "repeatability"):
            part = detail[name]
            ids = part.get("question_ids", []) if name in ("control", "held_out") else part["question_ids"]
            if (not isinstance(ids, list) or not all(isinstance(q, str) and q.strip() for q in ids)
                    or len(set(ids)) != len(ids)):
                return None
            if name in ("control", "held_out") and not (type(part["read"]) is int and 0 <= part["read"] <= len(ids)):
                return None
            required.update(ids)
        return required
    except (KeyError, TypeError, ValueError, AttributeError):
        return None


def _comparison_citations(run: dict, publication: _ResolvedPublication, rows: list[dict]) -> dict[str, tuple]:
    """Match active base evidence to sealed attempts once per publication, before viewer filtering."""
    groups = _fix_groups(run)
    observations = []
    by_question = defaultdict(list)
    for row in rows:
        if groups is not None:
            # Keep other askers and turns for the publisher's trace uniqueness
            # check. No answer, result, query or rationale is needed here.
            try:
                observations.append(comparison_observation(row))
            except ValidationError:
                return {}
        if _asker_ref(row["persona"]) == "base":
            by_question[row["question_id"]].append(row)
    comparable = verification_members(publication.question_rows, run, observations)
    flags = published_flags(publication)
    evidence = {}
    for member in publication.question_rows:
        qid = member["question_id"]
        if member["asker_ref"] != "base" or qid not in flags:
            continue
        # Held-out companions are reported separately and never score the fix.
        if qid not in comparable and not member["held_out"]:
            continue
        asks = by_question[qid]
        recorded = _json(member["evidence_refs_json"])["attempts"]
        if (not asks or len(asks) != run.get("repeats")
                or any(a["kind"] != "target" or a["turn"] or a["status"] != "completed" or a["doc_status"] != "completed"
                       or a["error_code"] or _asker_ref(a["member_persona"]) != "base" for a in asks)
                or not _same_attempts(recorded, asks, comparison=True)
                or not _ask_visibility_proven(run, qid, "base", asks, groups)):
            continue
        citations = tuple(c for a in asks for c in _citations(a["observation"]))
        if not any(c.kind == "unknown" for c in citations):
            evidence[qid] = (flags[qid], citations)
    return evidence


def _published_fix_reads(settings: EvalSettings, before: dict, pub: _ResolvedPublication,
                         recs: list[Recommendation], reads: tuple, selected: str | None) -> tuple:
    """Join only the chosen application and verification, validating retest batches once per run."""
    applications, candidates, going = reads
    pins = {r.recommendation_id: r._proposal_hash for r in recs}
    applied = {key: a for key, a in applications.items()
               if pins.get(key) and a.get("proposal_hash") == pins[key] and a.get("before_run_id") == before["run_id"]
               and _int_or_none(a.get("application_ties")) == 1}
    pending = {key: v for key, v in candidates.items()
               if key in applied and not v["legacy_pair"] and v["before_run_id"] == before["run_id"]
               and v["pair_count"] == 1 and v["unranked"] == 0 and v["retest_status"] in READY_STATUSES}
    verified = {}
    evidence = {}
    if pending:
        ids = {v["retest_run_id"] for v in pending.values()}
        headers, attempts = store.together(
            lambda: store.runs_by_id(settings, sorted(ids), include_config=True),
            lambda: store.comparison_asks(settings, sorted(ids | {before["run_id"]})))
        by_run = {r["run_id"]: r for r in headers}
        if len(by_run) == len(headers) and by_run.keys() == ids:
            commits = _resolve_publications_batch(settings, headers)
            members = {r.recommendation_id: set(r.expected_effect["question_ids"]) for r in recs}
            by_id = defaultdict(list)
            for ask in attempts:
                by_id[ask["run_id"]].append(ask)
            baseline = _comparison_citations(before, pub, by_id[before["run_id"]])
            identity, scope = identity_key(before), set_key(before, "target")
            # Check the complete trace population, including turns and other
            # personas which would be lost by projecting just fix members.
            baseline_traces = ({a["trace_id"] for a in by_id[before["run_id"]] if a["trace_id"]}
                               if before["eval_identity"] == "group" else set())
            comparable = {rid: _comparison_citations(by_run[rid], commit, by_id[rid])
                          for rid, commit in commits.items() if commit.info.source == "published"
                          and baseline_traces.isdisjoint(a["trace_id"] for a in by_id[rid])}
            for key, candidate in pending.items():
                after_id = candidate["retest_run_id"]
                after = by_run[after_id]
                commit = commits[after_id]
                required = _comparison_questions(candidate, members[key])
                current = comparable.get(after_id, {})
                if (commit.info.source == "published" and commit.info.policy_version == pub.info.policy_version
                        and identity is not None and identity == identity_key(after)
                        and scope is not None and scope == set_key(after, "target")
                        and required and required <= baseline.keys() and required <= current.keys()
                        and all(baseline[q][0] == current[q][0] for q in required)
                        and _same_retest_fix(candidate, applied[key], members[key], after)
                        and matches_verification(candidate, applied[key], before, after)):
                    verified[key] = candidate
                    evidence[key] = ComparisonEvidence(
                        after_id,
                        all(before.get(k) == after.get(k) for k in ("scope_id", "dataset_ref", "question_set_ref")),
                        tuple(c for q in required for c in baseline[q][1]),
                        tuple(c for q in required for c in current[q][1]),
                    )
    if selected is not None:
        applied = {key: a for key, a in applied.items() if key in verified}
    return (applied, verified, going), evidence


def same_proposal(rec: Recommendation, application: dict) -> bool:
    """Old unpinned applications retain their historical RT-1 reading, not a new prediction."""
    pin = application.get("proposal_hash")
    if pin is None:
        return "check" not in rec.expected_effect
    return pin == rec._proposal_hash


def _same_benchmark(row: dict, applied: FixApplication) -> bool:
    """Check the newest pair, never fall back to an older result if this pair is unproven.

    A full evaluation can verify an application without an explicit retest request.
    A targeted retest must also have asked the version it requested.
    """
    version = row.get("before_version")
    if (not isinstance(version, str) or not version.strip() or row.get("actual_version") != version
            or not applied.before_run_id or row.get("before_run_id") != applied.before_run_id):
        return False
    record = row.get("retest_record")
    return record is None or _json(record).get("target_version") == version


def with_fix_state(settings: EvalSettings, recs: list[Recommendation],
                   reads: tuple | None = None) -> list[Recommendation]:
    """Each fix's one state, its newest application and its verdict (api 1.22).
    Never applied is proposed. Applied, its state is the verdict of a retest started after its
    newest application, else retesting while such a retest is queued or running, else applied.
    A retest started before it asked without that application, so it never speaks for it; and
    a verdict never speaks over a retest still going that started after the verdict's (api 1.24).
    ``reads``: fix_state_reads of the recommendations' run, when already read."""
    ids = [r.recommendation_id for r in recs]
    if not ids:
        return recs
    # A verification or retest of a fix never applied is read here and never used.
    applications, verifications, going = reads or store.together(
        lambda: store.newest_fix_applications(settings, ids),
        lambda: store.newest_verifications(settings, sorted(ids)),
        lambda: _retesting(settings))
    if not applications:
        return recs
    out = []
    for rec in recs:
        row = applications.get(rec.recommendation_id)
        if row is None or not same_proposal(rec, row):
            out.append(rec)
            continue
        applied = FixApplication(applied_by=row["applied_by"], applied_at=store.as_datetime(row["applied_at"]),
                                 before_run_id=row.get("before_run_id"))
        found = verifications.get(rec.recommendation_id)
        verification = _verification(found) if found is not None else None
        if found is not None and not _same_benchmark(found, applied):
            verification = None
        if verification and verification.detail and verification.detail.direct:
            direct = verification.detail.direct
            covered = (direct.recovered or 0) + (direct.still_missing or 0) + direct.excluded
            proof = _json(found["detail_json"]).get("pair_hash")
            if (rec.expected_effect.get("check") != direct.kind
                    or covered != len(set(rec.expected_effect["question_ids"]))
                    or not rec._proposal_hash
                    or proof != pair_hash(rec._proposal_hash, applied.applied_at, verification.before_run_id,
                                          verification.retest_run_id, direct.model_dump())
                    or verification.before_run_id != rec.run_id or applied.before_run_id != rec.run_id):
                # A historical RT-1 verdict is still valid on its own; a different baseline cannot test this promise.
                verification.detail.direct = None
        verdict_started = store.as_datetime(found.get("retest_started_at")) if found is not None else None
        newest_going = going.get(rec.recommendation_id)
        if (verification is not None and verification.verified_at > applied.applied_at
                and _after(verdict_started, applied.applied_at)
                and not _after(newest_going, verdict_started)):
            state = verification.result
        else:
            verification = None
            state = "retesting" if _after(newest_going, applied.applied_at) else "applied"
        out.append(rec.model_copy(update={"fix_state": state, "applied": applied, "verification": verification}))
    return out


def with_source_questions(recs: list[Recommendation], questions: list[dict],
                          started: datetime | None) -> list[Recommendation]:
    """FX-7 (api, expected_effect.questions): each fix's source questions as the run it came from reads them: the
    question's own text, the run's ID and its start. A question the run no longer has is left out."""
    texts = {q["question_id"]: q["question"] for q in questions
             if isinstance(q.get("question"), str) and isinstance(q.get("question_id"), str)}
    out = []
    for rec in recs:
        ids = [i for i in (rec.expected_effect or {}).get("question_ids") or [] if isinstance(i, str)]
        sources = [SourceQuestion(question_id=i, text=texts[i], run_id=rec.run_id, run_started_at=started)
                   for i in ids if i in texts]
        out.append(rec.model_copy(update={"source_questions": sources}))
    return out


def recommendation_views(settings: EvalSettings, recs: list[Recommendation], run_row: dict,
                         question_rows: list[dict], fix_reads: tuple | None = None) -> list[Recommendation]:
    """The one rule that builds the recommendations of one run (``run_row``) as every route returns them: each
    fix's state (with_fix_state), then its source questions as that run reads them (with_source_questions). The list
    and Mark applied both read through it, so an applied fix reads as the list shows it."""
    recs = with_fix_state(settings, recs, fix_reads)
    return with_source_questions(recs, question_rows, store.as_datetime(run_row.get("started_at")))


class RecommendationsRead(RunRecommendations):
    """Server-only visibility/incompleteness proof for Redactor.recommendations."""

    review_meta: ReviewVisibilityMeta | None = Field(default=None, exclude=True, repr=False)
    comparisons: dict[str, ComparisonEvidence] | None = Field(default=None, exclude=True, repr=False)
    artifact_proof: ArtifactProof | None = Field(default=None, exclude=True, repr=False)


class HistoricalRead(RecommendationsRead):
    """Server-only candidate records. A baseline read never grants access to the originating run."""

    baseline_version: str = Field(exclude=True, repr=False)
    unmatched: tuple[dict[str, dict], dict[str, dict], dict[str, datetime]] = Field(exclude=True, repr=False)


def _build_run_review(
    settings: EvalSettings,
    row: dict[str, Any],
    pub: _ResolvedPublication,
    question_rows: list[dict[str, Any]],
    cited_rows: list[dict[str, Any]],
    groups: list[OwnerGroup],
    disputed: set[str],
    caller_id: Callable[[], str | None] | None,
    *,
    prove_inputs: bool = False,
) -> tuple[RunReview, ReviewVisibilityMeta | None]:
    """Build the permission-ready RunReview + server-only visibility metadata for include_review=true."""
    run_id = row["run_id"]
    if row["status"] not in READY_STATUSES or pub.info.source == "unavailable":
        return (
            RunReview(
                state="unavailable",
                clean_confirmed=False,
                question_count=None,
                incomplete_count=None,
                items=[],
                derived_legacy=False,
                holdout_present=False,
            ),
            None,
        )

    eval_questions = [q for q in question_rows if api_kind(q["kind"]) in _SET_KINDS]
    eval_by_id = {q["question_id"]: q for q in eval_questions}
    if not eval_by_id:
        return (
            RunReview(
                state="unavailable",
                clean_confirmed=False,
                question_count=None,
                incomplete_count=None,
                items=[],
                derived_legacy=pub.info.source == "legacy",
                holdout_present=False,
            ),
            None,
        )

    excluded = ({r["question_id"] for r in pub.question_rows if r["inclusion_reason"] == "excluded_contaminated"}
                if pub.info.source == "published" else contaminated_ids(row))
    active_questions = [q for q in eval_questions if q["question_id"] not in excluded]
    active_ids = {q["question_id"] for q in active_questions}
    if not active_ids:
        return (
            RunReview(
                state="unavailable",
                clean_confirmed=False,
                question_count=None,
                incomplete_count=None,
                items=[],
                derived_legacy=pub.info.source == "legacy",
                holdout_present=False,
            ),
            None,
        )

    has_conversations = any(bool(_turn_list(q)) for q in active_questions)
    group_pins = _fix_groups(row)

    all_reviews: list[QuestionReview] = []
    failed_applicable_checks = 0
    unproven_qids: set[str] = set(disputed)
    turn_rows = []
    required_attempts: dict[tuple[str, str], object] = {}

    if pub.info.source == "published":
        derived_legacy = False
        turn_rows = store.turn_citations_for_run(settings, run_id) if has_conversations else []
        pub_rows_by_q: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for pr in pub.question_rows:
            if pr["question_id"] in active_ids:
                pub_rows_by_q[pr["question_id"]].append(pr)

        for q in active_questions:
            qid = q["question_id"]
            q_pub_rows = sorted(
                pub_rows_by_q.get(qid, []),
                key=lambda r: (0 if r["asker_ref"] == "base" else 1, r["asker_ref"]),
            )
            if not q_pub_rows:
                all_reviews.append(QuestionReview(
                    question_id=qid,
                    asker_ref=_asker_ref(q.get("persona")),
                    primary=None,
                    reasons=(),
                    coverage="unavailable",
                    incomplete=True,
                    incomplete_reasons=("missing_published_row",),
                    blocked=False,
                    held_out=False,
                ))
                continue
            for pr in q_pub_rows:
                asker_ref = str(pr["asker_ref"])
                required_attempts[qid, asker_ref] = _json(pr.get("evidence_refs_json")).get("attempts")
                raw_reasons = _parse_published_findings(pr.get("findings_json"))
                rule_reasons = tuple(_to_rule_reason(r) for r in raw_reasons)
                primary: str | None = (
                    "improve_benchmark"
                    if any(r.direction == "improve_benchmark" for r in rule_reasons)
                    else ("investigate" if rule_reasons else None)
                )
                if pr.get("all_checks_outcome") == "fail" or pr.get("answer_outcome") == "fail":
                    failed_applicable_checks += 1
                all_reviews.append(QuestionReview(
                    question_id=qid,
                    asker_ref=asker_ref,
                    primary=primary,  # type: ignore[arg-type]
                    reasons=rule_reasons,
                    coverage=pr["coverage"],
                    incomplete=bool(pr["incomplete"]),
                    incomplete_reasons=(),
                    blocked=bool(pr["blocked"]),
                    held_out=bool(pr["held_out"]),
                    has_verified_checks=(
                        pr.get("answer_outcome") in ("pass", "fail")
                        or pr.get("all_checks_outcome") in ("pass", "fail")
                    ),
                ))
    else:
        derived_legacy = True
        grades = saved_grades(settings, row, caller_id) if caller_id is not None else {}
        score_rows, obs_rows, cal_row, holdouts = store.together(
            lambda: store.review_scores_for_run(settings, run_id),
            lambda: store.review_asks_for_run(settings, run_id),
            lambda: store.run_calibration(settings, run_id),
            lambda: store.holdout_item_ids(settings, row.get("scope_id"), row.get("benchmark_version")),
        )
        trusted = judge_trusted(cal_row)
        scores_by_q: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for s in score_rows:
            scores_by_q[s["question_id"]].append(s)
        obs_by_q: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for o in obs_rows:
            obs_by_q[o["question_id"]].append(o)
            if int(o.get("turn") or 0) > 0:
                turn_rows.append(o)

        for q in active_questions:
            qid = q["question_id"]
            own_asker = q.get("persona") or "base"
            own_asker_ref = _asker_ref(own_asker)
            q_scores = scores_by_q.get(qid, [])
            q_obs = obs_by_q.get(qid, [])

            exp = _parse_expectations_strict(q.get("expectations_json"))
            held_out = bool((isinstance(exp, dict) and exp.get("holdout") is True) or qid in holdouts)
            askers = sorted(
                {
                    own_asker_ref,
                    *(_asker_ref(s.get("persona")) for s in q_scores),
                    *(_asker_ref(o.get("persona")) for o in q_obs),
                },
                key=lambda a: (0 if a == "base" else 1, a),
            )
            grade = grades.get(qid)
            for asker_ref in askers:
                a_scores = [s for s in q_scores if _asker_ref(s.get("persona")) == asker_ref]
                a_obs = [o for o in q_obs if _asker_ref(o.get("persona")) == asker_ref]
                required_attempts[qid, asker_ref] = a_obs
                plain_combined = [s for s in a_scores if int(s["repeat"]) == 0 and s.get("turn") in (None, 0, "0")]
                for s in plain_combined:
                    if s.get("outcome") != "fail":
                        continue
                    cid = s.get("check_id")
                    if cid in ADVISORY_NON_MISS_CHECKS:
                        continue
                    if cid == "route_match" and s.get("reason") == "off_route":
                        continue
                    failed_applicable_checks += 1
                verdict = answer_verdict(answer_check(exp or {}), plain_combined, trusted=trusted) if exp is not None else None
                grade_diff = disagrees(grade, verdict) if asker_ref == own_asker_ref else False
                all_reviews.append(_legacy_question_review(
                    run=row,
                    question=q,
                    asker_ref=asker_ref,
                    score_rows=a_scores,
                    obs_rows=a_obs,
                    trusted=trusted,
                    held_out=held_out,
                    saved_grade_disagrees=grade_diff,
                ))

    # One visible item merges all askers, so a single unreadable contribution
    # withholds the whole item. The run detail only carries the primary repeats.
    by_pair: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for ask in (*cited_rows, *turn_rows):
        by_pair[ask["question_id"], _asker_ref(ask.get("persona"))].append(ask)
    citations: dict[str, list[Citation]] = defaultdict(list)
    for finding in all_reviews:
        qid, ref = finding.question_id, finding.asker_ref
        asks = by_pair.get((qid, ref), [])
        turns = bool(_turn_list(eval_by_id[qid]))
        if not _same_attempts(required_attempts.get((qid, ref)), asks):
            unproven_qids.add(qid)
        if not _ask_visibility_proven(row, qid, ref.removeprefix("persona:"), asks, group_pins, expect_turn=turns):
            unproven_qids.add(qid)
        if not asks and (finding.reasons or finding.has_verified_checks):
            unproven_qids.add(qid)
        if turns or ref != _asker_ref(eval_by_id[qid].get("persona")):
            citations[qid].extend(c for a in asks for c in _citations(a["observation"]))

    # The queue merges askers. A permitted benchmark concern is not permission
    # to repeat the question text if any contributing row is held out.
    held_out_qids = {r.question_id for r in all_reviews if r.held_out}
    holdout_present = bool(held_out_qids)
    incomplete_qids = frozenset(r.question_id for r in all_reviews if r.incomplete or r.blocked)
    all_unavailable = all(r.coverage == "unavailable" for r in all_reviews)
    any_partial_or_incomplete = (
        row["status"] != "succeeded"
        or bool(disputed)
        or any(r.coverage != "complete" or r.incomplete or r.blocked for r in all_reviews)
    )

    projected_by_q: dict[str, list[ReviewReason]] = defaultdict(list)
    for qr in all_reviews:
        projected = project_queue_review(qr)
        if projected is None:
            continue
        for reason in projected.reasons:
            api_reason = _to_api_reason(reason)
            if api_reason not in projected_by_q[qr.question_id]:
                projected_by_q[qr.question_id].append(api_reason)

    items: list[ReviewItem] = []
    for q in active_questions:
        qid = q["question_id"]
        reasons = projected_by_q.get(qid)
        if not reasons:
            continue
        primary = "improve_benchmark" if any(r.direction == "improve_benchmark" for r in reasons) else "investigate"
        raw_question = "" if qid in held_out_qids else " ".join(str(q.get("question") or "").split())
        q_label = (raw_question[:177].rstrip() + "...") if len(raw_question) > 180 else (raw_question or None)
        items.append(ReviewItem(question_id=qid, question_label=q_label, primary=primary, reasons=reasons))

    unresolved_proposals = sum(
        1
        for g in groups
        for lev in g.levers
        for r in lev.recommendations
        if r.fix_state != "verified"
    )

    if all_unavailable:
        review_state: str = "unavailable"
        clean = False
        q_count: int | None = None
        inc_count: int | None = None
        items = []
    else:
        review_state = "partial" if any_partial_or_incomplete else "complete"
        clean = (
            not holdout_present
            and is_clean_confirmed(
                all_reviews,
                coverage=review_state,  # type: ignore[arg-type]
                incomplete_count=len(incomplete_qids),
                withheld_count=0,
                unresolved_proposals=unresolved_proposals,
                failed_applicable_checks=failed_applicable_checks,
            )
        )
        q_count = len(items)
        inc_count = len(incomplete_qids)

    input_digest = None
    if prove_inputs and pub.info.source == "published":
        # The publication pins the findings but not the benchmark text and the current
        # attempt/citation proofs. Reuse the existing bulk reads, never fetch raw answers.
        inputs = (pub.info.publication_id, row.get("config_json"), question_rows, cited_rows, turn_rows)
        input_digest = hashlib.sha256(json.dumps(inputs, sort_keys=True, allow_nan=False).encode()).hexdigest()
    return (
        RunReview(
            state=review_state,  # type: ignore[arg-type]
            clean_confirmed=clean,
            question_count=q_count,
            incomplete_count=inc_count,
            items=items,
            derived_legacy=derived_legacy,
            holdout_present=holdout_present,
        ),
        ReviewVisibilityMeta(
            all_question_ids=frozenset(active_ids),
            incomplete_question_ids=incomplete_qids,
            unproven_question_ids=frozenset(unproven_qids),
            extra_citations={qid: tuple(values) for qid, values in citations.items()},
            input_digest=input_digest,
        ),
    )


def _published_proposals(row: dict, questions: tuple[dict, ...], records: list[dict],
                         asks: list[dict]) -> list[dict] | None:
    """The historical membership must still have evidence for the very same asker."""
    matched = matching_proposals(questions, records)
    if not matched:
        return matched
    groups = _fix_groups(row)
    attempts = defaultdict(list)
    for ask in asks:
        attempts[ask["question_id"], _asker_ref(ask.get("persona"))].append(ask)
    for member in questions:
        if not json.loads(member["proposal_ids_json"]):
            continue
        key, ref = member["question_id"], member["asker_ref"]
        recorded = _json(member["evidence_refs_json"])["attempts"]
        linked = attempts[key, ref]
        if (not linked or len(linked) != row.get("repeats")
                or any(_asker_ref(a.get("member_persona")) != ref or a.get("doc_status") != "completed" for a in linked)
                or not _same_attempts(recorded, linked)
                or not _ask_visibility_proven(row, key, ref.removeprefix("persona:"), linked, groups)):
            return None
    return matched


def run_recommendations(settings: EvalSettings, run_id: str,
                        verification_run_id: str | None = None,
                        *,
                        include_review: bool = False,
                        prove_inputs: bool = False,
                        caller_id: Callable[[], str | None] | None = None) -> RunRecommendations | None:
    read = _row_then(settings, run_id, lambda: store.run_row(settings, run_id),
                     lambda: store.recommendations(settings, run_id),
                     lambda: fix_state_reads(settings, run_id, verification_run_id),
                     lambda: store.linked_asks(settings, run_id),
                     lambda: store.questions(settings, run_id))
    if read is None:
        return None
    row, rec_rows, fix_reads, cited_rows, question_rows = read
    names = agent_names(c for r in cited_rows if r["kind"] in _SET_KINDS for c in _citations(r["observation"]))
    pub = _resolve_publication(settings, row)
    if pub.info.source == "published":
        rec_rows = _published_proposals(row, pub.question_rows, rec_rows, cited_rows)
    if row["status"] not in READY_STATUSES or pub.info.source == "unavailable" or rec_rows is None:
        if not include_review:
            return RunRecommendations(run_id=run_id, status=row["status"], ready=False, groups=[],
                                      agent_names=names)
        review_obj, review_meta = _build_run_review(
            settings, row, pub, question_rows, cited_rows, [], set(), caller_id,
        )
        if rec_rows is None and review_obj.state == "complete":
            review_obj = review_obj.model_copy(update={"state": "partial", "clean_confirmed": False})
        return RecommendationsRead(
            run_id=run_id, status=row["status"], ready=False, groups=[],
            agent_names=names, review=review_obj, publication=pub.info, review_meta=review_meta,
        )
    host = jobs.workspace_host()
    models = [recommendation_model(r, host) for r in rec_rows]
    comparisons = None
    if pub.info.source == "published":
        fix_reads, comparisons = _published_fix_reads(settings, row, pub, models, fix_reads, verification_run_id)
    else:
        applications, candidates, going = fix_reads
        verified = {key: v for key, v in candidates.items() if v["legacy_pair"]}
        if verification_run_id is not None:
            applications = {key: a for key, a in applications.items() if key in verified}
        fix_reads = applications, verified, going
    recs = recommendation_views(settings, models, row, question_rows, fix_reads)
    disputed = _disputed_groups(row, cited_rows, {q for rec in recs for q in rec.expected_effect["question_ids"]})
    owners: dict[tuple[str, str], list[Recommendation]] = defaultdict(list)
    for rec in recs:
        if not disputed.isdisjoint(rec.expected_effect["question_ids"]):
            continue
        owners[(rec.owner_role, rec.owner_ref)].append(rec)
    groups = []
    for (owner_role, owner_ref), items in sorted(owners.items()):
        levers = [LeverGroup(lever=lever, recommendations=sorted(
                      (r for r in items if r.lever == lever),
                      key=lambda r: (r.target_ref, r.recommendation_id)))
                  for lever in LEVERS if any(r.lever == lever for r in items)]
        groups.append(OwnerGroup(owner_role=owner_role, owner_ref=owner_ref, levers=levers))

    review_obj = None
    publication_info = None
    review_meta = None
    if include_review:
        publication_info = pub.info
        review_obj, review_meta = _build_run_review(
            settings, row, pub, question_rows, cited_rows, groups, disputed, caller_id,
            prove_inputs=prove_inputs,
        )

    if pub.info.source == "legacy" and verification_run_id and row.get("question_set_version") and not is_retest(row):
        applications, verified, _ = fix_reads
        missing = applications.keys() - {r.recommendation_id for r in recs}
        if missing:
            return HistoricalRead(
                run_id=run_id, status=row["status"], ready=True, groups=groups, agent_names=names,
                review=review_obj, publication=publication_info, review_meta=review_meta,
                baseline_version=row["question_set_version"],
                unmatched=({key: applications[key] for key in missing}, {key: verified[key] for key in missing}, {}))
    proof = None
    if pub.info.source == "published" and groups:
        members = {qid for rec in recs for qid in rec.expected_effect["question_ids"]}
        proof = _artifact_proof(row["publication_id"], members, cited_rows)
    if include_review or comparisons or proof:
        return RecommendationsRead(
            run_id=run_id, status=row["status"], ready=True, groups=groups, agent_names=names,
            review=review_obj, publication=publication_info, review_meta=review_meta, comparisons=comparisons,
            artifact_proof=proof,
        )
    return RunRecommendations(run_id=run_id, status=row["status"], ready=True, groups=groups, agent_names=names)


def recommendation_artifact(settings: EvalSettings,
                            recommendation_id: str) -> tuple[str, str, str] | None:
    """(content, media type, filename) of one recommendation, or None when it's unknown."""
    row = store.recommendation(settings, recommendation_id)
    if row is None:
        return None
    rec = recommendation_model(row, None)
    return rec.proposed_content, rec.artifact.media_type, rec.artifact.filename


def _published_artifact(settings: EvalSettings, candidate: dict, revision: str) -> tuple[Recommendation, ArtifactProof] | None:
    """Prove the same proposal set as the list, without reading application or retest state."""
    run_id = candidate["run_id"]
    questions, measures, records, asks = store.together(
        lambda: store.question_evaluation_results(settings, run_id, revision),
        lambda: store.run_evaluation_results(settings, run_id, revision),
        lambda: store.recommendations(settings, run_id),
        lambda: store.linked_asks(settings, run_id),
    )
    # Read the header last. A superseded batch can still be intact; it no longer authorizes this ID.
    run = store.artifact_run(settings, candidate)
    if (not run or run["status"] not in READY_STATUSES or run.get("publication_id") != revision
            or run.get("publication_required_version") != 2):
        return None
    valid, _ = verify_publication_integrity(run, questions, measures)
    if not valid:
        return None
    matched = _published_proposals(run, tuple(questions), records, asks)
    if not matched or candidate not in matched:
        return None
    rec = recommendation_model(candidate, None)
    members = set(rec.expected_effect["question_ids"])
    if _disputed_groups(run, asks, members):
        return None
    return rec, _artifact_proof(revision, members, asks)


def recommendation_artifact_with_questions(settings: EvalSettings, recommendation_id: str) -> tuple | None:
    """The download route must still check every member with the current viewer's redactor."""
    source = store.artifact_source(settings, recommendation_id)
    if source is None:
        return None
    row, revision = source
    if revision is None:
        rec, proof = recommendation_model(row, None), None
    else:
        published = _published_artifact(settings, row, revision)
        if published is None:
            return None
        rec, proof = published
    return (rec.proposed_content, rec.artifact.media_type, rec.artifact.filename,
            rec.run_id, rec.expected_effect["question_ids"], proof)


def _check_score(row: dict) -> CheckScore:
    evidence = _json(row.get("evidence_json")) or None
    try:
        return CheckScore(
            check_id=row["check_id"], repeat=int(row["repeat"]), outcome=row["outcome"],
            reason=row.get("reason"), grader_kind=row["grader_kind"],
            grader_ref=row.get("grader_ref"), probability=row.get("probability"),
            evidence=evidence, trace_id=row.get("trace_id"))
    except (ValidationError, TypeError, ValueError) as exc:
        raise RowError(f"score {row.get('check_id')} repeat {row.get('repeat')}: {exc}") from exc


def _models(items: Any, model) -> list:
    """Each well-formed item of an Observation list field; malformed items are skipped,
    as citations are."""
    out = []
    for item in items if isinstance(items, list) else []:
        try:
            out.append(model.model_validate(item))
        except ValidationError:
            continue
    return out


# api 1.21: the route strip's stages, and the stage of each diagnosis step
# (step 6, Kept track, has none).
ROUTE_STAGES = ("question", "understood", "found_sources", "routed", "queried", "answered")
STEP_STAGES = {1: "understood", 2: "found_sources", 3: "routed", 4: "queried", 5: "answered"}


def _labels(path: list[PathEvent], kind: str) -> list[str]:
    return list(dict.fromkeys(e.label for e in sorted(path, key=lambda e: e.seq)
                              if e.kind == kind and e.label))


def _source_name(c: Citation) -> str | None:
    """A citation's label as a person reads it, or None. An agent or Page whose label is its
    ref names nothing (the rule agent_names applies)."""
    label = c.label.strip(_JS_WHITESPACE)
    if not label or (c.kind in _NAMED_KINDS and label.lower() == c.ref.lower()):
        return None
    return label


def _source_labels(view: ObservationView) -> list[str]:
    """found_sources: the labels of the citations that name a source
    (genie_one_eval.rules.citations.names_a_source), in path order. A query result is Genie
    One's own step, so it is never listed; a knowledge snippet is."""
    sources = [c for c in view.citations if names_a_source(c.kind)]
    by_ref = {f"{c.kind}:{c.ref}": c for c in sources}  # the path's ref for a citation (path.py)
    ordered = [by_ref[e.ref] for e in sorted(view.path, key=lambda e: e.seq)
               if e.kind == "citation" and e.ref in by_ref] + sources
    return list(dict.fromkeys(name for c in ordered if (name := _source_name(c))))


def route_strip(view: ObservationView, step: int | None, verdict: str | None) -> list[RouteStage]:
    """One repeat's six stages from its observed path, its answer verdict and the diagnosis's
    step. Nothing observed at a stage is unknown, never ok. Labels are words a person reads:
    understood has none, found_sources names only sources, routed names the agent (never its ID)
    and queried names the tables."""
    path, kinds = view.path, {e.kind for e in view.path}
    status = dict.fromkeys(ROUTE_STAGES, "unknown")
    labels: dict[str, list[str]] = {stage: [] for stage in ROUTE_STAGES}
    if view.status in ("completed", "incomplete"):
        status["question"] = "ok"
    if "step" in kinds:
        status["understood"] = "ok"
    if "citation" in kinds or view.citations:
        status["found_sources"] = "ok"
        labels["found_sources"] = _source_labels(view)
    matched = view.handoff is not None and view.handoff.status == "matched"
    if matched:
        status["routed"] = "ok"
        agent_names_by_ref = agent_names(c for c in view.citations if c.kind == "agent")
        name = agent_names_by_ref.get(view.handoff.agent_id)
        labels["routed"] = [name or "a Genie Agent"]
    elif "handoff" not in kinds and path and "answer" in kinds and view.handoff is None and not view.path_reasons:
        # A hand-off that isn't matched (ambiguous, incomplete, unread) is no observed route to a
        # known agent, so it stays unknown, never ok; only a repeat with no hand-off is N/A.
        status["routed"] = "not_applicable"
    if "sql_table" in kinds or view.query_items:
        status["queried"], labels["queried"] = "ok", _labels(path, "sql_table")
    # CD2f: the answered stage reads the one check the question's answer rule names (None: nothing checked).
    answer = verdict if verdict in ("pass", "fail") else "not_evaluable"  # CD2g: the one rule's verdict, if any
    if answer == "pass":
        status["answered"] = "ok"
    elif answer == "fail":
        status["answered"] = "miss"
    if step in STEP_STAGES and answer != "pass":
        status[STEP_STAGES[step]] = "miss"
    return [RouteStage(stage=stage, status=status[stage], labels=labels[stage])
            for stage in ROUTE_STAGES]


def _shown_complete(item: Any) -> bool:
    """The grader's ``exact.shown_complete`` over observation.yaml's QueryResult, on the raw JSON
    (the backend never imports the engine; a contract test holds the two equal): every
    field of its type, at least one named column, every kept row exactly that wide, and the kept
    rows all of them, or the first RESULT_SAMPLE_ROWS of more."""
    if not isinstance(item, dict):
        return False
    columns, row_count, rows = item.get("columns"), item.get("row_count"), item.get("rows_sample")
    if not (isinstance(item.get("item_id"), str) and item["item_id"] and isinstance(item.get("rows_hash"), str)
            and isinstance(columns, list) and columns
            and all(isinstance(c, dict) and isinstance(c.get("name"), str) and c["name"] for c in columns)
            and isinstance(row_count, int) and not isinstance(row_count, bool) and row_count >= 0
            and isinstance(rows, list)):
        return False
    return (len(rows) == min(row_count, RESULT_SAMPLE_ROWS)
            and all(isinstance(row, list) and len(row) == len(columns) for row in rows))


def _query_results(items: Any) -> list[QueryResultView]:
    """Each recorded result the grader reads as present (``_shown_complete``), its first
    QUERY_RESULT_ROWS sample rows; any other is skipped, as citations are."""
    out = []
    for item in items if isinstance(items, list) else []:
        if not _shown_complete(item):
            continue
        rows = item["rows_sample"]
        shown = rows[:QUERY_RESULT_ROWS]
        try:
            out.append(QueryResultView(item_id=item["item_id"], columns=[c["name"] for c in item["columns"]],
                                       row_count=item["row_count"], rows=shown, rows_cut=item["row_count"] > len(shown)))
        except ValidationError:
            continue
    return out


def observation_error(doc: dict) -> ObservationError | None:
    """Why an answer errored, as its observation recorded it (observation's error: code, message, retryable); the one
    reader for a single question's repeat and a conversation turn's. None when it records none."""
    if not isinstance(doc.get("error"), dict):
        return None
    try:
        return ObservationError.model_validate(doc["error"])
    except ValidationError:
        return None


def _display_score(score: CheckScore) -> CheckScore:
    """Viewing a result does not authorize the reviewer's evidence document."""
    if not score.evidence:
        return score
    if (score.grader_kind in ("exact", "decision") and score.check_id not in AI_DISAGREEMENT_CHECKS
            and score.check_id != "reference_wrong" and not score.check_id.startswith("rubric:")
            and "rationale" not in score.evidence):
        return score
    # Only this closed choice drives the existing per-attempt reference comparison.
    pick = score.evidence.get("pick")
    show_pick = (score.grader_kind == "ai" and score.check_id == "reference_wrong"
                 and score.outcome in ("pass", "fail") and pick in REFERENCE_CHOICES)
    return score.model_copy(update={"evidence": {"pick": pick} if show_pick else None})


def _observation(row: dict, scores: list[CheckScore], step: int | None = None,
                 expected: list[InventoryLine] | None = None, *, verdict: str | None,
                 titles: dict | None = None) -> ObservationView:
    from backend.services import genie_one_eval_titles as titles_mod

    doc = _json(row.get("observation"))
    status = row.get("status") or doc.get("status")
    error = observation_error(doc)
    try:
        asked_at = store.as_datetime(doc.get("asked_at")) or store.as_datetime(row["created_at"])
    except (TypeError, ValueError):
        asked_at = store.as_datetime(row["created_at"])
    handoff = None
    if isinstance(doc.get("handoff"), dict):
        try:
            handoff = HandoffView.model_validate(doc["handoff"])
        except ValidationError:
            handoff = None
    reasons = doc.get("path_reasons")
    trace_status = doc.get("trace_status")
    latency = row.get("latency_ms") if row.get("latency_ms") is not None else doc.get("latency_ms")
    view = ObservationView(
        repeat=int(row["repeat"]),
        status=status if status in _REPEAT_STATUSES else "error",
        error=error, asked_at=asked_at,
        latency_ms=int(latency) if isinstance(latency, (int, float)) else None,
        final_answer=doc.get("final_answer") if isinstance(doc.get("final_answer"), str) else None,
        deep_link=doc.get("deep_link") if isinstance(doc.get("deep_link"), str) else None,
        # A cited agent or dashboard named by its title read by its ref.
        citations=titles_mod.named(_citations(doc), titles or {}),
        query_items=_models(doc.get("query_items"), QueryItemView),
        handoff=handoff, observed=True,
        path=titles_mod.named_path(_models(doc.get("path"), PathEvent), titles or {}),
        missing=_models(doc.get("missing"), MissingSource),
        path_reasons=[r for r in reasons if isinstance(r, str)] if isinstance(reasons, list) else [],
        trace_id=doc.get("trace_id") if isinstance(doc.get("trace_id"), str) else None,
        trace_status=trace_status if trace_status in ("ok", "failed") else None,
        scores=scores,
        query_results=_query_results(doc.get("result")),
    )
    view.route = route_strip(view, step, verdict)
    view.inventory = inventory.inventory_rows(expected or [], view, scores)
    return view


def _review_step(run: dict, question_id: str, rows: list[dict], observations: list[ObservationView],
                 docs: list[dict]) -> str | None:
    """Reuse the question read. Never fill a gap from another run, group or turn."""
    if not run or not rows or any(r.get("run_id") != run.get("run_id") or r.get("question_id") != question_id
                       or r.get("turn") not in (None, 0, "0") for r in rows):
        return None
    asker = store.asker_of(rows[0].get("persona"))
    traces = {
        o.repeat: o.trace_id for o, doc in zip(observations, docs, strict=True)
        if o.observed and o.status == doc.get("status") == "completed" and doc.get("error") is None
        and o.trace_status == "ok" and doc.get("run_id") == run["run_id"] and doc.get("question_id") == question_id
        and type(doc.get("repeat")) is int and doc["repeat"] == o.repeat and doc.get("turn") in (None, 0)
        and store.asker_of(doc.get("persona")) == asker
    }
    planned = _int_or_none(run.get("repeats"))
    if planned is None or len(traces) != len(observations):
        traces = {}  # can't pair an opinion with an incomplete or duplicated attempt
    try:
        scores = ({**row, "evidence": _json(row.get("evidence_json"))} for row in rows)
        return stored_review_step(scores, planned, traces)
    except ValidationError:
        return None


def _uc_kind_of() -> Callable[[str], str | None]:
    """A table_or_metric_view ref's own kind from Unity Catalog's table type (table, view or metric_view), read as
    the caller, once per ref per question read; None when it can't be read. Asked only for a Wrong answer's route
    line, whose words fall back to "table or metric view"."""
    seen: dict[str, str | None] = {}

    def kind_of(ref: str) -> str | None:
        if ref not in seen:
            seen[ref] = _uc_kind(ref)
        return seen[ref]
    return kind_of


def _uc_kind(ref: str) -> str | None:
    from backend.services.auth import get_workspace_client
    from backend.services.genie_one_eval_scopes import kind_of_table_type

    try:
        info = get_workspace_client().tables.get(full_name=ref)
    except Exception as exc:  # noqa: BLE001 - display only: the line says "table or metric view"
        logger.info("Genie One Eval: an asset's type is unread for a verdict reason (%s)", type(exc).__name__)
        return None
    return kind_of_table_type(getattr(info, "table_type", None))


def question_detail(settings: EvalSettings, run_id: str, question_id: str,
                    caller_id: Callable[[], str | None] | None = None) -> QuestionDetail | None:
    read = _row_then(settings, run_id, lambda: store.run_row(settings, run_id),
                     lambda: store.question(settings, run_id, question_id),
                     lambda: store.question_scores(settings, run_id, question_id),
                     lambda: store.diagnoses(settings, run_id, question_id),
                     lambda: deep_links(settings, run_id),
                     lambda: store.question_observations(settings, run_id, question_id),
                     lambda: store.recommendations(settings, run_id),
                     lambda: review.run_item(settings, run_id, question_id))
    if read is None:
        return None
    run, question, every_score, diagnosis_rows, links, observation_rows, rec_rows, item = read
    if question is None:
        return None
    # The question's own fields read its own asker's rows only (uc 1.41): a row of any other persona never reaches them.
    asker = question.get("persona") or "base"
    score_rows = store.asked_by(every_score, asker)
    pub = _resolve_publication(settings, run)
    asker_ref = _asker_ref(asker)
    published = [r for r in pub.question_rows if r["question_id"] == question_id and r["asker_ref"] == asker_ref]
    if pub.info.source != "legacy":
        score_rows = _recorded_scores(published, score_rows, attempts=True)
        # The published category does not bind a diagnosis's text, asset or step.
        diagnosis_rows = []
    else:
        diagnosis_rows = store.asked_by(diagnosis_rows, asker)
    observation_rows = store.asked_by(observation_rows, asker)
    # api 1.58: the question's expected lines, the item's own for a benchmark run, else its sources.
    expected = (inventory.expected_inventory(item) if item is not None
                else inventory.curated_expected(_json(question.get("expectations_json"))))
    scores = [_check_score(s) for s in score_rows]
    combined_rows = sorted((s for s in score_rows if int(s["repeat"]) == 0),
                           key=lambda s: s["check_id"])
    outcome = question_outcome([s["outcome"] for s in combined_rows])
    reason = None
    if outcome == "not_evaluable":
        reason = next((s["reason"] for s in combined_rows
                       if s["outcome"] == "not_evaluable" and s.get("reason")), None)
    diagnosis = _diagnosis(diagnosis_rows[0]) if diagnosis_rows else None
    step = diagnosis.step if diagnosis else None
    # CD2f/CD2g: the question's one answer verdict, by the one rule, with the run's Correctness judge's trust.
    trusted = judge_trusted(store.run_calibration(settings, run_id))
    checked = answer_check(expectations_of(question))
    # Each repeat's own verdict (its rows, the same rule): a repeat that passed reads ok on its route, whatever the others did.
    # The cited agents' and dashboards' titles, once for every repeat.
    from backend.services import genie_one_eval_titles as titles_mod

    docs = [_json(o.get("observation")) for o in observation_rows]
    keys = titles_mod.keys_of([c for d in docs for c in (d.get("citations") if isinstance(d.get("citations"), list) else [])],
                              [e for d in docs for e in (d.get("path") if isinstance(d.get("path"), list) else [])])
    titles = titles_mod.titles_for(settings, run_id, keys)
    repeats = [_observation(o, [s for s in scores if s.repeat == int(o["repeat"])], step, expected,
                            verdict=answer_verdict(checked, [s for s in score_rows if int(s["repeat"]) == int(o["repeat"])],
                                                   trusted=trusted), titles=titles)
               for o in observation_rows]
    # The grade saved with the pinned version, and whether the question's answer verdict differs from it.
    grade = saved_grades(settings, run or {}, caller_id).get(question_id)
    # The one answer verdict, always, by the same rule the list and the figures read.
    combined_verdict = answer_verdict(checked, combined_rows, trusted=trusted)
    # api 1.128: a conversation's turns; its sources are its turns' own.
    turns, turn_score_rows, turn_obs_rows = _conversation_turns_with_rows(
        settings, run_id, question, score_rows, grade, trusted=trusted,
        published=published if pub.info.source != "legacy" else None,
    )
    expectations = _json(question.get("expectations_json"))
    sources = (question_sources(expectations, repeats, trusted=trusted) if turns is None
               else conversation_sources(turns, answer_state(expectations, trusted=trusted)))

    # Task 3: authoritative publication routing + per-question structured review findings.
    held_out = question_held_out(item) or bool(isinstance(expectations, dict) and expectations.get("holdout") is True)
    review_findings_list: list[ReviewReason] | None = None
    if published:
        pub_row = published[0]
        held_out = bool(pub_row["held_out"])
        combined_verdict = pub_row["answer_outcome"]
        outcome = pub_row.get("all_checks_outcome") or "not_evaluable"
        reason = pub_row.get("non_verdict_reason") if outcome == "not_evaluable" else None
        grade_disagrees = disagrees(grade, combined_verdict)
        # A saved grade is a separate comparison, never a new published finding.
        review_findings_list = _parse_published_findings(pub_row.get("findings_json"))
    elif pub.info.source != "legacy":
        combined_verdict = None
        outcome = "not_evaluable"
        reason = pub.info.reason or "missing_published_row"
        grade_disagrees = False
    else:
        grade_disagrees = disagrees(grade, combined_verdict)
        if run["status"] in READY_STATUSES:
            qr = _legacy_question_review(
                run=run,
                question=question,
                asker_ref=asker_ref,
                score_rows=[*score_rows, *turn_score_rows],
                obs_rows=[*observation_rows, *turn_obs_rows],
                trusted=trusted,
                held_out=held_out,
                saved_grade_disagrees=grade_disagrees,
            )
            review_findings_list = None if qr.coverage == "unavailable" else [_to_api_reason(r) for r in qr.reasons]

    # Use exactly the artifact reader's validation, including agreement between effect and evidence.
    linked = {}
    group_pins = _fix_groups(run)
    covered = turns is None and _fix_coverage(run, question_id, asker, observation_rows, repeats, group_pins)
    if pub.info.source != "legacy":
        ids = set(json.loads(published[0]["proposal_ids_json"])) if published else set()
        if ids and covered and run["status"] in READY_STATUSES:
            peers = {q["question_id"] for q in pub.question_rows if json.loads(q["proposal_ids_json"])}
            matches = _published_proposals(run, pub.question_rows, rec_rows, store.linked_asks(settings, run_id, peers))
            rec_rows = [r for r in matches or () if r["recommendation_id"] in ids]
        else:
            rec_rows = []
    for row in rec_rows:
        try:
            rec = recommendation_model(row, None)
        except EmptyEffect:
            continue  # a historical fix without members can't link to this question
        members = set(rec.expected_effect["question_ids"])
        if rec.run_id == run_id and question_id in members:
            linked[rec.recommendation_id] = members - {question_id}
    # api 1.232: the verdict's reasons, from the evidence before the display rule strips it.
    reasons = (verdict_reasons(combined_verdict, [s for r in repeats for s in r.scores], expectations,
                               kind_of=_uc_kind_of()) if turns is None else None)
    # Inventory, citation matching and all grading above use the original evidence.
    for repeat in repeats:
        repeat.scores = [_display_score(score) for score in repeat.scores]
    return QuestionRead(
        verdict_reasons=reasons,
        link_peers=linked if covered else {}, planned_repeats=_int_or_none(run.get("repeats")), group_pins=group_pins,
        review_step=_review_step(run, question_id, score_rows, repeats, docs) if turns is None else None,
        saved_grade=grade,
        disagrees=grade_disagrees,
        answer_outcome=combined_verdict,
        run_id=run_id, question_id=question_id, question=question["question"],
        kind=api_kind(question["kind"]), persona=question.get("persona"), outcome=outcome,
        inconsistent=any(
            _json(s.get("evidence_json")).get("inconsistent") is True for s in combined_rows),
        not_evaluable_reason=reason,
        checks=[_check_outcome(s) for s in combined_rows],
        repeats=repeats,
        diagnosis=diagnosis,
        miss_stage=STEP_STAGES.get(step) if step is not None else None,
        recommendation_ids=sorted(linked),
        deep_links_expired=links == EXPIRED,  # 1.9 readers: true only when confirmed
        deep_links=links,
        reference=_reference_view(question, combined_rows),
        sources=sources,
        ground_truth=question_ground_truth(expectations),
        held_out=held_out,
        # api 1.128: a conversation's verdict and its turns.
        conversation=conversation_verdict(question, score_rows),
        access_blocked=access_reader(settings, run)(score_rows, question.get("persona")),
        turns=turns,
        review_findings=review_findings_list,
        publication=pub.info,
    )


CONVERSATION_CHECK = "conversation"  # diagnosis 1.14: a conversation's verdict, its repeat-0 row


def _turn_list(question: dict) -> list[dict]:
    """A conversation's turns as its questions row holds them (uc 1.56 expectations_json.turns), in turn order."""
    turns = _json(question.get("expectations_json")).get("turns")
    rows = [t for t in turns if isinstance(t, dict) and isinstance(t.get("turn"), int)] if isinstance(turns, list) else []
    return sorted(rows, key=lambda t: t["turn"])


def _turn_numbers(value) -> list[int]:
    return sorted({t for t in value if isinstance(t, int) and not isinstance(t, bool) and t >= 1}) if isinstance(value, list) else []


def _verdict_row(rows: list[dict]) -> dict | None:
    """The conversation check's repeat-0 row; a combined read (combined_scores) holds repeat 0 only, with no repeat."""
    return next((r for r in rows if r["check_id"] == CONVERSATION_CHECK and int(r.get("repeat") or 0) == 0), None)


def conversation_verdict(question: dict, rows: list[dict]) -> ConversationVerdict | None:
    """api 1.128: a conversation's verdict from its check conversation's repeat-0 row
    (diagnosis 1.14); None for a single question. Before the verdict is graded it reads not_evaluable with no reason."""
    if question.get("kind") != CONVERSATION_KIND:
        return None
    row = _verdict_row(rows)
    outcome = row["outcome"] if row is not None and row["outcome"] in ("pass", "fail", "not_evaluable") else "not_evaluable"
    evidence = _json(row.get("evidence_json")) if row is not None else {}
    return ConversationVerdict(turns=max(len(_turn_list(question)), 1), outcome=outcome,
                               reason=row.get("reason") if row is not None else None,
                               wrong_turns=_turn_numbers(evidence.get("wrong_turns")) if outcome == "fail" else [])


def _turn_repeat(row: dict) -> ConversationTurnRepeat:
    doc = _json(row.get("observation"))
    status = row.get("status") or doc.get("status")
    answer = doc.get("final_answer")
    return ConversationTurnRepeat(repeat=int(row["repeat"]), status=status if status in _REPEAT_STATUSES else "error",
                                  final_answer=answer if isinstance(answer, str) else None, citations=_citations(doc),
                                  error=observation_error(doc))  # A single repeat's own field and codes


@dataclass(frozen=True)
class _TurnAnswer:
    """One session's answer to a turn as question_sources reads a repeat: its status, citations, the turn's rows of
    that repeat (the sources check's own read of MCP calls, _tool_services) and its path."""

    repeat: int
    status: str
    citations: list[Citation]
    scores: list["_TurnCheck"]
    path: list[PathEvent]


@dataclass(frozen=True)
class _TurnCheck:
    """A turn row as _tool_services reads a repeat's score (the app's turn_scores read carries no grader columns)."""

    check_id: str
    repeat: int
    outcome: str | None
    evidence: dict | None


def _turn_answer(row: dict, turn_rows: list[dict]) -> _TurnAnswer:
    doc = _json(row.get("observation"))
    repeat = int(row["repeat"])
    return _TurnAnswer(repeat=repeat, status=_turn_repeat(row).status, citations=_citations(doc),
                       scores=[_TurnCheck(r["check_id"], repeat, r.get("outcome"), _json(r.get("evidence_json")) or None)
                               for r in turn_rows if int(r["repeat"]) == repeat],
                       path=_models(doc.get("path"), PathEvent))


def conversation_sources(turns: list[ConversationTurn], answer: str) -> QuestionSources:
    """api 1.208: a conversation's sources block reads its turns, each its own sources check
    (ConversationTurn.sources), never the conversation item's own (empty) fields. outcome fail when any turn's is, pass
    when every turn with a countable expected source passes, else not_evaluable; the lists and per_repeat are the turn
    named by ``turn``: the first failing turn, else the first evaluable one, else the first."""
    own = [(t.turn, t.sources) for t in turns if t.sources is not None]
    if not own:
        return QuestionSources(outcome="not_evaluable", answer_status=answer, repeat=None, expected=[], cited=[],
                               missing=[], extra=[], per_repeat=[], turn=None)
    outcomes = [s.outcome for _, s in own]
    # a turn that expects a countable source and isn't judged (no completed answer, or a call not read yet) is undecided
    undecided = any(s.outcome == "not_evaluable" and countable([Source(e.kind, e.ref) for e in s.expected])
                    for _, s in own)
    outcome = ("fail" if "fail" in outcomes else
               "pass" if "pass" in outcomes and not undecided else "not_evaluable")
    turn, shown = next((ts for ts in own if ts[1].outcome == "fail"),
                       next((ts for ts in own if ts[1].outcome == "pass"), own[0]))
    return shown.model_copy(update={"outcome": outcome, "answer_status": answer, "turn": turn})


def _conversation_turns_with_rows(
    settings: EvalSettings, run_id: str, question: dict, rows: list[dict],
    grade: SavedGrade | None, *, trusted: bool = False,
    published: list[dict] | None = None,
) -> tuple[list[ConversationTurn] | None, list[dict], list[dict]]:
    verdict = conversation_verdict(question, rows)
    if verdict is None:
        return None, [], []
    qid, asker = question["question_id"], question.get("persona") or "base"
    verdict_row = _verdict_row(rows)
    evidence = _json(verdict_row.get("evidence_json")) if verdict_row is not None else {}
    graded, wrong = set(_turn_numbers(evidence.get("graded_turns"))), set(_turn_numbers(evidence.get("wrong_turns")))
    turn_rows = store.asked_by(store.turn_scores(settings, run_id, qid), asker)
    if published is not None:
        turn_rows = _recorded_scores(published, turn_rows, attempts=True, turns=True)
    answers = store.asked_by(store.turn_observations(settings, run_id, qid), asker)
    turn_grade = grade if grade is not None and grade.verdict == "right" else None
    out = []
    for t in _turn_list(question):
        n = t["turn"]
        own = sorted((r for r in turn_rows if int(r.get("turn") or 0) == n and int(r["repeat"]) == 0), key=lambda r: r["check_id"])
        sources = [DraftSource(kind=s["kind"], ref=s["ref"], **({"name": s["name"]} if isinstance(s.get("name"), str) and s["name"] else {}))
                   for s in t.get("expected_sources") or [] if isinstance(s, dict) and isinstance(s.get("kind"), str)
                   and isinstance(s.get("ref"), str) and s["kind"] in DRAFT_SOURCE_KINDS]
        outcome = "fail" if n in wrong else "pass" if n in graded else "not_evaluable"
        out.append(ConversationTurn(
            turn=n, question=t.get("question") if isinstance(t.get("question"), str) else "",
            outcome=outcome,
            # api 1.149: The questions' rule, on this turn's own outcome.
            disagrees=disagrees(turn_grade, outcome if outcome in ("pass", "fail") else None),
            checks=[_check_outcome(r) for r in own],
            repeats=sorted((_turn_repeat(o) for o in answers if int(o.get("turn") or 0) == n), key=lambda r: r.repeat),
            ground_truth=question_ground_truth(t) if (t.get("expected_answer") or t.get("expected_facts")) else None,
            expected_sources=sources, saved_grade=turn_grade,
            # The turn's own sources check, by the question's rule on the turn's own expected sources
            sources=question_sources(t, [_turn_answer(o, [r for r in turn_rows if int(r.get("turn") or 0) == n])
                                         for o in answers if int(o.get("turn") or 0) == n], trusted=trusted)))
    return out, turn_rows, answers


def conversation_turns(settings: EvalSettings, run_id: str, question: dict, rows: list[dict],
                       grade: SavedGrade | None, *, trusted: bool = False) -> list[ConversationTurn] | None:
    """api 1.128: Each turn of a conversation, as a single answer shows: its checks are its repeat-0 rows
    (uc 1.56 scores.turn, the engine's turn_scores), its answers each session's (observations.turn), its outcome
    the verdict's reading of it, and its ground truth the run's own. None for a single question. A Right saved
    grade is every turn's (the record's graded_by is set only when one person's Right kept every turn)."""
    turns, _, _ = _conversation_turns_with_rows(settings, run_id, question, rows, grade, trusted=trusted)
    return turns


DRAFT_SOURCE_KINDS = ("page", "table_or_metric_view", "agent", "snippet", "dashboard")


def question_held_out(item) -> bool:
    """api 1.98: the run's stored item is in its version's held-out slice; the rule MapQuestion.held_out
    and the scorecard's held-out slice read. A question with no stored item (a curated one) is never held out."""
    return item is not None and bool(item.holdout)


def question_ground_truth(expectations: dict) -> QuestionGroundTruth | None:
    """api 1.96: the expected answer and facts as the run asked them, from its own questions row;
    None when the row records no expectations. Shown here; the correctness judge grades against it (question_set 1.15)."""
    if not expectations:
        return None
    answer = expectations.get("expected_answer")
    facts = expectations.get("expected_facts") or []
    return QuestionGroundTruth(expected_answer=answer if isinstance(answer, str) else None,
                               expected_facts=[f for f in facts if isinstance(f, str)])


def _tool_services(repeat: ObservationView | _TurnAnswer) -> list[str] | None:
    """The MCP services a repeat's calls went to, for the sources diff, or None while they aren't read. The grade's
    own sources check is the one read of that: no citation_match row for the repeat yet, or one that lists an MCP server
    it couldn't read, means the calls aren't read (not judged, never a miss); otherwise the path's tool_call events
    (``<service>:<tool>``, api 1.17) are the calls."""
    check = next((s for s in repeat.scores if s.check_id == "citation_match" and s.repeat == repeat.repeat), None)
    unobserved = (check.evidence or {}).get("unobserved", []) if check else None
    if not isinstance(unobserved, list) or any(not isinstance(e, list) or not e or e[0] == MCP_SERVER for e in unobserved):
        return None
    return [e.ref.partition(":")[0] for e in repeat.path if e.kind == "tool_call" and e.ref]


def _sources_outcome(diff) -> str:
    """One repeat's sources outcome: fail when a countable source is missing, not_evaluable when none is missing but one
    can't be judged yet, else pass."""
    return "fail" if diff.missing else ("not_evaluable" if diff.unobserved else "pass")


def _recorded_subset(rows: list[Source], recorded: Any, removable: str) -> list[Source] | None:
    """Only project existing rows, in their original order, with their original labels and multiplicity."""
    if not isinstance(recorded, list):
        return None
    keep = []
    for row in rows:
        if len(keep) < len(recorded) and recorded[len(keep)] == [row.kind, row.ref]:
            keep.append(row)
        elif row.kind != removable:
            return None
    return keep if len(keep) == len(recorded) else None


def _consistent_match(evidence: dict, shown: SourceDiff, repeat: ObservationView | _TurnAnswer) -> bool:
    """Supplementary grade details, when present, must agree with that repeat's own sources."""
    outcome = _sources_outcome(shown)
    if "matched" in evidence:
        match = evidence["matched"]
        if outcome != "pass" or not isinstance(match, dict):
            return False
        if match and not any(s.kind == match.get("kind") and s.ref == match.get("ref") for s in shown.expected):
            return False
    if "cited" in evidence:
        cited = sorted({(c.kind, ref_key(c.ref)) for c in repeat.citations})
        if outcome != "fail" or evidence["cited"] != [list(c) for c in cited]:
            return False
    if "agent_tables_unknown" in evidence:
        unknown = evidence["agent_tables_unknown"]
        if outcome != "fail" or not isinstance(unknown, list):
            return False
        # An agent with no table record can only be satisfied by a direct citation.
        direct = {ref_key(s.ref) for s in shown.cited if s.kind == AGENT_KIND}
        possible = {s.ref for s in shown.expected if s.kind == AGENT_KIND
                    and (s in shown.missing or ref_key(s.ref) in direct)}
        if any(not isinstance(ref, str) or ref not in possible for ref in unknown):
            return False
    return True


def _repeat_sources(expected: list[Source], repeat: ObservationView | _TurnAnswer) -> SourceDiff:
    """A recorded table match is evidence of a citation, not of routing through an agent.

    The grader saw the pinned resolution. The question reader has its diff, not the mapping. Don't
    consult today's scope, assign a table label to an agent or use a combined or sibling grade.
    """
    diff = source_diff(expected, [Source(c.kind, c.ref, c.label) for c in repeat.citations], _tool_services(repeat))
    agents = [s for s in expected if s.kind == AGENT_KIND]
    if not agents or not any(s.kind == TABLE_CITED for s in diff.cited):
        return diff
    if not any(s.kind == AGENT_KIND for s in diff.missing) and not any(s.kind == TABLE_CITED for s in diff.extra):
        return diff  # Direct matches already account for every agent and table.
    scores = [s for s in repeat.scores if s.check_id == "citation_match" and s.repeat == repeat.repeat and s.repeat > 0]
    score = scores[0] if len(scores) == 1 else None
    evidence = score.evidence if score and score.evidence else {}
    missing = _recorded_subset(diff.missing, evidence.get("missing"), AGENT_KIND)
    extra = _recorded_subset(diff.extra, evidence.get("extra"), TABLE_CITED)
    if (score and missing is not None and extra is not None
            and evidence.get("expected") == [[s.kind, s.ref] for s in expected]
            and evidence.get("unobserved") == [[s.kind, s.ref, reason] for s, reason in diff.unobserved]):
        # Only an agent can leave the missing list; at least one cited table must then be accounted for.
        table_matched = any(s.kind == TABLE_CITED and s not in extra for s in diff.cited)
        agent_matched = any(s not in missing for s in agents)
        shown = SourceDiff(diff.expected, diff.cited, missing, extra, diff.unobserved)
        if ((missing == diff.missing or table_matched) and (extra == diff.extra or agent_matched)
                and _sources_outcome(shown) == score.outcome and _consistent_match(evidence, shown, repeat)):
            return shown
    # An incomplete or conflicting receipt can't establish either a miss or a match for these sources.
    return SourceDiff(diff.expected, diff.cited, [s for s in diff.missing if s.kind != AGENT_KIND],
                      [s for s in diff.extra if s.kind != TABLE_CITED],
                      [*diff.unobserved, (agents[0], "agent_match_unavailable")])


def question_sources(expectations: dict, repeats: list[ObservationView], *, trusted: bool) -> QuestionSources:
    """api 1.91: the question's sources check, by the one rule (rules/sources.py). outcome is pass
    only when every countable expected source is cited in every completed repeat; not_evaluable with no countable
    expected source or no completed repeat. The lists show the first failing completed repeat, else the first one.
    An expected source that names no source (a snippet from an earlier file) is shown and never missing."""
    listed = [s for s in (expectations.get("expected_sources") or [])
              if isinstance(s, dict) and isinstance(s.get("kind"), str) and isinstance(s.get("ref"), str)]
    expected = [Source(s["kind"], s["ref"]) for s in listed]
    # 1.108: each expected source's name, joined onto every list by kind and ref; the rule never reads it.
    names = {(s["kind"], s["ref"]): s["name"] for s in listed if isinstance(s.get("name"), str) and s["name"]}

    def _item(source: Source) -> SourceItem:
        return SourceItem(kind=source.kind, ref=source.ref, label=source.label, name=names.get((source.kind, source.ref)))

    answer = answer_state(expectations, trusted=trusted)  # CD2g: not_checked | uncalibrated | checked
    completed = [r for r in repeats if r.status == "completed"]
    diffs = [(r, _repeat_sources(expected, r)) for r in completed]
    # api 1.96: each completed repeat's own lists, by the same diff; never worked out on the client.
    evaluable = bool(countable(expected))
    per_repeat = [RepeatSources(repeat=r.repeat, outcome=_sources_outcome(d) if evaluable else "not_evaluable",
                                expected=[_item(e) for e in d.expected], cited=[_item(c) for c in d.cited],
                                missing=[_item(m) for m in d.missing], extra=[_item(x) for x in d.extra])
                  for r, d in sorted(diffs, key=lambda rd: rd[0].repeat)]
    if not evaluable or not completed:
        return QuestionSources(outcome="not_evaluable", answer_status=answer, repeat=None,
                               expected=[_item(e) for e in expected], cited=[], missing=[], extra=[], per_repeat=per_repeat)
    shown = next(((r, d) for r, d in diffs if d.missing), diffs[0])
    repeat, diff = shown
    outcome = "fail" if any(d.missing for _, d in diffs) else (
        "not_evaluable" if any(d.unobserved for _, d in diffs) else "pass")
    return QuestionSources(outcome=outcome, answer_status=answer, repeat=repeat.repeat,
                           expected=[_item(e) for e in diff.expected], cited=[_item(c) for c in diff.cited],
                           missing=[_item(m) for m in diff.missing], extra=[_item(x) for x in diff.extra],
                           per_repeat=per_repeat)


MAP_SCHEMA_VERSION = 1  # uc 1.38 map_snapshots.graph_json


def _empty_graph() -> OntologyGraph:
    level = OntologyGraphLevel(nodes=[], edges=[], truncated=False)
    return OntologyGraph(domains=level, assets=level, layout="tree", node_count=0, edge_count=0, state="cold",
                         as_of=None, root=None)


def run_map(settings: EvalSettings, run_id: str, scope: str = "run") -> RunMap | None:
    """api 1.77: the run's map as grade stored it (uc 1.38 map_snapshots), for
    ``scope`` run, or (api 1.107) estate, the estate map grade stores beside it; the route checks the estate's
    ownership first. No snapshot yet: an empty graph with status running while the run is queued or running, else
    None (404: a run graded before the map, or whose map step failed, has none). A snapshot off its schema raises
   , never a partial map. Nothing is written."""
    read = _row_then(settings, run_id, lambda: store.run_row(settings, run_id),
                     lambda: store.map_snapshot(settings, run_id, scope))
    if read is None:
        return None
    row, snapshot = read
    if snapshot is None:
        if row.get("status") in ("queued", "running"):
            return RunMap(run_id=run_id, scope=scope, status="running", graph=_empty_graph(), questions=[],
                          reason=None)
        return None
    body = json.loads(snapshot["graph_json"])
    if not isinstance(body, dict) or body.get("schema_version") != MAP_SCHEMA_VERSION:
        raise ValueError("map_snapshots.graph_json: not schema_version 1")
    return RunMap(run_id=run_id, scope=scope, status="ready",
                  graph=_named_from_expectations(settings, run_id, body.get("graph")),
                  questions=body.get("questions"), reason=body.get("reason"))


# The engine's map node IDs for the titled kinds (genie_one_eval.map.graph node_of's _ID_KINDS); the backend may not
# import the map module, so test_run_map_expected_names.py keeps this copy equal to it.
_MAP_ID_KINDS = {"agent": "genie_agent", "genie_agent": "genie_agent", "page": "page", "dashboard": "dashboard",
                 "snippet": "snippet"}


def _map_node_id(kind: Any, ref: Any) -> str | None:
    """An expected source's map node ID, by the engine's rule for a titled kind; None for any other source."""
    rest = ref.replace("`", "").strip() if isinstance(ref, str) else ""
    node_kind = _MAP_ID_KINDS.get(kind) if isinstance(kind, str) else None
    return f"{node_kind}:{rest}" if node_kind and rest else None


def _expected_names(settings: EvalSettings, run_id: str) -> dict[str, str]:
    """Each expected source's saved name (question_set 1.108), by map node ID: a question's own and each turn's."""
    names: dict[str, str] = {}
    for row in store.question_expectations(settings, run_id):
        document = expectations_of(row)
        sources = list(document.get("expected_sources") or [])
        for turn in document.get("turns") or []:
            if isinstance(turn, dict):
                sources += turn.get("expected_sources") or []
        for s in sources:
            name = s.get("name") if isinstance(s, dict) else None
            node_id = _map_node_id(s.get("kind"), s.get("ref")) if isinstance(name, str) and name.strip() else None
            if node_id is not None:
                names.setdefault(node_id, name.strip())
    return names


def _named_from_expectations(settings: EvalSettings, run_id: str, graph: Any) -> Any:
    """A map grade stored before it read the saved names: a node it left unnamed (meta.unnamed, api 1.95) that the
    benchmark names as an expected source reads by that name. With no unnamed node nothing more is read."""
    nodes = graph.get("assets", {}).get("nodes") if isinstance(graph, dict) and isinstance(graph.get("assets"), dict) else None
    unnamed = [n for n in nodes or [] if isinstance(n, dict) and isinstance(n.get("meta"), dict) and n["meta"].get("unnamed")]
    if not unnamed:
        return graph
    names = _expected_names(settings, run_id)
    for node in unnamed:
        name = names.get(node.get("id"))
        if name is not None:
            node["label"] = name
            meta = {k: v for k, v in node["meta"].items() if k != "unnamed"}
            if meta:
                node["meta"] = meta
            else:
                node.pop("meta")
    return graph


# api 1.25: a rows_match verdict that says the reference wasn't usable; nothing kept is shown then.
REFERENCE_UNUSABLE = frozenset({"reference_failed", "reference_no_access", "no_reference_sql"})


def _reference_view(question: dict, combined_rows: list[dict]) -> ReferenceView | None:
    """api 1.25: the question's reference query, and the result grade kept on its rows_match
    verdict (uc 1.21). None with no reference query; ``result`` None when nothing usable was kept,
    or the verdict says the reference wasn't usable."""
    sql = _json(question.get("expectations_json")).get("reference_sql")
    if not isinstance(sql, str) or not sql.strip():
        return None
    verdict = next((s for s in combined_rows if s["check_id"] == "rows_match"), None)
    if verdict is None or verdict.get("reason") in REFERENCE_UNUSABLE:
        return ReferenceView(sql=sql, result=None)
    return ReferenceView(sql=sql, result=_reference_result(_json(verdict.get("evidence_json")).get("reference")))


def _reference_result(kept: Any) -> ReferenceResultView | None:
    """A kept result of the wrong shape is none: the Expected box then says nothing was recorded."""
    if not isinstance(kept, dict):
        return None
    columns, rows, count = kept.get("columns"), kept.get("rows"), kept.get("row_count")
    if not (isinstance(columns, list) and columns and all(isinstance(c, str) for c in columns)
            and isinstance(rows, list) and all(isinstance(r, list) and len(r) == len(columns) for r in rows)
            and type(count) is int and count >= len(rows)):
        return None
    shown = rows[:QUERY_RESULT_ROWS]
    return ReferenceResultView(columns=columns, row_count=count, rows=shown, rows_cut=count > len(shown))


def report_path(settings: EvalSettings, run_id: str, meta: dict | None = None) -> str:
    return f"/Volumes/{settings.catalog}/{settings.schema}/raw/{run_id}/{report_file(meta or {})}"


def run_report(settings: EvalSettings, run_id: str) -> RunReport | None:
    row = store.run_row(settings, run_id)
    if row is None:
        return None
    if row["status"] not in READY_STATUSES:
        return RunReport(run_id=run_id, status=row["status"], report=None, report_ref=None)
    pub = _resolve_publication(settings, row)
    if pub.info.source == "unavailable":
        return RunReport(run_id=run_id, status=row["status"], report=None, report_ref=None)
    meta = json.loads(row["publication_meta_json"]) if pub.info.source == "published" else {}
    path = report_path(settings, run_id, meta)
    if "output_version" in meta:
        data = store.read_volume_bytes(path)
        text = data.decode() if data is not None and report_digest(data) == meta["report_sha256"] else None
    else:
        text = store.read_volume_text(path)
    if (text is not None and pub.info.source == "published"
            and not text.startswith(report_heading(run_id, pub.info.publication_id) + "\n")):
        text = None
    return RunReport(run_id=run_id, status=row["status"], report=text,
                     report_ref=path if text is not None else None)


def _published_run_key(kind: str, settings: EvalSettings, run_id: str) -> tuple | None:
    """The finished-run cache key of a run that finished and committed a publication; None for any other run (it is
    read as before, never kept). One statement: the run row."""
    row = store.run_row(settings, run_id)
    if row is None or row.get("status") not in READY_STATUSES:
        return None
    publication_id = row.get("publication_id")
    if not (isinstance(publication_id, str) and publication_id.strip()):
        return None
    return read_cache.finished_run_key(kind, settings.catalog, settings.schema, row)


def published_scorecard(settings: EvalSettings, run_id: str) -> Scorecard | None:
    """``scorecard``, kept for a published run while its publication stands (read from that publication alone)."""
    def compute() -> tuple[Scorecard | None, bool]:
        card = scorecard(settings, run_id)
        keep = card is not None and card.ready and card.publication is not None and card.publication.source == "published"
        return card, keep

    card = read_cache.finished_run_read(_published_run_key("scorecard", settings, run_id), compute)
    return card.model_copy(deep=True) if card is not None else None


def _comparable(settings: EvalSettings, run_id: str, row: dict, pub: _ResolvedPublication):
    """(measure values by id, question text by id, outcome by question id) of one run.
    A run that isn't ready has nothing evaluable, so its measure deltas are null."""
    if pub.info.source == "unavailable":
        raise CompareConflict("The recorded results for this comparison are unavailable.")
    questions = store.questions(settings, run_id)
    total = len(questions)
    scores = store.combined_scores(settings, [run_id]) if pub.info.source == "legacy" else []
    if row["status"] in READY_STATUSES:
        if pub.info.source == "published":
            measures = _published_measures(pub.measure_rows, pub.question_rows)
        else:
            measures = _measures(total, scores, store.diagnoses(settings, run_id),
                                 store.recommendations(settings, run_id))
        values = {m.id: MeasureValue(value=m.value, evaluable=m.evaluable, total=m.total)
                  for m in measures}
    else:
        values = {m_id: MeasureValue(value=None, evaluable=0, total=total)
                  for m_id, *_ in MEASURES}
    if pub.info.source == "published":
        by_pair = {(r["question_id"], r["asker_ref"]): r.get("all_checks_outcome") for r in pub.question_rows}
        outcomes = {q["question_id"]: by_pair.get((q["question_id"], _asker_ref(q.get("persona")))) or "not_evaluable"
                    for q in questions}
    else:
        by_question = _outcomes_by_run(scores).get(run_id, {})
        outcomes = {q["question_id"]: question_outcome(by_question.get(q["question_id"], []))
                    for q in questions}
    return values, {q["question_id"]: q["question"] for q in questions}, outcomes


def _run_target(row: dict, observations: list[dict]) -> RunTarget | None:
    """api 1.183: the run's target from runs.config_json.target, and once it switched, the engine's sentence with
    the repeats the API asked. None for a run that never recorded a target (before the ask phase wrote it)."""
    recorded = _json(row.get("config_json")).get("target")
    if not isinstance(recorded, dict):
        return None
    record = TargetRecord.from_doc(recorded)
    at = None
    if isinstance(record.at, dict) and isinstance(record.at.get("question_id"), str) and isinstance(record.at.get("repeat"), int):
        at = RunTargetAt(question_id=record.at["question_id"], repeat=record.at["repeat"])
    words = None
    if record.switched_to is not None:
        api_asks = sum(1 for o in observations if (o.get("observation") or {}).get("target") == API)
        words = switched_words(api_asks)
    return RunTarget(initial=MCP, switched_to=record.switched_to, at=at, reason=record.reason, words=words)


def _current_target(target: RunTarget | None) -> str:
    """The target a run asks through at the end: a run with no recorded target, or none switched, asked through MCP."""
    return (target.switched_to if target is not None and target.switched_to else MCP)


def _change(run_outcome: str | None, with_outcome: str | None) -> str:
    if run_outcome == with_outcome:
        return "unchanged"
    if (with_outcome, run_outcome) == ("fail", "pass"):
        return "flipped_to_pass"
    if (with_outcome, run_outcome) == ("pass", "fail"):
        return "flipped_to_fail"
    return "coverage_changed"


def compare(settings: EvalSettings, run_id: str, with_run_id: str) -> RunComparison | None:
    row, other = store.run_row(settings, run_id), store.run_row(settings, with_run_id)
    if row is None or other is None:
        return None
    _like_for_like(settings, row, other)
    publications = _resolve_publications_batch(settings, [row, other])
    run_values, run_text, run_outcomes = _comparable(settings, run_id, row, publications[run_id])
    with_values, with_text, with_outcomes = _comparable(settings, with_run_id, other, publications[with_run_id])
    measures = []
    for measure_id, label, *_ in MEASURES:
        a, b = run_values[measure_id], with_values[measure_id]
        # A measure's value is null exactly when it has no evaluable coverage, or isn't run.
        both = a.value is not None and b.value is not None
        measures.append(MeasureDelta(id=measure_id, label=label, run=a, with_=b,
                                     delta_pts=round((a.value - b.value) * 100, 1) if both else None))
    questions = []
    for question_id in sorted(set(run_text) | set(with_text)):
        a, b = run_outcomes.get(question_id), with_outcomes.get(question_id)
        questions.append(QuestionDelta(
            question_id=question_id, question=run_text.get(question_id) or with_text[question_id],
            run_outcome=a, with_outcome=b, change=_change(a, b)))
    run_target, with_target = _run_target(row, store.observations(settings, run_id)), _run_target(
        other, store.observations(settings, with_run_id))
    note = targets_differ_words() if _current_target(run_target) != _current_target(with_target) else None
    return RunComparison(run_id=run_id, with_run_id=with_run_id,
                         question_set_ref=row["question_set_ref"],
                         question_set_version=row.get("question_set_version"),
                         measures=measures, questions=questions,
                         targets=RunComparisonTargets(run=run_target, with_=with_target), target_note=note)
