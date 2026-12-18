"""Task 6A.4: Bounded per-turn evidence packet assembly for the Eval Advisor.

Security & performance invariants:
1. Reads strictly through Task 3's caller-authorized read model (`quoted.label`-wrapped),
   supporting BOTH real Task 3 Pydantic response models (`RunDetail`, `RunSummary`,
   `RunRecommendations`, `QuestionDetail`) and JSON-serialized dicts.
2. ZERO per-question reads for run or fix summaries; at most ONE focused question detail read
   for a question drill-down turn.
3. Carries ONLY opaque handles, closed finding codes, official counts/denominators, and
   server-bound typed UI destinations (`answer`, `sources`, `ground_truth`, `suggestion`).
4. NEVER includes raw traces, raw SQL, raw artifacts, raw judge rationales, held-out answer
   examples, or restricted/withheld items.
5. Explicitly separates `known_incomplete` from `withheld`: unknown counts stay `None` and
   NEVER become `0`.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from genie_one_eval.advisor.knowledge import resolve_compatible_guidance
from genie_one_eval.ask import persona_key
from genie_one_eval.contracts.persona import PERSONA_ID_PATTERN
from genie_one_eval.contracts.run import benchmark_parts, imported_key
from genie_one_eval.rules.review import ReviewReason
from pydantic import BaseModel

from backend.models import FixApplication, Verification
from backend.services.genie_one_eval_chat import quoted

MAX_PACKET_ITEMS = 25

_DISPUTE_CODES: frozenset[str] = frozenset({"review_expectation", "clarify_question"})
_GROUND_TRUTH_CODES: frozenset[str] = frozenset({
    "add_expectation",
    "review_expectation",
    "clarify_question",
    # Legacy dict aliases retained solely for backward-compatible test dicts
    "narrow_requirements",
    "check_expectation",
})


def _to_plain(obj: Any) -> Any:
    """Convert Pydantic BaseModel or Mapping cleanly into plain Python structures."""
    if isinstance(obj, BaseModel):
        # A model default (notably held_out=False) is not evidence supplied by a reader.
        return obj.model_dump(mode="python", exclude_unset=True)
    if isinstance(obj, Mapping):
        return {k: _to_plain(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_to_plain(v) for v in obj]
    return obj


def _as_dict(obj: Any) -> dict[str, Any]:
    plain = _to_plain(obj)
    return dict(plain) if isinstance(plain, Mapping) else {}


def _published_revision(doc: Mapping[str, Any], run_id: str) -> tuple[str, str]:
    """A pointer may survive a failed integrity check. Only accept a positive decision."""
    pub = _as_dict(doc.get("publication"))
    owner = _as_dict(doc["run"]) if "run" in doc else doc
    revision, policy = pub.get("publication_id"), pub.get("policy_version")
    if (owner.get("run_id") != run_id or pub.get("source") != "published" or pub.get("reason") is not None
            or not isinstance(revision, str) or not revision.strip()
            or not isinstance(policy, str) or not policy.strip()):
        raise ValueError("Unconfirmed review publication")
    return revision, policy


def _opt_int(value: Any) -> int | None:
    """Return int strictly (rejecting bool and None); unknown is NEVER coerced to 0."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def fingerprint(value: Any) -> str:
    """Only a digest of private run/binding identifiers may enter a reservation."""
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False, default=datetime.isoformat)
    return hashlib.sha256(encoded.encode()).hexdigest()


def question_handle(kind: str, qid: str) -> str:
    """Keep the citation within 128 characters without shortening the actual destination ID."""
    handle = f"ev:{kind}:{qid}"
    return handle if len(handle) <= 128 else f"ev:{kind}:~{fingerprint(qid)}"


def _benchmark(run: Mapping[str, Any]) -> tuple[str | None, int | None]:
    key, version = run.get("benchmark_id"), run.get("benchmark_version")
    ref = run.get("question_set_ref")
    parts = benchmark_parts(run.get("dataset_ref") or ref)
    if parts:
        if key not in (None, parts[0]) or version not in (None, parts[1]):
            raise ValueError("Conflicting benchmark")
        key, version = parts
    elif key is None and version is None and isinstance(ref, str) and ref.endswith((".yaml", ".yml")):
        # Same identity as listBenchmarks for a single imported file, never the latest authored version.
        key, version = imported_key(ref), 1
    if version is not None and (_opt_int(version) is None or version < 1):
        raise ValueError("Invalid recorded version")
    return key, version


def _run_identity(run: Mapping[str, Any]) -> dict[str, Any]:
    return {name: run.get(name) for name in (
        "scope_id", "scope_version", "question_set_ref", "question_set_version", "dataset_ref",
        "eval_identity", "eval_principal", "eval_principal_name", "repeats",
    )} | {"benchmark": _benchmark(run)}


def _one(rows: Any, name: str, value: Any) -> Mapping[str, Any]:
    hits = [r for r in rows or () if isinstance(r, Mapping)
            and type(r.get(name)) is type(value) and r[name] == value]
    if len(hits) != 1:
        raise ValueError("Missing or ambiguous selection")
    return hits[0]


def _asker_ref(persona: str | None) -> str:
    key = persona_key(persona)
    return key if key == "base" or key.startswith("persona:") else f"persona:{key}"


def _persona_ref(value: Any) -> bool:
    return (isinstance(value, str) and value.startswith("persona:") and value != "persona:base"
            and re.fullmatch(PERSONA_ID_PATTERN, value.removeprefix("persona:")) is not None)


def _visible(row: Mapping[str, Any]) -> bool:
    return not row.get("redacted") and row.get("redaction") is None


def _validate_findings(rows: Any, repeats: int | None, *, asker: str | None = None) -> None:
    """Validate the whole projection before filtering to an asker, attempt or packet size."""
    if not isinstance(rows, list) or (asker is None and not rows):
        raise ValueError("Unproven findings")
    for row in rows:
        if not isinstance(row, Mapping):
            raise TypeError("Invalid finding")
        reason = ReviewReason(**row)  # engine checks the closed code/direction and positive coordinates
        owner = reason.asker_ref
        if ((owner != "base" and not _persona_ref(owner)) or (asker is not None and owner != asker)
                or (reason.repeat is not None and (repeats is None or reason.repeat > repeats))
                or (reason.answer_passed is not None and type(reason.answer_passed) is not bool)):
            raise ValueError("Unbound finding")


def _selected_detail(
    detail: dict[str, Any], asker: str, repeat: int | None, turn: int | None, *, group: str | None,
) -> Mapping[str, Any]:
    """A conversation's attempts live on its turn, never on the top-level question."""
    if (not _visible(detail) or detail.get("access_blocked") is not None
            or _asker_ref(detail.get("persona")) != asker):
        raise ValueError("Question unavailable for this asker")
    target = detail
    if turn is not None:
        target = _one(detail.get("turns"), "turn", turn)
        if not _visible(target):
            raise ValueError("Unavailable turn")
    if repeat is not None:
        if turn is None and (detail.get("turns") or detail.get("conversation")):
            raise ValueError("Attempt needs a turn")
        obs = _one(target.get("repeats"), "repeat", repeat)
        # Task 3 scopes observations to the question's asker. ObservationView may omit
        # role metadata; ConversationTurnRepeat has none. Never override a contradiction.
        if (not _visible(obs) or obs.get("status") != "completed" or obs.get("error") is not None
                or obs.get("turn") not in (None, turn)
                or (obs.get("persona") is not None and _asker_ref(obs["persona"]) != asker)
                or (obs.get("run_as") is not None and obs["run_as"] != group)
                or obs.get("observed", True) is not True
                or (turn is None and obs.get("observed") is not True
                    and (not group or not obs.get("run_as") or not obs.get("persona")))):
            raise ValueError("Unavailable attempt")
    return target


def _reasons(
    rows: Sequence[Mapping[str, Any]], *, holdout: bool, disputed: bool,
    repeat: int | None = None, turn: int | None = None,
) -> list[dict[str, Any]]:
    result = []
    for row in rows:
        if (holdout or disputed) and row.get("direction") != "improve_benchmark":
            continue
        if repeat is not None and row.get("repeat") != repeat:
            continue
        if turn is not None and row.get("turn") != turn:
            continue
        check = row.get("check_id")
        if check is not None and (not isinstance(check, str) or not re.fullmatch(r"[\w.-]{1,100}", check)):
            raise ValueError("Invalid check")
        result.append({
            "direction": row["direction"], "code": row["code"],
            **{key: None if holdout else row.get(key) for key in ("check_id", "repeat", "turn", "answer_passed")},
        })
    return result


def _answer_counts(run: Mapping[str, Any]) -> tuple[int | None, int | None, int | None]:
    """Read right, evaluable and total from one answer cohort, never the all-check counters."""
    headline = run.get("headline")
    if headline is None and run.get("benchmark_version") is not None:
        # A generated benchmark's missing by-level headline cannot be replaced by the blend.
        return None, None, None
    measure = headline if headline is not None else run.get("answer_accuracy")
    if not isinstance(measure, Mapping):
        total = _opt_int(run.get("questions_total", run.get("total_questions")))
        # Older flat packets already carried answer counts. An explicit null measure wins.
        if "answer_accuracy" in run or "headline" in run:
            return None, None, total
        measure = {"right": run.get("correct"), "evaluable": run.get("evaluable"), "total": total}

    total = _opt_int(measure.get("total"))
    evaluable = _opt_int(measure.get("evaluable"))
    if total is not None and total < 0:
        return None, None, None
    if evaluable is None or evaluable < 0 or (total is not None and evaluable > total):
        return None, None, total
    if not evaluable:
        return None, 0, total
    right = _opt_int(measure.get("right"))
    if "value" in measure:
        value = measure["value"]
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value <= 1:
            return None, evaluable, total
        # MeasureValue has no numerator. Only accept an exact round trip, never a rounded estimate.
        if headline is None:
            right = round(value * evaluable)
        if right is None or right / evaluable != value:
            return None, evaluable, total
    if right is not None and not 0 <= right <= evaluable:
        right = None
    return right, evaluable, total


def _extract_recommendations(recs_doc: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Only authorized proposals in the displayed run's groups, never another run's comparison."""
    out: list[dict[str, Any]] = []
    seen: set[str] = set()

    def _add(rec: Any) -> None:
        rid = rec["recommendation_id"]
        if (not re.fullmatch("[0-9a-f]{64}", rid) or rid in seen or rec["run_id"] != recs_doc["run_id"]
                or not _visible(rec)):
            raise ValueError("Unconfirmed proposal")
        members = rec["expected_effect"]["question_ids"]
        evidence = rec["evidence"]["question_ids"]
        if (not isinstance(members, list) or not members or not isinstance(evidence, list)
                or not all(isinstance(q, str) and q.strip() for q in members)
                or set(members) != set(evidence) or len(set(members)) != len(members)):
            raise ValueError("Unconfirmed proposal members")
        seen.add(rid)
        out.append(dict(rec))

    # Real Task 3 shape: groups -> levers -> recommendations
    for grp in recs_doc["groups"]:
        if not isinstance(grp, Mapping) or not _visible(grp) or not isinstance(grp.get("levers"), list):
            raise ValueError("Unknown proposal group")
        for lv in grp["levers"]:
            if not isinstance(lv, Mapping) or not _visible(lv) or not isinstance(lv.get("recommendations"), list):
                raise ValueError("Unknown proposal lever")
            for rec in lv["recommendations"]:
                if (lv["lever"] != rec["lever"] or grp["owner_role"] != rec["owner_role"]
                        or grp["owner_ref"] != rec["owner_ref"]):
                    raise ValueError("Unrelated proposal")
                _add(rec)

    return out


def _asker_findings(rows: Any, asker: str) -> list[Mapping[str, Any]]:
    """Filter before deriving disputes. Only offline projections can omit the asker."""
    if isinstance(rows, Mapping):  # legacy offline {"reasons": [...]}
        rows = rows.get("reasons")
    if not isinstance(rows, list):
        return []
    return [
        row for row in rows if isinstance(row, Mapping)
        and (row.get("asker_ref") == asker or (row.get("asker_ref") is None and asker == "base"))
    ]


@dataclass(frozen=True)
class EvidenceEntry:
    handle: str
    kind: str  # run | question | review | fix
    label: str
    facts: dict[str, Any]
    destinations: tuple[dict[str, Any], ...]
    is_holdout: bool = False
    is_disputed: bool = False
    # Server-rendered wording only (a question's visible text; a fix's action, target and category), from the same
    # caller-authorized read. Never sent to the Agent: the prompt is built from `facts`.
    display: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class AdvisorEvidencePacket:
    """Bounded, server-authorized evidence packet for one Advisor turn."""

    run_id: str
    publication_id: str | None
    policy_version: str
    asker: str
    restricted_present: bool
    known_incomplete_count: int | None
    review_state: str  # unavailable | clean_confirmed | needs_review | partial | incomplete
    evaluable_count: int | None
    correct_count: int | None
    total_questions: int | None
    # Server-only displayed order. The headline can exclude clean or non-headline members.
    question_order: tuple[str, ...] = ()
    review_question_count: int | None = None
    fix_count: int | None = None
    clean_confirmed: bool = False
    focus_question_id: str | None = None
    focus_recommendation_id: str | None = None
    selection: dict[str, Any] = field(default_factory=dict)
    identity_digest: str = ""
    binding_digest: str = ""
    entries: dict[str, EvidenceEntry] = field(default_factory=dict)
    compatible_guides: dict[str, dict[str, Any]] = field(default_factory=dict)
    guidance_available: bool = False
    guidance_unavailable_reason: str | None = None
    # Count of underlying reads for test assertions (0 per-question reads for summaries, <=1 for drill-down)
    question_detail_reads: int = 0
    # Quoted prompt payload safe to send to Advisor Agent
    prompt_payload: dict[str, Any] = field(default_factory=dict)

    @property
    def authorized_handles(self) -> set[str]:
        return set(self.entries.keys())


def _safe_review_destinations(
    item: Mapping[str, Any], *, question_label: str, question_level: Sequence[Mapping[str, Any]] = (),
) -> tuple[dict[str, Any], ...]:
    """Build server-bound typed UI destinations strictly from closed ReviewReason codes."""
    qid = str(item.get("question_id") or "")
    if not qid:
        return ()
    reasons = item.get("reasons") or []
    # The UI defaults a missing attempt to one. Never collapse multiple different
    # finding coordinates into that default, or splice a turn from a different row.
    coordinates = {(r.get("repeat"), r.get("turn")) for r in reasons}
    if len(coordinates) > 1:
        return ()
    repeat, turn = next(iter(coordinates), (item.get("repeat"), item.get("turn")))
    # A question-wide finding can select a panel, never an attempt or turn.
    codes = {r["code"] for r in (*reasons, *question_level)}
    links = []
    if codes & _GROUND_TRUTH_CODES:
        links.append(("ground_truth", "Review ground truth"))
    if "compare_sources" in codes:
        links.append(("sources", "Review sources"))
    links.append(("answer", "Compare answer"))
    return tuple({
        "kind": kind, "label": f"{label} for {question_label}", "question_id": qid,
        "recommendation_id": None, "repeat_num": repeat, "turn_num": turn,
    } for kind, label in links)


def _normalize_review_state(
    review: Mapping[str, Any] | None,
    *,
    clean_confirmed: bool,
    review_question_count: int | None,
    items_present: bool,
) -> str:
    if review is None:
        return "unavailable"
    raw = str(review.get("state") or "unavailable")
    if raw == "unavailable":
        return "unavailable"
    if clean_confirmed and raw in ("complete", "clean_confirmed"):
        return "clean_confirmed"
    if raw == "partial":
        return "partial"
    if raw in ("complete", "needs_review"):
        if (review_question_count is not None and review_question_count > 0) or items_present:
            return "needs_review"
        return "incomplete"
    if raw == "incomplete":
        return "incomplete"
    return "unavailable"


def _verified_pair(
    run: Mapping[str, Any], revision: tuple[str, str], rec: Mapping[str, Any], retest_id: str,
    read_run_summary: Callable[[str], Any],
) -> dict[str, Any]:
    verification = Verification.model_validate(rec.get("verification"))
    applied = FixApplication.model_validate(rec.get("applied"))
    if (applied.before_run_id != run["run_id"] or verification.before_run_id != run["run_id"]
            or verification.retest_run_id != retest_id
            or verification.result != rec["fix_state"] or retest_id == run["run_id"]
            or run.get("eval_identity") != "group" or not run.get("eval_principal")
            or not run.get("question_set_version") or run.get("retest_of")):
        raise ValueError("Unbound verification")
    doc = _as_dict(read_run_summary(retest_id))
    publication, after_policy = _published_revision(doc, retest_id)
    after = doc["run"]
    members = after.get("retest_of")
    started = after["started_at"]
    if isinstance(started, str):
        started = datetime.fromisoformat(started)
    if (publication == revision[0] or revision[1] != after_policy or _run_identity(run) != _run_identity(after)
            or not applied.applied_at < started <= verification.verified_at
            or not _visible(after) or after.get("restricted_member_present")
            or (doc.get("benchmark_version") is not None and doc["benchmark_version"] != _benchmark(after)[1])
            or after.get("status") != "succeeded" or after.get("retest_before_run_id") != run["run_id"]
            or not isinstance(members, list) or members.count(rec["recommendation_id"]) != 1
            or not _visible(doc) or doc.get("restricted_member_present") or after.get("questions_total") is None
            or not all(_visible(q) for q in doc["questions"])):
        raise ValueError("Unconfirmed retest")
    for qid in rec["expected_effect"]["question_ids"]:
        _one(doc["questions"], "question_id", qid)
    return {
        "publication_id": publication,
        **verification.model_dump(include={"before_run_id", "retest_run_id", "result", "improved",
                                           "regressed", "changed", "must_never_break"}),
    }


def build_review_context(
    *,
    run_id: str,
    asker: str,
    focus_question_id: str | None,
    focus_recommendation_id: str | None,
    read_run_summary: Callable[[str], Any],
    read_recommendations_with_review: Callable[..., Any],
    read_question_detail: Callable[[str, str], Any] | None,
    guide_manifest: Mapping[str, Any] | None,
    viewer_has_volume_access: bool = True,
    publication_id: str | None = None,
    benchmark_id: str | None = None,
    benchmark_version: int | None = None,
    focus_repeat_num: int | None = None,
    focus_turn_num: int | None = None,
    focus_retest_run_id: str | None = None,
) -> AdvisorEvidencePacket:
    """Assemble the bounded, caller-authorized evidence packet for one Advisor turn."""
    selection = {
        "publication_id": publication_id, "benchmark_id": benchmark_id, "benchmark_version": benchmark_version,
        "focus_question_id": focus_question_id, "focus_recommendation_id": focus_recommendation_id,
        "focus_repeat_num": focus_repeat_num, "focus_turn_num": focus_turn_num, "focus_retest_run_id": focus_retest_run_id,
    }
    client_pinned = publication_id is not None
    attempt = focus_repeat_num is not None or focus_turn_num is not None
    if (any(type(n) is not int or n < 1 for n in (benchmark_version, focus_repeat_num, focus_turn_num) if n is not None)
            or (attempt and not focus_question_id)
            or (focus_retest_run_id and not focus_recommendation_id)
            or (not client_pinned and (focus_retest_run_id or benchmark_id or benchmark_version))
            or (focus_question_id and read_question_detail is None)):
        raise ValueError("Unbound selection")
    raw_summary = _as_dict(read_run_summary(run_id))
    # Support BOTH RunDetail (`{"run": RunSummary, "publication": ...}`) and RunSummary / flat dict
    run_obj = _as_dict(raw_summary.get("run")) if isinstance(raw_summary.get("run"), Mapping) else raw_summary
    revision = _published_revision(raw_summary, run_id)
    key, version = _benchmark(run_obj)
    if ((client_pinned and publication_id != revision[0]) or (benchmark_id is not None and key != benchmark_id)
            or (benchmark_version is not None and version != benchmark_version)
            or (raw_summary.get("benchmark_version") is not None and raw_summary["benchmark_version"] != version)
            or not _visible(raw_summary) or not _visible(run_obj)
            or run_obj.get("status", "succeeded") not in ("succeeded", "partial")):
        raise ValueError("Displayed result unavailable")
    identity = _run_identity(run_obj)
    principal = run_obj.get("eval_principal")
    # Only a server-bound packet receives the identity digest required by _authorized_packet.
    # The optional client pin is a freshness assertion, never a switch for validation.
    bound = run_obj.get("eval_identity") == "group" and isinstance(principal, str) and bool(principal.strip())
    repeats = _opt_int(run_obj.get("repeats"))
    if (client_pinned or attempt) and not bound:
        raise ValueError("Unknown run group")
    if bound and (not run_obj.get("status") or (focus_question_id and focus_recommendation_id)):
        raise ValueError("Unbound selection")
    if focus_repeat_num is not None and (repeats is None or focus_repeat_num > repeats):
        raise ValueError("Invalid repeat")
    if asker != "base":
        if not client_pinned or not focus_question_id or focus_recommendation_id or not _persona_ref(asker):
            raise ValueError("Unsupported asker")
        persona = _one(run_obj.get("personas"), "persona_id", asker.removeprefix("persona:"))
        if (persona.get("status") != "ok" or not persona.get("role_group")
                or persona.get("cant_tell") or persona.get("access_reason")):
            raise ValueError("Unconfirmed asker")
        identity["asking_group"] = persona["role_group"]
    recs_doc = _as_dict(
        read_recommendations_with_review(run_id, verification_run_id=focus_retest_run_id)
        if focus_retest_run_id else read_recommendations_with_review(run_id)
    )
    if _published_revision(recs_doc, run_id) != revision:
        raise ValueError("Review readers disagree on publication")
    publication_id, policy_version = revision

    review = _as_dict(recs_doc.get("review")) if isinstance(recs_doc.get("review"), Mapping) else None

    # Detect restricted/withheld members fail-closed (never fabricate counts from partial visibility!)
    summary_has_null_total = (
        ("questions_total" in run_obj and run_obj.get("questions_total") is None)
        or ("total_questions" in run_obj and run_obj.get("total_questions") is None)
    )
    # A summary without question rows cannot distinguish unavailable grading
    # from an entirely withheld review. Never carry its totals into the prompt.
    review_visibility_unknown = (
        review is None
        or review.get("state") not in ("complete", "clean_confirmed", "needs_review", "partial", "incomplete")
        or _opt_int(review.get("question_count")) is None
        or _opt_int(review.get("incomplete_count")) is None
    )
    restricted_present = bool(
        raw_summary.get("restricted_member_present")
        or run_obj.get("restricted_member_present")
        or (review.get("restricted_present") if review else False)
        or any(
            isinstance(q, Mapping) and (q.get("redacted") or q.get("redaction") is not None)
            for q in raw_summary.get("questions") or ()
        )
        or (_opt_int(raw_summary.get("redacted_count")) or 0) > 0
        or (_opt_int(run_obj.get("redacted_count")) or 0) > 0
        or summary_has_null_total
        or review_visibility_unknown
    )

    if (not _visible(recs_doc) or (review and review.get("derived_legacy"))
            or (bound and (restricted_present or not review or recs_doc.get("status") != run_obj["status"]))):
        raise ValueError("Authorization unavailable")
    clean_confirmed = review is not None and review.get("clean_confirmed") is True
    if restricted_present:
        clean_confirmed = False
        evaluable_count: int | None = None
        correct_count: int | None = None
        total_questions: int | None = None
        known_incomplete_count: int | None = None
        review_question_count: int | None = None
    else:
        correct_count, evaluable_count, total_questions = _answer_counts(run_obj)
        known_incomplete_count = _opt_int(review.get("incomplete_count")) if review is not None else None
        review_question_count = _opt_int(review.get("question_count")) if review is not None else None

    raw_review_items = list(review.get("items") or ()) if review is not None else []
    # Task 3 flags holdouts on the queue as a whole, not on ReviewItem or QuestionResult.
    # A mixed or unknown queue can support aggregates, but cannot identify safe examples.
    summary_examples = review is not None and (
        review.get("holdout_present") is False or (not bound and "holdout_present" not in review)
    )
    question_numbers: dict[str, int] = {}
    if bound:
        if (not review or not isinstance(review.get("items"), list)
                or review_question_count != len(raw_review_items)
                or (clean_confirmed and (raw_review_items or known_incomplete_count or not summary_examples))):
            raise ValueError("Unconfirmed review counts")
        questions = raw_summary.get("questions")
        if not isinstance(questions, list) or not questions:
            raise ValueError("Missing review membership")
        visible = {q["question_id"] for q in questions if _visible(q)}
        queued = {item["question_id"] for item in raw_review_items if _visible(item)}
        if (len(visible) != len(questions) or len(queued) != len(raw_review_items)
                or not queued <= visible or (focus_question_id and focus_question_id not in visible)):
            raise ValueError("Unconfirmed review membership")
        # Use the displayed run order, not the subset in the queue or a model-supplied label.
        # Neither question text nor a private benchmark title belongs in the transcript.
        question_numbers = {q["question_id"]: i for i, q in enumerate(questions, 1)}
        for item in raw_review_items:
            _validate_findings(item.get("reasons"), repeats)
    if asker != "base":
        # Task 3's headline is base-only, and queue counts combine all askers.
        correct_count = evaluable_count = total_questions = review_question_count = known_incomplete_count = None
        clean_confirmed = False
    review_state = _normalize_review_state(
        review,
        clean_confirmed=clean_confirmed,
        review_question_count=review_question_count,
        items_present=bool(raw_review_items),
    )

    # Extract real eligible Genie recommendations from Task 3 `groups[].levers[].recommendations`
    fixes_ready = (asker == "base" and recs_doc.get("ready") is True and isinstance(recs_doc.get("groups"), list)
                   and review_state != "unavailable" and not restricted_present)
    all_recs = _extract_recommendations(recs_doc) if fixes_ready else []
    eligible_recs = [
        rec
        for rec in all_recs
        if str(rec.get("lever") or "") != "benchmark_fix" and not bool(rec.get("is_disputed"))
    ]
    if bound:
        disputed = {item["question_id"] for item in raw_review_items
                    if any(r["code"] in _DISPUTE_CODES for r in item["reasons"])}
        for rec in eligible_recs:
            members = set(rec["expected_effect"]["question_ids"])
            if not members <= visible or members & disputed or rec.get("held_out") or rec.get("is_holdout"):
                raise ValueError("Ineligible fix")
    fix_count = len(eligible_recs) if fixes_ready else None
    if not summary_examples:
        eligible_recs = []
    if focus_recommendation_id:
        selected = _one(eligible_recs, "recommendation_id", focus_recommendation_id)
        if focus_question_id and focus_question_id not in selected["expected_effect"]["question_ids"]:
            raise ValueError("Unrelated fix")
        if bound:
            eligible_recs = [selected]
    elif focus_question_id and bound:
        eligible_recs = []
    if not fixes_ready:
        clean_confirmed = False
        if review_state == "clean_confirmed":
            review_state = "unavailable"

    entries: dict[str, EvidenceEntry] = {}

    # 1. Run-level summary handle
    run_handle = f"ev:run:{run_id}"
    entries[run_handle] = EvidenceEntry(
        handle=run_handle,
        kind="run",
        label="Run summary",
        facts={
            "run_id": run_id,
            "publication_id": publication_id,
            "policy_version": policy_version,
            "benchmark_id": key,
            "benchmark_version": version,
            "asker": asker,
            "review_state": review_state,
            "clean_confirmed": clean_confirmed,
            "review_question_count": review_question_count,
            "known_incomplete_count": known_incomplete_count,
            "restricted_present": restricted_present,
            "evaluable": evaluable_count,
            "correct": correct_count,
            "total_questions": total_questions,
            "fix_count": fix_count,
        },
        destinations=(),
    )

    # 2. Authorized review items (bounded, ZERO per-question reads!)
    review_items_for_prompt: list[dict[str, Any]] = []
    for item in raw_review_items[:MAX_PACKET_ITEMS]:
        if not summary_examples or (bound and (focus_question_id or focus_recommendation_id)):
            # The merged queue is not an attempt/turn verdict. Use only the selected detail below.
            break
        if not isinstance(item, Mapping):
            continue
        qid = str(item.get("question_id") or "")
        if not _visible(item) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", qid):
            raise ValueError("Invalid review member")
        raw_item_reasons = _asker_findings(item.get("reasons"), asker)
        is_holdout = bool(item.get("held_out") or item.get("is_holdout"))
        is_disputed = bool(
            item.get("is_disputed", False)
            or any(str(r.get("code") or "") in _DISPUTE_CODES for r in raw_item_reasons)
        )
        raw_reasons = _reasons(raw_item_reasons, holdout=is_holdout, disputed=is_disputed)
        if not raw_reasons:
            continue
        handle = question_handle("review", qid)
        number = question_numbers.get(qid)
        label = f"Question {number}" if number else "this question"
        dests = () if is_holdout else _safe_review_destinations(
            {"question_id": qid, "reasons": raw_reasons}, question_label=label,
        )
        entry_facts = {
            "question_id": qid,
            "primary": ("improve_benchmark" if any(r["direction"] == "improve_benchmark" for r in raw_reasons)
                        else "investigate"),
            "reasons": raw_reasons,
            "is_holdout": is_holdout,
            "is_disputed": is_disputed,
        }
        text = item.get("question_label")
        entries[handle] = EvidenceEntry(
            handle=handle,
            kind="review",
            label=label,
            facts=entry_facts,
            destinations=dests,
            is_holdout=is_holdout,
            is_disputed=is_disputed,
            display=({"question_text": text.strip()} if isinstance(text, str) and text.strip() and not is_holdout else {}),
        )
        review_items_for_prompt.append({"handle": handle, "question_number": number, **entry_facts})

    # 3. Authorized visible recommendations (bounded, ZERO raw artifacts/SQL/owner emails!)
    fixes_for_prompt: list[dict[str, Any]] = []
    for rec in eligible_recs[:MAX_PACKET_ITEMS]:
        rec_id = str(rec.get("recommendation_id") or "")
        # Bind content as well as the ID without carrying it into the prompt or history.
        proof = {name: rec.get(name) for name in (
            "action", "target_ref", "owner_ref", "proposed_content", "expected_effect", "evidence", "prerequisites",
            "applied",
        )}
        if focus_retest_run_id:
            proof["verification"] = rec["verification"]
        identity[rec_id] = fingerprint(proof)
        handle = f"ev:fix:{rec_id}"
        dest = (
            {
                "kind": "suggestion",
                "label": f"Open suggested fix {rec_id[:8]}",
                "question_id": None,
                "recommendation_id": rec_id,
                "repeat_num": None,
                "turn_num": None,
            },
        )
        ver_summary = (_verified_pair(run_obj, revision, rec, focus_retest_run_id, read_run_summary)
                       if focus_retest_run_id else None)
        exp_eff = _as_dict(rec.get("expected_effect"))
        fix_state = rec.get("fix_state")
        if ver_summary is None and fix_state != "proposed" and (
                fix_state != "applied" or _as_dict(rec.get("applied")).get("before_run_id") != run_id):
            fix_state = "unavailable"
        if not all(isinstance(rec.get(k), str) and re.fullmatch(r"[\w.-]{1,100}", rec[k])
                   for k in ("lever", "category", "owner_role", "confidence", "reach")):
            raise ValueError("Invalid proposal codes")
        fix_facts = {
            "recommendation_id": rec_id,
            "lever": str(rec.get("lever") or ""),
            "category": str(rec.get("category") or ""),
            "owner_role": str(rec.get("owner_role") or ""),
            "confidence": str(rec.get("confidence") or ""),
            "reach": str(rec.get("reach") or ""),
            "outcome_status": fix_state,
            "question_ids": [str(q) for q in (exp_eff.get("question_ids") or ()) if q],
            "has_retest": ver_summary is not None,
            "verification": ver_summary,
        }
        entries[handle] = EvidenceEntry(
            handle=handle,
            kind="fix",
            label=f"Saved fix proposal {rec_id[:8]}",
            facts=fix_facts,
            destinations=dest,
            display={k: rec[k] for k in ("action", "target_ref") if isinstance(rec.get(k), str) and rec[k]},
        )
        fixes_for_prompt.append({"handle": handle, **fix_facts})

    # 4. At most ONE focused question detail read when drilling into a single question
    detail_reads = 0
    focused_prompt_item: dict[str, Any] | None = None
    if focus_question_id and read_question_detail is not None:
        detail_reads = 1
        raw_detail = read_question_detail(run_id, focus_question_id)
        detail = _as_dict(raw_detail) if raw_detail is not None else None
        if not detail or detail.get("question_id") != focus_question_id or _published_revision(detail, run_id) != revision:
            raise ValueError("Unconfirmed focused question")
        if bound:
            if "persona" not in detail or detail.get("held_out") is not False or detail.get("is_holdout"):
                raise ValueError("Unproven question")
            _validate_findings(detail.get("review_findings"), repeats, asker=asker)
        group = identity.get("asking_group", identity["eval_principal_name"])
        target = _selected_detail(detail, asker, focus_repeat_num, focus_turn_num, group=group)
        is_holdout = bool(detail.get("held_out") or detail.get("is_holdout"))
        raw_q_reasons = _asker_findings(detail.get("review_findings"), asker)
        is_disputed = bool(
            detail.get("is_disputed") or detail.get("review_step") in _DISPUTE_CODES
            or any(r.get("code") in _DISPUTE_CODES for r in raw_q_reasons)
        )
        handle = question_handle("question", focus_question_id)
        q_reasons = _reasons(raw_q_reasons, holdout=is_holdout, disputed=is_disputed,
                             repeat=focus_repeat_num, turn=focus_turn_num)
        # Only the same authorized detail can supply context for this selection.
        # A finding bound to any repeat or turn is not a question-wide finding.
        question_level = _reasons(
            [r for r in raw_q_reasons if r.get("repeat") is None and r.get("turn") is None],
            holdout=is_holdout, disputed=is_disputed,
        ) if attempt else []
        coordinates = {"question_id": focus_question_id, "repeat": focus_repeat_num, "turn": focus_turn_num}
        number = question_numbers.get(focus_question_id)
        label = f"Question {number}" if number else "this question"
        q_dests = () if is_holdout else _safe_review_destinations(
            {**coordinates, "reasons": q_reasons}, question_label=label, question_level=question_level,
        )
        if bound and q_dests:
            link = q_dests[0]
            if (link["repeat_num"], link["turn_num"]) != (focus_repeat_num, focus_turn_num):
                _selected_detail(detail, asker, link["repeat_num"], link["turn_num"], group=group)
        gt = _as_dict(target.get("ground_truth"))
        # Null is an official non-verdict. The combined verdict never grades one repeat or turn.
        ans_verdict = detail.get("answer_outcome", None if bound else detail.get("answer_verdict"))
        q_facts = {
            **coordinates,
            "answer_verdict": None if is_holdout or attempt else ans_verdict,
            "has_expected_answer": bool((gt.get("expected_answer") or "").strip()) if gt and not is_holdout else None,
            "has_expected_facts": bool(gt.get("expected_facts")) if gt and not is_holdout else None,
            "is_holdout": is_holdout,
            "is_disputed": is_disputed,
            "review_reasons": q_reasons,
            **({"question_level_reasons": question_level} if question_level else {}),
            "recommendation_ids": [r for r in detail.get("recommendation_ids") or () if f"ev:fix:{r}" in entries],
        }
        # The question's own text stays out of replies (it's the benchmark's prompt); only the review queue's visible
        # question_label names a question.
        entries[handle] = EvidenceEntry(
            handle=handle,
            kind="question",
            label=label,
            facts=q_facts,
            destinations=q_dests,
            is_holdout=is_holdout,
            is_disputed=is_disputed,
        )
        focused_prompt_item = {"handle": handle, "question_number": number, **q_facts}

    # 5. Compatible guide sections (enforces policy_version + volume access!)
    guidance = resolve_compatible_guidance(
        guide_manifest,
        run_policy_version=policy_version,
        viewer_has_volume_access=viewer_has_volume_access,
    )

    raw_prompt = {
        "run": {"handle": run_handle, **entries[run_handle].facts},
        "review_items": review_items_for_prompt,
        "fixes": fixes_for_prompt,
        "focused_question": focused_prompt_item,
        "focus_recommendation_handle": (
            f"ev:fix:{focus_recommendation_id}"
            if focus_recommendation_id and f"ev:fix:{focus_recommendation_id}" in entries
            else None
        ),
        "guidance_available": guidance["available"],
        "allowed_guide_sections": sorted(guidance["sections"].keys()),
    }
    # Wrap untrusted labels cleanly via quoted.label
    safe_prompt = quoted.label(raw_prompt, ("run.asker",))

    return AdvisorEvidencePacket(
        run_id=run_id,
        publication_id=publication_id,
        policy_version=policy_version,
        asker=asker,
        restricted_present=restricted_present,
        known_incomplete_count=known_incomplete_count,
        review_state=review_state,
        evaluable_count=evaluable_count,
        correct_count=correct_count,
        total_questions=total_questions,
        question_order=tuple(question_numbers),
        review_question_count=review_question_count,
        fix_count=fix_count,
        clean_confirmed=clean_confirmed,
        focus_question_id=focus_question_id,
        focus_recommendation_id=focus_recommendation_id,
        selection=selection,
        # Older projections can still be inspected offline. They cannot authorize an Advisor turn.
        identity_digest=fingerprint(identity) if bound else "",
        entries=entries,
        compatible_guides=guidance["sections"],
        guidance_available=bool(guidance["available"]),
        guidance_unavailable_reason=guidance.get("reason"),
        question_detail_reads=detail_reads,
        prompt_payload=safe_prompt,
    )
