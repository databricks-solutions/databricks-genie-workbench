"""Row match and headline values, the exact tier of the grading cascade.

Genie One's result for each query item is compared with the question's reference
query, run on the warehouse as the app service principal. Column names are
ignored; cells are normalized by the reference column's type and scale; rows are
a multiset unless the question is order-sensitive.

``headline_values`` extracts the answer's headline figures for consistency and
evidence; ``parse_numbers`` is shared with the facts check.
"""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass, field
from decimal import Decimal

from genie_one_eval import sqlcheck
from genie_one_eval.contracts.observation import HANDOFF_NO_ACCESS as OBS_HANDOFF_NO_ACCESS
from genie_one_eval.contracts.observation import RESULT_SET_INCOMPLETE as OBS_RESULT_SET_INCOMPLETE
from genie_one_eval.contracts.observation import (
    HANDOFF_NO_STEP,
    Observation,
    QueryResult,
    errored_reason,
    handoff_unreadable,
    shown_complete,
)
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.checkable import (
    CURRENCY_WORDS as CURRENCY_WORDS,
    MAGNITUDES as MAGNITUDES,
    NUMBER as NUMBER,
    ParsedNumber as ParsedNumber,
    parse_numbers,
)
from genie_one_eval.contracts.rows import ValueOverflow, normalize_cell, normalize_rows, reference_spec, rows_hash
from genie_one_eval.contracts.score import Score
from genie_one_eval.rules.access_blocked import any_access_denied
from genie_one_eval.scorers.reference import IDENTITY

CHECK_ID = "rows_match"
GRADER_REF = "exact.rows_match@1"
REFERENCE_KEPT_ROWS = 50  # uc 1.21: the reference rows the rows_match verdict keeps (api 1.24)


@dataclass
class ReferenceResult:
    """The reference query's result, or the error it failed with."""

    columns: list[dict] = field(default_factory=list)  # {name, type_text}
    rows: list[list] = field(default_factory=list)
    error: str | None = None
    no_access: bool = False  # a permission or not-found failure
    object: str | None = None  # then the object it can't read, as the reference SQL names it


def is_read_only(sql: str) -> bool:
    """Exactly one complete SELECT, WITH or VALUES statement with no write keyword outside
    literals and comments (rule 8). Literals and comments are tokenized in one
    pass, so neither can hide a second statement."""
    return sqlcheck.is_read_only(sql)


# diagnosis 1.16: question expect -> rows_match's reason; the row check never grades these
NOT_ROW_CHECKED: dict[str, str] = {"clarify": "expect_clarify", "no_data": "expect_no_data"}


def _score(obs: Observation, outcome: str, reason: str | None = None, **evidence) -> Score:
    return Score(
        run_id=obs.run_id,
        question_id=obs.question_id,
        repeat=obs.repeat,
        check_id=CHECK_ID,
        outcome=outcome,
        reason=reason,
        grader_ref=GRADER_REF,
        evidence=evidence,
    )


def compare(result: QueryResult, reference: ReferenceResult, order_sensitive: bool) -> tuple[bool, str | None, dict]:
    """(equal, fail reason, evidence) for one Genie One result against the reference."""
    ref_cols = reference.columns
    if len(result.columns) != len(ref_cols):
        return False, "column_count", {"columns": len(result.columns), "reference_columns": len(ref_cols)}
    if result.row_count != len(reference.rows):
        return False, "row_count", {"row_count": result.row_count, "reference_row_count": len(reference.rows)}
    # One normalization for both paths: the reference's column types and scales.
    spec = reference_spec(ref_cols, reference.rows)
    scales = [s["scale"] for s in spec]
    if result.row_count > len(result.rows_sample):
        # Only a sample came back: compare hashes of all rows. The ask phase
        # hashed Genie One's rows with this same spec; a result hashed without one (no reference at
        # ask time) is compared with the reference hashed the default way.
        if rows_hash(ref_cols, reference.rows, order_sensitive=order_sensitive, spec=spec) == result.rows_hash:
            return True, None, {"compared": "hash"}
        if rows_hash(ref_cols, reference.rows, order_sensitive=order_sensitive) == result.rows_hash:
            return True, None, {"compared": "hash", "normalization": "default"}
        return False, "rows_differ", {"compared": "hash", **_first_difference(result.rows_sample, reference, ref_cols, scales)}
    got = normalize_rows(ref_cols, result.rows_sample, scales)
    want = normalize_rows(ref_cols, reference.rows, scales)
    equal = got == want if order_sensitive else Counter(got) == Counter(want)
    if equal:
        return True, None, {"compared": "rows"}
    return False, "rows_differ", {"compared": "rows", **_first_difference(result.rows_sample, reference, ref_cols, scales)}


def needs_rehash(result: QueryResult, reference: ReferenceResult | None, order_sensitive: bool) -> bool:
    """Whether a sampled result must be re-hashed with the reference's spec to be judged.

    Its hash covers rows the observation doesn't keep. When it matches neither way of hashing
    the reference, the ask may have hashed without the spec (the reference failed then), so
    only the full rows, hashed with the spec, can tell a real difference from rounding.
    """
    if reference is None or reference.error is not None or result.row_count <= len(result.rows_sample):
        return False
    ref_cols = reference.columns
    if len(result.columns) != len(ref_cols) or result.row_count != len(reference.rows):
        return False  # shape decides the verdict on its own
    spec = reference_spec(ref_cols, reference.rows)
    try:
        return result.rows_hash not in (
            rows_hash(ref_cols, reference.rows, order_sensitive=order_sensitive, spec=spec),
            rows_hash(ref_cols, reference.rows, order_sensitive=order_sensitive),
        )
    except ValueOverflow:  # the reference can't be hashed at its scale: match_item grades the item value_overflow
        return False


def _first_difference(sample, reference: ReferenceResult, ref_cols, scales=None) -> dict:
    got = normalize_rows(ref_cols, sample, scales)
    want = normalize_rows(ref_cols, reference.rows[: len(sample)], scales)
    for i, (g, w) in enumerate(zip(got, want)):
        if g != w:
            return {"first_difference": {"index": i, "row": sample[i], "reference_row": reference.rows[i]}}
    return {}


# --- projection match ----------------------------------------------------------------

MAX_EXPANSIONS = 10_000  # search steps (one column tried at one position) per item before it gives up


def _identity(n: int) -> list[dict]:
    return [{"reference": j, "answer": j} for j in range(n)]


def _find_projection(result: QueryResult, reference: ReferenceResult, order_sensitive: bool):
    """(mapping, unmatched): one reference column -> distinct answer column assignment whose
    projected rows equal the reference rows, normalized by the reference's types and scales.
    The mapping is per item, so rows stay aligned. ``unmatched`` is the first reference column
    no answer column matches on its own, or None when only the joint rows fail. Raises
    OverflowError when the search passes MAX_EXPANSIONS steps."""
    ref_cols, sample = reference.columns, result.rows_sample
    spec = reference_spec(ref_cols, reference.rows)
    want = normalize_rows(ref_cols, reference.rows, [s["scale"] for s in spec])
    same = (lambda a, b: a == b) if order_sensitive else (lambda a, b: Counter(a) == Counter(b))
    cache: dict[tuple[int, int], list] = {}

    def answer_col(k: int, j: int) -> list:
        if (k, j) not in cache:
            cache[(k, j)] = [
                normalize_cell(row[k] if k < len(row) else None, spec[j]["type_text"], spec[j]["scale"]) for row in sample
            ]
        return cache[(k, j)]

    candidates = []
    for j in range(len(ref_cols)):
        column = [r[j] for r in want]
        ks = [k for k in range(len(result.columns)) if same(answer_col(k, j), column)]
        if not ks:
            return None, j
        candidates.append(ks)

    if not _has_injective_assignment(candidates):
        return None, None  # some reference columns compete for too few answer columns

    expansions = 0
    chosen: list[int] = []

    def prefix_holds() -> bool:
        # The rows projected onto the columns chosen so far must already equal the reference's
        # first len(chosen) columns, so a dead end is dropped at the column that breaks it.
        n = len(chosen)
        got = [tuple(answer_col(k, jj)[i] for jj, k in enumerate(chosen)) for i in range(len(sample))]
        return same(got, [r[:n] for r in want])

    def search(j: int) -> bool:
        nonlocal expansions
        if j == len(candidates):
            return True  # every prefix held, so the full rows do
        for k in candidates[j]:
            if k in chosen:
                continue
            expansions += 1  # every step counts, not only complete mappings
            if expansions > MAX_EXPANSIONS:
                raise OverflowError
            chosen.append(k)
            if prefix_holds() and search(j + 1):
                return True
            chosen.pop()
        return False

    return ([{"reference": j, "answer": k} for j, k in enumerate(chosen)] if search(0) else None), None


def _has_injective_assignment(candidates: list[list[int]]) -> bool:
    """Whether each reference column can take a distinct candidate answer column (bipartite
    matching by augmenting paths; at most columns x candidates steps)."""
    owner: dict[int, int] = {}

    def assign(j: int, seen: set[int]) -> bool:
        for k in candidates[j]:
            if k not in seen:
                seen.add(k)
                if k not in owner or assign(owner[k], seen):
                    owner[k] = j
                    return True
        return False

    return all(assign(j, set()) for j in range(len(candidates)))


VALUE_OVERFLOW = "value_overflow"  # diagnosis 1.20: a decimal cell too wide to compare at its scale


def match_item(
    result: QueryResult, reference: ReferenceResult, order_sensitive: bool, mode: str = "projection"
) -> tuple[str, str | None, dict]:
    """(outcome, reason, evidence) for one answer item against the reference. A cell that
    can't be written at its scale (ValueOverflow) makes the item not evaluable, value_overflow, never a crash."""
    try:
        return _match_item(result, reference, order_sensitive, mode)
    except ValueOverflow:
        return "not_evaluable", VALUE_OVERFLOW, {"item_id": result.item_id, "compared": "value_overflow"}


def _match_item(
    result: QueryResult, reference: ReferenceResult, order_sensitive: bool, mode: str
) -> tuple[str, str | None, dict]:
    if result.row_count > len(result.rows_sample) and not result.rows_hash:
        raise ValueOverflow("the result was hashed without its rows: a cell too wide at its scale")  # ask-time overflow
    n, m = len(result.columns), len(reference.columns)
    if mode == "exact" or (n == m and result.row_count > len(result.rows_sample)):
        # Equal shape, compared as before; a large equal-width result compares by hash.
        equal, reason, evidence = compare(result, reference, order_sensitive)
        if equal:
            return "pass", None, {"match": mode, "item_id": result.item_id, "columns": _identity(m), **evidence}
        return "fail", reason, evidence
    if n < m:
        return "fail", "column_count", {"columns": n, "reference_columns": m}
    if result.row_count != len(reference.rows):
        return "fail", "row_count", {"row_count": result.row_count, "reference_row_count": len(reference.rows)}
    if result.row_count > len(result.rows_sample):
        # Projection needs every row, and only the sample was kept.
        return "not_evaluable", "projection_too_large", {"row_count": result.row_count, "sample_rows": len(result.rows_sample)}
    try:
        mapping, unmatched = _find_projection(result, reference, order_sensitive)
    except OverflowError:
        return "not_evaluable", "projection_too_large", {"search_steps": MAX_EXPANSIONS}
    if mapping is not None:
        return "pass", None, {"match": "projection", "item_id": result.item_id, "columns": mapping, "compared": "rows"}
    if unmatched is None:
        return "fail", "rows_differ", {"unmatched_reference_column": None, "detail": "no one column mapping matches every row"}
    return "fail", "rows_differ", {
        "unmatched_reference_column": {"index": unmatched, "name": reference.columns[unmatched].get("name")}
    }


# W75 (api): the hand-off's no-access reason is the contract's one constant (set by tracing/handoff.py); a stored
# row's legacy form reads as it (handoff_unreadable), so the row check names the grant Setup holds.
HANDOFF_NO_ACCESS = OBS_HANDOFF_NO_ACCESS


HANDOFF_ITEM_ID = "handoff-1"  # as tracing/handoff.py names the hand-off's query item and result
HANDOFF_UNREAD = "handoff_unread"
HANDOFF_RESULT_INCOMPLETE = "handoff_result_incomplete"
HANDOFF_NO_SQL = "handoff_no_sql"  # diagnosis 1.9
NO_SQL_REFERENCE_EMPTY = "no_sql_reference_empty"  # diagnosis 1.9
# A query item's result is missing, duplicated, conflicting, or left out as incomplete (truncated, ...).
RESULT_SET_INCOMPLETE = OBS_RESULT_SET_INCOMPLETE


def _handoff_reason(obs: Observation) -> str | None:
    """None only when the hand-off is known (the slice-004 allow-list): no Genie Agent
    cited and no hand-off; or a matched hand-off read from a completed message (it has a
    conversation and a message ID) that either ran no SQL, or ran SQL whose result is attached
    exactly once. Anything else is the reason its rows are unknown: no access to the agent's
    conversations; neither time nor the answer's table proves whose (``handoff_ambiguous``); no hand-off read yet, or one claimed with no
    message read (``handoff_unread``); or SQL without exactly one result
    (``handoff_result_incomplete``)."""
    if handoff_unreadable(obs.path_reasons):
        return HANDOFF_NO_ACCESS
    h = obs.handoff
    if h is None:
        # HO-1 (observation 1.34): a cited agent whose path has no hand-off step was recorded so, and is graded on
        # Genie One's own SQL, not unread
        if HANDOFF_NO_STEP in (obs.path_reasons or []):
            return None
        return HANDOFF_UNREAD if any(c.kind == "agent" for c in obs.citations) else None
    if h.status == "ambiguous":
        return "handoff_ambiguous"
    if h.status != "matched" or not h.agent_conversation_id or not h.message_id:
        return HANDOFF_UNREAD
    if h.sql and sum(r.item_id == HANDOFF_ITEM_ID for r in obs.result) != 1:
        return HANDOFF_RESULT_INCOMPLETE
    return None


ACCESS_BLOCKED = "access_blocked"  # L2 step 3: the asking group was denied; counted apart from wrong answers


def _denied_assets(obs: Observation) -> list[str]:
    """The assets a denied repeat cites (its table or metric view citations). Sorted and unique; refs only, never
    free text. Empty when the answer cites none."""
    return sorted({c.ref for c in obs.citations if c.kind == "table_or_metric_view" and c.ref})


def row_match(obs: Observation, question: Question, reference: ReferenceResult | None) -> Score:
    if obs.status == "error":
        # A persona whose role couldn't be used is not_evaluable with its own reason, never a repeat error
        if obs.error is not None and obs.error.code == "persona_unavailable":
            return _score(obs, "not_evaluable", "persona_unavailable")
        return _score(obs, "not_evaluable", errored_reason(obs))
    if question.expect in NOT_ROW_CHECKED:
        # diagnosis 1.16: an ambiguous or out_of_scope item is graded by its own check
        # (intent_clarify, data_unavailable), never against its route's rows
        return _score(obs, "not_evaluable", NOT_ROW_CHECKED[question.expect])
    # With the hand-off's rows unknown, a match on the answer's own SQL still passes, but nothing
    # else is decided: the agent's rows might have matched.
    handoff_reason = _handoff_reason(obs)
    items = [q for q in obs.query_items if q.sql.strip()]
    if not question.reference_sql:
        return _score(obs, "not_evaluable", "no_reference_sql")
    if reference is not None and reference.no_access:
        # The object only, never the warehouse's message.
        return _score(obs, "not_evaluable", "reference_no_access", identity=IDENTITY, object=reference.object)
    if reference is None or reference.error is not None:
        error = reference.error if reference else "reference query was not run"
        return _score(obs, "not_evaluable", "reference_failed", error=error)
    # With no answer rows to compare, the reference's size is still recorded, so the
    # question's reference shows beside the answer instead of reading as unrecorded.
    reference_size = {"reference_row_count": len(reference.rows), "reference_columns": len(reference.columns)}
    # step 3 (2b): a denial with no rows is the asker's access, not a wrong answer: not_evaluable, its evidence the
    # denied assets (the answer's table citations, or the reference's own object), never the answer's text.
    if any_access_denied([obs.final_answer]) and not any(r.row_count > 0 for r in obs.result):
        return _score(obs, "not_evaluable", ACCESS_BLOCKED, denied_assets=_denied_assets(obs),
                      **reference_size)
    if not items:
        # Neither the answer nor a hand-off has SQL (diagnosis 1.9). A no_sql fail places no step-4
        # category (attribution.rules.ROWS_HELD_REASONS).
        if handoff_reason:
            return _score(obs, "not_evaluable", handoff_reason, **reference_size)
        if obs.handoff is not None:  # a matched hand-off read from a completed message: _handoff_reason
            return _score(obs, "not_evaluable", HANDOFF_NO_SQL, **reference_size)
        if not reference.rows:
            return _score(obs, "not_evaluable", NO_SQL_REFERENCE_EMPTY, **reference_size)
        return _score(obs, "fail", "no_sql", **reference_size)
    # The collection allow-list: an item counts only when its ID names one query item and exactly
    # one result. Each result here passed its adapter's allow-list (complete, or it isn't stored).
    item_ids = [q.item_id for q in items]
    present = [r for r in obs.result if shown_complete(r)]  # a stored result of the wrong shape is absent
    per_item, per_result = Counter(item_ids), Counter(r.item_id for r in present)
    left_out = RESULT_SET_INCOMPLETE in (obs.path_reasons or [])  # the ask left an incomplete result out
    if not any(per_result[i] for i in per_item):
        reason = handoff_reason or (RESULT_SET_INCOMPLETE if left_out else "no_result")
        return _score(obs, "not_evaluable", reason, item_ids=item_ids)
    missing = [i for i in per_item if per_result[i] == 0]
    duplicated = [i for i in per_item if per_item[i] > 1 or per_result[i] > 1]
    unique = [r for r in present if per_item[r.item_id] == 1 and per_result[r.item_id] == 1]
    unique.sort(key=lambda r: item_ids.index(r.item_id))  # in query-item order, whatever the result order
    tried = []
    for r in unique:
        outcome, reason, evidence = match_item(r, reference, question.order_sensitive, question.rows_match)
        if outcome == "pass":
            return _score(obs, "pass", **evidence)  # an independent match: complete and unambiguous on its own
        tried.append({"item_id": r.item_id, "outcome": outcome, "reason": reason, **evidence})
    # No item matched. A fail needs every item present once and every one compared.
    if handoff_reason:
        return _score(obs, "not_evaluable", handoff_reason, items=tried)
    if missing or duplicated or left_out:
        return _score(obs, "not_evaluable", RESULT_SET_INCOMPLETE, items=tried, missing_item_ids=missing,
                      duplicated_item_ids=duplicated)
    # An item too large to project might have matched, so no item fails the check on its own. An item whose cells can't
    # be written at their scale is value_overflow (diagnosis 1.20), unless another item's reason is a different one.
    pending = [t["reason"] for t in tried if t["outcome"] == "not_evaluable"]
    if pending:
        return _score(obs, "not_evaluable", VALUE_OVERFLOW if set(pending) == {VALUE_OVERFLOW} else "projection_too_large",
                      items=tried)
    return _score(obs, "fail", tried[0]["reason"], items=tried)


# --- headline values ---------------------------------------------

_BOLD = re.compile(r"\*\*(.+?)\*\*|__(.+?)__", re.S)


@dataclass(frozen=True)
class HeadlineValue:
    value: str  # a canonical decimal, or the text of a single text cell
    unit: str  # "" | "%" | a currency symbol | "text"

    def __str__(self) -> str:
        return f"{self.unit}{self.value}" if self.unit not in ("%", "text") else (
            f"{self.value}%" if self.unit == "%" else self.value)


def _canon(d: Decimal) -> str:
    text = format(d.normalize(), "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return "0" if text in ("-0", "") else text


_YEAR = re.compile(r"(?:19|20)\d\d")


def headline_values(final_answer: str | None, results: list[QueryResult] = ()) -> list[HeadlineValue]:
    """The numbers inside bold segments of the answer, normalized (separators removed, currency and
    percent kept as units), then each single-cell result. Empty when there are none, never an error.

    2026-12-22: in a bold segment that holds another number, a bare year (four digits, 1900 to 2099, no unit or
    separator) is the period it's stated for, not a value: "**operated 1,407,647 flights in 2024**" and "**1,407,647
    flights**" state one headline. A bold year on its own is still a headline ("**2024**" answers which year)."""
    out: list[HeadlineValue] = []
    for m in _BOLD.finditer(final_answer or ""):
        numbers = parse_numbers(m.group(1) or m.group(2))
        years = [n for n in numbers if n.unit == "" and _YEAR.fullmatch(n.text.strip())]
        if len(years) < len(numbers):
            numbers = [n for n in numbers if n not in years]
        for n in numbers:
            out.append(HeadlineValue(_canon(n.value), n.unit))
    for r in results:
        if len(r.columns) == 1 and r.row_count == 1 and len(r.rows_sample) == 1 and r.rows_sample[0]:
            cell = r.rows_sample[0][0]
            if cell is None:
                continue
            numbers = parse_numbers(str(cell))
            if len(numbers) == 1 and numbers[0].text == str(cell).strip():
                out.append(HeadlineValue(_canon(numbers[0].value), numbers[0].unit))
            else:
                out.append(HeadlineValue(str(cell).strip(), "text"))
    return list(dict.fromkeys(out))
