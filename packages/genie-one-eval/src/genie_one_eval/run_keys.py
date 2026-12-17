"""Keys recomputed when a run starts (WI-M3G-11, F-087).

Prepare re-executes every golden route of a benchmark version's questions, with the same reference executor grade
uses, before anything is asked. A route that no longer executes (a refusal, a missing object, a write, or a
statement that isn't one read-only SELECT) is never graded against its stale key: its item is retired for this run
with ``route_failed`` (benchmark.yaml RETIRED_REASONS) and is left out of the run's question set, so it counts in
no measure (AC-WI-M3G-11.1, .2). An item with no golden route has no key to recompute and is kept as it is.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.run import (
    benchmark_parts,
    benchmark_version_of,  # noqa: F401 -- the one parse (job_params 1.5); its name is kept here for prepare's callers
    scope_key,
)
from genie_one_eval.errors import PreflightError
from genie_one_eval.generate.qualify_checks import leaks_context
from genie_one_eval.scorers.exact import is_read_only

ROUTE_FAILED = "route_failed"  # contracts/benchmark.py RETIRED_REASONS


@dataclass(frozen=True)
class KeyCheck:
    """``kept``: the questions this run asks. ``retired``: question id -> reason, the run's own record."""

    kept: list[Question] = field(default_factory=list)
    retired: dict[str, str] = field(default_factory=dict)


def recompute(questions: Iterable[Question], execute: Callable[[str], Any], *,
              routes: Mapping[str, str | None] | None = None) -> KeyCheck:
    """Re-execute each golden route's SQL once, as the reference executor does (``execute(sql)``). Any failure to
    run it, including a result the reader can't use, retires the item; nothing is cached between calls.

    ``routes``: a benchmark version's stored items, item ID -> the SQL of its golden route (``stored_routes``). A
    question's key is then its stored item's route, never the dataset record's, which carries none (AC-WI-M3G-11.1);
    a question with no stored item is retired ``route_failed``, as a route that no longer runs is. None (a curated
    run): each question's own golden route is the key."""
    kept: list[Question] = []
    retired: dict[str, str] = {}
    for q in questions:
        if routes is None:
            sql = q.reference_sql if q.golden_route is not None else None
        elif q.id not in routes:
            retired[q.id] = ROUTE_FAILED  # no stored item to key it by (AC-WI-M3G-11.2)
            continue
        else:
            sql = routes[q.id]
        if not sql:  # no route, or a route no statement runs (an agent's): no key to recompute
            kept.append(q)
            continue
        if not is_read_only(sql):
            retired[q.id] = ROUTE_FAILED  # never sent: a write is not a key
            continue
        try:
            execute(sql)
        except Exception:  # noqa: BLE001 -- the warehouse's refusal, an access refusal, a transport error alike
            retired[q.id] = ROUTE_FAILED
            continue
        # The grade's reference executor runs q.reference_sql, so it runs the SQL that was just checked.
        kept.append(q if q.reference_sql == sql else q.model_copy(update={"reference_sql": sql}))
    return KeyCheck(kept=kept, retired=retired)


def stored_items(rows: Iterable[dict], benchmark: BenchmarkScope) -> dict:
    """AC-WI-M3G-11.1: the benchmark version's stored items (benchmark_items rows of ``benchmark``'s scope and version),
    item ID -> BenchmarkItem, each parsed by generate/store.py's one row reader. A row that isn't a benchmark item
    raises ValueError naming its column: never a question asked without its stored item."""
    from genie_one_eval.generate.store import items_from_rows

    return items_from_rows(row for row in rows if row.get("scope_id") == benchmark.scope_id
                           and int(row["benchmark_version"]) == benchmark.benchmark_version)


def routes_of(items: Mapping) -> dict[str, str | None]:
    """Item ID -> its stored golden route's SQL, None when the item has no route or its route is no statement (an
    agent's): what ``recompute`` keys a benchmark version by."""
    return {item_id: (item.golden_route.sql if item.golden_route is not None else None) for item_id, item in items.items()}


def stored_routes(rows: Iterable[dict], benchmark: BenchmarkScope) -> dict[str, str | None]:
    """``routes_of`` the version's ``stored_items``, the one parse of the rows."""
    return routes_of(stored_items(rows, benchmark))


# The generated item's fields a benchmark question takes from its stored item (question_set.yaml 1.7's M3-G fields).
STORED_FIELDS = ("golden_route", "key_strength", "provenance", "qualification", "pattern_id", "holdout", "review",
                 "expect")  # question_set 1.30 (lane B28c, F-082): what the answer is graded for


def with_stored_item(question: Question, item) -> Question:
    """A benchmark question as its stored item says (AC-WI-M3G-11.1, 12.1): its golden route, key strength, pattern,
    held-out flag, provenance, qualification and review come from benchmark_items, never from the pinned dataset
    record, whose reader keeps only question-set fields (mlflow_conventions 1.25b). The reference SQL stays the one
    ``recompute`` just checked."""
    if item.correction and item.correction.calculation:
        from genie_one_eval.generate.recurring import validate_effective

        validate_effective(item)
        if (question.id != item.item_id or question.question != item.question
                or question.reference_sql != item.golden_route.sql):
            raise PreflightError("benchmark_items calculation_mismatch")
    fields = {"golden_route": item.golden_route, "key_strength": item.key_strength, "provenance": item.provenance,
              "qualification": item.qualification, "pattern_id": item.pattern_id, "holdout": item.holdout,
              "review": item.review, "expect": item.expect}
    assert tuple(fields) == STORED_FIELDS  # one list: a field added to one is added to the other
    # benchmark 1.45 (ADR-113): a follow_up is a conversation of origin generated: its turns, turn 1 its own route
    if item.item_kind == "follow_up" and item.turns and item.golden_route is not None:
        from genie_one_eval.contracts.question_set import turn_from_route

        turns = [turn_from_route(1, question.question, item.golden_route)]
        turns += [turn_from_route(t.turn, t.question, t.golden_route) for t in item.turns]
        fields["turns"] = turns
    return question.model_copy(update=fields)


class StoredItemMissing(LookupError):
    """A benchmark run's question has no stored item to grade it by. Recorded by its class (uc runs.error): the
    question is never graded without its route."""


def stored_question(question: Question, items: Mapping) -> Question:
    """``with_stored_item`` of the question's stored item, at grade (``items``: ``stored_items`` of the run's version);
    StoredItemMissing when it has none."""
    if question.id not in items:
        raise StoredItemMissing("a benchmark question has no stored item")
    return with_stored_item(question, items[question.id])


def contaminated(questions: Iterable[Question], asset_refs: Mapping[str, Iterable[str]],
                 contexts: Mapping[str, str]) -> list[dict]:
    """AC-WI-M3G-30.4 (uc 1.29): each question found in one of its assets' current context, as ``{question_id,
    asset_ref}``, sorted. ``asset_refs`` maps a question ID to its golden route's table and metric view refs (a
    hand-off's agent is read elsewhere); ``contexts`` is each ref's current context text. leaks_context's undecidable
    outcome raises: a question that can't be checked is never read as clean."""
    found = []
    for q in questions:
        for ref in sorted(set(asset_refs.get(q.id, ()))):
            check = leaks_context(q.question, ref, contexts)
            if check.reason == "question_in_context":
                found.append({"question_id": q.id, "asset_ref": ref})
            elif check.outcome != "pass":  # undecidable: never read as clean (uc 1.32)
                raise PreflightError("benchmark_items context_unreadable")
    return sorted(found, key=lambda r: (r["question_id"], r["asset_ref"]))


def stop_reason(check: KeyCheck) -> str | None:
    """For a snapshot that was already prepared: a route that now fails stops prepare before any ask, named with
    its items, because the snapshot can't drop an item it already holds."""
    if not check.retired:
        return None
    return f"{ROUTE_FAILED}: {', '.join(sorted(check.retired))}"


@dataclass(frozen=True)
class BenchmarkScope:
    """What a benchmark run records (uc 1.26): ``runs.scope_id`` and ``scope_version`` from benchmark_items,
    ``benchmark_version`` from the dataset name."""

    scope_id: str
    scope_version: int
    benchmark_version: int


def benchmark_scope(name: str, questions: Iterable[Question], rows: Iterable[dict]) -> BenchmarkScope | None:
    """The scope of a generated benchmark version's dataset ``name`` (AC-WI-M3G-11.3), or None for a curated name.

    ``questions`` are the dataset's records (their ids are benchmark_items.item_id); ``rows`` are the benchmark_items
    rows of the name's benchmark version, of any scope (a name holds the version, not the scope). The items must all
    be found, be of one scope and one scope version, and that scope's key must be the name's ``<s>``; otherwise the
    run is refused with ``benchmark_items <reason>``, before anything is asked."""
    parts = benchmark_parts(name)
    if parts is None:
        return None
    key, version = parts
    questions = list(questions)
    pinned = {q.id: q for q in questions}
    wanted = set(pinned)
    rows = list(rows)
    found = [r for r in rows if r.get("item_id") in wanted]
    if {r["item_id"] for r in found} != wanted or not wanted:
        raise PreflightError("benchmark_items item_not_found")
    scopes = {r["scope_id"] for r in found}
    if len(scopes) != 1:
        raise PreflightError("benchmark_items scope_disagrees")
    versions = {r["scope_version"] for r in found}
    if len(versions) != 1:
        raise PreflightError("benchmark_items scope_version_disagrees")
    (scope_id,) = scopes
    if scope_key(scope_id) != key:
        raise PreflightError("benchmark_items scope_key_mismatch")
    (scope_version,) = versions
    scope = BenchmarkScope(scope_id=scope_id, scope_version=scope_version, benchmark_version=version)
    # Verify the whole pin before any approval/retest filtering or SQL replacement. A partial
    # dataset may omit the only corrected item, so start with the stored version, not the pin.
    from genie_one_eval.datasets.mlflow_uc import question_from_record
    from genie_one_eval.generate.store import dataset_records

    items = stored_items(rows, scope)
    records = dataset_records(items.values())
    if len(questions) != len(records) or wanted != {r["inputs"]["question_id"] for r in records}:
        raise PreflightError("benchmark_items incomplete_publication")
    # Ordinary legacy versions still take their stored routes. For any correction (including
    # sources alone), every effective expectation must agree with what was published.
    if any(items[key].correction for key in wanted):
        for record in records:
            expected, _ = question_from_record(record, "target")
            if pinned[expected.id] != expected:
                raise PreflightError("benchmark_items calculation_mismatch")
    return scope
