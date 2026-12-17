"""A retest's control set and held-out second line (the human's ruling 2026-12-06; uc 1.64).

A fix's control: the questions that failed in the fix's before run, that the fix doesn't target, that aren't held
out, aren't Inferred (weak keys are shown apart), aren't must-never-break and were read in that before run; sorted by
question ID, the first as many as the fix has counted questions (fewer when fewer exist). A retest asks them with the
fixes' questions (``companions``); a full run reads them from its own asks. The same before runs always give the same
control, so verify recomputes it with ``plan`` and gets what prepare asked.

The held-out second line: the held-out questions whose before-run cause (category and asset) is the fix's. They are
asked and reported (n of m now pass). They never decide a verdict and are never used to choose a fix.

``readings_of(run_id)`` is injected (verify.publish's ``run_readings``), so this module doesn't import publish.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field

from genie_one_eval.contracts.benchmark import LEVEL_OF_STRENGTH
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.rules.publication_proofs import published_flags
from genie_one_eval.store.publication import read_committed_publication

RULE = ("control: the before run's failing questions the fix doesn't target, not held out, not Inferred, not "
        "must-never-break, sorted by question ID, as many as the fix has counted questions (fewer when fewer exist); "
        "held_out: the held-out questions whose before-run category and asset are the fix's")


def flags(expectations_json: str | None) -> tuple[str | None, bool]:
    """(key_strength, holdout) from a questions row's expectations: None and False when unset (a curated question)."""
    try:
        expectations = json.loads(expectations_json or "{}")
    except ValueError:
        expectations = {}
    if not isinstance(expectations, dict):
        expectations = {}
    return expectations.get("key_strength"), expectations.get("holdout") is True


def inferred(key_strength: str | None) -> bool:
    """A weak key (uc 1.64): its level is Inferred (corroborated SQL). Certified, Defined and curated keys count."""
    return key_strength is not None and LEVEL_OF_STRENGTH.get(key_strength) == "inferred"


@dataclass(frozen=True)
class Plan:
    control: dict[str, tuple[str, ...]] = field(default_factory=dict)  # recommendation_id -> control question IDs
    held_out: dict[str, tuple[str, ...]] = field(default_factory=dict)  # recommendation_id -> held-out question IDs
    cause: dict[str, tuple[str, str | None] | None] = field(default_factory=dict)  # recommendation_id -> (category, asset)
    rule: str = RULE


def plan(store, readings_of: Callable[[str], dict[str, str]], fixes: Sequence, version: str | None,
         exclude: Iterable[str], *, pinned=None) -> Plan:
    """The control and held-out questions of each fix (``fixes``: verify.retest.Fix, or a full run's awaiting fixes).
    ``exclude``: the question IDs no control or held-out may be (the retest's questions and its must-never-break ones).
    A before run that isn't of ``version`` gives its fix no control and no held-out (the same rule as verify's before
    readings)."""
    excluded = set(exclude)
    control: dict[str, tuple[str, ...]] = {}
    held: dict[str, tuple[str, ...]] = {}
    cause: dict[str, tuple[str, str | None] | None] = {}
    populations = dict(pinned or {})
    for fix in fixes:
        rec = fix.recommendation_id
        before = store.get_run(fix.before_run_id) or {}
        if version is None or before.get("question_set_version") != version:
            control[rec], held[rec], cause[rec] = (), (), None
            continue
        if fix.before_run_id not in populations:
            if any(before.get(k) is not None for k in ("publication_required_version", "publication_id", "publication_meta_json")):
                publication = read_committed_publication(store, fix.before_run_id)
                populations[fix.before_run_id] = published_flags(publication)
            else:
                populations[fix.before_run_id] = {
                    r["question_id"]: flags(r.get("expectations_json")) for r in store.questions(fix.before_run_id)
                    if r.get("kind") != "must_never_break"
                }
        keys = populations[fix.before_run_id]
        counted_fix = [q for q in fix.question_ids if q in keys and not inferred(keys[q][0])]
        readings = readings_of(fix.before_run_id)
        pool = sorted(q for q, r in readings.items()
                      if r == "fail" and q in keys and q not in excluded and q not in fix.question_ids
                      and not inferred(keys[q][0]) and not keys[q][1])
        control[rec] = tuple(pool[:len(counted_fix)])
        diagnoses = {d.question_id: d for d in store.diagnoses(fix.before_run_id)
                     if d.persona in (None, "base")}
        named = sorted(q for q in fix.question_ids if q in diagnoses)
        key = (diagnoses[named[0]].category, diagnoses[named[0]].asset_ref) if named else None
        cause[rec] = key
        held[rec] = tuple(sorted(
            q for q, d in diagnoses.items()
            if key is not None and q in keys and keys[q][1] and q not in excluded and (d.category, d.asset_ref) == key))
    return Plan(control=control, held_out=held, cause=cause)


def companions(retest, target, guard, store, readings_of: Callable[[str], dict[str, str]] | None = None) -> list[Question]:
    """The control and held-out questions a retest asks beside the fixes' questions, from the pinned target set
    (``target.questions``): each once, never a fix's or a must-never-break question, in the pinned set's order. The one
    entry the prepare call site uses. ``readings_of`` defaults to verify.publish's run readings (imported here, so
    this module and publish don't import each other at load time)."""
    if readings_of is None:
        from genie_one_eval.verify.publish import run_readings

        def readings_of(run_id: str) -> dict[str, str]:
            return run_readings(store, run_id)
    fix_ids = set(retest.question_ids)
    guard_ids = {q.id for q in guard.questions} if guard is not None else set()
    chosen = plan(store, readings_of, retest.fixes, retest.target_version, fix_ids | guard_ids)
    wanted = ({q for ids in chosen.control.values() for q in ids}
              | {q for ids in chosen.held_out.values() for q in ids})
    by_id = {q.id: q for q in target.questions}
    return [by_id[q] for q in sorted(wanted) if q in by_id and q not in fix_ids and q not in guard_ids]
