"""A retest's record and its questions (uc 1.20 ``runs.config_json.retest``, 19.7).

The router writes the record in the row it inserts; prepare keeps it and asks the fixes' questions
from the before runs' pinned dataset version plus every question of the set's must-never-break
dataset, each with its own kind. Anything it can't show matches the record is refused before any
clear or ask, as ``prepare: retest <reason>``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone

from genie_one_eval.contracts.question_set import QUESTION_ID_PATTERN, Question
from genie_one_eval.errors import PreflightError
from genie_one_eval.store.reader import RETEST

_RECOMMENDATION_ID = re.compile(r"^[0-9a-f]{64}$")
_RUN_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_QUESTION_ID = re.compile(QUESTION_ID_PATTERN)
_KEYS = {"schema_version", "recommendation_ids", "question_ids", "fixes", "target_version", "must_never_break_ref"}
_FIX_KEYS = {"recommendation_id", "question_ids", "before_run_id", "applied_at"}


class RetestRefused(PreflightError):
    """A retest prepare can't run as recorded; the message is ``retest <reason>``."""


@dataclass(frozen=True)
class Fix:
    recommendation_id: str
    question_ids: tuple[str, ...]
    before_run_id: str
    applied_at: datetime


@dataclass(frozen=True)
class Retest:
    recommendation_ids: tuple[str, ...]
    question_ids: tuple[str, ...]
    fixes: tuple[Fix, ...]
    target_version: str
    must_never_break_ref: str | None


def _sorted_unique(value, pattern: re.Pattern, what: str) -> tuple[str, ...]:
    if not (isinstance(value, list) and value and all(isinstance(v, str) and pattern.match(v) for v in value)):
        raise ValueError(f"{what}: must be a non-empty list of IDs")
    if value != sorted(set(value)):
        raise ValueError(f"{what}: must be sorted, without repeats")
    return tuple(value)


def _timestamp(value) -> datetime:
    if not isinstance(value, str):
        raise ValueError("applied_at: must be a timestamp")
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def parse(config: dict) -> Retest | None:
    """The run's retest record, or None for a run that isn't one. A record that isn't exactly the
    contract's shape raises ValueError: it is never read as no retest."""
    if RETEST not in config:
        return None
    record = config[RETEST]
    if not isinstance(record, dict) or set(record) != _KEYS or record["schema_version"] != 1:
        raise ValueError("retest: not a schema_version 1 record with the contract's keys")
    fixes = record["fixes"]
    if not isinstance(fixes, list) or not fixes:
        raise ValueError("retest.fixes: must be a non-empty list")
    parsed = []
    for fix in fixes:
        if not isinstance(fix, dict) or set(fix) != _FIX_KEYS:
            raise ValueError("retest.fixes: each must hold exactly the contract's keys")
        if not (isinstance(fix["recommendation_id"], str) and _RECOMMENDATION_ID.match(fix["recommendation_id"])):
            raise ValueError("retest.fixes: recommendation_id must be 64 lower-case hex")
        if not (isinstance(fix["before_run_id"], str) and _RUN_ID.match(fix["before_run_id"])):
            raise ValueError("retest.fixes: before_run_id must be a run ID")
        parsed.append(Fix(fix["recommendation_id"], _sorted_unique(fix["question_ids"], _QUESTION_ID, "question_ids"),
                          fix["before_run_id"], _timestamp(fix["applied_at"])))
    ids = _sorted_unique(record["recommendation_ids"], _RECOMMENDATION_ID, "retest.recommendation_ids")
    if ids != tuple(sorted(f.recommendation_id for f in parsed)):
        raise ValueError("retest: recommendation_ids must be the fixes' IDs")
    questions = _sorted_unique(record["question_ids"], _QUESTION_ID, "retest.question_ids")
    if set(questions) != {q for f in parsed for q in f.question_ids}:
        raise ValueError("retest: question_ids must be the union of the fixes' questions")
    version, guard_ref = record["target_version"], record["must_never_break_ref"]
    if not (isinstance(version, str) and version):
        raise ValueError("retest.target_version: must be the before runs' question_set_version")
    if guard_ref is not None and not (isinstance(guard_ref, str) and guard_ref):
        raise ValueError("retest.must_never_break_ref: must be a dataset name or null")
    return Retest(ids, questions, tuple(parsed), version, guard_ref)


def recorded(config: dict) -> Retest | None:
    """``parse`` for prepare: a malformed record stops the run as ``retest record_invalid``."""
    try:
        return parse(config)
    except ValueError:
        raise RetestRefused("retest record_invalid") from None


def questions(retest: Retest, target, guard) -> tuple[list[Question], list[Question]]:
    """(target questions, must-never-break questions) to snapshot, from the pinned datasets
    (``datasets.mlflow_uc.PinnedDataset``; ``guard`` None when the set has none). The control and held-out companions
    (uc 1.64; verify/control.py) are added by the caller, as target rows beside these."""
    if target.kind != "target":
        raise RetestRefused("retest not_target")
    if target.digest != retest.target_version:
        raise RetestRefused("retest version_changed")
    held = {q.id: q for q in target.questions}
    if any(q not in held for q in retest.question_ids):
        raise RetestRefused("retest question_missing")
    asked = [held[q] for q in retest.question_ids]
    if guard is None:
        return asked, []
    if guard.kind != "must_never_break":
        raise RetestRefused("retest must_never_break_kind")
    if not guard.questions:
        raise RetestRefused("retest must_never_break_empty")
    if {q.id for q in guard.questions} & set(retest.question_ids):
        raise RetestRefused("retest question_in_both")
    return asked, list(guard.questions)
