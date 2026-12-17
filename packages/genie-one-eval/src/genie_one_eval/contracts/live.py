"""The Chat 3 live ask's shared facts (contract uc 1.43 runs.config_json, api 1.90, mlflow_conventions 1.26).

- ``mode`` ``interactive`` marks a chat session's run; absent or ``official`` is every other run. An interactive run is
  left out of baselines, the guard run, scorecards, trends and compare (the store's ``_not_interactive``).
- ``run_as`` ``user``: the ask was made as the caller, with the caller's own token (C2r).
- ``asked_as_user`` holds a question's key, never its text: a hash of the stripped text, so a later run as the same user
  can be flagged as possibly contaminated without the run keeping the question.
"""

from __future__ import annotations

import hashlib
from typing import Iterable

MODE_INTERACTIVE = "interactive"
RUN_AS_USER = "user"
MARKS_KEY = "asked_as_user"
KEY_HEX_LENGTH = 32


def question_key(text: str) -> str:
    """The question's key: 32 hex characters of SHA-256 over its stripped text. Stable across whitespace at the ends,
    and never the text itself."""
    return hashlib.sha256(text.strip().encode("utf-8")).hexdigest()[:KEY_HEX_LENGTH]


def is_interactive(config: dict | None) -> bool:
    """True for a run whose config says it is a chat session's run (uc 1.43); anything else is an official run."""
    return isinstance(config, dict) and config.get("mode") == MODE_INTERACTIVE


def marks_of(config: dict | None) -> list[str]:
    """The question keys a run's config marks as first asked as its user (uc 1.43 asked_as_user)."""
    if not isinstance(config, dict):
        return []
    marks = config.get(MARKS_KEY)
    return [m for m in marks if isinstance(m, str)] if isinstance(marks, list) else []


def earlier_mark(key: str, earlier: Iterable[tuple[str, dict | None]]) -> str | None:
    """The run ID of the first earlier run whose config marks ``key``, or None: the run that first asked it as this user."""
    for run_id, config in earlier:
        if key in marks_of(config):
            return run_id
    return None
