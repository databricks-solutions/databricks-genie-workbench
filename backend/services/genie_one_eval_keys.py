"""The one check every creator of a benchmark key calls (gap 4; mlflow_conventions experiment.key): scope creation,
benchmark creation and draft creation. A key is taken when a reserved key holds it (contracts.run RESERVED_KEYS, an
imported set's set_<12 hex>), a scope's key, a benchmark's row, or another draft's experiment key does. No creator
decides it another way, so no creator can take a key another already holds.

Sync and pure of the drafts: the caller reads the drafts' held keys (drafts.held_keys) and passes them in, so this
module imports neither the drafts nor the benchmarks."""

from __future__ import annotations

from collections.abc import Collection

from genie_one_eval.contracts.run import is_reserved_key, scope_key

from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings


def benchmark_holds(settings: EvalSettings, key: str) -> bool:
    """Whether an authored benchmark's row holds the key."""
    return bool(store._rows_or_empty(settings, f"SELECT benchmark_id FROM {settings.table('benchmarks')} "
                                               "WHERE benchmark_id = :key", {"key": key}))


def scope_holder(settings: EvalSettings, key: str) -> str | None:
    """The scope_id of the scope whose key is ``key``, or None (the first in id order when several share it)."""
    rows = store._rows_or_empty(settings, f"SELECT DISTINCT scope_id FROM {settings.table('scopes')}", {})
    held = sorted(r["scope_id"] for r in rows if scope_key(r["scope_id"]) == key)
    return held[0] if held else None


def key_holder(settings: EvalSettings, key: str, draft_keys: Collection[str] = ()) -> str | None:
    """THE check's answer: what holds ``key``, in words for a refusal, or None when it's free. A reserved key, a scope
    (its scope_id), a benchmark (its key), or another draft's experiment key (``draft_keys``, the caller's own excepted)."""
    if is_reserved_key(key):
        return f"the reserved key {key}"
    if key in draft_keys:
        return "a draft"
    scope = scope_holder(settings, key)
    if scope is not None:
        return f"scope {scope}"
    if benchmark_holds(settings, key):
        return f"benchmark {key}"
    return None


def key_taken(settings: EvalSettings, key: str, draft_keys: Collection[str] = ()) -> bool:
    """Whether ``key_holder`` finds a holder."""
    return key_holder(settings, key, draft_keys) is not None
