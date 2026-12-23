"""One in-process TTL cache for the Genie One Eval reads a wizard repeats within a minute.

Used by the asset picker (``genie_one_eval_scopes.list_assets_by_kind``) and the access check
(``get_access``). The grant cache (``genie_one_eval_grants``) keeps its own, dated by probe, and
the watch subsystem's is keyed by SQL text and SP-only, so neither is shared.

A key carries the caller's identity and every input the read depends on; a read with no
caller identity is never cached. A value is stored only when the reader says it is complete:
a read that failed in part (an unlisted kind, an unread owner, an unread grant) comes back
uncached, so the next call reads it again. An exception stores nothing. Nothing here is
invalidated by a write: a key that names a scope's version can't go stale when the version
changes, and the rest expires after ``READ_CACHE_TTL_S``. a resolve
updates a version's resolution in place, so a key that reads a resolution names its resolved_at too.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Hashable
from contextvars import ContextVar
from typing import Any, TypeVar

T = TypeVar("T")

# The grant cache's TTL (genie_one_eval_grants.CACHE_TTL_S), so a read is never older than a grant probe.
READ_CACHE_TTL_S = 60.0
READ_CACHE_MAX_ENTRIES = 256

_ALL: list["ReadCache"] = []


class ReadCache:
    """Values keyed by a hashable tuple, each kept ``ttl_s`` from its store. Thread-safe; the
    oldest entry goes first when full. Concurrent misses on one key may each read (no single
    flight): both read the same data, and the later store wins."""

    def __init__(self, ttl_s: float = READ_CACHE_TTL_S, max_entries: int = READ_CACHE_MAX_ENTRIES,
                 clock: Callable[[], float] = time.monotonic):
        self._ttl = ttl_s
        self._max = max_entries
        self._clock = clock
        self._lock = threading.Lock()
        self._entries: dict[Hashable, tuple[float, Any]] = {}
        _ALL.append(self)

    def read(self, key: Hashable | None, compute: Callable[[], tuple[T, bool]]) -> T:
        """The value for ``key`` while it's fresh; else ``compute()``'s value, stored when its
        flag is True. ``key`` None (no caller to key by) computes and stores nothing."""
        if key is None:
            return compute()[0]
        now = self._clock()
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None and now - entry[0] < self._ttl:
                return entry[1]
            self._entries.pop(key, None)
        value, keep = compute()
        if keep:
            with self._lock:
                if len(self._entries) >= self._max:
                    oldest = min(self._entries, key=lambda k: self._entries[k][0])
                    self._entries.pop(oldest, None)
                self._entries[key] = (self._clock(), value)
        return value

    def holds(self, key: Hashable) -> bool:
        """Whether a fresh value is kept for ``key`` (nothing is read or stored)."""
        with self._lock:
            entry = self._entries.get(key)
            return entry is not None and self._clock() - entry[0] < self._ttl

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()


def clear_all() -> None:
    """Empty every ReadCache in the process (the tests' isolation between cases)."""
    for cache in _ALL:
        cache.clear()


# --- List reads (cached for performance) -------------------------------------------------------------------------------------
# GET /benchmarks, /benchmarks/{id}/versions, /scopes and /runs are kept per caller for LIST_TTL_S: a list is read on
# every screen a person opens, and the same list again on the next tab. The TTL is shorter than the access and asset
# reads', because a run's progress is written by its job, which no caller's write invalidates. Every write a caller
# makes (a save, a benchmark, a scope, a generate or run start, a cancel) bumps that caller's generation before and
# after it runs, so the caller's own next read is never one from before their write. A key carries the caller's
# identity and groups; a read with no caller is never kept; a list that was read in part is never kept (see
# ``partial``). Another caller's write never reaches this caller's entries except by the TTL.

LIST_TTL_S = 15.0
_LIST_READS = ReadCache(ttl_s=LIST_TTL_S)
_generations: dict[str, int] = {}
_generations_lock = threading.Lock()
_partials: ContextVar[list[bool] | None] = ContextVar("g1e_partial_reads", default=None)


def bump(caller: str) -> None:
    """A write by ``caller`` began or ended: their list reads from now on are fresh reads."""
    with _generations_lock:
        _generations[caller] = _generations.get(caller, 0) + 1


def generation(caller: str) -> int:
    with _generations_lock:
        return _generations.get(caller, 0)


def list_key(route: str, caller: str | None, groups: tuple[str, ...], *parts: Any) -> tuple | None:
    """The key of one list read: the route, the caller with their groups and the caller's write generation, and the
    request's parameters. None (never kept) with no caller."""
    if caller is None:
        return None
    return ("list", route, caller, groups, generation(caller), *parts)


def partial() -> None:
    """A read inside a list failed in part (a source went unread and its rows were left out): the list being read
    is answered, but it is not kept. Called where the list's reader catches and logs such a failure."""
    flags = _partials.get()
    if flags is not None:
        flags.append(True)


def list_read(key: tuple | None, compute: Callable[[], T]) -> T:
    """``compute()``'s value for a list, kept for LIST_TTL_S under ``key`` unless a part of it was read in part (see
    ``partial``) or it raised (nothing is kept then)."""
    def run() -> tuple[T, bool]:
        flags: list[bool] = []
        token = _partials.set(flags)
        try:
            value = compute()
        finally:
            _partials.reset(token)
        return value, not flags

    return _LIST_READS.read(key, run)


# --- Published runs' results (kept while the run row stands) -------------------------------------------------------------
# A run that finished and committed its publication reads its scorecard from that publication's rows, which the engine
# stages insert-only and commits with the run row (uc 1.84). The scorecard is kept under the whole run row: the run row
# is read on every request, and any change to it (a re-publish, a repaired job, a marker or meta the integrity check
# reads) reads the scorecard again. Only what follows the run row is kept. FINISHED_TTL_S only bounds memory.
# The report is not kept: each read checks its file against the committed digest, and a changed file is withheld.

FINISHED_TTL_S = 3600.0
_FINISHED_RUNS = ReadCache(ttl_s=FINISHED_TTL_S)


def finished_run_key(kind: str, catalog: str | None, schema: str | None, row: dict[str, Any]) -> tuple:
    """The key of one published run's result of ``kind``: the run row as read, every field of it."""
    return ("finished", kind, catalog, schema, tuple(sorted((k, repr(v)) for k, v in row.items())))


def finished_run_read(key: tuple | None, compute: Callable[[], tuple[T, bool]]) -> T:
    """``compute()``'s value, kept under ``key`` when its flag says the result came from the committed publication.
    ``key`` None (the run isn't published) computes and keeps nothing."""
    return _FINISHED_RUNS.read(key, compute)
