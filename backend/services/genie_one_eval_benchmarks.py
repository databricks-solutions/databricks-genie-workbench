"""The top-level benchmark's registry (uc benchmarks 1.45, api listBenchmarks and its routes).

- An authored benchmark (Chat, CSV) is a row of the benchmarks table; its versions are the MLflow datasets
  ``benchmark_<key>__b<N>``, written once each by a draft's save (``write_version``). The table exists because MLflow
  on Databricks has no dataset-level tags, so a benchmark's name and owner can't live on its datasets (MF1's reason).
- A generated benchmark is a scope: no row, its key the scope key, its versions the scope's (benchmark_items), so
  nothing migrates.
- A key is unique across both: create refuses one that is any scope's key or another benchmark's, and scope create
  refuses one that is a benchmark's (genie_one_eval_scopes.create_scope).
- The row's latest_version is a hint the list reads; a read of one benchmark probes the dataset names upward from it,
  so a save whose row update was lost still shows. The dataset's name is the lock.

Every MLflow call is a datasets/ helper (mlflow_uc); this module calls no mlflow name itself.
"""

from __future__ import annotations

import copy
import json
import logging
import re
import threading
from collections import Counter, OrderedDict
from collections.abc import Callable, Collection
from contextlib import contextmanager
from datetime import UTC, datetime

from genie_one_eval.contracts.benchmark import CORRECTION_DRAFT_KEYS, BenchmarkItem
from genie_one_eval.contracts.run import VERSIONED_SCOPE, benchmark_parts, dataset_version, imported_key, scope_key
from genie_one_eval.datasets import mlflow_uc
from genie_one_eval.scope_ownership import Viewer
from genie_one_eval.store.ddl import BENCHMARKS

from backend.models import (Benchmark, BenchmarkEarlierRun, BenchmarkRecordItem, BenchmarkTrendPoint, BenchmarkVersionEntry,
                            OriginCounts, ScopeSummaryRun, ScopeSummaryScore)
from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_scope_owners as scope_owners_read
from backend.services import genie_one_eval_keys as keys
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings

logger = logging.getLogger(__name__)

KEY = re.compile(r"^[a-z0-9][a-z0-9_]{0,63}$")
KEY_LENGTH = 64
SUFFIX_KEY_LENGTH = 55  # a taken key cut to this, then _ and the draft's first 8 hex characters
_COLUMNS = [c.name for c in BENCHMARKS.columns]


class BenchmarkError(Exception):
    """A refusal with its HTTP status and detail; the detail names a field or a step, never a stored value."""

    def __init__(self, status: int, detail: str):
        self.status = status
        self.detail = detail
        super().__init__(f"{status} {detail}")


class BenchmarkNotFound(BenchmarkError):
    def __init__(self):
        super().__init__(404, "Benchmark not found")


class BenchmarkExists(BenchmarkError):
    def __init__(self, holder: str | None = None, key: str | None = None):
        """409, naming the holder (genie_one_eval_keys.key_holder) when it's known."""
        held = f"{holder} already holds the key {key}" if holder and key else "a scope or another benchmark already has this key"
        super().__init__(409, f"benchmark_exists: {held}")


class BenchmarkInvalid(BenchmarkError):
    def __init__(self, field: str, message: str):
        super().__init__(422, f"{field}: {message}")


class StaleVersion(BenchmarkError):
    def __init__(self):
        super().__init__(409, "stale_version")


class BenchmarkUnavailable(BenchmarkError):
    def __init__(self):
        super().__init__(503, "Saving a benchmark needs the experiment folder setting, which isn't set")


class BenchmarkUpstream(BenchmarkError):
    def __init__(self, step: str, exc: BaseException):
        logger.warning("Genie One Eval: %s failed (%s)", step, type(exc).__name__)
        super().__init__(502, f"{step} failed: {type(exc).__name__}")


def key_of(name: str) -> str:
    """The name as a benchmark key: lower case, each run of other characters one _, trimmed, cut to 64."""
    key = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
    return key[:KEY_LENGTH].strip("_")


def valid_key(key: str) -> bool:
    return bool(KEY.match(key)) and not VERSIONED_SCOPE.search(key)


def dataset_name(settings: EvalSettings, key: str, version: int) -> str:
    """The version's dataset (mlflow_conventions datasets.benchmark): the engine's one writer of the name."""
    return mlflow_uc.benchmark_ref(settings.catalog, settings.schema, key, version)


def _now() -> datetime:
    return datetime.now(UTC)


def _experiment(settings: EvalSettings, key: str) -> str:
    """The benchmark's experiment, ``<experiment_folder>/<key>``: the one a run of its versions opens. The app
    creates one bound to its engine schema's trace tables, as every experiment is."""
    from genie_one_eval.tracing import experiment

    experiment.bind_traces_to(settings.catalog, settings.schema, settings.warehouse_id)
    return experiment.ensure_experiment(settings.experiment_folder, key)


# --- rows ----------------------------------------------------------------------------------------------------------


def _counts(value) -> OriginCounts | None:
    """A stored origin_counts_json, or None when absent or unreadable (shown as not recorded, never guessed)."""
    try:
        return OriginCounts.model_validate(json.loads(value)) if value else None
    except (TypeError, ValueError):
        return None


def origin_counts(records: list[dict]) -> dict:
    """A version's records by origin (mlflow_conventions datasets.benchmark origin), as OriginCounts' fields."""
    found = Counter(mlflow_uc.record_origin(r) for r in records)
    return {origin: found.get(origin, 0) for origin in ("chat", "csv", "generated")}


def _authored(raw: dict) -> Benchmark:
    latest = None if raw["latest_version"] is None else int(raw["latest_version"])
    return Benchmark(benchmark_id=raw["benchmark_id"], name=raw["name"], owner=raw["owner"], source="authored",
                     scope_id=None, latest_version=latest, created_at=store.as_datetime(raw["created_at"]),
                     saved_at=store.as_datetime(raw.get("updated_at")) if latest else None,
                     origin_counts=_counts(raw.get("origin_counts_json")) if latest else None)


def _rows(settings: EvalSettings, where: str = "", params: dict | None = None) -> list[dict]:
    sql = f"SELECT {', '.join(_COLUMNS)} FROM {settings.table('benchmarks')}" + (f" WHERE {where}" if where else "")
    return store._rows_or_empty(settings, sql, params or {})


def _row(settings: EvalSettings, key: str) -> dict | None:
    rows = _rows(settings, "benchmark_id = :benchmark_id", {"benchmark_id": key})
    return rows[0] if rows else None


def _generated(settings: EvalSettings, key: str | None = None, *, for_draft: bool = False) -> list[Benchmark]:
    """Each scope with a benchmark version, as its generated benchmark (no row, no migration). Two scopes with one
    key (a-b, a_b) share their datasets already; the newer one names the benchmark. The scopes are read heads only
    (scopes.list_scopes' heads_only): this reads their names and benchmark versions, never their runs, item counts,
    resolutions or generates, so those statements are not run for the list. The key parameter reads only the scopes
    whose scope key it is (one benchmark's read), never every scope's heads and counts."""
    from backend.services import genie_one_eval_scopes as scopes

    keyed, params = (" AND REPLACE(scope_id, '-', '_') = :key", {"key": key}) if key is not None else ("", {})
    counts, heads = store.together(  # Neither read needs the other
        # Drafts need the actual items of one authorized version instead of counts across versions.
        lambda: [] if for_draft else store._rows_or_empty(
            settings,
            "SELECT scope_id, benchmark_version, COUNT(*) AS item_count, MIN(created_at) AS saved_at, "
            "SUM(CASE WHEN correction_json IS NULL THEN 0 ELSE 1 END) AS corrected "
            f"FROM {settings.table('benchmark_items')} WHERE {scopes._runnable_where()}{keyed} "
            "GROUP BY scope_id, benchmark_version", params),
        lambda: scopes.list_scopes(settings, heads_only=True, key=key))
    latest = {(r["scope_id"], int(r["benchmark_version"])): r for r in counts}
    out: dict[str, Benchmark] = {}
    for summary in sorted(heads, key=lambda s: s.created_at):
        if summary.benchmark_version is None:
            continue
        key = scope_key(summary.scope_id)
        version = latest.get((summary.scope_id, summary.benchmark_version)) or {}
        count = int(version["item_count"]) if version.get("item_count") is not None else None
        # Named by the scope's own name (api 1.131's ScopeSummary.name), its ID only when it has none.
        out[key] = Benchmark(benchmark_id=key, name=summary.name or summary.scope_id, owner=summary.created_by, source="generated",
                             scope_id=summary.scope_id, latest_version=summary.benchmark_version,
                             created_at=summary.created_at, saved_at=store.as_datetime(version.get("saved_at")),
                             origin_counts=None if count is None else OriginCounts(
                                 chat=0, csv=0, generated=count, corrected=int(version.get("corrected") or 0)))
    return list(out.values())


def _insert(settings: EvalSettings, key: str, name: str, owner: str) -> Benchmark:
    """Insert while no row holds the key, then read it back: anything but the row written is BenchmarkExists."""
    store.ensure_table(settings, BENCHMARKS)
    table = settings.table("benchmarks")
    now = _now()
    store.execute(
        settings,
        f"INSERT INTO {table} ({', '.join(_COLUMNS)}) "
        "SELECT :benchmark_id, :name, :owner, 'authored', NULL, NULL, :created_at, NULL, NULL "
        f"WHERE NOT EXISTS (SELECT 1 FROM {table} WHERE benchmark_id = :benchmark_id)",
        {"benchmark_id": key, "name": name, "owner": owner, "created_at": now},
    )
    back = _rows(settings, "benchmark_id = :benchmark_id", {"benchmark_id": key})
    if len(back) != 1 or (back[0]["name"], back[0]["owner"]) != (name, owner):
        raise BenchmarkExists()
    return _authored(back[0])


# --- the public functions --------------------------------------------------------------------------------------------


def create(settings: EvalSettings, name: str, owner: str | None, benchmark_id: str | None = None,
           draft_keys: Collection[str] = ()) -> Benchmark:
    """A new authored benchmark with no version. A key that is taken (genie_one_eval_keys.key_taken: a scope's, another
    benchmark's, a reserved key, or a draft's experiment key in ``draft_keys``) is 409."""
    if not owner:
        raise BenchmarkError(403, "A benchmark belongs to a named caller; none was forwarded")
    name = name.strip()
    key = benchmark_id or key_of(name)
    if not valid_key(key):
        raise BenchmarkInvalid("benchmark_id", "must be lower-case letters, digits and _ (64 at most), with no __v<8 hex>")
    holder = keys.key_holder(settings, key, draft_keys)
    if holder is not None:
        raise BenchmarkExists(holder, key)
    return _insert(settings, key, name, owner)


def draft_key_candidates(name: str, draft_id: str) -> tuple[str, str]:
    """The name rule's two keys for a draft (question_set draft.target): its name's key, and, for when that is taken, the
    key cut to 55 characters plus _ and the draft's first 8 hex characters."""
    primary = key_of(name) or "chat_draft"
    return primary, f"{primary[:SUFFIX_KEY_LENGTH].strip('_')}_{draft_id[:8]}"


def create_for_draft(settings: EvalSettings, name: str, owner: str, draft_id: str, key: str | None = None,
                     draft_keys: Collection[str] = ()) -> Benchmark:
    """The benchmark a draft with no target starts at its first save. With ``key`` (the draft's experiment key, fixed at
    the draft's creation, mlflow_conventions experiment.key.draft) it takes that key, unless the one check now holds
    it; ``draft_keys`` are the other drafts' keys (the draft's own excepted). Without one, the name rule
    (draft_key_candidates) picks it, as before."""
    if key is not None:
        holder = keys.key_holder(settings, key, draft_keys)
        if holder is not None:
            raise BenchmarkExists(holder, key)
        return _insert(settings, key, name.strip(), owner)
    primary, suffixed = draft_key_candidates(name, draft_id)
    if valid_key(primary) and not keys.key_taken(settings, primary, draft_keys):
        try:
            return _insert(settings, primary, name.strip(), owner)
        except BenchmarkExists:
            pass
    holder = keys.key_holder(settings, suffixed, draft_keys)
    if holder is not None:
        raise BenchmarkExists(holder, suffixed)
    return _insert(settings, suffixed, name.strip(), owner)


def list_benchmarks(settings: EvalSettings, draft_targets: Callable[[list[str]], dict | None] | None = None, *,
                    runs: bool = True) -> list[Benchmark]:
    """The authored rows and the generated benchmarks, newest first. No MLflow call. api 1.152: The one reader of
    every benchmark: each with its origin and the ref its latest version runs as, and the volume's imported question
    sets after them. A file Chat's save wrote belongs to the authored benchmark its draft was saved into
    (``draft_targets``, the drafts' recorded benchmark_id), listed with it, never on its own. ``runs=False`` is the
    Benchmarks screen's first paint: the same list, with no runs or scorecards read (latest_run, earlier_run and
    trend left at their defaults), so it never waits on those statements."""
    from backend.services import genie_one_eval_scorecard as scorecard

    # The three sources need nothing of each other, so they're read at once (they were read one after another).
    rows, generated, files = store.together(
        lambda: _rows(settings), lambda: _generated(settings), lambda: _imported_files(settings, draft_targets))
    out = [_with_origin(settings, b) for b in [_authored(r) for r in rows] + generated]
    out.sort(key=lambda b: (-b.created_at.timestamp(), b.benchmark_id))
    authored = {b.benchmark_id for b in out if b.source == "authored"}
    imported, owned = _imported(authored, files)
    if not runs:
        return out + imported
    with scorecard.one_read_per_run():  # A run's by-level figures are read once in the list
        return _with_runs(settings, out, imported, owned)


# api 1.86: One file in the volume named by the draft and its revision (the contract's example
# draft-0123…cdef-r2.yaml; the save refused any other name). A recorded link: the file names the draft it was saved from.
CHAT_SAVED_FILE = re.compile(r"^draft-(?P<draft>[0-9a-f]{32})-r(?P<revision>[1-9][0-9]*)\.yaml$")
SAVED_FROM_CHAT = "Saved from Chat"


def _chat_draft_of(ref: str) -> str | None:
    m = CHAT_SAVED_FILE.match(ref.rsplit("/", 1)[-1])
    return m.group("draft") if m else None


TREND_POINTS = 12


def _trend_keys(settings: EvalSettings, listed: list[Benchmark], owned: dict[str, list[str]]) -> dict[str, list[str]]:
    """Each benchmark's run keys (store.finished_runs_by_benchmark's benchmark_key). An authored benchmark's runs are
    every one of its versions' (each version's dataset, and the files Chat's save wrote for it, by the ref they were
    started on)."""
    keys_of: dict[str, list[str]] = {}
    for b in listed:
        if b.source == "generated" and b.scope_id:
            keys_of[b.benchmark_id] = [f"scope:{b.scope_id}"]
        elif b.source == "authored":
            keys = [f"ref:{dataset_name(settings, b.benchmark_id, n)}" for n in range(1, (b.latest_version or 0) + 1)]
            keys_of[b.benchmark_id] = keys + [f"set:{ref}" for ref in owned.get(b.benchmark_id, [])]
        elif b.question_set_ref:
            keys_of[b.benchmark_id] = [f"set:{b.question_set_ref}"]
    return keys_of


def _with_runs(settings: EvalSettings, out: list[Benchmark], imported: list[Benchmark],
               owned: dict[str, list[str]]) -> list[Benchmark]:
    """The list's runs (latest_run, earlier_run, trend), read for the whole list in three steps however long it is
    (each step was its own chain of reads before, and the trends' runs were summarised a second time):

    1. at once: every version's newest run that isn't a retest (store.newest_runs_by_dataset_ref, one statement for the
       latest versions and the earlier ones), and each benchmark's newest runs for its trend
       (store.finished_runs_by_benchmark);
    2. every run among them summarised once (results._run_summaries; a run in both reads is one summary);
    3. the by-level figures of the latest runs, their baselines and the trend runs, in one read (inside
       scorecard.one_read_per_run, none for a run the summaries already read).

    Then latest_run, earlier_run and trend (Q27j) are each their own rule over those.
    A read that fails leaves the fields it feeds at their defaults; its class is logged and the list is read in part."""
    from backend.services import genie_one_eval_results as results
    from backend.services import genie_one_eval_scopes as scopes
    from backend.services import genie_one_eval_scorecard as scorecard

    latest_refs = {b.benchmark_id: dataset_name(settings, b.benchmark_id, b.latest_version) for b in out if b.latest_version}
    earlier_refs = {dataset_name(settings, b.benchmark_id, n): (b.benchmark_id, n)
                    for b in out if b.latest_version and b.latest_version > 1 for n in range(1, b.latest_version)}
    keys_of = _trend_keys(settings, out + imported, owned)
    keys = [k for ks in keys_of.values() for k in ks]

    def version_runs() -> list[dict] | None:
        if not latest_refs:
            return []
        try:
            return store.newest_runs_by_dataset_ref(settings, list(latest_refs.values()) + list(earlier_refs))
        except Exception as exc:  # noqa: BLE001 - the rows' runs, never the list; its class is logged
            logger.warning("Benchmarks list: the versions' newest runs weren't read (%s)", type(exc).__name__)
            read_cache.partial()
            return None

    def trend_runs() -> list[dict] | None:
        if not keys:
            return []
        try:
            return store.finished_runs_by_benchmark(
                settings, scope_ids=[k[6:] for k in keys if k.startswith("scope:")],
                dataset_refs=[k[4:] for k in keys if k.startswith("ref:")],
                set_refs=[k[4:] for k in keys if k.startswith("set:")])
        except Exception as exc:  # noqa: BLE001 - the series, never the list; its class is logged
            logger.warning("Benchmarks list: the runs for the trends weren't read (%s)", type(exc).__name__)
            read_cache.partial()
            return None

    by_version, by_benchmark = store.together(version_runs, trend_runs)
    latest_set = set(latest_refs.values())
    latest_rows = [r for r in by_version or [] if r.get("run_dataset_ref") in latest_set]
    unique: dict[str, dict] = {}
    for row in latest_rows + (by_benchmark or []):
        unique.setdefault(row["run_id"], row)
    try:
        summary_of = dict(zip(unique, results._run_summaries(settings, list(unique.values())))) if unique else {}
    except Exception as exc:  # noqa: BLE001 - the rows' runs and series, never the list; its class is logged
        logger.warning("Benchmarks list: the runs weren't summarised (%s)", type(exc).__name__)
        read_cache.partial()
        return out + imported
    latest = {row["run_dataset_ref"]: summary_of[row["run_id"]] for row in latest_rows}
    pairs = [(row, summary_of[row["run_id"]]) for row in by_benchmark or []]

    shown_wanted = scopes.summary_run_ids(latest)
    trend_wanted = [s.run_id for _, s in pairs if s.benchmark_id and s.status in results.READY_STATUSES]
    try:
        read = scorecard.level_strengths(settings, shown_wanted + trend_wanted) if shown_wanted or trend_wanted else {}
    except Exception as exc:  # noqa: BLE001 - the runs' figures, never the list; its class is logged
        logger.warning("Benchmarks list: the runs' scorecards weren't read (%s)", type(exc).__name__)
        read_cache.partial()
        read = {}

    def of(run_ids: list[str]) -> dict:  # each rule sees the figures it asked for, as when each read its own
        return {r: read[r] for r in run_ids if r in read}

    if by_version is not None and latest_refs:
        (shown,) = scopes.summary_runs(settings, latest, strengths=of(shown_wanted))
        out = [b.model_copy(update={"latest_run": shown.get(latest_refs.get(b.benchmark_id, ""))}) for b in out]
        out = _with_earlier_runs(out, earlier_refs, by_version)
    if not by_benchmark:
        return out + imported
    return _with_trends(out + imported, keys_of, pairs, of(trend_wanted))


def _with_trends(listed: list[Benchmark], keys_of: dict[str, list[str]], runs: list[tuple[dict, object]],
                 strengths: dict) -> list[Benchmark]:
    """api 1.152: Each benchmark's Overview series, and an imported set's latest_run (its runs found by the ref they
    were started on), from ``runs`` (each of the list's trend runs, store.finished_runs_by_benchmark's row with its
    summary) and the benchmark runs' by-level figures (``strengths``). The series is trendRuns' rule: finished, not
    retests, the newest such run's identity (results.identity_key), each with the figure the Overview shows."""
    from collections import defaultdict

    from backend.services import genie_one_eval_results as results
    from backend.services import genie_one_eval_scopes as scopes

    by_key: dict[str, list] = defaultdict(list)
    for row, summary in runs:
        by_key[row["benchmark_key"]].append((row, summary))
    ready = results.READY_STATUSES

    def figure(summary) -> float | None:
        if summary.benchmark_id:
            card = strengths.get(summary.run_id)
            return card.headline.value if card is not None else None
        return summary.headline.value if summary.headline is not None else None

    out = []
    for b in listed:
        pairs = sorted((p for k in keys_of.get(b.benchmark_id, []) for p in by_key.get(k, [])),
                       key=lambda p: (p[1].started_at, p[1].run_id), reverse=True)
        finished = [(r, s) for r, s in pairs if s.status in ready]
        anchor = results.identity_key(finished[0][0]) if finished else None
        points = [BenchmarkTrendPoint(run_id=s.run_id, started_at=s.started_at, value=v)
                  for r, s in finished if anchor is not None and results.identity_key(r) == anchor and (v := figure(s)) is not None]
        update: dict = {"trend": list(reversed(points[:TREND_POINTS]))}
        if b.source == "imported" and b.latest_run is None and pairs:
            update["latest_run"] = _set_run(pairs[0][1])
        if b.source == "authored" and pairs:
            # Its newest run over every version; a benchmark run's figure is its by-level headline.
            newest = pairs[0][1]
            update["latest_run"] = scopes._latest_run(newest, strengths) if newest.benchmark_id else _set_run(newest)
            # earlier_run keeps its meaning: set while its latest version hasn't run.
        out.append(b.model_copy(update=update))
    return out


def _set_run(run) -> ScopeSummaryRun:
    """An imported set's newest run as the list shows a benchmark's: its own Answer accuracy (not a by-level figure)."""
    head = run.headline
    fixes = run.fixes_waiting
    return ScopeSummaryRun(run_id=run.run_id, status=run.status, started_at=run.started_at, finished_at=run.finished_at,
                           triggered_by=run.triggered_by,
                           headline=None if head is None else ScopeSummaryScore(value=head.value, evaluable=head.evaluable, total=head.total),
                           certified=None, defined=None, change_pts=None,
                           fixes_waiting=sum(fixes.values()) if isinstance(fixes, dict) else None,
                           error=getattr(run, "error", None))  # api 1.185: RunSummary.error, as given


def _with_origin(settings: EvalSettings, b: Benchmark) -> Benchmark:
    """BH-1 phase 1: where a benchmark's questions came from, as Home labels it, and its latest version's dataset."""
    counts = b.origin_counts
    if b.source == "generated":
        origin = "generated"
    elif counts is not None and counts.csv > 0 and counts.chat == 0 and counts.generated == 0:
        origin = "upload"
    else:
        origin = "chat"
    ref = dataset_name(settings, b.benchmark_id, b.latest_version) if b.latest_version else None
    return b.model_copy(update={"origin": origin, "question_set_ref": ref})


def run_key(settings: EvalSettings, ref: str, targets: dict[str, str | None] | None) -> str | None:
    """The benchmark key a YAML set's runs are recorded under, by the reader's own grouping (_imported): a legacy Chat
    file whose draft's recorded benchmark is a listed authored benchmark takes that benchmark's key; any other set takes
    its imported key. ``ref`` is the volume file. ``targets``: the drafts' recorded benchmark_id (drafts.draft_targets),
    None when the drafts store can't be read."""
    draft = _chat_draft_of(ref)
    target = (targets or {}).get(draft) if draft else None
    if target is not None and _row(settings, target) is not None:
        return target
    return imported_key(ref)


def file_of_version(settings: EvalSettings, name: str) -> str | None:
    """The volume file a YAML version's dataset (``<s>__v<sha8>``, or its must_never_break one) was imported from: the
    listed file whose SHA-256 starts with that ``sha8``, by ref. None for any other dataset, for a version no listed file
    has, or when the volume can't be listed (logged; the run then keeps the dataset's own key)."""
    from backend.services import genie_one_eval_question_sets as question_sets

    sha8 = dataset_version(name)
    if sha8 is None or not (settings.catalog and settings.schema):
        return None
    try:
        files = question_sets._list_files(settings)
    except Exception as exc:  # noqa: BLE001 - the run keeps the dataset's own key; the class is logged
        logger.warning("Benchmarks: the question_sets volume wasn't listed for a run (%s)", type(exc).__name__)
        return None
    refs = sorted(f.ref for f in files if f.error is None and f.version and f.version[:8] == sha8)
    return refs[0] if refs else None


def chat_draft_of(ref: str) -> str | None:
    """The draft a legacy Chat file was saved from (its draft_id), or None for any other set."""
    return _chat_draft_of(ref)


def _imported_files(settings: EvalSettings, draft_targets) -> tuple[list, dict[str, str], dict]:
    """The volume's .yaml question sets (GET /question-sets' files, read the same way), the draft each legacy Chat file
    was saved from (by ref), and those drafts' recorded targets (``draft_targets``). Read beside the benchmarks' rows
   : neither needs the other. A volume that can't be listed is no files; the class is logged."""
    from backend.services import genie_one_eval_question_sets as question_sets

    if not (settings.catalog and settings.schema):
        return [], {}, {}
    try:
        files = question_sets._list_files(settings)
    except Exception as exc:  # noqa: BLE001 - the imported sets, never the list; its class is logged
        logger.warning("Benchmarks list: the question_sets volume wasn't listed (%s)", type(exc).__name__)
        read_cache.partial()
        return [], {}, {}
    drafts_of = {f.ref: d for f in files if (d := _chat_draft_of(f.ref))}
    targets = (draft_targets(sorted(set(drafts_of.values()))) if drafts_of and draft_targets else None) or {}
    return files, drafts_of, targets


def _imported(authored: set[str], read: tuple[list, dict[str, str], dict]) -> tuple[list[Benchmark], dict[str, list[str]]]:
    """Each question set ``_imported_files`` read as a benchmark of source imported. A file Chat's save wrote is a
    version of the listed authored benchmark its draft was saved into, returned in ``owned`` (benchmark_id -> its files)
    and not listed; one whose draft names none is listed as Saved from Chat."""
    from backend.services import genie_one_eval_question_sets as question_sets

    files, drafts_of, targets = read
    epoch = datetime.fromtimestamp(0, tz=UTC)
    owned: dict[str, list[str]] = {}
    out: list[Benchmark] = []
    for f in files:
        draft = drafts_of.get(f.ref)
        target = targets.get(draft) if draft else None
        if target in authored:
            owned.setdefault(target, []).append(f.ref)
            continue
        modified = question_sets.modified_of(f.ref)
        chat = draft is not None
        name = (f"{SAVED_FROM_CHAT}, {modified:%-d %b %Y}" if modified else SAVED_FROM_CHAT) if chat else f.name
        out.append(Benchmark(benchmark_id=imported_key(f.ref), name=name, owner="", source="imported",
                             origin="chat" if chat else "imported", question_set_ref=f.ref, kind=f.kind, scope_id=None,
                             latest_version=None if f.error else 1, created_at=modified or epoch))
    return out, owned


def _with_earlier_runs(listed: list[Benchmark], versions_of: dict[str, tuple[str, int]], rows: list[dict]) -> list[Benchmark]:
    """api 1.148: For each benchmark whose latest version hasn't run, its earlier versions' newest run that isn't a
    retest. ``versions_of``: each earlier version's dataset, to its benchmark and version; ``rows``:
    store.newest_runs_by_dataset_ref's, read with the latest versions'."""
    waiting = {b.benchmark_id for b in listed if b.latest_run is None}
    newest: dict[str, BenchmarkEarlierRun] = {}
    for row in rows:
        started = store.as_datetime(row.get("started_at"))
        key, version = versions_of.get(row.get("run_dataset_ref"), (None, None))
        if key not in waiting or started is None:
            continue
        held = newest.get(key)
        if held is None or (started, row["run_id"]) > (held.started_at, held.run_id):
            newest[key] = BenchmarkEarlierRun(version=version, run_id=row["run_id"], started_at=started)
    return [b.model_copy(update={"earlier_run": newest.get(b.benchmark_id)}) for b in listed]


def read(settings: EvalSettings, key: str, *, for_draft: bool = False) -> Benchmark:
    """One benchmark by key, authored or generated; 404 when neither. A key with no row reads only the scopes whose
    scope key it is (``_generated(settings, key)``), never every scope's heads and counts. The row is read first, so an
    authored benchmark (the common read) sends its one statement and no other."""
    row = _row(settings, key) if valid_key(key) else None
    if row is not None:
        return _authored(row)
    for benchmark in _generated(settings, key, for_draft=for_draft):
        if benchmark.benchmark_id == key:
            return benchmark
    raise BenchmarkNotFound()


def latest_version(settings: EvalSettings, benchmark: Benchmark) -> int:
    """An authored benchmark's newest version from its dataset names: probed upward from the row's hint (0 with none);
    a generated one's is its scope's."""
    found = benchmark.latest_version or 0
    if benchmark.source == "generated":
        return found
    while version_exists(settings, benchmark.benchmark_id, found + 1):
        found += 1
    return found


def matching_items(settings: EvalSettings, benchmark: Benchmark, version: int,
                   records: list[dict]) -> dict[str, BenchmarkItem]:
    """Draft-only, after require_owner. No calculation or retry on a partial or divergent publication.

    This replaces the counts query for a draft, never reads any customer data or executes a route.
    Unproven versions supply neither calculation choices nor evidence for a save.
    """
    from genie_one_eval.generate import store as generate_store

    from backend.services import genie_one_eval_scopes as scopes

    if not records or benchmark.source != "generated":
        return {}
    rows = store._rows_or_empty(
        settings, f"SELECT * FROM {settings.table('benchmark_items')} WHERE scope_id = :scope_id "
                  f"AND benchmark_version = CAST(:version AS INT) AND {scopes._runnable_where()}",
        {"scope_id": benchmark.scope_id, "version": version})
    try:
        items = generate_store.items_from_rows(generate_store.item_columns(r) for r in rows)
        if (len(items) != len(records) or len({i.scope_version for i in items.values()}) != 1
                or any(i.scope_id != benchmark.scope_id or i.benchmark_version != version for i in items.values())):
            return {}
        wanted = generate_store.dataset_records(items.values())
        if sorted(map(mlflow_uc.same_record, wanted)) != sorted(map(mlflow_uc.same_record, records)):
            return {}
        return items
    except (ValueError, KeyError, TypeError):
        return {}


def published_version(settings: EvalSettings, benchmark: Benchmark, version: int) -> tuple[list[dict], dict[str, BenchmarkItem]]:
    """Read both sides under the curate hold. The display cache can predate a completed merge."""
    name = dataset_name(settings, benchmark.benchmark_id, version)
    try:
        records = mlflow_uc.benchmark_records(name) or []
    except Exception as exc:  # noqa: BLE001 - as for the display read, withhold the upstream text
        raise BenchmarkUpstream("Reading the benchmark version", exc) from None
    items = matching_items(settings, benchmark, version, records)
    if not items:
        raise StaleVersion()
    return records, items


def versions(settings: EvalSettings, key: str) -> list[BenchmarkVersionEntry]:
    """The benchmark's versions, newest first."""
    benchmark = read(settings, key)
    if benchmark.source == "generated":
        from backend.services import genie_one_eval_scopes as scopes

        return [BenchmarkVersionEntry(benchmark_id=key, version=v.benchmark_version, dataset_ref=v.dataset_ref,
                                      item_count=v.item_count, created_at=v.created_at)
                for v in scopes.list_benchmarks(settings, benchmark.scope_id)]
    try:
        newest = latest_version(settings, benchmark)
    except Exception as exc:  # noqa: BLE001 - MLflow's failure: the step and the class only
        raise BenchmarkUpstream("Reading the benchmark's versions", exc) from None
    return [BenchmarkVersionEntry(benchmark_id=key, version=n, dataset_ref=dataset_name(settings, key, n),
                                  item_count=None, created_at=None) for n in range(newest, 0, -1)]


def version_records(settings: EvalSettings, benchmark: Benchmark | str, version: int) -> list[dict] | None:
    """A version's records, read once; None when its dataset doesn't exist. ``benchmark`` may be its key alone:
    a version's dataset is named by the key and the version, so items reads it beside the benchmark."""
    key = benchmark if isinstance(benchmark, str) else benchmark.benchmark_id
    return _records_named(dataset_name(settings, key, version), version)


def _records_named(name: str, version: int) -> list[dict] | None:
    """The records of the benchmark version dataset ``name``, read once for every reader (the items, the drafts and
    the saved grades share one read of a version); None when it doesn't exist. Raises BenchmarkUpstream on a failed
    read, which is never kept."""
    timings: dict[str, float] = {}
    outcome = "hit"

    def read() -> tuple[list[dict] | None, bool]:
        nonlocal outcome
        outcome = "read"
        try:
            records = mlflow_uc.benchmark_records(name, timings=timings)
        except Exception as exc:  # noqa: BLE001
            outcome = "failed"
            raise BenchmarkUpstream("Reading the benchmark version", exc) from None
        if records is None:
            outcome = "absent"
        return copy.deepcopy(records), records is not None  # a version not written yet is read again

    try:
        return copy.deepcopy(_VERSION_RECORDS.read(("records", name), read))
    finally:
        _log_records_read(version, outcome, timings)


def _log_records_read(version: int, outcome: str, timings: dict[str, float]) -> None:
    """PF3b (systematic debugging, phase 1.4): one line per version records read, so a deploy's log shows where a
    first read's seconds go: whether the process had them (hit), and each MLflow stage's time (get_dataset, the whole
    call; to_df, the records and the dataset's versions). The version number only: no key, dataset name or value."""
    def took(stage: str) -> str:
        return f"{timings[stage]:.3f}s" if stage in timings else "-"

    logger.info("Genie One Eval: benchmark version %d records %s (get_dataset %s, to_df %s)", version, outcome,
                took("get_dataset"), took("to_df"))


def version_exists(settings: EvalSettings, key: str, version: int) -> bool:
    """Whether the version's dataset exists (the /versions probe): a version whose records the process holds does,
    with no read; else MLflow's existence read, as before (PF3b: never a second get_dataset for a version read)."""
    name = dataset_name(settings, key, version)
    return _VERSION_RECORDS.holds(("records", name)) or mlflow_uc.benchmark_exists(name)


# PF3b: a version's raw records, by its dataset's name, for the process. A version's dataset is written once and never
# merged into, edited or deleted (mlflow_uc.write_benchmark; write_version refuses other records for a written version;
# generate/store.py refuses version_written_once): an edit writes the next version, under the next name. So the name,
# which carries the version number, names one set of records for good. Only records are kept (no caller's view: the
# owner check, the corrections and whose grade it is run on each request after this), only a read that found them,
# each copy handed out is the caller's own, and the bound and the TTL (a backstop for a dataset changed outside the
# app) keep it small. read_cache.clear_all empties it.
VERSION_RECORDS_TTL_S = 3600.0
VERSION_RECORDS_MAX = 64
_VERSION_RECORDS = read_cache.ReadCache(ttl_s=VERSION_RECORDS_TTL_S, max_entries=VERSION_RECORDS_MAX)


class NotScopeOwner(BenchmarkError):
    def __init__(self):
        super().__init__(403, "Only an owner of this benchmark's scope can read or correct its items")


def is_owner(settings: EvalSettings, benchmark: Benchmark, viewer: Viewer | None) -> bool:
    """1.39: whether ``viewer`` is an owner of a generated benchmark's scope, by the one rule
    (scope_ownership: the scope's owners list, its creator, or an admin), read at this view. An authored benchmark has
    no scope: every caller past the eval gate reads it."""
    if benchmark.source != "generated":
        return True
    # The backend's one scope-owner read (genie_one_eval_scope_owners), shared with the estate map's check.
    return scope_owners_read.scope_owner_viewer(settings, benchmark.scope_id, viewer)


def require_owner(settings: EvalSettings, benchmark: Benchmark, viewer: Viewer | None) -> None:
    if not is_owner(settings, benchmark, viewer):
        raise NotScopeOwner()


@contextmanager
def curated_hold(settings: EvalSettings, scope_id: str, caller: str):
    """uc 1.51: hold the scope while a curated save checks and writes,
    through the generate start's own held state (genie_one_eval_scopes._holder): a generate_runs row of kind curate,
    written first, then the scope's live rows read back. Another live generate run or hold refuses the save (409
    generate_running, its own hold cancelled). The hold ends succeeded, or failed when the body raises. A hold the app
    couldn't end stops holding by the start's own stale rule (no job run, past its first 15 minutes)."""
    import uuid

    from backend.services import genie_one_eval_scopes as scopes

    hold_id = str(uuid.uuid4())
    versions = store._rows_or_empty(settings, f"SELECT MAX(version) AS version FROM {settings.table('scopes')} "
                                              "WHERE scope_id = :scope_id", {"scope_id": scope_id})
    scope_version = int(versions[0]["version"]) if versions and versions[0]["version"] is not None else 1
    scopes._insert_generate_row(settings, {
        "generate_run_id": hold_id, "scope_id": scope_id, "scope_version": scope_version, "plan_version": 0,
        "status": "running", "triggered_by": caller, "started_at": _now(), "kind": scopes.HOLD_KIND})
    try:
        other = scopes._holder(settings, scopes._sp(), scope_id, own=hold_id)
    except Exception:
        scopes._cancel_own(settings, hold_id)
        raise
    if other is not None:
        scopes._cancel_own(settings, hold_id)
        detail = ("a generate run of the scope is going; save when it ends" if other == "generate"
                  else "another person's corrections to this benchmark are being saved; save again in a moment")
        raise BenchmarkError(409, f"generate_running: {detail}")
    try:
        yield
    except BaseException:
        _end_hold(settings, hold_id, "failed")
        raise
    _end_hold(settings, hold_id, "succeeded")


def _end_hold(settings: EvalSettings, hold_id: str, status: str) -> None:
    from backend.services import genie_one_eval_scopes as scopes

    try:
        scopes._live_update(settings, hold_id, "status = :status, finished_at = :finished_at",
                            {"status": status, "finished_at": _now()})
    except Exception as exc:  # noqa: BLE001 - the save's outcome stands; the hold goes stale by the start's own rule
        logger.warning("Genie One Eval: a curated save's hold wasn't ended (%s)", type(exc).__name__)


def store_curated(settings: EvalSettings, scope_id: str, version: int, corrections: dict) -> str:
    """api 1.39: The scope's curated version ``version`` through the engine's store, as the app service principal on
    the app's warehouse. A version that's no longer the next one is StaleVersion; any other refusal or failure is 502
    naming the step and its class, never its message. Returns the dataset name."""
    from genie_one_eval.generate import store as generate_store
    from genie_one_eval.store import Store

    from backend.services.genie_one_eval_schema import AppExecutor

    if not settings.experiment_folder:
        raise BenchmarkUnavailable()
    try:
        stored = generate_store.store_curated_version(
            Store(AppExecutor(settings), settings.catalog, settings.schema), catalog=settings.catalog,
            schema=settings.schema, experiment_id=_experiment(settings, scope_key(scope_id)), scope_id=scope_id,
            version=version, corrections=corrections)
    except generate_store.StoreError as exc:
        if exc.refusal in ("version_written_once", "version_out_of_order", "dataset_differs"):
            raise StaleVersion() from None  # another version landed since the draft read the newest
        if exc.refusal == "bad_input" and any(c.calculation for c in corrections.values()):
            raise BenchmarkInvalid("calculation_replacements", "the selected calculation is unavailable") from None
        raise BenchmarkUpstream("Writing the curated version", exc) from None
    except Exception as exc:  # noqa: BLE001 - the step and the class only
        raise BenchmarkUpstream("Writing the curated version", exc) from None
    return stored.dataset_name


def items(settings: EvalSettings, key: str, version: int, viewer: Viewer | None = None,
          caller_id: Callable[[], str | None] | None = None) -> list[BenchmarkRecordItem]:
    """A version's items, by question_id, as its dataset's records hold them. 1.39: a generated benchmark's
    for an owner of its scope only (403 otherwise: its records carry the sources listBenchmarkItems withholds).
    ``caller_id`` reads the caller's Databricks user id (graded_by_you); only an item with a grader uses it.

    The benchmark (by its key), the version's records and the caller's id need nothing of each other, so they're
    read at once: an authored or generated version's dataset is named by the key and the version alone (a generated
    benchmark's key is its scope key). A generated benchmark's owner check and corrections need only its scope, so they
    follow its read, beside the records. A refusal comes as before: not found, then not an owner, then the records'
    own failure or absence; nothing read for a refused caller is returned."""
    def benchmark() -> dict[str, dict]:
        found = read(settings, key)
        if found.source != "generated":
            require_owner(settings, found, viewer)
            return {}
        _, fixed = store.together(lambda: require_owner(settings, found, viewer),
                                  lambda: corrections_at(settings, found, version))
        return fixed

    fixed, records, caller = store.together(benchmark, lambda: version_records(settings, key, version),
                                            lambda: _caller(caller_id))
    if records is None:
        raise BenchmarkNotFound()
    fields = [mlflow_uc.record_fields(r) for r in records]
    # Each record's saved grade by the one rule a run's saved_grade reads (Wrong included).
    grades = [mlflow_uc.saved_grade_of(r) for r in records]
    you = caller if any(f["graded_by"] for f in fields) or any(grades) else None
    found = [BenchmarkRecordItem.model_validate({
        **f, "graded_by_you": you is not None and f["graded_by"] == you,
        "saved_grade": None if g is None else {"verdict": g[0], "graded_by_you": you is not None and g[1] == you},
        "correction": fixed.get(f["question_id"]),
        # A conversation's numbered turns and goal; none for a single question.
        **mlflow_uc.record_conversation_fields(r)}) for f, g, r in zip(fields, grades, records)]
    return sorted(found, key=lambda i: i.question_id)


def corrections_at(settings: EvalSettings, benchmark: Benchmark, version: int, *, shown: bool = True) -> dict[str, dict]:
    """api 1.106: Each corrected item of a generated version, item_id -> its correction (benchmark_items
    correction_json). A row whose correction can't be read shows none, never a guess. The API's ``shown`` leaves out the
    draft that saved it (Correction.draft_id, draft_revision), which the curated save's retry reads."""
    rows = store._rows_or_empty(
        settings, f"SELECT item_id, correction_json FROM {settings.table('benchmark_items')} WHERE scope_id = :scope_id "
                  "AND benchmark_version = CAST(:version AS INT) AND correction_json IS NOT NULL",
        {"scope_id": benchmark.scope_id, "version": version})
    out = {}
    for row in rows:
        try:
            fixed = json.loads(row["correction_json"])
        except (TypeError, ValueError):
            continue
        if not isinstance(fixed, dict):
            continue
        out[row["item_id"]] = {k: v for k, v in fixed.items() if k not in CORRECTION_DRAFT_KEYS} if shown else fixed
    return out


def caller_of(caller_id: Callable[[], str | None] | None) -> str | None:
    """The caller's Databricks user id, or None when it can't be read (the drafts save and the run results
    read it through here too)."""
    return _caller(caller_id)


# A version's records are written once, so its saved grades are read once per version ref, in a bounded cache
# (least recently used out first); a failed read is never cached.
SAVED_GRADES_CACHE_MAX = 64
_saved_grades_cache: "OrderedDict[str, dict[str, tuple[str, str]]]" = OrderedDict()
_saved_grades_lock = threading.Lock()


def clear_saved_grades_cache() -> None:
    with _saved_grades_lock:
        _saved_grades_cache.clear()


def saved_grades(settings: EvalSettings, ref: str) -> dict[str, tuple[str, str]]:
    """Question_id -> (right | wrong, the grader's Databricks user id) for each graded record of the
    authored benchmark version ``ref`` names, read once (mlflow_uc.saved_grade_of). Any other ref (a question set, a
    generated benchmark's version: no benchmarks row holds its key) has none, and its dataset is never read."""
    with _saved_grades_lock:
        if ref in _saved_grades_cache:
            _saved_grades_cache.move_to_end(ref)
            return dict(_saved_grades_cache[ref])
    parts = benchmark_parts(ref)
    if parts is None or not valid_key(parts[0]) or _row(settings, parts[0]) is None:
        return {}
    out = {}
    for record in _records_named(ref, parts[1]) or []:
        grade = mlflow_uc.saved_grade_of(record)
        if grade is not None:
            out[mlflow_uc.record_fields(record)["question_id"]] = grade
    with _saved_grades_lock:
        _saved_grades_cache[ref] = out
        _saved_grades_cache.move_to_end(ref)
        while len(_saved_grades_cache) > SAVED_GRADES_CACHE_MAX:
            _saved_grades_cache.popitem(last=False)
    return dict(out)


# The saved grades of the benchmark versions recent runs pinned, read once in the background at startup: a process's
# first read of a version's MLflow dataset takes 15-30 s (the MLflow client's setup and the dataset), and it would
# otherwise land on the first person to open such a run after a deploy or restart.
WARM_RUNS = 20  # the newest runs whose pinned versions are read
WARM_REFS_MAX = 8
WARM_TIMEOUT_S = 180.0
_warm_background: set = set()


def warm_saved_grades(settings: EvalSettings) -> int:
    """Read the saved grades of the authored benchmark versions the newest runs pinned (at most WARM_REFS_MAX, newest
    first), so a run's first view reads them from the process. Returns how many versions were read. A version that
    fails is skipped and counted out; anything else a ref isn't (a question set, a generated version) is never read."""
    refs: list[str] = []
    for row in store.list_runs(settings, WARM_RUNS):
        ref = row.get("question_set_ref") or ""
        if ref not in refs and benchmark_parts(ref) is not None:
            refs.append(ref)
    read = 0
    for ref in refs[:WARM_REFS_MAX]:
        try:
            saved_grades(settings, ref)
            read += 1
        except Exception as exc:  # noqa: BLE001 - the version's first view reads it as before; the class only
            logger.warning("Genie One Eval: a benchmark version's saved grades weren't read ahead (%s)",
                           type(exc).__name__)
    return read


async def warm_saved_grades_at_startup(settings: EvalSettings | None = None) -> None:
    """warm_saved_grades in a worker thread, bounded by WARM_TIMEOUT_S. Never raises."""
    import asyncio
    import time

    from backend.services.genie_one_eval_settings import load_settings

    settings = settings or load_settings()
    if not (settings.enabled and settings.configured and settings.experiment_folder):
        return
    started = time.monotonic()
    try:
        read = await asyncio.wait_for(asyncio.to_thread(warm_saved_grades, settings), WARM_TIMEOUT_S)
        logger.info("Genie One Eval: saved grades of %d benchmark version(s) read ahead in %.1fs",
                    read, time.monotonic() - started)
    except Exception as exc:  # noqa: BLE001 - a run's first view reads them as before; the class only
        logger.warning("Genie One Eval: saved grades weren't read ahead (%s)", type(exc).__name__)


def start_warm_saved_grades() -> None:
    """Start warm_saved_grades_at_startup as a background task on the running loop (from the app's lifespan)."""
    import asyncio

    task = asyncio.get_running_loop().create_task(warm_saved_grades_at_startup())
    _warm_background.add(task)  # keep a reference until it ends
    task.add_done_callback(_warm_background.discard)


def _caller(caller_id: Callable[[], str | None] | None) -> str | None:
    """The caller's Databricks user id, or None when it can't be read: then no item reads as the caller's."""
    if caller_id is None:
        return None
    try:
        return caller_id() or None
    except Exception:  # noqa: BLE001 - an unreadable sign-in: nobody's grade reads as "you"
        return None


def write_version(settings: EvalSettings, key: str, version: int, records: list[dict]) -> str:
    """Write the authored benchmark's version ``version`` with ``records``, once: an existing one holding other records
    is StaleVersion and nothing is written; one holding exactly these (an earlier attempt's write) is kept. Then the
    row's latest_version. Returns the dataset's name, the ref POST /runs takes."""
    if not settings.experiment_folder:
        raise BenchmarkUnavailable()
    name = dataset_name(settings, key, version)
    try:
        state = mlflow_uc.benchmark_state(name, records)
        if state == "different":
            raise StaleVersion()
        if state == "absent":
            try:
                mlflow_uc.write_benchmark(name, _experiment(settings, key), records)
            except Exception:
                if mlflow_uc.benchmark_state(name, records) == "different":  # another save took the version first
                    raise StaleVersion() from None
                raise
    except BenchmarkError:
        raise
    except Exception as exc:  # noqa: BLE001 - MLflow's failure: the step and the class only
        raise BenchmarkUpstream("Writing the benchmark version", exc) from None
    store.ensure_table(settings, BENCHMARKS)
    store.execute(
        settings,
        f"UPDATE {settings.table('benchmarks')} SET latest_version = CAST(:version AS INT), updated_at = :now, "
        "origin_counts_json = :counts "
        "WHERE benchmark_id = :benchmark_id AND (latest_version IS NULL OR latest_version < CAST(:version AS INT))",
        {"benchmark_id": key, "version": version, "now": _now(),
         "counts": json.dumps(origin_counts(records), sort_keys=True)},
    )
    return name
