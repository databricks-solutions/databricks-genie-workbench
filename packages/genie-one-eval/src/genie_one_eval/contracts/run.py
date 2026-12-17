"""RunConfig and run statuses."""

from __future__ import annotations

import hashlib
import json
import posixpath
import re
from dataclasses import asdict, dataclass

from genie_one_eval.contracts.question_set import VERSIONED_SCOPE

PHASES = ("prepare", "ask", "grade", "publish")
# The router's RunId validator (backend/routers/_validators.py): run_id is always a UUID.
RUN_ID_PATTERN = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
_NAME = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_-]{0,254}$")
_QS_FILE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\.ya?ml$")
# Engine-wide ceiling on asks in flight for one evaluation identity.
MAX_CONCURRENCY = 4


def validate_run_id(run_id: str) -> str:
    if not isinstance(run_id, str) or not RUN_ID_PATTERN.match(run_id):
        raise ValueError(f"run_id: must be a UUID, got {run_id!r}")
    return run_id


_DATASET_SCOPE = re.compile(r"^[a-z0-9_]{1,64}$")


MUST_NEVER_BREAK_SUFFIX = "__must_never_break"
# A YAML version's suffix (question_set 1.3): __v and the first 8 hex characters of the file's SHA-256.
_VERSION_SUFFIX = re.compile(r"__v([0-9a-f]{8})$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


def scope_key(scope: str) -> str:
    """The scope key ``<s>`` (question_set 1.4): the scope with ``-`` written as ``_``. Everything every
    run of a scope shares is named from it: the dataset names, the MLflow experiment, run name and
    ``g1e.scope`` tags, the context snapshot's LoggedModel (mlflow_conventions 1.5). A YAML run gets
    it from the YAML's scope, a dataset-set run from ``dataset_scope``, which gives the same text
    back, so it's idempotent."""
    return scope.replace("-", "_")


# --- The experiment's key (mlflow_conventions experiment.key). One place for the reserved keys. ---------------
# A benchmark's experiment is named by its own identity, never by a YAML's scope. The keys: a generated benchmark's
# is its scope key, an authored one's its benchmark_id, an imported set's set_<12 hex>, a dataset set's dataset_scope.
# A benchmark key is [a-z0-9][a-z0-9_]{0,63} (the router's KEY pattern), so a key holds no dot and no key can take a
# reserved name that has one.
ASKS_KEY = "chat.asks"  # Chat's live asks outside any benchmark (MX-1 G3); the only reserved key today
RESERVED_KEYS = frozenset({ASKS_KEY})
IMPORTED_KEY_HEX = 12  # an imported set's key: set_ and this many hex characters of its ref's SHA-256
IMPORTED_KEY = re.compile(r"^set_[0-9a-f]{12}$")  # IMPORTED_KEY_HEX
BENCHMARK_KEY = re.compile(r"^[a-z0-9][a-z0-9_]{0,63}$")
# The field a run records its benchmark key under (config_json, written at the run's start); prepare reads it.
BENCHMARK_KEY_FIELD = "benchmark_key"


def imported_key(ref: str) -> str:
    """An imported set's benchmark key: ``set_`` and the first 12 hex characters of its ref's SHA-256. The BH-1 reader's
    benchmark_id for the set (api listBenchmarks 1.152) and its experiment's key: one function, both readers."""
    return "set_" + hashlib.sha256(ref.encode()).hexdigest()[:IMPORTED_KEY_HEX]


def is_reserved_key(key: str) -> bool:
    """A name no benchmark may take: a reserved key, or an imported set's key (an authored benchmark named so would
    share the set's experiment)."""
    return key in RESERVED_KEYS or bool(IMPORTED_KEY.match(key))


def version_tag(version: str) -> str:
    """``<sha8>``, the first 8 hex characters of a YAML file's SHA-256 (``LoadedQuestionSet.version``).
    Anything that isn't a lower-case SHA-256 is refused, never cut to 8 characters."""
    if not isinstance(version, str) or not _SHA256.match(version):
        raise ValueError("version: must be the file's SHA-256 (64 lower-case hex characters)")
    return version[:8]


def dataset_ref(catalog: str, schema: str, scope: str, kind: str = "target", *, version: str | None = None) -> str:
    """The scope's evaluation dataset for one set kind, ``<catalog>.<schema>.dataset_<scope>`` with
    ``-`` written as ``_`` so the name needs no quoting, then with ``version`` (the YAML file's
    SHA-256) ``__v<sha8>``, then ``__must_never_break`` for that kind, last (question_set 1.3, MLflow
    practices §3). A YAML import writes only the versioned name; the plain one is a dataset set's.
    The name implies the kind, so a target set whose name would end in the suffix is refused,
    naming the dataset; so is a scope already holding a version suffix."""
    written = scope_key(scope)
    if VERSIONED_SCOPE.search(written):
        raise ValueError("scope: must not contain __v and 8 hex characters")
    name = f"{catalog}.{schema}.dataset_{written}"
    if version is not None:
        name += f"__v{version_tag(version)}"
    if kind == "must_never_break":
        return name + MUST_NEVER_BREAK_SUFFIX
    if kind != "target":
        raise ValueError(f"kind: must be target or must_never_break, got {kind!r}")
    if name.endswith(MUST_NEVER_BREAK_SUFFIX):
        raise ValueError(f"kind: dataset {name} would name a must_never_break dataset; a target set can't use it")
    return name


def dataset_kind(name: str) -> str:
    """The set kind a dataset name implies: ``must_never_break`` for the suffix, else ``target``."""
    return "must_never_break" if name.endswith(MUST_NEVER_BREAK_SUFFIX) else "target"


# A generated benchmark version's dataset (mlflow_conventions 1.7 datasets.benchmark, job_params 1.5):
# <catalog>.<schema>.benchmark_<s>__b<N>, <s> the scope key (64 characters at most, as a scope_id is),
# N the benchmark version from 1 with no leading zero. Nothing else after it.
_BENCHMARK_NAME = re.compile(r"^[A-Za-z0-9_]+\.[A-Za-z0-9_]+\.benchmark_([a-z0-9_]{1,64})__b([1-9][0-9]*)$")


def benchmark_parts(name: str) -> tuple[str, int] | None:
    """(the scope key ``<s>``, the benchmark version ``<N>``) of a benchmark dataset's name, or None when
    the name isn't one. The one parse of the name: dataset_scope, benchmark_version_of, is_dataset_ref
    and the run's benchmark columns read it here."""
    found = _BENCHMARK_NAME.match(name) if isinstance(name, str) else None
    if found is None or VERSIONED_SCOPE.search(found.group(1)):
        return None
    return found.group(1), int(found.group(2))


def benchmark_version_of(name: str) -> int | None:
    """A benchmark dataset's ``<N>``; None for any other name."""
    parts = benchmark_parts(name)
    return None if parts is None else parts[1]


def _name_parts(name: str) -> tuple[str, str | None]:
    """(the scope part, the ``<sha8>`` or None) of a dataset name: drop a trailing
    ``__must_never_break``, then a trailing ``__v<8 hex>`` (question_set 1.3)."""
    if ".dataset_" not in name:
        raise ValueError(f"question_set_ref: {name} is not a dataset name")
    rest = name.split(".dataset_", 1)[1]
    if rest.endswith(MUST_NEVER_BREAK_SUFFIX):
        rest = rest[: -len(MUST_NEVER_BREAK_SUFFIX)]
    found = _VERSION_SUFFIX.search(rest)
    if found:
        return rest[: found.start()], found.group(1)
    return rest, None


def dataset_scope(name: str) -> str:
    """The scope key of a dataset name (``scope_key``: ``-`` stays written as ``_``), without the kind
    or the version suffix. With a YAML run's ``scope_key`` it names the scope's one experiment, so
    both kinds and every version, from a YAML or a dataset ref, share it."""
    parts = benchmark_parts(name)
    if parts is not None:
        return parts[0]
    scope, _ = _name_parts(name)
    if not scope:
        raise ValueError(f"question_set_ref: dataset {name} names no scope")
    return scope


def dataset_version(name: str) -> str | None:
    """A dataset name's ``<sha8>``; None for a plain name and for a benchmark dataset (its version is
    ``benchmark_version_of``)."""
    if benchmark_parts(name) is not None:
        return None
    return _name_parts(name)[1]


def is_dataset_ref(ref: str, catalog: str, schema: str) -> bool:
    """``<catalog>.<schema>.dataset_<scope>[__v<sha8>][__must_never_break]``, the scope at most 64
    characters of ``[a-z0-9_]`` holding no version suffix of its own; or a generated benchmark version's
    ``<catalog>.<schema>.benchmark_<s>__b<N>`` (benchmark_parts). Both are datasets, read through MLflow."""
    if not isinstance(ref, str):
        return False
    if ref.startswith(f"{catalog}.{schema}.benchmark_"):
        return benchmark_parts(ref) is not None
    prefix = f"{catalog}.{schema}.dataset_"
    if not ref.startswith(prefix):
        return False
    scope, _ = _name_parts(ref)
    return bool(_DATASET_SCOPE.match(scope)) and not VERSIONED_SCOPE.search(scope)


def validate_question_set_ref(ref: str, catalog: str, schema: str) -> str:
    """``/Volumes/<catalog>/<schema>/question_sets/<name>.yaml``, already normalized, or
    the scope's dataset ``<catalog>.<schema>.dataset_<scope>``, or a generated benchmark
    version's dataset ``<catalog>.<schema>.benchmark_<s>__b<N>``."""
    if is_dataset_ref(ref, catalog, schema):
        return ref
    root = f"/Volumes/{catalog}/{schema}/question_sets/"
    if (
        not isinstance(ref, str)
        or posixpath.normpath(ref) != ref
        or not ref.startswith(root)
        or not _QS_FILE.match(ref[len(root) :])
    ):
        raise ValueError(
            f"question_set_ref: must be a .yaml file directly under {root}, {catalog}.{schema}.dataset_<scope>, "
            f"or {catalog}.{schema}.benchmark_<scope>__b<N>, got {ref!r}"
        )
    return ref


class RunStatus:
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    PARTIAL = "partial"  # finished, but some repeats errored
    FAILED = "failed"
    CANCELLED = "cancelled"


ASKING_GROUP_SOURCES = ("chosen", "persona", "default")  # Where the run's asking group came from
# The run's kind, runs.eval_identity (ID-5 item 4): ``group`` for a run that asks as its asking groups (every new
# run), ``app`` and ``eval_sp`` for the rows that asked before that, kept and labelled with their kind.
KIND_APP = "app"
KIND_GROUP = "group"


@dataclass(frozen=True)
class AskingGroup:
    """One account group a run asks as. The app writes these in ``runs.config_json.asking_groups`` at
    start, as ``{group_name, group_id, source}``: ``group_id`` is the value Genie One's ``aid`` takes, and ``source``
    is ``chosen`` (the person picked it), ``persona`` (a scope's persona added it) or ``default`` (the shared default
    role). No base ask runs as the app's service principal, so every run's asking groups name real groups."""

    group_name: str
    group_id: str
    source: str

    def __post_init__(self):
        for key, value in (("group_name", self.group_name), ("group_id", self.group_id)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"asking_groups: {key} must be a non-empty string")
        if self.source not in ASKING_GROUP_SOURCES:
            raise ValueError(f"asking_groups: source must be one of {', '.join(ASKING_GROUP_SOURCES)}")


def asking_group_ids(config_doc: object) -> frozenset[str]:
    """The group IDs a run's ``config_json`` names as its asking groups (ID-5 item 4): the key a group run's
    baseline and joins are read by. Empty when the document names none or isn't an object, so an unreadable run is
    never a match for a group run."""
    groups = config_doc.get("asking_groups") if isinstance(config_doc, dict) else None
    return frozenset(g["group_id"] for g in (groups or [])
                     if isinstance(g, dict) and isinstance(g.get("group_id"), str) and g["group_id"])


@dataclass(frozen=True)
class RunConfig:
    question_set_ref: str  # volume path
    catalog: str
    schema: str = "genie_one_eval"
    repeats: int = 2  # PRD-F3.1
    concurrency: int = 4  # per evaluation identity
    warehouse_id: str | None = None
    llm_endpoint: str | None = None  # AI graders, M2
    experiment_folder: str | None = None  # one MLflow experiment per scope, M2
    clear_history: bool = True  # clear the identity's Genie One history before asking
    asking_groups: tuple[AskingGroup, ...] = ()  # Written by the app at start, read by prepare
    publication_writer_enabled: bool | None = None  # Task 2A rollout gate; None delegates to env (default False)

    def __post_init__(self):
        for key, value in (("catalog", self.catalog), ("schema", self.schema)):
            if not _NAME.match(value or ""):
                raise ValueError(f"{key}: not a valid name")
        if not isinstance(self.asking_groups, tuple) or not all(isinstance(g, AskingGroup) for g in self.asking_groups):
            raise ValueError("asking_groups: must be a tuple of AskingGroup")
        validate_question_set_ref(self.question_set_ref, self.catalog, self.schema)
        if self.uses_dataset and not self.experiment_folder:
            raise ValueError("question_set_ref: a dataset needs experiment_folder (MLflow is off without it)")
        if self.repeats < 1:
            raise ValueError("repeats: must be at least 1")
        if self.concurrency < 1:
            raise ValueError("concurrency: must be at least 1")

    @property
    def uses_dataset(self) -> bool:
        return is_dataset_ref(self.question_set_ref, self.catalog, self.schema)

    @property
    def kind(self) -> str:
        """The run's kind (runs.eval_identity): ``group`` when it names asking groups, else ``app`` (ID-5 item 4)."""
        return KIND_GROUP if self.asking_groups else KIND_APP

    @property
    def effective_concurrency(self) -> int:
        """Asks in flight for this run: what was asked for, never more than MAX_CONCURRENCY."""
        return min(self.concurrency, MAX_CONCURRENCY)

    def to_json(self) -> str:
        return json.dumps({"schema_version": 1, **asdict(self)}, sort_keys=True)


