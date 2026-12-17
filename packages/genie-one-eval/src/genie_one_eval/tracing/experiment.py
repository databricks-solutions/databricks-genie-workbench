"""One MLflow experiment per benchmark (MLflow practices §2), created by prepare if missing.

The path is ``<experiment_folder>/<key>``, the benchmark's key (mlflow_conventions experiment.key): a generated
benchmark's is its scope key, so a scope's experiment is as it was. Never under ``/Shared``: folders there inherit
access for all users, and inherited access can't be removed.

1.42 (mlflow_conventions experiment.trace_location): once the process is told
its control schema (``bind_traces_to``), every experiment created is created bound to
``UnityCatalog(<catalog>, <schema>, table_prefix=g1e_trace)``, so all experiments share one table set. An experiment
already at a name is used only when it is active and bound there; one that is deleted (a failed binding soft-deletes
the new experiment and keeps its name), unbound (made before this change) or bound elsewhere is passed over for the
next fresh name, ``<scope>.2`` to ``<scope>.6``. Its old traces stay where they are. With no control schema told, or a
tracking URI that isn't Databricks (MLflow refuses a location there, after creating the experiment), the old rule
holds: the one name, a deleted one refused.
"""

from __future__ import annotations

import os
import re
import threading

import mlflow
from mlflow.entities.trace_location import UnityCatalog

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.contracts import run as run_contract
from genie_one_eval.tracing import location as locations

_SHARED = re.compile(r"^/Shared(/|$)")
# The process's control schema (catalog, schema), told once by bind_traces_to; None: nothing is bound.
_BOUND: list[tuple[str, str] | None] = [None]
# use_for_traces: the location the process's trace destination was last made, so it is made once (each set_experiment
# resets MLflow's tracer provider, which would drop another request's open spans).
_DESTINATION: list[str | None] = [None]
_DESTINATION_LOCK = threading.Lock()


def experiment_path(experiment_folder: str, key: str) -> str:
    if not experiment_folder or not experiment_folder.startswith("/") or _SHARED.match(experiment_folder):
        raise ValueError(f"experiment_folder: must be a workspace folder outside /Shared, got {experiment_folder!r}")
    return f"{experiment_folder.rstrip('/')}/{key}"


def experiment_key_for(question_set_ref: str, recorded: dict | None = None) -> str:
    """The benchmark key ``<key>`` a run's experiment is named by (mlflow_conventions experiment.key): the
    benchmark's own identity, never the YAML's scope. ``recorded`` is the run's config_json: a key the run start recorded
    (``benchmark_key``, a legacy Chat file's benchmark or the imported set's) is used as it is, and refused unless it is
    a benchmark key and not a reserved one. With none recorded, a YAML set's is its imported key, and a dataset set's is
    its dataset_scope. Pure: no MLflow call."""
    chosen = (recorded or {}).get(run_contract.BENCHMARK_KEY_FIELD)
    if chosen is not None:  # a reserved name has a dot, so it never matches a benchmark key
        if not isinstance(chosen, str) or not run_contract.BENCHMARK_KEY.match(chosen):
            raise ValueError(f"benchmark_key: not a benchmark key, got {chosen!r}")
        return chosen
    if question_set_ref.endswith((".yaml", ".yml")):
        return run_contract.imported_key(question_set_ref)
    return run_contract.dataset_scope(question_set_ref)


def bind_traces_to(catalog: str | None, schema: str | None, warehouse_id: str | None = None) -> None:
    """The process's control schema, where every experiment created from now on is bound; and MLflow's tracing
    warehouse, the install's own, when none is set. A catalog or schema that isn't a plain name binds nothing."""
    _BOUND[0] = locations.control_schema(catalog, schema)
    locations.use_warehouse(warehouse_id)


def unity_catalog() -> "UnityCatalog | None":
    """The location new experiments are bound to: the told control schema, on a Databricks tracking URI only."""
    bound = _BOUND[0]
    if bound is None or not str(mlflow.get_tracking_uri() or "").startswith("databricks"):
        return None
    return UnityCatalog(catalog_name=bound[0], schema_name=bound[1], table_prefix=conventions.TRACE_TABLE_PREFIX)

def fresh_names(path: str) -> list[str]:
    """``path``, then ``path.2`` to ``path.<FRESH_NAMES>``. A benchmark key never holds a dot, so none is another's."""
    return [path, *(f"{path}.{n}" for n in range(2, conventions.FRESH_NAMES + 1))]


def _bound_there(found, location: UnityCatalog) -> bool:
    return found.lifecycle_stage == "active" and bool(found.experiment_id) and found.trace_location == location


def ensure_experiment(experiment_folder: str, key: str) -> str:
    """The benchmark's experiment ID (``key``: experiment_key_for), creating the experiment if it doesn't exist. Without
    a bound location, one found at the path is used only when it is ``active`` with an ID: a deleted one (or one whose
    state isn't known) is refused, and prepare stops (``mlflow_unavailable:experiment``). With one, the first
    fresh name whose experiment is active and bound there is used, and the first free one is created bound; every name
    passed over raises."""
    path = experiment_path(experiment_folder, key)
    location = unity_catalog()
    if location is None:
        found = mlflow.get_experiment_by_name(path)
        if found is None:
            return str(mlflow.create_experiment(path))
        if found.lifecycle_stage != "active" or not found.experiment_id:
            raise ValueError(f"experiment_folder: the experiment at {path} isn't active")
        return str(found.experiment_id)
    for name in fresh_names(path):
        found = mlflow.get_experiment_by_name(name)
        if found is None:
            return str(mlflow.create_experiment(name, trace_location=location))
        if _bound_there(found, location):
            return str(found.experiment_id)
    raise ValueError(f"experiment_folder: no fresh experiment name is left for {path}")


def bound_location(experiment_id: str) -> str | None:
    """``<catalog>.<schema>.<prefix>`` when the experiment is bound to the process's location (unity_catalog), so its
    traces' IDs carry it; None when no location is told, or the experiment is unbound (default storage), bound
    elsewhere or not found. Its own read failure raises (the caller's owner check reads that as unreadable)."""
    location = unity_catalog()
    if location is None:
        return None
    experiment = mlflow.get_experiment(str(experiment_id))
    if experiment is None or experiment.trace_location != location:
        return None
    return locations.full_prefix(location.catalog_name, location.schema_name)


def use_for_traces(experiment_id: str) -> None:
    """The app's trace destination: MLflow 3.17.2 keeps one per process, taken from the active experiment
    (set_destination refuses a UnityCatalog). So the app makes ``experiment_id``, bound to the location, active with it
    once per process and location. Nothing when no location is bound. Its other MLflow traces follow from then on."""
    location = unity_catalog()
    if location is None:
        return
    prefix = locations.full_prefix(location.catalog_name, location.schema_name)
    with _DESTINATION_LOCK:
        if _DESTINATION[0] == prefix:
            return
        mlflow.set_experiment(experiment_id=str(experiment_id), trace_location=location)
        _DESTINATION[0] = prefix


def reset_for_tests() -> None:
    _BOUND[0] = None
    _DESTINATION[0] = None


def activate(experiment_id: str) -> None:
    """The task's active experiment, before any other MLflow call (mlflow_conventions 1.14 experiment.active).
    With none, a call that needs one (load_prompt, a judge, create_dataset, the tracing provider) gets one from
    MLflow's Databricks notebook provider, which creates an experiment at the task's file path. The variable
    goes first: should ``set_experiment`` raise, a later lookup reads it and raises too, creating nothing.
    1.136: a bound experiment's traces then go to its Unity Catalog location, which MLflow's tracer reads
    from the active experiment."""
    os.environ["MLFLOW_EXPERIMENT_ID"] = experiment_id
    mlflow.set_experiment(experiment_id=experiment_id)


def is_active(experiment_id: str | None) -> bool:
    """Whether ``activate(experiment_id)`` is in force. MLflow 3.11 exports a child span to the active experiment,
    not its root's, so a trace is only built in the active one (mlflow_conventions 1.16 generate_trace.experiment)."""
    return bool(experiment_id) and os.environ.get("MLFLOW_EXPERIMENT_ID") == experiment_id
