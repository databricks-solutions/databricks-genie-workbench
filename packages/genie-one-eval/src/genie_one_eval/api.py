"""Public Python API."""

from __future__ import annotations

import json
import uuid

from genie_one_eval.contracts.run import RunConfig, RunStatus, validate_run_id
from genie_one_eval.pipeline import run_all, services_from_workspace
from genie_one_eval.targets.base import EvalTarget


def run_eval(
    config: RunConfig,
    *,
    workspace_client,
    target: EvalTarget | None = None,
    run_id: str | None = None,
    triggered_by: str = "python-api",
) -> str:
    """Run all four phases in-process (tests, notebooks). Returns run_id.

    An existing ``run_id`` resumes that run, like a job re-run: its runs row and question
    snapshot are kept, prepare refuses a changed question set, and ask skips answered repeats.
    The config must be the one the run was started with; a different one is refused before
    anything runs (start a new run instead).
    """
    run_id = validate_run_id(run_id) if run_id is not None else str(uuid.uuid4())
    services = services_from_workspace(workspace_client, config, target)
    services.store.ensure_tables()
    existing = services.store.get_run(run_id)
    if existing is not None:
        _check_same_config(run_id, existing, config)
    else:  # create_run merges the whole row; only for a new run
        from genie_one_eval.group_ask import start_fields

        fields = start_fields(config)  # Include the asking group's ID and name
        recorded = {**json.loads(config.to_json()),
                    **{k: v for k, v in fields.items() if k != "eval_identity"}}
        services.store.create_run(
            run_id=run_id,
            question_set_ref=config.question_set_ref,
            triggered_by=triggered_by,
            eval_identity=fields["eval_identity"],
            repeats=config.repeats,
            config_json=json.dumps(recorded, sort_keys=True),
            status=RunStatus.QUEUED,
            started_at=services.now(),
        )
    run_all(run_id, config, services)
    return run_id


class RunConfigChangedError(ValueError):
    pass


# Keys prepare adds to config_json about what it found, not what was asked for.
# mlflow_errors is what the run's MLflow steps found as they ran (prepare's, and the ask task's trace records): not asked for.
RECORDED_BY_PREPARE = frozenset({"preflight", "user_timezone", "eval_principal", "eval_principal_name", "asking_runs",
                                 "mlflow_errors", "target"})  # Fields added by prepare: user_timezone (the zone chosen for the run), eval_principal and eval_principal_name (the asking group), asking_runs (runs submitted by ask), target (the Genie One target), and mlflow_errors (any trace errors)


def _check_same_config(run_id: str, run: dict, config: RunConfig) -> None:
    """Refuse to resume a run with a config other than the one it records."""
    given = json.loads(config.to_json())
    if run.get("config_json"):
        # Older runs recorded eval_identity and eval_secret_scope; they are not used now
        stored = {k: v for k, v in json.loads(run["config_json"]).items()
                  if k not in RECORDED_BY_PREPARE and k not in ("eval_identity", "eval_secret_scope")}
    else:  # a row without config_json (written by another caller): check the columns it has
        stored = {k: run.get(k) for k in ("question_set_ref", "eval_identity", "repeats") if run.get(k) is not None}
        given = {k: given[k] for k in stored}
    changed = sorted(k for k in set(stored) | set(given) if stored.get(k) != given.get(k))
    if changed:
        detail = ", ".join(f"{k} {stored.get(k)!r} -> {given.get(k)!r}" for k in changed)
        raise RunConfigChangedError(
            f"run {run_id} exists with a different config ({detail}); resume it with its own config "
            "or start a new run"
        )
