"""What each notebook task runs: read the job parameters, then run one phase as the job's identity."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace

from genie_one_eval.jobs.execution_limits import check_task, single_attempt
from genie_one_eval.jobs.params import OPTIONAL, REQUIRED, parse_job_params
from genie_one_eval.pipeline import (
    PublicationRolloutError,
    run_phase,
    services_from_workspace,
)
from genie_one_eval.store.rollout import RolloutAuthority, RolloutTarget


def widget_params() -> dict[str, str]:
    """Job parameters as the notebook sees them (as widgets); absent ones are left out."""
    from databricks.sdk.runtime import dbutils

    out = {}
    for key in (*REQUIRED, *OPTIONAL):  # the keys too, once the job declares them
        try:
            out[key] = dbutils.widgets.get(key)
        except Exception:  # noqa: BLE001, S112 - parse_job_params handles missing widgets; never log values
            continue
    return out


def group_bindings(workspace_client) -> tuple[object, object]:
    """ADR-118 (ID-5 step A): the asking runs' submitter and the runner's own settings, from the job's notebook context
    (the job's ID and this notebook's path) and the job itself. Only the ask task of a run with asking groups needs them."""
    from databricks.sdk.runtime import dbutils

    from genie_one_eval.group_ask import WorkspaceJobs, runner_context

    ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    return WorkspaceJobs(workspace_client), runner_context(workspace_client, job_id=str(ctx.jobId().get()),
                                                           notebook_path=str(ctx.notebookPath().get()))


def run_task(phase: str, params: Mapping[str, str] | None = None, *, workspace_client=None, target=None,
             group_jobs=None, group_context=None, rollout_authority: RolloutAuthority | None = None) -> str:
    """``workspace_client`` is the job's run_as (the app service principal). ``target`` is for tests only. ``group_jobs``
    and ``group_context`` are the asking runs' submitter and the runner's settings; without them, a run with
    asking groups builds them from the job's notebook context."""
    check_task("runner")
    offline = params is not None and workspace_client is not None
    run_id, config = parse_job_params(widget_params() if params is None else params)
    if single_attempt():
        # The app sends its ordinary ceiling. Bind every phase, including the
        # prepared run record and the child, to the stricter operator ceiling.
        config = replace(config, concurrency=1)
    if workspace_client is None:
        from databricks.sdk import WorkspaceClient

        workspace_client = WorkspaceClient()
    if phase == "prepare":
        from genie_one_eval.jobs.deployed_rollout import bind_deployed, installation

        try:
            pin = installation()
            if rollout_authority is not None and (pin is not None or not offline):
                raise ValueError("publication_rollout_invalid")
            if pin is not None:
                rollout_authority = bind_deployed(workspace_client, pin, catalog=config.catalog, schema=config.schema)
                config = replace(config, publication_writer_enabled=True)
        except Exception:  # noqa: BLE001 - never expose deployment configuration or parse errors
            raise PublicationRolloutError("publication_rollout_unconfirmed") from None
    services = services_from_workspace(workspace_client, config, target)
    if phase == "prepare" and pin is None and rollout_authority is None:
        from genie_one_eval.app_settings import read_publication_writer

        # uc 1.92: one dev installation's admin setting stands in for the rollout file; unreadable is off.
        try:
            executor = services.store.executor
        except AttributeError:  # services without a store (a test's stub): the setting is off
            executor = None
        if read_publication_writer(executor, config.catalog, config.schema):
            config = replace(config, publication_writer_enabled=True)
            services.single_install_publication = True
    if phase == "prepare" and rollout_authority is not None:
        if pin is not None:
            # Check physical uniqueness before even the intent or failure write.
            # Previously prepared rows are not new candidates, including after rollback.
            try:
                row = services.store.publication_candidate(run_id)
                if all(row.get(k) is None for k in ("phase", "question_set_version", "publication_required_version")):
                    dispatch = row.get("job_run_id")
                    if type(dispatch) is not int or dispatch <= 0:
                        raise ValueError("publication_run_unconfirmed")
                    services.store.prepare_dispatch = (run_id, dispatch)
            except Exception:  # noqa: BLE001 - no SQL or inventory details in task errors
                raise PublicationRolloutError("publication_rollout_unconfirmed") from None

        # Lazy: disabled writers and retries of marked runs need no external
        # attestation. The inventory cannot select the target on our behalf.
        def read_dispatch() -> int | None:
            current = services.store.publication_candidate(run_id).get("job_run_id")
            if pin is not None and services.store.prepare_dispatch != (run_id, current):
                return None
            return current

        def publication_rollout():
            try:
                destination = RolloutTarget(
                    workspace_id=workspace_client.get_workspace_id(),
                    catalog=services.store.catalog, schema=services.store.schema,
                )
                if type(rollout_authority) is not RolloutAuthority:
                    raise ValueError("publication_rollout_invalid")
                return rollout_authority.read(destination, read_dispatch=read_dispatch)
            except Exception:  # noqa: BLE001 - deployment readers can raise arbitrary SDK errors
                # Never propagate SDK responses or deployment inventory in a task traceback.
                raise ValueError("publication_rollout_unconfirmed") from None

        services.publication_rollout = publication_rollout
    if phase == "ask":
        # job_params 1.6: the parameters carry no asking groups; the run's row does (uc 1.61). The pipeline reads it
        # and binds the submitter through this only when a group asks (found on the dev walk).
        if group_jobs is not None and group_context is not None:
            services.group_jobs, services.group_context = group_jobs, group_context
        elif services.group_jobs is None or services.group_context is None:
            services.bind_groups = lambda: group_bindings(workspace_client)
    run_phase(phase, run_id, config, services)
    return run_id
