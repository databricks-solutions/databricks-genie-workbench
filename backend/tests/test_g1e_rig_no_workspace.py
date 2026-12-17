"""(the MVP journeys): the app rig reaches no workspace. Every backend service that looks up the app's service
principal gets the rig's fake workspace, whether it imported the lookup by name or not; the journey found the scopes
service building a real SDK client from the developer's own profile, since the rig's list named it nowhere."""

from __future__ import annotations

import importlib
import pkgutil

import backend.services
from backend.tests._g1e_fakes import g1e  # noqa: F401 - the rig, a fixture


def test_every_service_principal_lookup_is_the_rigs_fake_workspace(g1e):
    for info in pkgutil.iter_modules(backend.services.__path__, "backend.services."):
        if not info.name.split(".")[-1].startswith("genie_one_eval"):
            continue
        module = importlib.import_module(info.name)
        lookup = getattr(module, "get_service_principal_client", None)
        if lookup is None:
            continue
        try:
            assert lookup() is g1e.ws, info.name
        except RuntimeError as exc:  # the identity service's own: the rig refuses its group lookups outright
            assert str(exc) == "no identity lookup in the rig", info.name


def test_the_rigs_runner_job_declares_the_deployed_key_set(g1e):
    """(seam 4): the runner job as both install paths deploy it declares the keys and clear_history
    (package/job_params.yaml 1.1, 1.3), so a run of a dataset gets its experiment_folder and llm_endpoint."""
    from backend.services import genie_one_eval_jobs as jobs

    deployed = set(jobs.JOB_PARAMETER_KEYS) | set(jobs.M2_JOB_PARAMETER_KEYS) | {jobs.CLEAR_HISTORY_KEY}
    assert set(g1e.ws.job_parameters) == deployed
