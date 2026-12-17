"""The root conftest's MLflow session store keeps an experiment made with no artifact location out of the repo.

A test that calls ``mlflow.set_experiment(name)`` leaves that experiment active in its xdist worker, and a later
test's logged model then lands in it; with MLflow's default artifact root, ``./mlruns``, that was the repo root.
"""

import os
import uuid
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[3]


def test_an_experiment_with_no_artifact_location_keeps_its_artifacts_outside_the_repo():
    uri = os.environ.get("MLFLOW_TRACKING_URI", "")
    if not uri.startswith("sqlite:///") or "mlflow-tests-" not in uri:
        pytest.skip("only under the root conftest's session store")
    import mlflow

    experiment_id = mlflow.create_experiment(f"no-location-{uuid.uuid4().hex}")
    location = mlflow.get_experiment(experiment_id).artifact_location

    assert not location.startswith(("./", "mlruns"))
    assert not Path(location.removeprefix("file://")).resolve().is_relative_to(_ROOT)
