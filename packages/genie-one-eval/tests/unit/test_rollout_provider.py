"""The notebook's actual prepare path, without a deployed inventory or a live workspace."""

from dataclasses import replace
from unittest.mock import Mock

import pytest
from genie_one_eval.jobs.entry import run_task
from genie_one_eval.pipeline import PublicationRolloutError
from genie_one_eval.rules.published_results import PUBLICATION_SCHEMA_VERSION
from genie_one_eval.store import rollout
from genie_one_eval.store.ddl import ensure_tables
from genie_one_eval.store.publication import PUBLICATION_WRITER_ENV

from .test_publication_compatibility import compatible_rollout
from .test_wi_m1_08_job_phases import QS_PATH, RUN_1, _start, _workspace


def _prepare(workspace, authority):
    return run_task(
        "prepare",
        {"run_id": RUN_1, "catalog": "main", "schema": "genie_one_eval", "question_set_ref": QS_PATH,
         "repeats": "1", "concurrency": "2", "warehouse_id": "wh-1"},
        workspace_client=workspace, rollout_authority=authority,
    )


def test_writer_off_never_invokes_control_plane():
    w = _workspace()
    services = _start(w)
    authority = Mock()
    assert _prepare(w, authority) == RUN_1
    assert not authority.mock_calls
    run = services.store.get_run(RUN_1)
    assert run["phase"] == "prepare" and run.get("publication_required_version") is None


@pytest.mark.parametrize("fault", [
    None, "different_workspace", "different_catalog", "wrong_writer", "generation_changed",
    "reader_changed", "expired", "future", "expired_during_read", "wrong_approval", "unavailable",
])
def test_prepare_requires_live_inventory_and_separate_target_bound_approval(monkeypatch, fault):
    w = _workspace()
    w.get_workspace_id = lambda: 123
    ensure_tables(w.engine, "main", "genie_one_eval")
    services = _start(w)
    monkeypatch.setenv(PUBLICATION_WRITER_ENV, "true")
    evidence = compatible_rollout()
    deployed = evidence["deployed"]
    target = rollout.RolloutTarget(workspace_id=123, catalog="main", schema="genie_one_eval")
    observed = rollout.WriterInventory(target=target, deployment=deployed, writer=next(iter(deployed.job_writers)))
    approval = rollout.RolloutApproval(target=target, qualification=evidence["qualification"],
                                       valid_from=90, valid_until=120)
    changed = observed
    if fault == "different_workspace":
        observed = changed = replace(observed, target=replace(target, workspace_id=456))
        approval = replace(approval, target=observed.target)
    if fault == "different_catalog":
        observed = changed = replace(observed, target=replace(target, catalog="other"))
        approval = replace(approval, target=observed.target)
    if fault == "wrong_writer":
        observed = changed = replace(observed, writer="a" * 64)
    if fault == "generation_changed":
        changed = replace(observed, deployment=replace(deployed, generation="b" * 64))
    if fault == "reader_changed":
        changed = replace(observed, deployment=replace(deployed, app_readers=frozenset({"b" * 64})))
    if fault == "wrong_approval":
        approval = replace(approval, target=replace(target, schema="other"))
    if fault == "expired":
        approval = replace(approval, valid_until=100)
    if fault == "future":
        approval = replace(approval, valid_from=101)
    clock = Mock(side_effect=[100, 120 if fault == "expired_during_read" else 101])
    inventory = Mock(side_effect=[observed, changed])
    approve = Mock(return_value=approval)
    if fault == "unavailable":
        approve.side_effect = RuntimeError("private diagnostic")
    authority = rollout.RolloutAuthority(inventory=inventory, approval=approve, clock=clock)
    if fault is None:
        assert _prepare(w, authority) == RUN_1
        assert inventory.call_count == 2
        approve.assert_called_once_with(target, deployed.generation)
        assert services.store.get_run(RUN_1)["publication_required_version"] == PUBLICATION_SCHEMA_VERSION
    else:
        with pytest.raises(PublicationRolloutError, match="publication_rollout_unconfirmed"):
            _prepare(w, authority)
        run = services.store.get_run(RUN_1)
        assert run["publication_required_version"] is None
        assert run["status"] == "failed"
        assert "private diagnostic" not in run["error"]
