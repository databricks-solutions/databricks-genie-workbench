"""Prepare stops before any ask when the run can't be prepared, on the group path.

Kept from the removed prepare module (test_wi_m2_29_prepare.py, whose history clearing moved to the asking run): the
question set that can't be read stops the run before anything else, and no ask is made.
"""

from genie_one_eval.api import run_eval

from .test_wi_m1_08_job_phases import QS_PATH, RUN_1, _config, _target, _workspace


def test_a_missing_question_set_stops_prepare_before_any_ask():
    w = _workspace()
    w.fake_files.files.pop(QS_PATH)
    target = _target()
    try:
        run_eval(_config(), workspace_client=w, target=target, run_id=RUN_1, triggered_by="admin")
    except Exception:  # the run's own error is recorded; the exception may or may not propagate
        pass
    (row,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    assert row["status"] == "failed" and row["error"].startswith("prepare:")
    assert [o for o in w.engine.table("observations").rows if o["run_id"] == RUN_1] == []  # nothing was asked
