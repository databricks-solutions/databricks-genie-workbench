"""Prepare skips only waiting members and all rejected members, and preserves its decision on re-run."""

import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from genie_one_eval import review_rule
from genie_one_eval.pipeline import PreflightError, _awaiting_approval, _rule_item, run_phase
from genie_one_eval.store.ddl import BENCHMARK_DECISIONS

from .test_wi_m1_08_job_phases import QS_PATH, RUN_1, _workspace
from .test_wi_m2_03_datasets_and_experiment import FOLDER, fake_mlflow  # noqa: F401 (the fixture)
from .test_wi_m3g_11_benchmark_prepare import BENCH, ITEMS, _item, _run, _run_row, _seed

Q13, Q01, Q02 = ITEMS  # the demo questions' items, in item ID order q01 < q02 < q13; q01 and q02 share one pattern
REVENUE = "revenue.net:lookup"
ORDERS = "orders.count:aggregation"


def _row(item_id, pattern, key="governed", failed=(), holdout=False):
    """A full stored member with a route consistent with its key strength."""
    return _item(item_id, pattern_id=pattern, key_strength=key, failed_before=failed, holdout=holdout)


def _decision(pattern_id, decision, reviewed=()):
    """An unversioned decision unless the test explicitly identifies the reviewed rows."""
    placeholder = {"INT": 0, "BOOLEAN": False, "TIMESTAMP": "2026-11-21T00:00:00+00:00"}
    row = {c.name: (None if c.nullable else placeholder.get(c.type, "x")) for c in BENCHMARK_DECISIONS.columns}
    row.update(scope_id="demo-airline", pattern_id=pattern_id, decision=decision, decided_by="reviewer",
               decided_at=datetime(2026, 11, 21, 12, tzinfo=UTC))
    if reviewed:
        row["coverage_json"] = review_rule.coverage_json([_rule_item(r) for r in reviewed])
    return row


def _asked(w):
    return sorted(r["question_id"] for r in w.engine.table("questions").rows)


def _config(w):
    return json.loads(_run_row(w)["config_json"])


def _start(fake, rows, decisions=()):
    _seed(fake, BENCH)
    w = _workspace()
    del w.fake_files.files[QS_PATH]
    s, config = _run(w, BENCH, rows)
    if decisions:
        s.store.insert_new(BENCHMARK_DECISIONS, list(decisions))
    return w, s, config


def _mixed_rows():
    """q13 governed (ready); of two siblings, q01 is inferred (waits) and q02 is governed (ready)."""
    return [_row(Q13, REVENUE), _row(Q01, ORDERS, key="corroborated"), _row(Q02, ORDERS)]


def test_lane_k_items_of_a_waiting_pattern_are_not_asked_and_are_recorded(fake_mlflow):  # noqa: F811
    w, s, config = _start(fake_mlflow(), _mixed_rows())
    run_phase("prepare", RUN_1, config, s)
    assert _run_row(w)["status"] != "failed", _run_row(w).get("error")
    assert _asked(w) == [Q02, Q13]
    assert _config(w)["awaiting_approval"] == {"pattern_ids": [ORDERS], "items": 1}


def test_lane_k_an_approved_pattern_is_asked_and_nothing_is_recorded(fake_mlflow):  # noqa: F811
    w, s, config = _start(fake_mlflow(), _mixed_rows(), decisions=[_decision(ORDERS, "approve", _mixed_rows()[1:])])
    run_phase("prepare", RUN_1, config, s)
    assert _run_row(w)["status"] != "failed", _run_row(w).get("error")
    assert _asked(w) == [Q01, Q02, Q13]
    assert "awaiting_approval" not in _config(w)


def test_lane_k_a_rejected_pattern_is_skipped_in_this_version_and_recorded_as_rejected(fake_mlflow):  # noqa: F811
    # benchmark 1.30: a rejected pattern's items aren't asked in this version either (Continue with N), recorded apart.
    w, s, config = _start(fake_mlflow(), _mixed_rows(), decisions=[_decision(ORDERS, "reject")])
    run_phase("prepare", RUN_1, config, s)
    assert _run_row(w)["status"] != "failed", _run_row(w).get("error")
    assert _asked(w) == [Q13]
    assert "awaiting_approval" not in _config(w)
    assert _config(w)["rejected"] == {"pattern_ids": [ORDERS], "items": 2}


def test_lane_k_a_rejection_recorded_under_the_other_pattern_form_still_skips(fake_mlflow):  # noqa: F811
    # benchmark 1.21: decisions match by pattern key (the pattern_id less a leading mv_ on its concept).
    w, s, config = _start(fake_mlflow(), _mixed_rows(), decisions=[_decision("mv_" + ORDERS, "reject")])
    run_phase("prepare", RUN_1, config, s)
    assert _asked(w) == [Q13]
    assert "awaiting_approval" not in _config(w)  # decided by its other form: rejected, never waiting
    assert _config(w).get("rejected") == {"pattern_ids": [ORDERS], "items": 2}


def test_only_requested_members_count_when_checking_a_retest(fake_mlflow):  # noqa: F811
    rows = _mixed_rows()
    _, services, _ = _start(fake_mlflow(), rows)
    version = SimpleNamespace(scope_id="demo-airline", benchmark_version=2)
    pending, ready = SimpleNamespace(id=Q01), SimpleNamespace(id=Q02)
    assert _awaiting_approval(version, rows, [ready], services) == ([ready], None)
    with pytest.raises(PreflightError, match="nothing_ready"):
        _awaiting_approval(version, rows, [pending], services)


def test_lane_k_hidden_inferred_sibling_waits_even_with_governed_example(fake_mlflow):  # noqa: F811
    rows = [_row(Q13, REVENUE), _row(Q01, ORDERS, key="corroborated", holdout=True), _row(Q02, ORDERS)]
    w, s, config = _start(fake_mlflow(), rows)
    run_phase("prepare", RUN_1, config, s)
    assert _run_row(w)["status"] != "failed", _run_row(w).get("error")
    assert _asked(w) == [Q02, Q13]
    assert _config(w)["awaiting_approval"] == {"pattern_ids": [ORDERS], "items": 1}


@pytest.mark.parametrize("evidence", [None, "{}", "[]", "bad", '{"schema_version":2,"members":{}}'])
def test_legacy_or_unreadable_approval_proves_no_member(fake_mlflow, evidence):  # noqa: F811
    decision = {**_decision(ORDERS, "approve"), "coverage_json": evidence}
    w, s, config = _start(fake_mlflow(), _mixed_rows(), decisions=[decision])
    run_phase("prepare", RUN_1, config, s)
    assert _asked(w) == [Q13]
    assert _config(w)["awaiting_approval"] == {"pattern_ids": [ORDERS], "items": 2}


@pytest.mark.parametrize("future", [False, True])
def test_new_governed_sibling_and_earlier_versions_are_not_silently_covered(fake_mlflow, future):  # noqa: F811
    seen = {**_mixed_rows()[1], "benchmark_version": 3 if future else 1}
    w, s, config = _start(fake_mlflow(), _mixed_rows(), decisions=[_decision("mv_" + ORDERS, "approve", [seen])])
    run_phase("prepare", RUN_1, config, s)
    assert _asked(w) == ([Q13] if future else [Q01, Q13])
    assert _config(w)["awaiting_approval"] == {"pattern_ids": [ORDERS], "items": 2 if future else 1}


def test_lane_k_a_rerun_keeps_awaiting_approval_as_recorded(fake_mlflow):  # noqa: F811
    w, s, config = _start(fake_mlflow(), _mixed_rows())
    run_phase("prepare", RUN_1, config, s)
    recorded = _config(w)["awaiting_approval"]
    # Approving after the first prepare changes a new run only: the re-run keeps what this run recorded.
    s.store.insert_new(BENCHMARK_DECISIONS, [_decision(ORDERS, "approve", _mixed_rows()[1:])])
    run_phase("prepare", RUN_1, config, s)
    assert _config(w).get("awaiting_approval") == recorded == {"pattern_ids": [ORDERS], "items": 1}
    assert _asked(w) == [Q02, Q13]


def test_lane_k_when_every_runnable_item_waits_the_run_is_refused_before_any_question(fake_mlflow):  # noqa: F811
    rows = [_row(Q13, REVENUE, key="corroborated"), _row(Q01, ORDERS, key="corroborated"),
            _row(Q02, ORDERS, failed=("quality",))]
    w, s, config = _start(fake_mlflow(), rows)
    with pytest.raises(PreflightError, match=r"^benchmark_items nothing_ready$"):
        run_phase("prepare", RUN_1, config, s)
    assert _run_row(w)["status"] == "failed"
    assert _run_row(w)["error"] == "prepare: benchmark_items nothing_ready"
    assert w.engine.table("questions").rows == []  # never an empty run
