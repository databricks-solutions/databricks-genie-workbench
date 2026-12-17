"""A restricted build cannot extend its deadline by starting a new phase or a child."""

import json
from types import SimpleNamespace
from uuid import uuid4

import pytest


@pytest.fixture
def limited(monkeypatch):
    from genie_one_eval.jobs import execution_limits as limits

    clock = SimpleNamespace(now=1_000, tick=0.0)
    record = {"workspace_id": 42, "job_id": 17, "kind": "runner", "issued_at": 1_000, "expires_at": 1_840}
    clock.raw = json.dumps(record).encode()
    monkeypatch.setattr(limits, "_resource", lambda: clock.raw)
    monkeypatch.setattr(limits, "time", lambda: clock.now)
    monkeypatch.setattr(limits, "monotonic", lambda: clock.tick)
    limits._window.cache_clear()
    yield limits, clock, record
    limits._window.cache_clear()


def test_normal_wheel_does_not_restrict_an_existing_install(limited):
    limits, clock, _ = limited
    clock.raw = None
    assert not limits.single_attempt()
    limits.check_task("runner")
    with pytest.raises(limits.ExecutionStopped):
        limits.remaining_seconds()


@pytest.mark.parametrize("change", [
    {"expires_at": 1901}, {"expires_at": 1000}, {"issued_at": 1001},
    {"workspace_id": True}, {"job_id": "17"}, {"expires_at": 1300.0},
    {"kind": "anything"}, {"retry": True}, {"job_id": -1},
])
def test_invalid_binding_never_becomes_an_unbounded_build(limited, change):
    limits, clock, record = limited
    clock.raw = json.dumps(record | change).encode()
    with pytest.raises(limits.ExecutionStopped, match="execution_window_invalid"):
        limits.single_attempt()


@pytest.mark.parametrize("raw", [b"", b"{", b"\xff", b"null", b'{"kind":"runner","kind":"runner"}', b"a"*2049])
def test_unreadable_binding_is_not_absence(limited, raw):
    limits, clock, _ = limited
    clock.raw = raw
    with pytest.raises(limits.ExecutionStopped):
        limits.single_attempt()


def test_same_deadline_across_workers_and_clock_rollback(limited):
    limits, clock, _ = limited
    assert limits.single_attempt()
    assert limits.remaining_seconds() == 840
    clock.now += 100
    clock.tick += 100
    limits._window.cache_clear()  # another worker starts with the same deployment record
    assert limits.remaining_seconds() == 740
    clock.now -= 20
    clock.tick += 10.2
    assert limits.remaining_seconds() == 729
    clock.tick += 730
    with pytest.raises(limits.ExecutionStopped):
        limits.single_attempt()


def test_task_and_child_must_match_the_deployment(limited, monkeypatch):
    limits, clock, record = limited
    monkeypatch.setattr(limits, "_coordinates", lambda: (42, 17))
    limits.check_task("runner")
    limits.check_child("42")
    with pytest.raises(limits.ExecutionStopped):
        limits.check_child("43")
    with pytest.raises(limits.ExecutionStopped):
        limits.check_task("generate")
    monkeypatch.setattr(limits, "_coordinates", lambda: (42, 18))
    with pytest.raises(limits.ExecutionStopped):
        limits.check_task("runner")
    limits._window.cache_clear()
    clock.raw = json.dumps(record | {"kind": "generate"}).encode()
    with pytest.raises(limits.ExecutionStopped):
        limits.check_child("42")


def test_invalid_window_precedes_every_job_service(limited):
    from genie_one_eval.jobs import entry

    limits, clock, _ = limited
    clock.now += 841
    with pytest.raises(limits.ExecutionStopped):
        entry.run_task("ask", params={}, workspace_client=object())


@pytest.mark.parametrize("phase", ["prepare", "ask", "grade", "publish"])
@pytest.mark.parametrize("bounded", [True, False])
def test_operator_ceiling_applies_before_service_construction(limited, monkeypatch, phase, bounded):
    from genie_one_eval.jobs import entry

    limits, clock, _ = limited
    if not bounded:
        clock.raw = None
    monkeypatch.setattr(limits, "_coordinates", lambda: (42, 17))
    seen = []

    def build(client, config, target):
        seen.append(config)
        return SimpleNamespace(group_jobs=None, group_context=None)

    monkeypatch.setattr(entry, "services_from_workspace", build)
    monkeypatch.setattr(entry, "run_phase", lambda step, run, cfg, svc: seen.append(cfg))
    params = {"run_id": str(uuid4()), "catalog": "main", "warehouse_id": "w",
              "question_set_ref": "main.genie_one_eval.benchmark_example__b1", "experiment_folder": "/experiments",
              "repeats": "1", "concurrency": "4", "clear_history": "true"}
    assert entry.run_task(phase, params=params, workspace_client=object()) == params["run_id"]
    assert len(seen) == 2 and seen[0] is seen[1]
    assert seen[0].concurrency == (1 if bounded else 4)
    assert params["concurrency"] == "4"
