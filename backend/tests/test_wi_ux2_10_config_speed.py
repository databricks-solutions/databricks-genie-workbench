"""GET /config doesn't make a screen wait on the grant probes it has already run.

Every screen waits on GET /config, and a full probe takes 10 to 20 seconds on dev, so
's 2.5 seconds needs the checklist served from cache. The checklist is fresh for
60 seconds. Up to 10 minutes old, it is served while one probe replaces it in the background;
older, it is probed again before answering. ``refresh`` always probes now, and POST /runs
always does (it never reads the cache).
"""

from __future__ import annotations

import threading

import pytest

from backend.services import genie_one_eval_grants as grants
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture


class Probes:
    """probe_with_install_state, counting probes; the next probes each wait on a hold, in turn."""

    def __init__(self):
        self.count, self.holds, self.started = 0, [], threading.Event()
        self.lock = threading.Lock()

    def held(self) -> threading.Event:
        hold = threading.Event()
        self.holds.append(hold)
        return hold

    def __call__(self, settings):
        with self.lock:
            self.count += 1
            n = self.count
            hold = self.holds.pop(0) if self.holds else None
        self.started.set()
        if hold is not None:
            assert hold.wait(10)
        return [grants.GrantStatus(
            id=f"probe-{n}", identity="app_sp", object="o", privilege="p", status="ok",
            required=True, grant_sql="", needed_for=[], source="config")], None


@pytest.fixture
def probes(g1e):
    fake = Probes()
    clock = [1000.0]
    g1e.monkeypatch.setattr(grants, "probe_with_install_state", fake)
    g1e.monkeypatch.setattr(grants.time, "monotonic", lambda: clock[0])
    g1e.clock = clock
    g1e.probes = fake
    return g1e


def _ids(rig, **params) -> list[str]:
    response = rig.get("/config", params=params)
    assert response.status_code == 200, response.text
    return [g["id"] for g in response.json()["grants"]]


def _settle():
    for thread in threading.enumerate():
        if thread.name.startswith("g1e-grants"):
            thread.join(10)


def test_wi_ux2_10_a_stale_checklist_is_served_while_one_probe_replaces_it(probes):
    assert _ids(probes) == ["probe-1"]
    probes.clock[0] += grants.CACHE_TTL_S + 1

    hold = probes.probes.held()
    assert _ids(probes) == ["probe-1"]  # answered with the probe still held
    assert _ids(probes) == ["probe-1"]
    hold.set()
    _settle()

    assert probes.probes.count == 2  # one background probe for both stale reads
    assert _ids(probes) == ["probe-2"]


def test_wi_ux2_10_a_checklist_older_than_the_stale_limit_is_probed_before_answering(probes):
    _ids(probes)
    probes.clock[0] += grants.STALE_MAX_S + 1

    assert _ids(probes) == ["probe-2"]
    _settle()
    assert probes.probes.count == 2


def test_wi_ux2_10_refresh_probes_now_even_when_fresh(probes):
    _ids(probes)

    assert _ids(probes, refresh="true") == ["probe-2"]


def test_wi_ux2_10_an_older_background_probe_never_replaces_a_newer_refresh(probes):
    _ids(probes)
    probes.clock[0] += grants.CACHE_TTL_S + 1
    hold = probes.probes.held()
    probes.probes.started.clear()
    _ids(probes)  # probe-2 starts in the background, held
    assert probes.probes.started.wait(5)

    probes.clock[0] += 1
    assert _ids(probes, refresh="true") == ["probe-3"]
    hold.set()  # probe-2 ends after probe-3, but it started before
    _settle()

    assert _ids(probes) == ["probe-3"]


def test_wi_ux2_10_warm_probes_once_in_the_background_and_a_read_waits_for_it(probes):
    hold = probes.probes.held()
    grants.warm(load_settings())
    assert probes.probes.started.wait(5)

    answered = []
    reader = threading.Thread(target=lambda: answered.append(_ids(probes)))
    reader.start()
    reader.join(0.3)
    assert reader.is_alive()  # waiting on the warm probe, not starting its own
    hold.set()
    reader.join(10)
    _settle()

    assert answered == [["probe-1"]]
    assert probes.probes.count == 1


def test_wi_ux2_10_warm_does_nothing_when_the_feature_is_off(probes, monkeypatch):
    monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", "false")
    grants.warm(load_settings())
    _settle()

    assert probes.probes.count == 0
