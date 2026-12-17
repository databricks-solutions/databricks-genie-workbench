"""UPSTREAM-502 (CP1 review r1 P1-3): an upstream refusal's text gets out through no logger or stream
on the routes that answer 502 Upstream, with root at DEBUG and http.client's debuglevel on.

The persona transport test's rig (test_wi_m3_21_personas_transport.py): a real WorkspaceClient over
the real requests / urllib3 / http.client stack, sockets and DNS refused, only the socket replaced in
memory. Here every upstream refuses with SECRET_ERROR in its message: each REST call a 403, each
statement FAILED. At DEBUG the SDK logs each response body, so without the route's containment the
message reaches the log (the control below).
"""

from __future__ import annotations

import pytest

from backend.services import genie_one_eval_access as access
from backend.services import genie_one_eval_diagnostics as diagnostics
from backend.tests._g1e_fakes import ADMIN, QS_DIR, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_wi_m3_21_personas_transport import (  # noqa: F401 - root_at_debug is a fixture
    _FAILED,
    Server,
    _captured,
    _leaks,
    _no_boundary,
    _refused,
    _wire,
    assert_transport_withheld,
    root_at_debug,
)

RUN = "6f1c2a9e-3b4d-4e5f-8a7b-9c0d1e2f3a4b"
SP_MODULES = ("grants", "jobs", "question_sets", "store")


class Refusing(Server):
    """Every REST call refused and every statement FAILED, each with SECRET_ERROR."""

    def answer(self, method, target, body, token=""):
        if target.startswith("/api/2.0/sql/statements"):
            self.paths.append(target)
            self.statements.append("any")
            return 200, _FAILED
        self.paths.append(target)
        return _refused(target)


# Each Upstream route of api 1.26, and GET /config, whose probes read the same way (never a 502).
# POST /runs probes its grants first, so refused probes stop it at 409 before the start.
ROUTES = {
    "list runs": (lambda c: c.get("/api/genie-one-eval/runs", headers=ADMIN), {502}),
    "run detail": (lambda c: c.get(f"/api/genie-one-eval/runs/{RUN}", headers=ADMIN), {502}),
    "run progress": (lambda c: c.get(f"/api/genie-one-eval/runs/{RUN}/progress", headers=ADMIN), {502}),
    "question sets": (lambda c: c.get("/api/genie-one-eval/question-sets", headers=ADMIN), {502}),
    "start run": (lambda c: c.post("/api/genie-one-eval/runs",
                                   headers=ADMIN, json={"question_set_ref": f"{QS_DIR}/finance.yaml"}), {409, 502}),
    "config": (lambda c: c.get("/api/genie-one-eval/config?refresh=true", headers=ADMIN), {200}),
}


def _all_on_the_real_sdk(rig, server):
    from importlib import import_module

    sp = _wire(rig, server)
    for name in SP_MODULES:
        module = import_module(f"backend.services.genie_one_eval_{name}")
        if hasattr(module, "get_service_principal_client"):
            rig.monkeypatch.setattr(module, "get_service_principal_client", lambda: sp)
    rig.monkeypatch.setattr("backend.services.genie_one_eval_store._ensured_runs_tables", set())
    rig.monkeypatch.setattr("backend.services.genie_one_eval_store._ensured_tables", set())


def _call(rig, route):
    call, _ = ROUTES[route]
    return lambda: call(rig.client)


@pytest.mark.parametrize("route", list(ROUTES))
def test_wi_m1_13_an_upstream_refusal_leaks_through_no_logger_or_stream(g1e, root_at_debug, capfd, route):
    """G-SHR-11: the SDK and urllib3 did log and http.client did print, each only as the fixed notice."""
    server = Refusing()
    _all_on_the_real_sdk(g1e, server)
    seen, handled, streams, responses = _captured(server, capfd, [_call(g1e, route)])
    (response,) = responses
    assert response.status_code in ROUTES[route][1], response.text[:200]
    assert server.paths, "no upstream call went through the transport"
    assert_transport_withheld(seen, responses)
    assert diagnostics.HTTP_CLIENT_WITHHELD in streams
    assert _leaks(seen, handled, streams, responses) == []


def test_wi_m1_13_without_the_boundary_an_upstream_refusal_would_leak(g1e, root_at_debug, capfd):
    """G-SHR-11's control: the same calls with the route's containment off put the upstream's words in a record."""
    server = Refusing()
    _all_on_the_real_sdk(g1e, server)
    g1e.monkeypatch.setattr(access, "contained", _no_boundary)
    seen, handled, streams, responses = _captured(server, capfd, [_call(g1e, r) for r in ROUTES])
    assert _leaks(seen, handled, streams, responses) != []
