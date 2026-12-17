""" (amended 2026-11-12): given the admin's opt-in refused (the Domains API refusing the app service
principal), the Domains row reads refused, and the lens says so: a refused read is never shown as "no domains".

Here the listing is unfiltered, so the refused kind is named as unlisted (X-G1E-Unlisted-Kinds), and no domain is
listed. Proven by a passing test whose name contains `wi_m3g_22`."""

from __future__ import annotations

from types import SimpleNamespace

from backend.tests._g1e_fakes import g1e  # noqa: F401 - a fixture
from backend.tests._g1e_scopes_rig import rig  # noqa: F401 - rig is a fixture


def test_wi_m3g_22_5_a_refused_domains_read_names_domain_as_unlisted_never_no_domains(rig):  # noqa: F811
    def refused(method, path, query=None, **kwargs):
        raise PermissionError("Domains API refused the app service principal")

    rig.ws.api_client = SimpleNamespace(do=refused)
    response = rig.get("/scopes/assets")
    assert response.status_code == 200, response.text
    assert [o for o in response.json() if o["kind"] == "domain"] == []
    unlisted = response.headers.get("X-G1E-Unlisted-Kinds", "").split(",")
    assert "domain" in unlisted  # refused is unlisted, never an empty list read as no domains
