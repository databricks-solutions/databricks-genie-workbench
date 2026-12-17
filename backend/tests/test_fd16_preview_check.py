"""FD-16 (lead's decision): Setup's Genie One API preview row and history clearing use one listing, one classifier. The
fake transport returns what the listing returns (a status, or a transport failure); nothing reaches the workspace."""

from __future__ import annotations

import pytest
from genie_one_eval import history
from genie_one_eval.targets import genie_one_api as api

from backend.services import genie_one_eval_grants as grants
from backend.services.genie_one_eval_grants import ProbeContext

ROW = "eval_identity.genie_one_api.preview"


class Transport:
    """What the listing gets back: an HTTP status with an empty body, or a transport failure."""

    def __init__(self, status: int | None = None, *, transport_error: bool = False):
        self.status, self.transport_error = status, transport_error

    def request(self, method, url, headers, timeout, body=None):
        assert method == "GET" and "/api/2.0/genie/one/conversations" in url  # the listing, read-only
        if self.transport_error:
            raise api.TransportError("synthetic connection reset")
        return api.HttpResponse(self.status, {}, "{}")


@pytest.fixture
def listing(monkeypatch):
    """Route the asks' client, as the probe and the clearing step both build it, through a fake transport."""
    def use(transport: Transport) -> None:
        monkeypatch.setattr(api.GenieOneApiClient, "from_workspace_client", classmethod(
            lambda cls, workspace_client, **kw: cls(host="https://synthetic.invalid",
                                                   token_provider=lambda force_refresh=False: "synthetic-token",
                                                   me=lambda: None, transport=transport, sleep=lambda s: None)))
    return use


def _probe(listing, transport: Transport):
    listing(transport)
    return grants._run_probe(next(s for s in grants.GRANTS if s.id == ROW),
                             ProbeContext(settings=grants.EvalSettings(enabled=True, group="", catalog=None, schema=None,
                                                                       job_id=None, warehouse_id=None),
                                          ws=object(), app_id="app-sp"))


def test_an_answering_listing_is_ok(listing):
    assert _probe(listing, Transport(200)).status == grants.OK


def test_a_404_is_the_preview_off_and_missing(listing):
    result = _probe(listing, Transport(404))
    assert (result.status, result.reason) == (grants.MISSING, "preview_off")


@pytest.mark.parametrize("code", [401, 403])
def test_a_refused_app_is_forbidden_and_missing(listing, code):
    result = _probe(listing, Transport(code))
    assert (result.status, result.reason) == (grants.MISSING, "forbidden")


def test_an_http_500_is_unknown_and_its_reason_names_the_status(listing):
    result = _probe(listing, Transport(500))
    assert result.status == grants.UNKNOWN and result.reason == "error:http_500"


def test_a_transport_failure_is_unknown_with_no_response_named(listing):
    result = _probe(listing, Transport(transport_error=True))
    assert result.status == grants.UNKNOWN and result.reason == "error:no_response"


@pytest.mark.parametrize("code", [404, 500])
def test_setup_and_clearing_classify_the_same_listing_the_same_way(listing, code):
    """One source: the clearing step's own listing (history._list_all over the asks' client) gives the class the Setup row
    names, for the same response."""
    listing(Transport(code))
    client = api.GenieOneApiClient.from_workspace_client(object())
    cleared_reason = history._list_all(client, "run-synthetic")
    setup_status, setup_reason = api.listing_check(object())
    assert setup_status in (grants.MISSING, grants.UNKNOWN)
    if code == 404:
        assert cleared_reason == "preview_off" and setup_reason == "preview_off"
    else:
        assert cleared_reason == "error" and setup_reason.startswith("error:")


def test_a_workspace_that_cannot_build_the_client_is_unknown_with_its_class_named():
    # no config: the client can't even be built here; the probe names the failure's class, never its text
    result = grants._run_probe(next(s for s in grants.GRANTS if s.id == ROW),
                               ProbeContext(settings=grants.EvalSettings(enabled=True, group="", catalog=None, schema=None,
                                                                         job_id=None, warehouse_id=None),
                                            ws=object(), app_id="app-sp"))
    assert (result.status, result.reason) == (grants.UNKNOWN, "unexpected:AttributeError")


def test_the_preview_off_words_say_what_to_do_and_the_contamination_risk():
    words = grants.RUN_FREE_WORDS[(ROW, "preview_off")]
    assert "Turn the preview on under Settings → Previews" in words
    assert "clear_history to false" in words and "contamination risk" in words
    assert "Tested as the app's service principal" in words


def test_the_old_direct_probe_and_its_constant_are_gone():
    assert not hasattr(grants, "GENIE_ONE_API_CONVERSATIONS")
    assert not hasattr(grants, "_status_of")
