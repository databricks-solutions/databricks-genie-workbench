"""WI-M3-05.6 and WI-M3-18.4 at 5.2: the persona's refused ask, and the preview-off fallback.

- AC-WI-M3-05.6: a persona whose ask is refused on access (401/403) is recorded persona_unavailable with the
  reason role_access_refused; the question is not retried as the base identity.
- AC-WI-M3-18.4: when the Genie One API preview is off, the ask goes to the MCP target, and the run records
  api_target_unavailable; any other API failure is not a fallback.

The role probe and the role-scoped token are gone with ADR-118 (a persona asks as its own asking group). Clocks,
sleeps, transports and targets here are fakes.
"""

from datetime import datetime, timezone

from genie_one_eval.ask import Pins, ask_question, build_api_target
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.persona_ask import BASE, Route
from genie_one_eval.targets.genie_one_mcp import HttpResponse

from .test_wi_m3_18_api_ask import HOST, WAREHOUSE, ZONE, Recording

NOW = datetime(2026, 12, 2, 9, 0, tzinfo=timezone.utc)
RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"


class Store:
    def __init__(self):
        self.written: list[Observation] = []

    def upsert_observation(self, obs, created_at=None):
        self.written.append(obs)


class MCPStandIn:
    """The MCP target's answer when the API preview is off."""

    def __init__(self):
        self.asks = 0

    def ask(self, question, *, identity, run_id, question_id, repeat, **kw):
        self.asks += 1
        return Observation(run_id=run_id, question_id=question_id, repeat=repeat, identity=identity, status="completed",
                           final_answer="from MCP", asked_at=NOW, completed_at=NOW, polls=1)


def test_wi_m3_18_4_an_api_404_asks_the_mcp_target_and_records_the_fallback():
    transport = Recording(HttpResponse(404, {}, "not found"))
    api = build_api_target(host=HOST, token_provider=lambda refresh: "T", pins=Pins(WAREHOUSE, ZONE),
                           transport=transport, sleep=lambda s: None)
    mcp, store, recorded = MCPStandIn(), Store(), []
    route = Route(persona=BASE, run_as=None, target=api)
    obs = ask_question("Q?", run_id=RUN, identity="eval-id", question_id="q1", repeat=1, route=route, store=store,
                       now=NOW, fallback=mcp, on_fallback=lambda: recorded.append("api_target_unavailable"))
    assert (obs.status, obs.final_answer) == ("completed", "from MCP")
    assert mcp.asks == 1 and recorded == ["api_target_unavailable"]
    assert store.written == [obs]


def test_wi_m3_18_4_an_api_failure_other_than_a_404_is_not_a_fallback():
    transport = Recording(HttpResponse(500, {}, "boom"))
    api = build_api_target(host=HOST, token_provider=lambda refresh: "T", pins=Pins(WAREHOUSE, ZONE),
                           transport=transport, sleep=lambda s: None)
    mcp, recorded = MCPStandIn(), []
    route = Route(persona=BASE, run_as=None, target=api)
    obs = ask_question("Q?", run_id=RUN, identity="eval-id", question_id="q1", repeat=1, route=route, store=Store(),
                       now=NOW, fallback=mcp, on_fallback=lambda: recorded.append(1))
    assert obs.status == "error" and mcp.asks == 0 and recorded == []


def test_wi_m3_05_6_a_persona_whose_ask_is_refused_on_access_is_persona_unavailable_never_base():
    """A persona whose ask fails on access (401/403) is recorded persona_unavailable (fail closed); the question is
    asked once, through the persona's own route, and is not retried as the base identity."""
    transport = Recording(HttpResponse(403, {}, "forbidden"))
    api = build_api_target(host=HOST, token_provider=lambda refresh: "T", pins=Pins(WAREHOUSE, ZONE),
                           transport=transport, sleep=lambda s: None)
    route = Route(persona="analyst", run_as="g-analyst", target=api)
    store = Store()
    obs = ask_question("Q?", run_id=RUN, identity="eval-id", question_id="q1", repeat=1, route=route, store=store,
                       now=NOW)
    assert (obs.status, obs.error.code, obs.persona, obs.run_as) == ("error", "persona_unavailable", "analyst",
                                                                     "g-analyst")
    assert obs.error.message == "role_access_refused"
    assert len(transport.requests) == 1  # one refused ask, never retried as base
