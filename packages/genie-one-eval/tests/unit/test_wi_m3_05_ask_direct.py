"""WI-M3-05 and WI-M3-18 at 5.2, called directly and outside the pipeline: ``genie_one_eval.ask`` through the Genie One
API target with a fake transport. This is the path the app's interactive asks will take too, so it carries its own
labelling and fail-closed record. No request leaves this process.

A persona's route is handed in as built by its asking group's child; this module labels and records it. The
role-token routing is gone with ADR-118, so no test here mints or carries a role token.
"""

from datetime import datetime, timezone

from genie_one_eval import ask
from genie_one_eval.ask import Pins, ask_question, build_api_target
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.persona_ask import BASE, PERSONA_UNAVAILABLE, Route
from genie_one_eval.targets.genie_one_mcp import HttpResponse

from .test_wi_m3_18_api_ask import HOST, WAREHOUSE, ZONE, Recording, _completed_stream

NOW = datetime(2026, 12, 2, 9, 0, tzinfo=timezone.utc)
RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
BASE_TOKEN = "base-token-5.2"


class Store:
    def __init__(self):
        self.written: list[Observation] = []

    def upsert_observation(self, obs, created_at=None):
        self.written.append(obs)


def _base(transport, zone=ZONE):
    return build_api_target(host=HOST, token_provider=lambda refresh: BASE_TOKEN, pins=Pins(WAREHOUSE, zone),
                            transport=transport, sleep=lambda s: None)


def _ask(route, store, question="How did revenue move?"):
    return ask_question(question, run_id=RUN, identity="eval-app-id", question_id="q1", repeat=1, route=route,
                        store=store, now=NOW)


def test_wi_m3_05_1_a_persona_question_is_labelled_with_its_persona_and_asking_group():
    transport, store = Recording(HttpResponse(200, {}, _completed_stream("Up 4%."))), Store()
    route = Route(persona="analyst", run_as="g-analyst", target=_base(transport))
    obs = _ask(route, store)
    method, url, headers, body = transport.requests[0]
    assert (method, url.rsplit("/", 1)[-1]) == ("POST", "responses")
    assert body == {"input": "How did revenue move?", "warehouse_id": WAREHOUSE, "user_timezone": ZONE}
    assert (obs.status, obs.persona, obs.run_as, obs.final_answer) == ("completed", "analyst", "g-analyst", "Up 4%.")
    assert store.written == [obs]


def test_wi_m3_21_6_a_base_question_asks_as_the_evaluation_identity_and_is_labelled_base():
    transport, store = Recording(HttpResponse(200, {}, _completed_stream())), Store()
    obs = _ask(Route(persona=BASE, run_as=None, target=_base(transport)), store)
    assert transport.requests[0][2]["Authorization"] == f"Bearer {BASE_TOKEN}"
    assert (obs.persona, obs.run_as) == (BASE, None)


def test_wi_m3_05_2_an_unavailable_persona_records_persona_unavailable_and_sends_nothing():
    transport, store = Recording(), Store()
    route = Route(persona="analyst", run_as="g-analyst", target=None, unavailable=True)
    obs = _ask(route, store)
    assert transport.requests == []  # neither the base identity nor the persona's group was asked
    assert (obs.status, obs.error.code, obs.persona, obs.run_as) == ("error", PERSONA_UNAVAILABLE, "analyst", "g-analyst")
    assert store.written == [obs]


def test_wi_m3_21_4_a_shared_unconfirmed_group_is_unavailable_with_its_reason_and_nothing_is_sent():
    transport, store = Recording(), Store()
    route = Route(persona="shared", run_as="g-shared", target=None, unavailable=True,
                  reason="shared_role_unconfirmed")
    obs = _ask(route, store)
    assert transport.requests == [] and obs.error.code == PERSONA_UNAVAILABLE
    assert obs.error.message == "shared_role_unconfirmed"


def test_wi_m3_18_2_a_set_with_no_zone_sends_no_zone_and_pins_the_warehouse():
    transport, store = Recording(HttpResponse(200, {}, _completed_stream())), Store()
    _ask(Route(persona=BASE, run_as=None, target=_base(transport, zone=None)), store)
    assert transport.requests[0][3] == {"input": "How did revenue move?", "warehouse_id": WAREHOUSE}


def test_wi_m3_05_the_module_does_not_depend_on_the_pipeline():
    """The app's interactive asks import this module, so it must not import the job's pipeline (or its Services)."""
    from pathlib import Path

    imports = [line for line in Path(ask.__file__).read_text(encoding="utf-8").splitlines()
               if line.startswith(("from ", "import ")) or line.startswith("    from ")]
    assert not [line for line in imports if "pipeline" in line or "Services" in line], imports
