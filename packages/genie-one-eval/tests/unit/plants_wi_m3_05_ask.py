"""WI-M3-05 and WI-M3-18 at 5.2: planted faults in the ask path, run by path (see plantkit).

Each plant is one change to one source file, and must make its named test fail on an assertion:
- a base observation loses its ``base`` label;
- the API token is logged (lead's L4);
- the API token is stored on an observation (lead's L4);
- the timezone pin is dropped from the API body.

Run from the worktree, with ``--scratch`` a directory made with mkdir under a unique name, for example:

    .venv/bin/python packages/genie-one-eval/tests/unit/plants_wi_m3_05_ask.py --scratch /tmp/g1e-p5-plants-<unique>
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from plantkit import Plant, run  # noqa: E402

D = "tests/unit/test_wi_m3_05_ask_direct.py::"
A = "tests/unit/test_wi_m3_18_api_ask.py::"
ASK = "src/genie_one_eval/ask.py"
API = "src/genie_one_eval/targets/genie_one_api.py"
R = "tests/unit/test_wi_m3_05_rest_of_52.py::"

PLANTS = [
    Plant("a base observation loses its base label", ASK,
          '        obs = persona_ask.labelled(answered.model_copy(update={"asked_alone": alone}), route.persona, route.run_as)\n',
          '        obs = answered.model_copy(update={"asked_alone": alone})\n',
          D + "test_wi_m3_21_6_a_base_question_asks_as_the_evaluation_identity_and_is_labelled_base"),
    # The ask's own request (text/event-stream); the recovery GET (api 1.90) has the same token line.
    Plant("the role token is logged", API,
          "            token = self._token(False) if not refreshed else self._token(True)\n"
          '            headers = {"Authorization": f"Bearer {token}", "Accept": "text/event-stream",\n',
          "            token = self._token(False) if not refreshed else self._token(True)\n"
          '            _log.warning("ask token %s", token)\n'
          '            headers = {"Authorization": f"Bearer {token}", "Accept": "text/event-stream",\n',
          A + "test_wi_m3_05_the_token_is_never_logged"),
    Plant("the role token is stored on the observation", API,
          '                               status="completed", final_answer=result.answer, asked_at=now,\n',
          '                               status="completed", final_answer=result.answer, raw_ref=self._token(False), asked_at=now,\n',
          A + "test_wi_m3_05_the_token_is_never_stored_in_an_observation"),
    Plant("the timezone pin is dropped from the API body", API,
          "    if user_timezone is not None:\n        if not isinstance(user_timezone, str)",
          "    if False:\n        if not isinstance(user_timezone, str)",
          A + "test_wi_m3_18_1_the_body_carries_the_question_warehouse_and_zone_and_nothing_else"),
    Plant("a 404 from the API is not asked through MCP", ASK,
          "        if fallback is not None and answered.error is not None and answered.error.code == PREVIEW_OFF:\n",
          "        if False:\n",
          R + "test_wi_m3_18_4_an_api_404_asks_the_mcp_target_and_records_the_fallback"),
    Plant("a persona refused on access keeps its HTTP code (L15)", ASK,
          "        if route.persona != BASE and answered.error is not None and answered.error.code in ROLE_ACCESS_REFUSED:\n",
          "        if False:\n",
          R + "test_wi_m3_05_6_a_persona_whose_ask_is_refused_on_access_is_persona_unavailable_never_base"),
]

if __name__ == "__main__":
    sys.exit(run(PLANTS))
