"""The one decision that switches a run from the MCP route to the Genie One API.

A run asks through Genie One MCP first. The first repeat the MCP route's guardrail refused (observation error code
guardrail_refused) switches the run, once, to the API, when the API is available: ``available`` is the one
listing_check (the same check Setup's row and history clearing read). From the switch on, the run asks through
the API. Without an available API the run doesn't switch: the refusal is recorded and named in words.

The record and the words are in contracts/target (the backend reads them too). The decision is made in one place,
this class, and the rule for what counts as a refusal is ``refuses``. Both ask paths call it:

- The in-process path (``ask.ask_question``) calls ``reask`` for each refused repeat: the repeat is asked again
  through the API when the run is on the API after it.
- The group path, the production one: the parent (``pipeline._ask_as_groups``) is the one owner of the run's
  target. It hands the target to each asking run as the ``target`` parameter (``group_ask.child_params``); a child asks
  through the target it was given and never decides. When an asking run comes back, the parent calls ``settle`` with the
  repeats that run's tasks reported refused, in the plan's order. The first of them is the run's first refused repeat
  (``at``), whatever order the parallel tasks finished in. If the run switches, every refused repeat of that asking run
  is asked again, in the next asking run, through the API; every later asking run of the run (the rest of this group's,
  and every other group's) is submitted on the API.

Asks already in flight on MCP when the first refusal happened (the asking run's other tasks run in parallel, and the
parent reads them only once the asking run ends) finish on MCP: a repeat MCP answered is kept, with target mcp, and a
repeat MCP refused is re-asked through the API (uc runs.config_json.target: "every later one not yet answered through
MCP"). A scripted conversation one of whose turns was refused is one refused repeat: it is asked again whole through the
API, since a Genie One conversation can't move between targets mid-way.
"""

from __future__ import annotations

from typing import Callable, Iterable

from genie_one_eval.contracts.observation import GUARDRAIL_REFUSED, Observation
from genie_one_eval.contracts.target import API, MCP, TargetRecord


def refuses(obs: object) -> bool:
    """True when an observation (the model or its JSON dict) is a repeat the MCP route's guardrail refused: its
    error code is guardrail_refused. The one rule both ask paths read; no other code is a refusal."""
    if isinstance(obs, Observation):
        return obs.error is not None and obs.error.code == GUARDRAIL_REFUSED
    error = obs.get("error") if isinstance(obs, dict) else None
    return isinstance(error, dict) and error.get("code") == GUARDRAIL_REFUSED


class RunTargetSwitch:
    """The run's switch decision. ``available`` is called at most once, at the first refusal while the run is on MCP."""

    def __init__(self, record: TargetRecord, *, available: Callable[[], bool]):
        self.record = record
        self._available = available
        self._checked: bool | None = None

    def refused(self, *, question_id: str, repeat: int) -> bool:
        """Called for a repeat the MCP route refused. True when this refusal switches the run now (the record is
        updated); False when the run stays on MCP (no API, or already switched)."""
        if self.record.current() != MCP:
            return False
        if self._checked is None:
            self._checked = bool(self._available())
        if not self._checked:
            return False
        self.record.switched_to = API
        self.record.at = {"question_id": question_id, "repeat": int(repeat)}
        self.record.reason = GUARDRAIL_REFUSED
        return True

    def reask(self, *, question_id: str, repeat: int) -> bool:
        """Called for a repeat the MCP route refused. True when it is asked again through the API: this refusal switched
        the run, or the run had switched already (the ask was in flight on MCP). False when the run stays on MCP."""
        return self.refused(question_id=question_id, repeat=repeat) or self.record.current() == API

    def settle(self, refused: Iterable[tuple[str, int]]) -> list[tuple[str, int]]:
        """The group path: an asking run's refused repeats, as (question_id, repeat) in the plan's order. The first of
        them is the switch's ``at``. Returns the repeats to ask again through the API: every one of them when the run is
        on the API after this, none when it stays on MCP (the refusals are then the repeats' observations)."""
        keys = [(qid, int(repeat)) for qid, repeat in refused]
        if not keys:
            return []
        return keys if self.reask(question_id=keys[0][0], repeat=keys[0][1]) else []
