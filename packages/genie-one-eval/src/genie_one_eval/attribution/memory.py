"""Persona memory: isolation, recall and carry-over, reported and never scored.

- **Isolation.** No answer of a persona cites a ``conversation`` (observation 1.4) that another role owns. The owner
  of a conversation comes from ``owner_of`` (conversation ref -> role group, or None when it can't be read). A citation
  whose owner can't be read is no proof either way, so isolation is not evaluable (None) unless a cross-role citation
  already broke it. Checked on cleared and opt-out runs alike.
- **Recall.** A memory scenario (question_set 1.7 ``memory_scenario``) runs its setup turns in one Genie One
  conversation and its probe in a new conversation of the same role
  (``simulate.ask_turns``), each turn its own observation row (the turn key), never one of the question's repeats.
  ``recall_rate`` is the share of ``expected_recall`` terms the probe answer carries, matched as whole words, case
  insensitively. A probe that recalls something and passes counts in ``recall_helped``; one that recalls and fails in
  ``recall_hurt``. A probe that errored, or a scenario whose setup errored so no probe ran, is not evaluable with
  reason ``probe_errored``.
- **Carry-over.** An opt-out run against a cleared run of the same set and persona, answer by answer:
  ``carry_over_changed`` counts the answers whose headline values or citation sets differ, and
  ``carry_over_cited_earlier`` the changed ones that cite a conversation of the earlier run.

Nothing here writes a score or reads one; this isolation behavior is enforced by construction and by tests.
"""

from __future__ import annotations

import json
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Callable, Iterable

from genie_one_eval.attribution.combine import _citation_set, _headlines
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import MemoryScenario, Question

CONVERSATION = "conversation"  # the citation kind of an earlier Genie One conversation (observation 1.4)
PROBE_ERRORED = "probe_errored"
ISOLATION_ONLY = "-"  # memory_results.scenario_id of a persona's isolation row


@dataclass(frozen=True)
class Isolation:
    ok: bool | None
    cross_role_citations: int
    question_ids: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class Recall:
    rate: float | None
    helped: int | None
    hurt: int | None
    reason: str | None = None


@dataclass(frozen=True)
class ScenarioRun:
    """What a memory scenario asked: its setup turns in order, and its probe (None when the setup ended early)."""

    setup: list[Observation]
    probe: Observation | None


def _conversations(obs: Observation) -> list[str]:
    return [c.ref for c in obs.citations if c.kind == CONVERSATION]


def isolation(observations: Iterable[Observation], *, role: str,
              owner_of: Callable[[str], str | None]) -> Isolation:
    """False when any answer cites another role's conversation, naming each such question once."""
    crossing, unknown, questions = 0, False, set()
    for obs in observations:
        for ref in _conversations(obs):
            owner = owner_of(ref)
            if owner is None:
                unknown = True
            elif owner != role:
                crossing += 1
                questions.add(obs.question_id)
    ok = False if crossing else (None if unknown else True)
    return Isolation(ok=ok, cross_role_citations=crossing, question_ids=sorted(questions))


def _recalled(term: str, answer: str) -> bool:
    return re.search(rf"(?<!\w){re.escape(term.strip())}(?!\w)", answer, flags=re.IGNORECASE) is not None


def recall(scenario: MemoryScenario, probe: Observation | None, *, passed: bool | None) -> Recall:
    """The probe's recall. ``passed`` is the probe's own check (``probe_passed``), None when it
    couldn't be decided, so a recalling probe then counts in neither."""
    if probe is None or probe.status != "completed" or probe.final_answer is None:
        return Recall(rate=None, helped=None, hurt=None, reason=PROBE_ERRORED)
    terms = list(scenario.expected_recall)
    hits = sum(_recalled(t, probe.final_answer) for t in terms)
    rate = hits / len(terms)
    recalled = hits > 0
    return Recall(rate=rate, helped=int(recalled and passed is True), hurt=int(recalled and passed is False))


def probe_passed(question: Question, probe: Observation | None) -> bool | None:
    """The probe graded as the question's own answer (its expectations, every check the cascade runs): False when a
    check fails, True when one passes and none fails, else None. The verdict is only recall's input: it is never
    written as a score."""
    from genie_one_eval.scorers import grade_question  # here, not at module level: scorers import attribution

    if probe is None or probe.status != "completed":
        return None
    as_answer = probe.model_copy(update={"turn": None, "session_id": None, "repeat": 1})
    outcomes = {s.outcome for s in grade_question(question, [as_answer], None) if s.repeat > 0}
    if "fail" in outcomes:
        return False
    return True if "pass" in outcomes else None


def run_scenario(question: Question, *, route, run_id: str, identity: str, store, now: datetime,
                 repeat: int = 1) -> ScenarioRun:
    """The question's memory scenario on ``route`` (one role): the setup turns in one new conversation,
    then the probe in another, its turn after the setup's. A setup turn that errors ends the scenario before the probe."""
    from genie_one_eval.simulate import ask_turns

    scenario = question.memory_scenario
    if scenario is None:
        raise ValueError(f"{question.id}: no memory_scenario")
    common = dict(route=route, run_id=run_id, identity=identity, question_id=question.id, repeat=repeat, store=store,
                  now=now)
    setup = ask_turns(list(scenario.setup), session_id=uuid.uuid4().hex, **common)
    if len(setup) < len(scenario.setup) or any(o.status == "error" for o in setup):
        return ScenarioRun(setup=setup, probe=None)
    probe = ask_turns([scenario.probe], first_turn=len(setup) + 1, session_id=uuid.uuid4().hex, **common)
    return ScenarioRun(setup=setup, probe=probe[0] if probe else None)


def carry_over(cleared: Iterable[Observation], opt_out: Iterable[Observation], *,
               earlier_conversations: set[str]) -> tuple[int, int]:
    """(changed, cited_earlier) over the questions both runs answered. ``earlier_conversations`` is the
    earlier run's conversation IDs."""
    before = {(o.question_id, o.repeat): o for o in cleared if o.status == "completed"}
    changed = cited = 0
    for o in opt_out:
        other = before.get((o.question_id, o.repeat))
        if other is None or o.status != "completed":
            continue
        if _headlines(o) != _headlines(other) or _citation_set(o) != _citation_set(other):
            changed += 1
            if any(ref in earlier_conversations for ref in _conversations(o)):
                cited += 1
    return changed, cited


def _row(run_id: str, persona: str, scenario_id: str, cleared: bool | None, **values) -> dict:
    row = {"run_id": run_id, "persona": persona, "scenario_id": scenario_id, "isolation_ok": None,
           "cross_role_citations": None, "recall_rate": None, "recall_helped": None, "recall_hurt": None,
           "carry_over_changed": None, "carry_over_cited_earlier": None, "cleared": cleared,
           "isolation_question_ids_json": None, "recall_reason": None}
    row.update(values)
    return row


def memory_rows(*, run_id: str, persona: str, role: str, cleared: bool | None, observations: Iterable[Observation],
                owner_of: Callable[[str], str | None], scenarios: Iterable[tuple[Question, ScenarioRun]] = (),
                carry: tuple[int, int] | None = None) -> list[dict]:
    """The persona's memory_results rows (uc 1.16, 1.53): its isolation row (scenario_id "-", with carry-over when
    ``carry`` is given), then one row per scenario with its recall. Isolation is reported on every row."""
    iso = isolation(observations, role=role, owner_of=owner_of)
    shared = {"isolation_ok": iso.ok, "cross_role_citations": iso.cross_role_citations,
              "isolation_question_ids_json": json.dumps(iso.question_ids)}
    rows = [_row(run_id, persona, ISOLATION_ONLY, cleared, **shared,
                 **({"carry_over_changed": carry[0], "carry_over_cited_earlier": carry[1]} if carry else {}))]
    for question, ran in scenarios:
        r = recall(question.memory_scenario, ran.probe, passed=probe_passed(question, ran.probe))
        rows.append(_row(run_id, persona, question.id, cleared, **shared, recall_rate=r.rate, recall_helped=r.helped,
                         recall_hurt=r.hurt, recall_reason=r.reason))
    return rows
