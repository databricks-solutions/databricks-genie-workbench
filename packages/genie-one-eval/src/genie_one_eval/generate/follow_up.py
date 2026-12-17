"""Follow-up items (package/benchmark.yaml 1.43 §5 "Follow-up items").

A follow_up is a route and its drill-downs, asked as one conversation:
- ``turn_cells``: turn 1 is the follow_up cell's aggregation on its asset's own route type, with no group_by; each later
  turn adds the asset's next plain dimension (not a time dimension, not one the cell filters on, in the semantics'
  order) to the turn before's group_by. Two drill-downs, three turns. Fewer than two plain dimensions:
  ``FollowUpRefused``, before anything runs.
- ``route_follow_up``: each turn routed and keyed by ``route.route_cell``'s own rules, so each has its golden route and
  key; a turn the route excludes excludes the follow_up with its reason. The item's strength is the weakest turn's.
- ``phrase_turns``: turn 1 by ``phrase_question`` (``phrase.phrase``); each later turn by ``phrase_follow_up`` from the
  question before it and the dimension it adds, each through the phrase gate (``phrase.gate_question``).
- ``item_id_of`` and ``later_turns``: the item's ID (with every turn's route) and its ``turns`` (2..n).

The run side is ``simulate.follow_up``. Nothing here calls a model but through ``complete``, or runs SQL but through
``execute``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Mapping, Sequence

from genie_one_eval.contracts.benchmark import GoldenRoute, Key, Turn
from genie_one_eval.contracts.scope import PlanCell
from genie_one_eval.generate import levels
from genie_one_eval.generate import route as rt
from genie_one_eval.generate.identity import item_id
from genie_one_eval.generate.phrase import gate_question, phrase, restate
from genie_one_eval.scorers.prompts import GraderPrompt

DRILL_DOWNS = 2  # benchmark 1.43: a route and two drill-down variants
REFUSED = "FollowUpRefused"

PHRASE_FOLLOW_UP_V1 = GraderPrompt(
    "phrase_follow_up",
    1,
    "You write the next question a business user asks a data assistant in the same conversation, as a short "
    "follow-up.\n"
    "You get one JSON object: the previous question, the measure, and the dimension the user now wants the answer "
    "split by.\n"
    "Write the follow-up the way a person continues a chat: it may lean on the previous question (\"And by region?\"). "
    "Never state a number, a result or a value from the data, and write no SQL.\n"
    'Reply with one JSON object and nothing else: {"question": "the question"}.',
)


@dataclass(frozen=True)
class FollowUpTurn:
    turn: int
    route: GoldenRoute
    key: Key | None
    key_strength: str
    adds: str | None  # the dimension this turn drills into; None for turn 1


@dataclass(frozen=True)
class FollowUpRoute:
    cell_id: str
    turns: list[FollowUpTurn] = field(default_factory=list)
    key_strength: str | None = None
    excluded: str | None = None


def turn_cells(cell: PlanCell, sem) -> list[PlanCell] | None:
    """The follow_up's turn cells: the aggregation, then each drill-down; None when the cell can't make one (not a
    follow_up cell with a measure, no semantics, or fewer than two plain dimensions)."""
    if sem is None or cell.route_type != "follow_up" or not cell.measure:
        return None
    time = {d.name for d in sem.time_dimensions}
    filtered = {f.dimension for f in cell.filters}
    plain = [d.name for d in sem.dimensions if d.name not in time and d.name not in filtered]
    if cell.group_by:  # scope 1.48: the planner named the drill-downs in order (plan.follow_up_cell)
        plain = [d for d in cell.group_by if d in plain]
    if len(plain) < DRILL_DOWNS:
        return None
    route_type = "metric_view" if sem.kind == "metric_view" else "table_sql"
    return [cell.model_copy(update={"route_type": route_type, "shape": "aggregation", "group_by": plain[:k]})
            for k in range(DRILL_DOWNS + 1)]


def _weakest(strengths: Sequence[str]) -> str:
    return min(strengths, key=lambda s: levels.RANK.get(s, -1))


def route_follow_up(cell: PlanCell, *, semantics: Mapping, curated: Sequence, execute: rt.Execute,
                    writers: Sequence[Callable] | None, run_as: str, as_of: str | None, timezone: str,
                    certification: str, tables: Mapping | None = None,
                    standings: Mapping[str, str] | None = None) -> FollowUpRoute:
    """Every turn routed as route_cell routes a cell; the first exclusion is the follow_up's."""
    cells = turn_cells(cell, semantics.get(cell.asset_ref))
    if cells is None:  # benchmark 1.43: route_error:FollowUpRefused, before anything runs
        return FollowUpRoute(cell_id=cell.cell_id, excluded=f"route_error:{REFUSED}")
    turns: list[FollowUpTurn] = []
    for number, turn_cell in enumerate(cells, 1):
        out = rt.route_cell(turn_cell, semantics=semantics, curated=curated, execute=execute, writers=writers,
                            run_as=run_as, as_of=as_of, timezone=timezone, certification=certification, tables=tables,
                            standings=standings)
        if out.excluded is not None:
            return FollowUpRoute(cell_id=cell.cell_id, excluded=out.excluded)
        adds = turn_cell.group_by[-1] if turn_cell.group_by else None
        turns.append(FollowUpTurn(turn=number, route=out.route, key=out.key, key_strength=out.key_strength, adds=adds))
    return FollowUpRoute(cell_id=cell.cell_id, turns=turns, key_strength=_weakest([t.key_strength for t in turns]))


def _key_for_gate(key: Key | None):
    from genie_one_eval.generate.phrase import NO_KEY

    return key if key is not None else NO_KEY


def phrase_turns(routed: FollowUpRoute, *, scope_timezone: str, complete: Callable[[GraderPrompt, dict], str]) -> list[str]:
    """Each turn's question, in order; a PhraseError when a turn's question is refused (by the gate or the call)."""
    from genie_one_eval.generate.phrase import PhraseError

    if routed.excluded is not None or not routed.turns:
        raise ValueError("phrase_turns: a follow_up with turns")
    first = routed.turns[0]
    questions = [phrase(first.route, key=_key_for_gate(first.key), scope_timezone=scope_timezone,
                        complete=complete).question]
    for turn in routed.turns[1:]:
        payload = {"previous_question": questions[-1], "measure": turn.route.measure, "adds": turn.adds}
        try:
            raw = complete(PHRASE_FOLLOW_UP_V1, payload)
        except Exception as exc:  # noqa: BLE001 -- the code only, never the gateway's text
            error = PhraseError("completer_error")
            error.cause = exc
            raise error from None
        questions.append(gate_question(raw, turn.route, key=_key_for_gate(turn.key)))
    return questions


def item_id_of(routed: FollowUpRoute, *, scope_id: str, pattern_id: str) -> str:
    """The follow_up's ID: turn 1's route and every later turn's (benchmark 1.43 §5)."""
    return item_id(scope_id=scope_id, pattern_id=pattern_id, item_kind="follow_up", route=routed.turns[0].route,
                   turns=[t.route for t in routed.turns[1:]])


@dataclass(frozen=True)
class CandidateTurn:
    """A follow_up candidate's later turn (benchmark 1.44): what the gate checks, and its own verdict once
    gated (``qualification``)."""

    turn: int
    question: str
    restatement: str
    route: GoldenRoute
    key: Key | None
    key_strength: str
    qualification: object = None  # contracts.benchmark.Qualification, set by the gate


def candidate_of(routed: FollowUpRoute, questions: Sequence[str], *, cell, scope_id: str, pattern_id: str,
                 provenance):
    """The follow_up's Candidate (qualify_checks.Candidate): turn 1 its own fields, the later turns in ``turns``."""
    from genie_one_eval.generate.qualify_checks import Candidate

    first = routed.turns[0]
    turns = tuple(CandidateTurn(turn=t.turn, question=q, restatement=restate(t.route), route=t.route, key=t.key,
                                key_strength=t.key_strength) for t, q in zip(routed.turns[1:], questions[1:]))
    return Candidate(item_id=item_id_of(routed, scope_id=scope_id, pattern_id=pattern_id), cell_id=cell.cell_id,
                     question=questions[0], restatement=restate(first.route), item_kind="follow_up", expect="answer",
                     route=first.route, key=first.key, key_strength=routed.key_strength, pattern_id=pattern_id,
                     provenance=provenance, asset_ref=cell.asset_ref, turns=turns)


TURN_ONLY = ("duplicate", "leaks_context")  # the item's checks, run once on turn 1 (benchmark 1.44 §5)
FOLLOW_UP_TURN = "follow_up_turn"


def _turn_candidate(c, k: int, questions: Sequence[str]):
    """Turn k (1-based) as the gate checks it: a keyed candidate whose question is the conversation so far (the round
    trip's input rule, benchmark 1.44) and whose route and key are turn k's."""
    from dataclasses import replace

    if k == 1:
        return replace(c, item_kind="keyed", turns=())
    t = c.turns[k - 2]
    return replace(c, item_kind="keyed", question="\n".join(questions[:k]), restatement=t.restatement, route=t.route,
                   key=t.key, key_strength=t.key_strength, turns=())


def qualify_follow_up(c, *, gate: Callable[[list], list]):
    """benchmark 1.44 §5: the follow_up through the gate, turn by turn. ``gate`` is the job's single-asset gate with
    no repair (a follow_up is never repaired), given one candidate at a time. Turn 1's checks are the item's; each later
    turn's go in its CandidateTurn.qualification, duplicate and leaks_context not_run there. Qualified only when every
    turn's state is qualified; otherwise excluded, the item's reasons gaining turn<k>:<reason>."""
    from dataclasses import replace

    from genie_one_eval.contracts.benchmark import Check, Qualification, Repair
    from genie_one_eval.generate.ported.repair import failed
    from genie_one_eval.generate.qualify import Qualified

    questions = [c.question, *(t.question for t in c.turns)]
    verdicts = [gate([_turn_candidate(c, k, questions)])[0].qualification for k in range(1, len(questions) + 1)]
    first = verdicts[0]
    turns = []
    reasons = list(first.reasons)
    for t, v in zip(c.turns, verdicts[1:]):
        checks = [Check(check=x.check, outcome="not_run", reason=FOLLOW_UP_TURN, detail={}) if x.check in TURN_ONLY
                  else x for x in v.checks]
        turns.append(replace(t, qualification=Qualification(
            schema_version=1, state=v.state, checks=checks, reasons=list(v.reasons),
            repair=Repair(attempted=False, failed_before=failed(checks), outcome=None), key_at_generate=t.key)))
        reasons += [f"turn{t.turn}:{r}" for r in v.reasons if v.state != "qualified"]
    state = "qualified" if all(v.state == "qualified" for v in verdicts) else "excluded"
    if state == "excluded" and first.state != "qualified" and not first.reasons:
        reasons.append(f"turn1:{first.state}")
    item = Qualification(schema_version=1, state=state, checks=list(first.checks),
                         reasons=list(dict.fromkeys(reasons)) if state != "qualified" else [],
                         repair=Repair(attempted=False, failed_before=failed(first.checks), outcome=None),
                         key_at_generate=c.key)
    return Qualified(replace(c, turns=tuple(turns)), item)


def later_turns(routed: FollowUpRoute, questions: Sequence[str]) -> list[Turn]:
    """BenchmarkItem.turns: turns 2..n, each its question, restatement and golden route."""
    if len(questions) != len(routed.turns):
        raise ValueError("questions: one per turn")
    return [Turn(turn=t.turn, question=q, restatement=restate(t.route), golden_route=t.route)
            for t, q in zip(routed.turns[1:], questions[1:])]
