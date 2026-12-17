"""Offline replay: would a run's asks, made one at a time, have their hand-offs claimed by time? Counts only.

    uv run --frozen python tests/e2e/g1e/pilot/replay_one_at_a_time.py \\
        --observations OBSERVATIONS.json --reads READS.json --run-id RUN_ID

It proves the engine's claim code (``attach_handoffs``) on a run's real shapes. It doesn't prove
Genie One's behaviour when asked one at a time: only a live run does (run 5).

Inputs, both read-only reads kept outside the repo:

- OBSERVATIONS.json: the run's ``observations`` rows, a list of objects with an ``observation`` JSON string
  (``delta_read.py`` writes it).
- READS.json: ``{"times": {statement_id: [start, end]}, "runs": [[run_id, started_at, finished_at, ...], ...]}``,
  from ``SELECT statement_id, start_time, end_time FROM system.query.history WHERE statement_id IN (<the
  stored hand-offs' statement IDs>)`` and ``SELECT run_id, started_at, finished_at FROM <catalog>.<schema>.runs``.

What it assumes:

1. The asks are laid out one after another in the order asked (every first repeat, then every second), each
   lasting as long as it did in the run, 1 s apart.
2. Each ask that cited an agent gets one conversation of its own. It is placed at the stored hand-off's SQL start,
   as query history dates it, when that falls inside the ask's window; else mid-window.
3. An ask that stopped before Genie One's final answer is laid out as ending at its recorded stop. That is what
   ``settled_at`` is to make true; hazard 1 shows what one such ask costs without it.
4. Every other run of the identity ran before this one: the layout starts an hour after the latest time recorded
   (a run with no start still covers it, as the claim rule says).

Two hazards are then built on the same layout, each from the first fitting pair of consecutive asks to one agent:

- hazard 1: the earlier ask stops 20 s in, before an answer, and Genie One hands it off late, inside the next
  ask's window; the next ask makes no hand-off of its own.
- hazard 2: the earlier ask finishes, but its hand-off is created after its answer, inside the next ask's
  window; the next makes none. The claim rule assumes this doesn't happen (ADR-011's fifth amendment); the
  claim-text check after run 5 tests it.

Run 3's result, at f07c8a2af: 100 asks, 87 citing an agent, 38 of them placed by query history (the rest
mid-window), none stopped before an answer. One at a time, 87 of 87 claimed by time, all right. Hazard 1: none
wrong, 86 ambiguous (a stopped ask with no settle stays in flight, so every later claim is). Hazard 2: one wrong.
"""

from __future__ import annotations

import argparse
import collections
import json
import sys
from datetime import datetime, timedelta, timezone

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.tracing.handoff import (
    HANDOFF_ITEM_ID,
    FakeConversationReader,
    RunWindow,
    attach_handoffs,
    cited_agent,
)

GAP = timedelta(seconds=1)
STOP_AFTER = timedelta(seconds=20)


class Unreadable(ValueError):
    """An input the replay can't lay out; it stops rather than guess."""


def as_time(value) -> datetime | None:
    if value is None:
        return None
    t = datetime.fromisoformat(str(value).replace("Z", "+00:00").replace(" ", "T"))
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def _cleared(o: Observation, at: datetime, duration: timedelta) -> Observation:
    return o.model_copy(update={
        "asked_at": at, "completed_at": at + duration, "error_at": None, "handoff": None,
        "query_items": [q for q in o.query_items if q.item_id != HANDOFF_ITEM_ID],
        "result": [r for r in o.result if r.item_id != HANDOFF_ITEM_ID],
        "path_reasons": [p for p in (o.path_reasons or []) if not p.startswith(("handoff_", "no_access:"))] or None,
    })


def layout(stored: list[Observation], times: dict[str, list], start: datetime):
    """The asks one at a time from ``start``; the conversations by agent; the true conversation of each
    (question, repeat); how many were placed by query history."""
    asks, convs, truth = [], collections.defaultdict(list), {}
    placed = 0
    t = start
    for n, o in enumerate(sorted(stored, key=lambda o: (o.repeat, o.asked_at))):
        end = o.completed_at or o.error_at
        if end is None:
            raise Unreadable(f"{o.question_id} repeat {o.repeat}: no recorded end, so no duration")
        duration = end - o.asked_at
        agent = cited_agent(o)
        if agent:
            h = o.handoff
            sql_start = as_time(times[h.statement_id][0]) if h and h.statement_id in times else None
            if sql_start is not None and o.asked_at <= sql_start <= end:
                offset, placed = sql_start - o.asked_at, placed + 1
            else:
                offset = duration / 2
            cid = f"cv{n}"
            convs[agent].append({"conversation_id": cid, "created_at": t + offset, "message_id": "m" + cid,
                                 "question": "q", "sql": "SELECT 1", "statement_id": "st" + cid,
                                 "attachment_id": "a" + cid})
            truth[(o.question_id, o.repeat)] = cid
        asks.append(_cleared(o, t, duration))
        t += duration + GAP
    return asks, convs, truth, placed


def tally(out: list[Observation], truth: dict) -> dict[str, int]:
    counts = collections.Counter()
    for o in out:
        if not cited_agent(o):
            continue
        h = o.handoff
        if h is None:
            counts["no decision"] += 1
        elif h.status == "ambiguous":
            counts["ambiguous"] += 1
        else:
            right = truth.get((o.question_id, o.repeat)) == h.agent_conversation_id
            counts[f"claimed by {h.claimed_by}, {'right' if right else 'wrong'}"] += 1
    return dict(sorted(counts.items()))


def _same_agent_pairs(asks: list[Observation]) -> list[tuple[int, int]]:
    citing = [i for i, o in enumerate(asks) if cited_agent(o)]
    return [(i, j) for i, j in zip(citing, citing[1:]) if cited_agent(asks[i]) == cited_agent(asks[j])]


def _moved(convs: dict, agent: str, mine: str, theirs: str, at: datetime) -> dict:
    """The next ask's own conversation gone; the earlier ask's moved to ``at``."""
    out = {k: list(v) for k, v in convs.items()}
    out[agent] = [{**c, "created_at": at} if c["conversation_id"] == mine else c
                  for c in out[agent] if c["conversation_id"] != theirs]
    return out


def _mid(o: Observation) -> datetime:
    return o.asked_at + (o.completed_at - o.asked_at) / 2


def hazard(kind: int, asks: list[Observation], convs: dict, truth: dict, pair: tuple[int, int]) -> dict[str, int]:
    i, j = pair
    agent = cited_agent(asks[i])
    truth = dict(truth)
    mine, theirs = truth[(asks[i].question_id, asks[i].repeat)], truth.pop((asks[j].question_id, asks[j].repeat))
    asks = list(asks)
    if kind == 1:
        asks[i] = asks[i].model_copy(update={
            "status": "error", "completed_at": None, "error_at": asks[i].asked_at + STOP_AFTER, "final_answer": None,
            "citations": [c for c in asks[i].citations if c.kind != "agent"]})
    out = attach_handoffs(asks, FakeConversationReader(_moved(convs, agent, mine, theirs, _mid(asks[j]))), other_runs=())
    return tally(out, truth)


def replay(stored: list[Observation], times: dict[str, list], runs: list[list], run_id: str) -> dict:
    others = [RunWindow(as_time(r[1]), as_time(r[2])) for r in runs if r[0] != run_id]
    known = [t for w in others for t in (w.started_at, w.finished_at) if t is not None]
    known += [t for o in stored for t in (o.asked_at, o.completed_at, o.error_at) if t is not None]
    asks, convs, truth, placed = layout(stored, times, max(known) + timedelta(hours=1))
    pairs = _same_agent_pairs(asks)
    result = {
        "asks": len(asks),
        "citing_an_agent": len(truth),
        "placed_by_query_history": placed,
        "stopped_before_an_answer": sum(o.completed_at is None for o in stored),
        "other_runs": len(others),
        "one_at_a_time": tally(attach_handoffs(asks, FakeConversationReader(dict(convs)), other_runs=others), truth),
    }
    for kind, n in ((1, 0), (2, 1)):
        result[f"hazard_{kind}"] = (hazard(kind, asks, convs, truth, pairs[n]) if len(pairs) > n
                                    else f"not built: {len(pairs)} consecutive same-agent pairs")
    return result


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--observations", required=True)
    ap.add_argument("--reads", required=True)
    ap.add_argument("--run-id", required=True, help="the replayed run, left out of the identity's other runs")
    a = ap.parse_args(argv)
    with open(a.observations) as f:
        stored = [Observation.from_json(r["observation"]) for r in json.load(f)]
    with open(a.reads) as f:
        reads = json.load(f)
    if not any(r[0] == a.run_id for r in reads["runs"]):
        print("the run ID isn't among the reads' runs", file=sys.stderr)
        return 2
    try:
        print(json.dumps(replay(stored, reads["times"], reads["runs"], a.run_id), indent=1))
    except Unreadable as exc:
        print(f"unreadable: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
