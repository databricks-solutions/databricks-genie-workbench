"""Hand-off claims as standing property tests (core harness PR-ASK-01, PR-ASK-02, MR-ASK-02,
MR-ASK-03, MR-ASK-04, D-HANDOFF, D-HANDOFF-R3, D-ORDER).

The reviewers' fuzzer (hand-off reviews r2 and r3), rebuilt as a test: a seeded generator of small
synthetic runs whose ground truth, which ask made which conversation, comes from the generator and never
from the code under test. A run has one or two agents, repeats of one question, answers that show only
their result's first rows, coincident results and results that share their first rows, asks with SQL of
their own, unreadable conversations, failing and cut reads, and other runs of the evaluation identity
(closed and covering, closed elsewhere, with no start, with no finish, or starting after they finish),
each with a conversation of its own in its window. At most one answer doesn't faithfully show its own
result: it shows another conversation's, or its own re-sorted. Every run respects ADR-011's assumptions:
an ask hands off at most once, inside its own flight, and the evaluation identity asks agents only in runs.

Seeded random until Hypothesis is locked (core harness R12, manual M18): ``G1E_PROPERTY_SEED`` and
``G1E_PROPERTY_RUNS`` set the seed and the count (the checkpoint runs 30,000), and a failure names the seed
and the run: each run's generator is seeded by the seed, the test and the run's number alone, so
``G1E_PROPERTY_SEED=<seed> G1E_PROPERTY_RUNS=<run + 1>`` replays it as the last run.
"""

from __future__ import annotations

import os
import random
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta

import pytest
from genie_one_eval.contracts.observation import (
    Citation,
    Observation,
    QueryItem,
    query_result_from_mcp,
)
from genie_one_eval.tracing import handoff
from genie_one_eval.tracing.handoff import (
    FakeConversationReader,
    ResultCut,
    ResultIncomplete,
    RunWindow,
    attach_handoffs,
)

SEED = int(os.environ.get("G1E_PROPERTY_SEED", "20261111"))
RUNS = int(os.environ.get("G1E_PROPERTY_RUNS", "3000"))  # ~16 s for the file; the checkpoint runs 30000
T0 = datetime(2026, 11, 5, 10, 0, tzinfo=UTC)
AGENTS = ("000000000000000000000000000000b1", "000000000000000000000000000000b2")
REGIONS = ("north", "south", "east", "west", "central", "pacific", "mountain", "atlantic", "plains", "delta")
COLUMNS = [{"name": "region", "type_text": "STRING"}, {"name": "units", "type_text": "BIGINT"}]
OWN_SQL = "SELECT region, count(*) AS units FROM main.sales.orders GROUP BY 1"


@dataclass
class Ask:
    q: str
    repeat: int
    start: int  # ms from T0
    end: int | None  # ms; None: neither its answer nor its error time is known
    errored: bool
    cites: str | None
    answer: str | None = None
    own: tuple[dict, bool] | None = None  # its own SQL's result, and whether the result was kept


@dataclass
class Conv:
    cid: str
    agent: str
    at: int  # ms from T0
    result: dict
    owner: tuple[str, int] | None  # (question_id, repeat) of the ask that made it; None: another run's
    status: str = "COMPLETED"
    sql: bool = True
    fault: BaseException | None = None  # the first grade's read
    transient: bool = False  # cleared by the second grade


@dataclass
class Spec:
    asks: list[Ask]
    convs: list[Conv]
    windows: list[tuple[int | None, int | None]]
    listing: dict[str, BaseException] = field(default_factory=dict)  # an agent's listing fault, first grade
    listing_transient: bool = True


def _result(rng: random.Random, earlier: list[dict]) -> dict:
    if earlier and rng.random() < 0.1:  # a coincident result
        return rng.choice(earlier)
    rows = [[r, str(rng.randrange(1, 10_000_000))] for r in rng.sample(REGIONS, rng.randint(1, 4))]
    if earlier and rng.random() < 0.1:  # the same first rows as another result
        base = rng.choice(earlier)["rows"]
        rows = [*base[:rng.randint(1, len(base))], *[r for r in rows if r[0] not in {b[0] for b in base}]]
    return {"columns": COLUMNS, "rows": rows}


def _shown(rows: list[list[str]], rng: random.Random) -> str:
    def value(v: str) -> str:
        return f"{int(v):,}" if rng.random() < 0.5 else v

    body = "".join(f"| {r.title() if rng.random() < 0.5 else r} | {value(v)} |\n" for r, v in rows)
    return "| Region | Units |\n|---|---|\n" + body


def _spec(rng: random.Random) -> Spec:
    agents = AGENTS[:rng.choice((1, 1, 2))]
    asks: list[Ask] = []
    made: dict[int, str] = {}
    for k in range(rng.randint(1, 8)):
        twins = [a for a in asks if a.repeat == 1]
        if twins and rng.random() < 0.25:
            q = rng.choice(twins).q
            repeat = 1 + sum(a.q == q for a in asks)
        else:
            q, repeat = f"q{k}", 1
        start = rng.randrange(0, 90_000)
        errored = rng.random() < 0.15
        end = start + rng.randrange(2_000, 40_000) if (not errored or rng.random() < 0.8) else None
        agent = rng.choice(agents) if rng.random() < 0.8 else None
        if agent is not None:
            made[k] = agent
        cites = agent if agent is not None and rng.random() < (0.4 if errored else 0.9) else None
        asks.append(Ask(q, repeat, start, end, errored, cites))
    convs: list[Conv] = []
    for k, agent in made.items():
        a = asks[k]
        span = (a.end if a.end is not None else a.start + 40_000) - a.start
        convs.append(Conv(f"cv{k}", agent, a.start + rng.randrange(0, span + 1),
                          _result(rng, [c.result for c in convs]), (a.q, a.repeat)))
    windows: list[tuple[int | None, int | None]] = []
    for w in range(rng.choice((0, 0, 0, 1, 2))):
        kind = rng.choice(("closed", "closed", "no_start", "no_finish", "backwards"))
        a = rng.randrange(-30_000, 130_000)
        b = a + rng.randrange(1_000, 60_000)
        window = {"closed": (a, b), "no_start": (None, b), "no_finish": (a, None), "backwards": (b, a)}[kind]
        windows.append(window)
        if rng.random() < 0.5:
            at = rng.randrange(a, b) if kind != "no_start" else rng.randrange(-30_000, b)
            convs.append(Conv(f"other{w}", rng.choice(agents), at, _result(rng, [c.result for c in convs]), None))
    for c in convs:
        roll = rng.random()
        if roll < 0.05:
            c.status, c.transient = "IN_PROGRESS", True
        elif roll < 0.08:
            c.sql = False
        elif roll < 0.12:
            c.fault, c.transient = OSError("genie conversation api: read failed"), True
        elif roll < 0.16:
            c.fault, c.transient = ResultIncomplete("not stated untruncated"), True
        elif roll < 0.19:
            c.fault = ResultCut("more than one chunk")
        elif roll < 0.21:
            c.fault = PermissionError("genie_agents")
    by_owner = {c.owner: c for c in convs if c.owner is not None}
    for a in asks:
        own = by_owner.get((a.q, a.repeat))
        if rng.random() < 0.2:
            a.own = (_result(rng, []), rng.random() < 0.8)
        parts = []
        if a.own is not None and rng.random() < 0.5:
            parts.append(_shown(a.own[0]["rows"], rng))
        if own is not None and rng.random() < 0.7:
            rows = own.result["rows"]
            parts.append(_shown(rows[:rng.randint(1, len(rows))], rng))  # its result's first rows
        if a.errored:
            a.answer = None if rng.random() < 0.4 else ("Let me look that up\u2026\n\n" + "".join(parts[-1:]))
        else:
            a.answer = "\n\n".join(["Here is what I found.", *parts]) if parts else "Units were steady across regions."
    if rng.random() < 0.3:  # at most one answer that doesn't faithfully show its own result
        shown = [a for a in asks if a.answer and "|" in a.answer]
        if shown:
            a = rng.choice(shown)
            own = by_owner.get((a.q, a.repeat))
            others = [c for c in convs if c is not own]
            if own is not None and len(own.result["rows"]) > 1 and (not others or rng.random() < 0.5):
                a.answer = _shown(own.result["rows"][::-1], rng)  # its own rows, re-sorted
            elif others:
                rows = rng.choice(others).result["rows"]
                a.answer = _shown(rows[:rng.randint(1, len(rows))], rng)  # another conversation's
    listing: dict[str, BaseException] = {}
    if rng.random() < 0.03:
        listing[rng.choice(agents)] = OSError("genie conversation api: list failed")
    elif rng.random() < 0.01:
        listing[rng.choice(agents)] = PermissionError("genie_agents")
    return Spec(asks, convs, windows, listing, listing_transient=all(isinstance(e, OSError) for e in listing.values()))


def _at(ms: int | None, base: datetime) -> datetime | None:
    return None if ms is None else base + timedelta(milliseconds=ms)


def _observations(spec: Spec, base: datetime = T0) -> list[Observation]:
    out = []
    for a in spec.asks:
        citations = [Citation(kind="agent", ref=a.cites, label="Agent", url=f"https://workspace.example.com/genie/rooms/{a.cites}")
                     ] if a.cites else []
        own: dict = {}
        if a.own is not None:
            own["query_items"] = [QueryItem(item_id="i1", sql=OWN_SQL)]
            own["result"] = [query_result_from_mcp({"item_id": "i1", **a.own[0]})] if a.own[1] else []
        end = _at(a.end, base)
        out.append(Observation(
            run_id="r1", question_id=a.q, repeat=a.repeat, identity="eval-sp", conversation_id=f"c-{a.q}-{a.repeat}",
            status="error" if a.errored else "completed", asked_at=_at(a.start, base),
            completed_at=None if a.errored else end, error_at=end if a.errored else None, polls=3,
            final_answer=a.answer, citations=citations, **own))
    return out


def _reader(spec: Spec, base: datetime = T0, *, healed: bool = False) -> FakeConversationReader:
    conversations: dict[str, list[dict]] = {}
    results: dict[str, object] = {}
    for c in spec.convs:
        conversations.setdefault(c.agent, []).append({
            "conversation_id": c.cid, "created_at": _at(c.at, base), "message_id": "m-" + c.cid,
            "question": "Units by region", "sql": "SELECT region, units FROM t" if c.sql else None,
            "statement_id": "st-" + c.cid if c.sql else None, "attachment_id": "att-" + c.cid if c.sql else None,
            "message_status": "COMPLETED" if healed and c.transient else c.status})
        if c.sql:
            results[c.cid] = c.result if c.fault is None or (healed and c.transient) else c.fault
    errors = {} if healed and spec.listing_transient else dict(spec.listing)
    return FakeConversationReader(conversations, results=results, errors=errors)


def _windows(spec: Spec, base: datetime = T0) -> list[RunWindow]:
    return [RunWindow(_at(s, base), _at(f, base)) for s, f in spec.windows]


def _owner(spec: Spec) -> dict[tuple[str, str], tuple[str, int] | None]:
    return {(c.agent, c.cid): c.owner for c in spec.convs}


def _labels(out: list[Observation]) -> dict:
    return {(o.question_id, o.repeat): (o.handoff.status, o.handoff.agent_id, o.handoff.agent_conversation_id,
                                        o.handoff.claimed_by) if o.handoff else None
            for o in out}


def _wrong(out: list[Observation], spec: Spec) -> list:
    owner = _owner(spec)
    return [(o.question_id, o.repeat, o.handoff.agent_conversation_id, o.handoff.claimed_by) for o in out
            if o.handoff is not None and o.handoff.status == "matched"
            and owner.get((o.handoff.agent_id, o.handoff.agent_conversation_id)) != (o.question_id, o.repeat)]


def _grade(spec: Spec, asks: list[Observation], reader: FakeConversationReader, windows, where: str) -> list[Observation]:
    try:
        out = attach_handoffs(asks, reader, other_runs=windows)
    except Exception as exc:  # noqa: BLE001 -- any exception escaping the grade is the failure
        raise AssertionError(f"{where}: {type(exc).__name__} escaped attach_handoffs: {exc}") from None
    return out


def _shuffled(spec: Spec, rng: random.Random) -> Spec:
    asks, convs = list(spec.asks), list(spec.convs)
    rng.shuffle(asks)
    rng.shuffle(convs)
    return replace(spec, asks=asks, convs=convs)


def _runs(salt: int):
    for n in range(RUNS):
        rng = random.Random(f"{SEED}:{salt}:{n}")
        yield f"seed {SEED}, run {n} (G1E_PROPERTY_SEED={SEED})", rng, _spec(rng)


def _check(where: str, rng: random.Random, spec: Spec) -> dict:
    """Two grades (the transient failures cleared on the second) and the first in another input order:
    0 wrong claims, 0 exceptions, and the same labels in either order. The first grade's
    labels out."""
    first = _grade(spec, _observations(spec), _reader(spec), _windows(spec), f"{where}, grade 1")
    assert not _wrong(first, spec), f"{where}, grade 1: wrong claims {_wrong(first, spec)}"
    shuffled = _shuffled(spec, rng)
    other = _grade(shuffled, _observations(shuffled), _reader(shuffled), _windows(shuffled), f"{where}, shuffled")
    assert _labels(other) == _labels(first), f"{where}: the labels depend on the input order"
    second = _grade(spec, first, _reader(spec, healed=True), _windows(spec), f"{where}, grade 2")
    assert not _wrong(second, spec), f"{where}, grade 2: wrong claims {_wrong(second, spec)}"
    kept = {k: v for k, v in _labels(first).items() if v and v[0] == "matched"}
    assert {k: _labels(second)[k] for k in kept} == kept, f"{where}: a claim changed at the next grade"
    return _labels(first)


def test_wi_m2_02_pr_ask_01_no_claim_without_a_one_to_one_account():
    """PR-ASK-01, the reviewers' fuzzer kept: against the generator's ground truth, 0 wrong claims, 0
    exceptions and 0 dependence on input order, over two grades."""
    claims = {"time": 0, "answer_table": 0}
    for where, rng, spec in _runs(1):
        for label in _check(where, rng, spec).values():
            if label and label[0] == "matched":
                claims[label[3]] += 1
    # The generator must exercise both rules, or 0 wrong claims proves nothing.
    assert claims["time"] > RUNS // 10 and claims["answer_table"] > RUNS // 50, claims


@pytest.mark.parametrize("fault", ["listing", "cut", "tables"])
def test_wi_m2_02_pr_ask_02_one_injected_fault_raises_nothing_and_claims_nothing_wrong(monkeypatch, fault):
    """PR-ASK-02: the same runs, each with one more fault (a listing that fails, a result cut, one ask's
    evidence tables raising): no exception escapes, no wrong claim, and the labels don't depend on order."""
    real = handoff.evidence_tables
    for where, rng, spec in _runs(2):
        if fault == "listing":
            spec.listing = {rng.choice(sorted({c.agent for c in spec.convs} or {AGENTS[0]})): OSError("list failed")}
            spec.listing_transient = True
        elif fault == "cut" and spec.convs:
            rng.choice(spec.convs).fault = ResultCut("stated truncated")
        broken = rng.choice(spec.asks).q

        def evidence(obs, broken=broken):
            if fault == "tables" and obs.question_id == broken:
                raise ArithmeticError("synthetic")
            return real(obs)

        monkeypatch.setattr(handoff, "evidence_tables", evidence)
        _check(f"{where}, fault {fault}", rng, spec)


def test_wi_m2_02_mr_ask_02_a_conversation_outside_every_window_changes_no_claim():
    """MR-ASK-02: a conversation created after every ask has answered claims nothing and moves no
    claim. An ask stopped before its answer has no window end (it may still hand off), so here
    every ask answers."""
    tried = 0
    for where, rng, spec in _runs(3):
        if any(a.end is None for a in spec.asks):
            continue
        spec = replace(spec, asks=[replace(a, errored=False) for a in spec.asks])
        tried += 1
        before = _labels(attach_handoffs(_observations(spec), _reader(spec), other_runs=_windows(spec)))
        late = Conv("late", rng.choice(AGENTS), max(a.end for a in spec.asks) + 1_000, _result(rng, []), None)
        more = replace(spec, convs=[*spec.convs, late])
        after = _labels(attach_handoffs(_observations(more), _reader(more), other_runs=_windows(more)))
        assert after == before, where
    assert tried > RUNS // 2


def test_wi_m2_02_mr_ask_03_a_conversation_inside_a_window_only_makes_claims_ambiguous():
    """MR-ASK-03: a conversation no answer shows, created while an ask was in flight, can move a claim
    to ambiguous, never to another conversation; nothing unclaimed takes a conversation it couldn't before.
    Every read completes here: one that doesn't decides nothing until a later grade (D-HANDOFF), which
    is neither move. A cut result and a conversation with no SQL stay, as they must make it ambiguous."""
    for where, rng, spec in _runs(4):
        spec = replace(spec, listing={}, convs=[
            replace(c, status="COMPLETED", fault=None, transient=False)
            if c.transient or isinstance(c.fault, PermissionError) else c for c in spec.convs])
        a = rng.choice(spec.asks)
        end = a.end if a.end is not None else a.start + 40_000
        stray = Conv("stray", rng.choice(AGENTS), rng.randrange(a.start, end + 1),
                     {"columns": COLUMNS, "rows": [["nowhere", "1"], ["elsewhere", "2"]]}, None)
        before = _labels(attach_handoffs(_observations(spec), _reader(spec), other_runs=_windows(spec)))
        more = replace(spec, convs=[*spec.convs, stray])
        after = _labels(attach_handoffs(_observations(more), _reader(more), other_runs=_windows(more)))
        for key, was in before.items():
            now = after[key]
            if was and was[0] == "matched":  # the same conversation, if by the other rule (one now unowned)
                assert (now and now[:3] == was[:3]) or (now and now[0] == "ambiguous"), (where, key, was, now)
            elif now and now[0] == "matched":
                assert now[2] == "stray", (where, key, was, now)


def test_wi_m2_02_mr_ask_04_shifting_every_timestamp_changes_no_claim():
    """MR-ASK-04: asks, conversations and the other runs' windows all moved by one constant."""
    shift = timedelta(days=3, hours=5, milliseconds=17)
    for where, _rng, spec in _runs(5):
        here = _labels(attach_handoffs(_observations(spec), _reader(spec), other_runs=_windows(spec)))
        moved = T0 + shift
        there = _labels(attach_handoffs(_observations(spec, moved), _reader(spec, moved),
                                        other_runs=_windows(spec, moved)))
        assert there == here, where
