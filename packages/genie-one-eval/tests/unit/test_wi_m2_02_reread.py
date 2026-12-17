"""WI-M2-02, F-143 HANDOFF-REREAD: grade waits briefly and reads an unread hand-off again.

Grade's hand-off step (``pipeline._joined``) with fakes: a hand-off whose conversation is listed, or
whose result is read complete, only after a number of reads. ADR-011's read rules stand.
"""

from datetime import timedelta

from genie_one_eval.contracts.observation import Handoff
from genie_one_eval.pipeline import REREAD_WAITS_S, Services, _joined
from genie_one_eval.scorers.exact import row_match
from genie_one_eval.tracing.handoff import NO_ACCESS, FakeConversationReader, ResultIncomplete

from .test_wi_m2_02_handoffs import AGENT, COLUMNS, RESULT, T0, _conv, _obs, _question

REFERENCE_ROWS = [["3900000.00"]]


class Later:
    """A reader whose conversations are listed only from read ``listed_from`` (1-based, per agent
    listing), and whose results are complete only from read ``complete_from``; before, a listing is
    empty and a result is incomplete, as Genie Agent shows them while it is still working."""

    def __init__(self, inner, *, listed_from=1, complete_from=1):
        self.inner, self.listed_from, self.complete_from = inner, listed_from, complete_from
        self.listings = self.results = 0

    def conversations(self, agent_id, *, since):
        self.listings += 1
        return self.inner.conversations(agent_id, since=since) if self.listings >= self.listed_from else []

    def query_result(self, agent_id, conv):
        self.results += 1
        if self.results < self.complete_from:
            raise ResultIncomplete("the statement is still running")
        return self.inner.query_result(agent_id, conv)


class Store:
    def __init__(self):
        self.upserts = []

    def get_run(self, run_id):
        return {"run_id": run_id, "eval_identity": "app"}

    def runs_sharing_asker(self, run):
        return []

    def upsert_observation(self, obs, created_at):
        self.upserts.append(obs)


def _grade(observations, reader):
    sleeps = []
    s = Services(store=Store(), files=None, conversations=reader, sleep=sleeps.append)
    return _joined(list(observations), s, run_id="r1"), sleeps, s.store


def _reader(*convs, **kw):
    return Later(FakeConversationReader({AGENT: list(convs)}, results={c["conversation_id"]: RESULT for c in convs}), **kw)


def _reason(obs):
    from genie_one_eval.scorers.exact import ReferenceResult

    return row_match(obs, _question(), ReferenceResult(columns=COLUMNS, rows=REFERENCE_ROWS)).reason


def test_wi_m2_02_a_hand_off_listed_after_the_first_wait_is_claimed_and_the_wait_recorded():
    assert REREAD_WAITS_S == (15, 30, 60)
    (out,), sleeps, store = _grade([_obs("q1", at=0)], _reader(_conv("cv1", 20), listed_from=2))
    assert sleeps == [15]
    assert (out.handoff.agent_conversation_id, out.handoff.claimed_by) == ("cv1", "time")
    assert out.handoff_waits_s == [15] and len(out.result) == 1
    assert store.upserts == [out]


def test_wi_m2_02_a_hand_off_never_listed_waits_105_s_in_all_and_stays_unread():
    (out,), sleeps, _ = _grade([_obs("q1", at=0)], _reader(listed_from=99))
    assert sleeps == [15, 30, 60] and sum(sleeps) == 105
    assert out.handoff is None and out.handoff_waits_s == [15, 30, 60]
    assert _reason(out) == "handoff_unread"


def test_wi_m2_02_a_result_read_complete_on_the_third_read_waits_twice():
    # Read 1 (the claim) and read 2 (after 15 s) are partial: each decides nothing; read 3 completes.
    (out,), sleeps, _ = _grade([_obs("q1", at=0)], _reader(_conv("cv1", 20), complete_from=3))
    assert sleeps == [15, 30]
    assert out.handoff.status == "matched" and out.handoff_waits_s == [15, 30]
    assert [r.item_id for r in out.result] == ["handoff-1"] and _reason(out) != "handoff_result_incomplete"


def test_wi_m2_02_each_observation_records_only_the_waits_it_was_unread_at():
    q1, q2 = _obs("q1", at=0), _obs("q2", at=100)
    listed = {1: [], 2: [_conv("cv1", 20)], 3: [_conv("cv1", 20), _conv("cv2", 120)]}

    class Staged(Later):
        def conversations(self, agent_id, *, since):
            self.listings += 1
            return [c for c in self.inner.conversations(agent_id, since=since)
                    if c.conversation_id in {x["conversation_id"] for x in listed.get(self.listings, listed[3])}]

    inner = FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv2", 120)]}, results={"cv1": RESULT, "cv2": RESULT})
    out, sleeps, _ = _grade([q1, q2], Staged(inner))
    assert sleeps == [15, 30]
    assert [o.handoff.agent_conversation_id for o in out] == ["cv1", "cv2"]
    assert [o.handoff_waits_s for o in out] == [[15], [15, 30]]


def test_wi_m2_02_a_later_grade_appends_its_waits():
    earlier = _obs("q1", at=0, handoff_waits_s=[15, 30, 60])
    (out,), sleeps, _ = _grade([earlier], _reader(listed_from=99))
    assert out.handoff_waits_s == [15, 30, 60, 15, 30, 60]


def test_wi_m2_02_nothing_unread_waits_nothing():
    matched = _obs("q1", at=0)
    (claimed,), _, _ = _grade([matched], _reader(_conv("cv1", 20)))
    assert claimed.handoff.status == "matched" and claimed.result
    no_agent = _obs("q2", at=0, agent=None)
    ambiguous = _obs("q3", at=0, handoff=Handoff(status="ambiguous", agent_id=AGENT))
    no_access = _obs("q4", at=0, path_reasons=[NO_ACCESS])
    out, sleeps, _ = _grade([claimed, no_agent, ambiguous, no_access], _reader(listed_from=99))
    assert sleeps == []
    assert all(o.handoff_waits_s is None for o in out)


def test_wi_m2_02_with_no_conversation_reader_grade_waits_nothing():
    (out,), sleeps, _ = _grade([_obs("q1", at=0)], None)
    assert sleeps == [] and out.handoff is None and out.handoff_waits_s is None


def test_wi_m2_02_a_re_read_claims_by_the_same_rules_never_more():
    # Two asks in flight together, the conversations listed only after a wait: still ambiguous, never
    # crossed, and an ambiguous claim is never waited for again.
    asks = [_obs("q1", at=0), _obs("q2", at=0.001)]
    other = {"columns": COLUMNS, "rows": [["4100000.00"]]}
    inner = FakeConversationReader({AGENT: [_conv("cv1", 20), _conv("cv2", 21)]}, results={"cv1": RESULT, "cv2": other})
    out, sleeps, _ = _grade(asks, Later(inner, listed_from=2))
    assert sleeps == [15]
    assert [o.handoff.status for o in out] == ["ambiguous", "ambiguous"] and all(o.result == [] for o in out)
    assert [_reason(o) for o in out] == ["handoff_ambiguous", "handoff_ambiguous"]


def test_wi_m2_02_a_conversation_from_after_the_ask_window_is_never_taken_by_waiting():
    # The ask's window is 0 s to 38 s; a conversation at 60 s isn't its, however long grade waits.
    (out,), sleeps, _ = _grade([_obs("q1", at=0)], _reader(_conv("late", 60)))
    assert out.handoff is None and sleeps == [15, 30, 60]
    assert T0 + timedelta(seconds=60) > out.completed_at
