"""WI-M2-30 AC-WI-M2-30.3: a flag check's disagreement between repeats makes no question
inconsistent (attribution.combine FLAG_CHECKS), and the scorer's outcomes that need no
conversation citation. The rest is in test_wi_m2_30_earlier_conversation.py."""

from genie_one_eval.attribution.combine import FLAG_CHECKS, combine, consistency_verdict
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.earlier_conversation import EARLIER_CONVERSATION, earlier_conversation
from genie_one_eval.targets.fake import observation_from_fixture

from .helpers import load_fixture

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"


def _score(check, repeat, outcome):
    return Score(run_id=RUN, question_id="q13", repeat=repeat, check_id=check, outcome=outcome)


def _obs(repeat):
    o = observation_from_fixture(load_fixture("q13"), run_id=RUN, question_id="q13", repeat=repeat)
    return o.model_copy(update={"citations": [c for c in o.citations if c.kind in ("table_or_metric_view", "page")]})


def test_wi_m2_30_a_disagreeing_flag_does_not_make_the_question_inconsistent():
    obs = [_obs(1), _obs(2)]
    rows = [_score("rows_match", 1, "pass"), _score("rows_match", 2, "pass"),
            _score(EARLIER_CONVERSATION, 1, "fail"), _score(EARLIER_CONVERSATION, 2, "pass")]
    combined = {s.check_id: s for s in combine(rows, obs)}
    assert combined[EARLIER_CONVERSATION].outcome == "fail"
    assert combined[EARLIER_CONVERSATION].evidence["check_inconsistent"] is True
    assert combined["rows_match"].evidence["inconsistent"] is False
    assert combined[EARLIER_CONVERSATION].evidence["inconsistent"] is False
    assert consistency_verdict(rows, obs).evidence["checks_differ"] == []
    # control: the same disagreement on a check that isn't a flag does make it inconsistent
    other = [*rows[:2], _score("freshness", 1, "fail"), _score("freshness", 2, "pass")]
    assert {s.check_id: s for s in combine(other, obs)}["rows_match"].evidence["inconsistent"] is True
    assert consistency_verdict(other, obs).evidence["checks_differ"] == ["freshness"]
    assert FLAG_CHECKS == {EARLIER_CONVERSATION, "right_tool"}  # diagnosis 1.13: right_tool is a flag too


def _earlier(ref: str):
    """A citation of an earlier conversation. Built without validation, because the trunk's
    observation contract gains the `conversation` kind only with 1.4 (the history round)."""
    from genie_one_eval.contracts.observation import Citation

    return Citation.model_construct(kind="conversation", ref=ref, label="Earlier chat",
                                    url=f"https://workspace.example.com/one/chat/threads/{ref}")


def _flag(obs):
    rows = earlier_conversation(Question(id="q13", question="x"), obs, SlotContext(run_id=RUN))
    return [(s.repeat, s.outcome, s.reason, s.evidence) for s in rows]


def test_wi_m2_30_an_errored_repeat_that_cites_an_earlier_conversation_fails():
    """History review r1 P1 #1: the shown citation wins over the repeat's status."""
    errored = _obs(1).model_copy(update={"status": "error", "citations": [_earlier("old-1")]})
    assert _flag([errored]) == [(1, "fail", "earlier_conversation_cited", {"earlier": ["old-1"], "in_run": []})]


def test_wi_m2_30_an_errored_repeat_with_no_earlier_citation_stays_not_evaluable():
    """The control: no citation shown, so the status decides."""
    errored = _obs(1).model_copy(update={"status": "error", "citations": []})
    assert _flag([errored]) == [(1, "not_evaluable", "repeat_error", {"earlier": [], "in_run": []})]


def test_wi_m2_30_an_unfinished_repeat_that_cites_an_earlier_conversation_fails():
    for status in ("failed", "incomplete"):
        o = _obs(1).model_copy(update={"status": status, "citations": [_earlier("old-2")]})
        assert _flag([o])[0][1:3] == ("fail", "earlier_conversation_cited"), status


def test_wi_m2_30_no_conversation_citation_passes_and_an_error_is_not_evaluable():
    errored = _obs(2).model_copy(update={"status": "error", "citations": []})
    rows = earlier_conversation(Question(id="q13", question="x"), [_obs(1), errored], SlotContext(run_id=RUN))
    assert [(s.repeat, s.outcome, s.reason, s.grader_kind, s.evidence) for s in rows] == [
        (1, "pass", None, "exact", {"earlier": [], "in_run": []}),
        (2, "not_evaluable", "repeat_error", "exact", {"earlier": [], "in_run": []}),
    ]
