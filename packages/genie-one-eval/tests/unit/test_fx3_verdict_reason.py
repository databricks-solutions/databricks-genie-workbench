"""The verdict names why a fix is Worse, the first RT-1 rule that held. The decisions are unchanged;
this checks the reason only. Synthetic readings only."""

from __future__ import annotations

from genie_one_eval.verify import verdict as v


def _fail_to_pass(qs):
    return {q: "fail" for q in qs}, {q: "pass" for q in qs}


def test_a_must_never_break_break_is_the_reason():
    before, now = {"f1": "pass"}, {"f1": "fail"}
    out = v.decide(["f1"], before, now, v.Guard(v.CHECKED, breaks=("g1",)))
    assert out.result == v.REGRESSED and out.worse_reason == v.WORSE_MUST_NEVER_BREAK


def test_recovering_clearly_less_than_the_control_is_the_reason():
    control = [f"c{i}" for i in range(8)]
    before_c, now_c = _fail_to_pass(control)
    before = {**before_c, "f1": "fail", "f2": "fail", "f3": "fail", "f4": "fail"}
    now = {**now_c, "f1": "fail", "f2": "fail", "f3": "fail", "f4": "fail"}
    out = v.decide(["f1", "f2", "f3", "f4"], before, now, v.Guard(v.CHECKED), control_ids=control)
    assert out.result == v.REGRESSED and out.worse_reason == v.WORSE_RECOVERED_LESS


def test_more_of_its_own_questions_going_wrong_is_the_reason_with_no_control():
    before = {"f1": "pass", "f2": "pass", "f3": "pass", "f4": "pass"}
    now = {"f1": "fail", "f2": "fail", "f3": "fail", "f4": "fail"}
    out = v.decide(["f1", "f2", "f3", "f4"], before, now, v.Guard(v.CHECKED))
    assert out.result == v.REGRESSED and out.worse_reason == v.WORSE_MORE_REGRESSED


def test_a_verdict_that_is_not_worse_has_no_reason():
    out = v.decide(["f1"], {"f1": "pass"}, {"f1": "pass"}, v.Guard(v.CHECKED))
    assert out.result != v.REGRESSED and out.worse_reason is None
