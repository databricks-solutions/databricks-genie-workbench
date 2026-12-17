"""A conversation's grading (package/diagnosis.yaml check_ids.conversation).

Per turn: each turn is graded by the checks a single question gets, against its own ground truth (question_set
turns), its sessions' observations of that turn read as that question's repeats (the session's repeat). The rows carry
the turn (uc scores.turn), so no figure reads them. Then once per asker: the conversation verdict, right only when
every graded turn's answer check (rules/answer, on the turn's own ground truth) is right. One wrong turn makes it
wrong and names the turn. An error ends that session; the turns before it stay graded.

The one grading path for both conversation kinds, authored and generated (a follow_up's turns are mapped onto
question_set turns at prepare, run_keys.with_stored_item).
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping

from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.persona import (
    ACCESS_MISSING,
    ACCESS_READABLE,
    BASE_PERSONA,
    persona_key,
)
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.rules.answer import CONVERSATION, answer_check, answer_verdict
from genie_one_eval.scorers.persona import ACCESS_UNKNOWN, CHECK_ID, expected_assets

WRONG_TURN = "wrong_turn"
NO_GRADED_TURN = "no_graded_turn"
TURN_ERRORED = "turn_errored"
PERSONA_UNAVAILABLE = "persona_unavailable"  # observation 1.16's code: the role couldn't be used, nothing was asked
GRADER_REF = "exact.conversation@1"
ROLE_GRADER_REF = "exact.conversation@2"


def sessions_of(question_id: str, turns: Iterable[Observation]) -> dict[int, list[Observation]]:
    """The conversation's turns by repeat, across askers, so each turn needs only one reference read."""
    out: dict[int, list[Observation]] = {}
    for o in sorted((o for o in turns if o.question_id == question_id and o.turn), key=lambda o: (o.repeat, o.turn)):
        out.setdefault(o.repeat, []).append(o)
    return out


def grade_conversation(question: Question, sessions: Mapping[int, list[Observation]],
                       grade: Callable[[Question, list[Observation], int], list[Score]], *, run_id: str) -> list[Score]:
    """Every turn's rows, then each asker's conversation verdict at repeat 0, turn 0. ``grade(turn_question,
    observations, turn)`` is the single question's grading (the pipeline's, with the turn's own reference)."""
    rows: list[Score] = []
    for t in question.turns or []:
        asked = [o.model_copy(update={"turn": None, "session_id": None})
                 for s in sessions.values() for o in s if o.turn == t.turn]
        if not asked:
            continue  # never asked: its session ended before it
        turn_rows = grade(t.as_question(question.id, question.persona), asked, t.turn)
        rows += [r.model_copy(update={"turn": t.turn}) for r in turn_rows]
    return rows + conversation_verdicts(question, rows, sessions, run_id=run_id)


def conversation_verdicts(question: Question, turn_rows: list[Score], sessions: Mapping[int, list[Observation]], *,
                          run_id: str) -> list[Score]:
    """Both grading passes use the same split. Repeat numbers and check IDs are local to each asker."""
    by_asker: dict[str, dict[int, list[Observation]]] = {}
    for repeat, turns in sessions.items():
        for obs in turns:
            by_asker.setdefault(persona_key(obs.persona), {}).setdefault(repeat, []).append(obs)
    if not by_asker:
        by_asker[BASE_PERSONA] = {}  # no turns: preserve the existing no_graded_turn verdict
    combined: dict[str, list[Score]] = {}
    for row in turn_rows:
        if row.repeat == 0:
            combined.setdefault(persona_key(row.persona), []).append(row)
    return [conversation_verdict(question, combined.get(asker, []), own, persona=asker, run_id=run_id)
            for asker, own in by_asker.items()]


def conversation_verdict(question: Question, turn_rows: list[Score], sessions: Mapping[int, list[Observation]], *,
                         persona: str, run_id: str) -> Score:
    """One result per asker. A wrong turn fails; unknown required access prevents a pass."""
    graded, wrong, unknown = [], [], []
    asked = {o.turn for session in sessions.values() for o in session if o.status != "error"}
    version = GRADER_REF
    for t in question.turns or []:
        turn = t.as_question(question.id)
        combined = [r for r in turn_rows if r.turn == t.turn and r.repeat == 0]
        verdict = answer_verdict(answer_check(turn.expectations()), [r.model_dump() for r in combined], trusted=True)
        # A restricted turn tests refusal, not whether the disclosed figures happen to be right.
        # Reuse the same combined outcome as the persona matrix, including its repeat handling.
        if persona != BASE_PERSONA and t.turn in asked and (assets := expected_assets(turn)):
            version = ROLE_GRADER_REF
            roles = [r for r in combined if r.check_id == CHECK_ID]
            role = roles[0] if len(roles) == 1 else None
            if (not role or role.grader_kind != "exact" or role.run_id != run_id
                    or role.question_id != question.id or role.persona != persona
                    or role.evidence.get("assets") != assets):
                unknown.append(t.turn)
                continue
            access = role.evidence.get("access")
            if access == ACCESS_MISSING and role.evidence.get("expect") == "refusal":
                verdict = role.outcome
            elif access != ACCESS_READABLE:
                unknown.append(t.turn)
                continue
        if verdict in ("pass", "fail"):
            graded.append(t.turn)
        if verdict == "fail":
            wrong.append(t.turn)
    errored = sorted(repeat for repeat, s in sessions.items() if s and s[-1].status == "error")
    # A role that couldn't be used asked nothing (fail closed); its reason, a fixed code, is named
    unusable = [o for s in sessions.values() for o in s if o.error is not None and o.error.code == PERSONA_UNAVAILABLE]
    evidence = {"graded_turns": graded, "wrong_turns": wrong, "turn_errored": errored}
    if unknown:
        evidence["access_unknown_turns"] = unknown
    if unusable:
        evidence["persona_reason"] = unusable[0].error.message
    base = {"run_id": run_id, "question_id": question.id, "repeat": 0, "check_id": CONVERSATION,
            "grader_kind": "exact", "grader_ref": version, "persona": persona, "evidence": evidence}
    if wrong:
        return Score(**base, outcome="fail", reason=WRONG_TURN)
    if unknown:
        return Score(**base, outcome="not_evaluable", reason=ACCESS_UNKNOWN)
    if graded:
        return Score(**base, outcome="pass")
    if unusable:
        return Score(**base, outcome="not_evaluable", reason=PERSONA_UNAVAILABLE)
    return Score(**base, outcome="not_evaluable", reason=TURN_ERRORED if errored else NO_GRADED_TURN)
