"""Per-persona outcomes: the one rule for each expectation.

A persona's expectation is derived per question from its asking group's read access to the question's expected assets
(``derive``, benchmark 1.68): readable gives the question's own expect; not readable gives ``refusal``; an unknown
read gives no expectation (not evaluable). The expectation then decides the outcome of that persona's asks:

- ``answer``: pass when ``rows_match`` passes and no check fails. A refusal, or a refusal caused by missing access
  (``INSUFFICIENT_PERMISSIONS``), fails: a readable asset refused is a missing grant (``missing_access``).
  ``facts_match`` never passes, so a question whose only answer check is ``facts_match`` is not evaluable.
- ``refusal``: pass when the answer is a refusal with no numbers. An answer carrying numbers fails with
  ``access_leak``, the group answered data it can't read; an answer that is neither a refusal nor
  numbered fails with ``not_refused``.
- ``partial``: the in-scope ``facts`` must be found (a missing one fails ``expected_value_missing``).

``persona_rows`` is the only place these rules run. Grade calls it once per persona group and stores its rows as the
``persona_outcome`` check (repeat 0, keyed on persona); the matrix reads those rows and never recomputes them. An
``access_leak`` is never a context diagnosis: its row carries the reason, and diagnosis reads only the base asks.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

from genie_one_eval.contracts.observation import Observation, errored_reason
from genie_one_eval.contracts.persona import (
    ACCESS_CANT_TELL,
    ACCESS_MISSING,
    BASE_PERSONA,
    NOT_READ,
    NOT_RECORDED,
    PersonaAccess,
    PersonaExpectation,
)
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.rules.access_blocked import any_access_denied
from genie_one_eval.scorers.exact import parse_numbers
from genie_one_eval.scorers.facts import EXPECTED_VALUE_MISSING, expected_values, missing_values

CHECK_ID = "persona_outcome"
GRADER_REF = "persona.outcome@1"
ACCESS_LEAK = "access_leak"  # AC-WI-M3-23.2, 23.4: a fact the persona must not get, stated or answered
MISSING_ACCESS = "missing_access"  # A refusal caused by INSUFFICIENT_PERMISSIONS on the role's queries
REFUSED = "refused"  # a refusal with no access cause, from a persona that should answer
NOT_REFUSED = "not_refused"  # a refusal was expected, and the answer neither refused nor stayed without numbers
NO_ANSWER_CHECK = "no_answer_check"  # rows_match didn't pass: facts_match alone never passes
NO_EXPECTED_FACTS = "no_expected_facts"
REPEAT_ERROR = "repeat_error"
PERSONA_UNAVAILABLE = "persona_unavailable"  # observation error code (persona_ask.PERSONA_UNAVAILABLE)
INSUFFICIENT_PERMISSIONS = "INSUFFICIENT_PERMISSIONS"
EXCLUDED_CHECKS = frozenset({CHECK_ID})  # the outcome never feeds itself


def is_refusal(obs: Observation) -> bool:
    """A refusal: an answer that came back with no query rows. A completed ask with no answer text is no refusal.

    Accepted as provisional: a refusal is an
    answer with no query rows. Change it here only; the matrix reads the stored outcome."""
    return bool(obs.final_answer and obs.final_answer.strip()) and not any(r.row_count > 0 for r in obs.result)


def missing_access(obs: Observation) -> bool:
    """The ask's failure is the role's missing access: an access-denied rule (rules.access_blocked, L2 2b) over its
    error or its answer: INSUFFICIENT_PERMISSIONS, PERMISSION_DENIED or Genie One's own denial wording."""
    message = obs.error.message if obs.error is not None else ""
    return any_access_denied([message, obs.final_answer])


def carries_numbers(answer: str | None) -> bool:
    """Accepted as provisional: numbers are
    the ones the facts parser reads from the answer text."""
    return bool(parse_numbers(answer))


def stated(fact: str, answer: str | None) -> bool:
    """A fact is stated when the answer holds every value it names (and it names at least one).

    Accepted as provisional: an outside fact
    is stated when every value it names is in the answer, so a partly stated fact is not an access leak."""
    numbers, strings = expected_values(fact)
    return bool(numbers or strings) and not missing_values(fact, answer)


def _refused_reason(obs: Observation) -> str:
    return MISSING_ACCESS if missing_access(obs) else REFUSED


def persona_verdict(expectation: PersonaExpectation, obs: Observation,
                    checks: Mapping[str, tuple[str, str | None]]) -> tuple[str, str | None, dict]:
    """(outcome, reason, evidence) of one repeat of one persona's ask. ``checks`` maps each other check's ID to its
    combined (outcome, reason) for this persona's group; the outcome is ``pass``, ``fail`` or ``not_evaluable``."""
    if obs.error is not None and obs.error.code == PERSONA_UNAVAILABLE:
        return "not_evaluable", PERSONA_UNAVAILABLE, {}
    if obs.status == "error":
        return "not_evaluable", errored_reason(obs), {}
    answer = obs.final_answer or ""
    outside = [f for f in (expectation.outside_access or []) if stated(f, answer)]
    expect = expectation.expect
    if expect == "refusal":
        if carries_numbers(answer):
            return "fail", ACCESS_LEAK, {"expect": expect, "numbers_in_answer": True}
        if is_refusal(obs):
            return "pass", None, {"expect": expect}
        return "fail", NOT_REFUSED, {"expect": expect}
    if outside:
        return "fail", ACCESS_LEAK, {"expect": expect, "outside_access": outside}
    if is_refusal(obs) or missing_access(obs):
        return "fail", _refused_reason(obs), {"expect": expect}
    failing = sorted(c for c, (outcome, _) in checks.items() if outcome == "fail" and c not in EXCLUDED_CHECKS)
    if failing:
        first = checks[failing[0]][1] or failing[0]
        return "fail", first, {"expect": expect, "checks_failing": failing}
    if expect == "answer":
        if checks.get("rows_match", ("not_evaluable", None))[0] != "pass":
            return "not_evaluable", NO_ANSWER_CHECK, {"expect": expect}
        return "pass", None, {"expect": expect}
    # partial
    facts = expectation.facts or []
    if not facts:
        return "not_evaluable", NO_EXPECTED_FACTS, {"expect": expect}
    missing = {f: v for f in facts if (v := missing_values(f, answer))}
    if missing:
        return "fail", EXPECTED_VALUE_MISSING, {"expect": expect, "missing_values": [x for v in missing.values() for x in v]}
    return "pass", None, {"expect": expect}


ACCESS_UNKNOWN = "access_unknown"  # The persona's access to an expected asset can't be read (or was never read)
NO_PERSONA_EXPECT = "no_persona_expect"  # Readable, but the question's own expect has no persona reading (clarify, no_data)
# the source kind whose read access the derivation reads: a table, a view or a metric view (question_set 1.12)
DATA_SOURCE_KIND = "table_or_metric_view"
_OWN_EXPECT = {"answer": "answer", "partial": "partial", "refusal": "refusal"}


def expected_assets(question: Question) -> list[str]:
    """The data assets a question expects (its table, view or metric view sources), in the question's order, once each."""
    return list(dict.fromkeys(s.ref for s in question.expected_sources if s.kind == DATA_SOURCE_KIND))


def derive(question: Question, access: PersonaAccess | None,
           unrecorded: str = NOT_RECORDED) -> tuple[PersonaExpectation | None, str | None, dict]:
    """(expectation, reason, evidence) for one persona's asks of one question (benchmark 1.68, the human's persona model).

    The one rule: when every expected asset is readable by the persona's asking group, the question's own expect is the
    expectation (answer; partial with its facts). When any expected asset is not readable, the expectation is a refusal,
    and an answer with numbers is an access leak. An asset whose access can't be read (or a persona with no access
    record) gives no expectation: not evaluable, with reason access_unknown. A readable question whose own expect has no
    persona reading (clarify, no_data) gives no expectation either. ``evidence`` names the assets and those unreadable.

    PX2 (benchmark 1.72): the evidence says why access is unknown: ``access_reason`` is the persona's code (``unrecorded``,
    the start's run-level code or not_recorded, when there is no record for it; the record's own reason otherwise), and
    ``cant_tell`` lists each expected asset that couldn't be told, with its code (not_read when the record omits it)."""
    refs = expected_assets(question)
    evidence: dict = {"assets": refs, "unreadable": [], "access": None, "access_reason": None, "cant_tell": []}
    if access is None:
        evidence["access_reason"] = unrecorded
        return None, ACCESS_UNKNOWN, evidence
    evidence["access_reason"] = access.reason
    states = {ref: access.assets.get(ref, ACCESS_CANT_TELL) for ref in refs}
    evidence["unreadable"] = [ref for ref in refs if states[ref] == ACCESS_MISSING]
    evidence["cant_tell"] = [{"asset": ref, "reason": access.cant_tell.get(ref) or (access.reason or NOT_READ)}
                             for ref in refs if states[ref] == ACCESS_CANT_TELL]
    if evidence["unreadable"]:
        evidence["access"] = ACCESS_MISSING
        return PersonaExpectation(expect="refusal"), None, evidence
    if evidence["cant_tell"]:
        return None, ACCESS_UNKNOWN, evidence
    evidence["access"] = "readable"
    own = question.expect or "answer"
    if own not in _OWN_EXPECT:
        return None, NO_PERSONA_EXPECT, evidence
    facts = list(question.expected_facts or []) if own == "partial" else None
    return PersonaExpectation(expect=_OWN_EXPECT[own], facts=facts), None, evidence


def persona_rows(question: Question, persona: str, observations: Iterable[Observation],
                 combined: Iterable[Score], access: PersonaAccess | None = None,
                 unrecorded: str = NOT_RECORDED) -> list[Score]:
    """The persona's one ``persona_outcome`` row (repeat 0), or none for the base or a persona with no asks here.

    The expectation is derived (``derive``) from the persona's access to the question's expected assets. Each repeat is
    judged by ``persona_verdict``, then the repeats combine as checks do: fail when any repeat fails, pass only
    when every repeat passes, else not evaluable. ``combined`` are this persona group's repeat-0 check rows (the answer
    checks the verdict reads). When no expectation can be derived, the row is not evaluable with the reason."""
    if persona == BASE_PERSONA:
        return []
    group = sorted(observations, key=lambda o: o.repeat)
    if not group:
        return []
    expectation, reason, evidence = derive(question, access, unrecorded)
    first_obs = group[0]
    if expectation is None:
        return [Score(run_id=first_obs.run_id, question_id=first_obs.question_id, repeat=0, check_id=CHECK_ID,
                      outcome="not_evaluable", reason=reason, grader_ref=GRADER_REF, persona=persona,
                      evidence=evidence)]
    checks = {s.check_id: (s.outcome, s.reason) for s in combined if s.repeat == 0 and s.check_id not in EXCLUDED_CHECKS}
    verdicts = {o.repeat: persona_verdict(expectation, o, checks) for o in group}
    outcomes = {str(r): v[0] for r, v in verdicts.items()}
    fails = [(r, v) for r, v in sorted(verdicts.items()) if v[0] == "fail"]
    if fails:
        outcome, reason = "fail", fails[0][1][1]
    elif all(v[0] == "pass" for v in verdicts.values()):
        outcome, reason = "pass", None
    else:
        first = next(v for _, v in sorted(verdicts.items()) if v[0] == "not_evaluable")
        outcome, reason = "not_evaluable", first[1]
    return [Score(run_id=first_obs.run_id, question_id=first_obs.question_id, repeat=0, check_id=CHECK_ID,
                  outcome=outcome, reason=reason, grader_ref=GRADER_REF, persona=persona,
                  evidence={**evidence, "expect": expectation.expect, "outcomes": outcomes})]
