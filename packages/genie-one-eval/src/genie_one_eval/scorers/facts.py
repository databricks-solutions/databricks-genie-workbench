"""The facts check (design §6.3 "Facts") and its Correctness grader.

The exact facts check finds misses; it never passes (ADR-030 option A). Four review rounds found
answers that held every expected value and still stated the fact wrongly: values swapped between
claims, a label from another sentence, a negation, a correction. Finding the values can't show
that the answer asserts the fact.

``facts_match`` (exact), per repeat:
- **expected values**: from each expected fact, every number and every string in double quotes.
  Numbers are normalized as headline values are, with scale words and suffixes multiplied out
  ("3.9 million", "$3.9M" and "3,900,000" are one value) and their sign kept ("-$3.9M" is not
  "$3.9M"). A number inside a quoted string is part of that string.
- **found**: a number is found when the answer has one that rounds to it at the precision the
  fact writes it in (3.92 for 3.9, not 4.1; Proposed). An expected number with no unit matches
  any currency, a currency only the same currency, and a percentage only a percentage. A string
  is found when it appears in the answer, case ignored.
- **outcome**: any value missing fails, ``expected_value_missing``, with the missing values as
  evidence. Otherwise it's not evaluable: ``values_found`` when every value was found,
  ``no_expected_values`` when the facts name none, ``no_expected_facts`` with no facts at all.

``correctness`` (AI, uncalibrated, in no measure) runs only after ``values_found`` or
``no_expected_values``. After a fail, with no expected facts, or on an errored repeat, it makes
no grader call and records why as ``not_evaluable``.

``with_key_facts`` (benchmark 1.35 key_facts) gives a generated item its expected facts at grade,
from its key: the one place they are made. Grade calls it on each question it grades, with the
reference result it just read; the facts are written to no table and no dataset.
"""

from __future__ import annotations

from decimal import Decimal, InvalidOperation

from genie_one_eval.contracts.benchmark import CALIBRATION_STRENGTHS, KEY_FACTS_MAX_ROWS
from genie_one_eval.contracts.checkable import QUOTED
from genie_one_eval.contracts.observation import Observation, errored_reason
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.rows import _kind as column_kind
from genie_one_eval.contracts.score import Score
from genie_one_eval.scorers.ai import ai_score
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.exact import ParsedNumber, ReferenceResult, parse_numbers
from genie_one_eval.scorers.prompts import CORRECTNESS

CHECK_ID = "facts_match"
GRADER_REF = "exact.facts_match@1"
EXPECTED_VALUE_MISSING = "expected_value_missing"
VALUES_FOUND = "values_found"
NO_EXPECTED_VALUES = "no_expected_values"
NO_EXPECTED_FACTS = "no_expected_facts"
REPEAT_ERROR = "repeat_error"
GRADED_AFTER = frozenset({VALUES_FOUND, NO_EXPECTED_VALUES})  # Correctness runs only after these
_QUOTED = QUOTED  # the contracts layer's grammar (contracts/checkable.py), read by facts_match and the contract


def quoted_values(fact: str) -> list[str]:
    """The strings in double quotes in a fact, in order, once each."""
    return list(dict.fromkeys(s.strip() for s in _QUOTED.findall(fact) if s.strip()))


def expected_values(fact: str) -> tuple[list[ParsedNumber], list[str]]:
    """(numbers, quoted strings) a fact names. Numbers inside quotes belong to their string."""
    return parse_numbers(_QUOTED.sub(" ", fact)), quoted_values(fact)


class _Unreadable(ValueError):
    """A key cell that can't be written so ``expected_values`` reads it back as itself."""


def _number_written(cell) -> tuple[str, Decimal]:
    """A numeric cell as the key writes it (a float by its repr), and its value. Exponent form is written out
    ("1E+3" as "1000"), since the facts check reads no exponent; anything that isn't one finite number is unreadable."""
    text = repr(cell) if isinstance(cell, float) else str(cell).strip()
    try:
        value = Decimal(text)
    except (InvalidOperation, ValueError):
        raise _Unreadable(text) from None
    if not value.is_finite():
        raise _Unreadable(text)
    if "e" in text.lower():
        text = format(value, "f")
    parsed = parse_numbers(text)
    if len(parsed) != 1 or parsed[0].value != value:
        raise _Unreadable(text)
    return text, value


def _row_fact(columns: list[dict], row: list) -> str:
    """One key row as one fact: its values in column order, joined by ", ", text in double quotes and numbers as
    written. A null or blank cell names nothing; a row that names nothing, or a value that wouldn't read back as
    itself (a double quote inside a text value), is unreadable."""
    parts, numbers, strings = [], [], []
    for i, cell in enumerate(row):
        if cell is None:
            continue
        kind = column_kind(columns[i].get("type_text") if i < len(columns) else None)
        if kind == "number" or (kind == "unknown" and isinstance(cell, (int, float, Decimal))
                                and not isinstance(cell, bool)):
            text, value = _number_written(cell)
            parts.append(text)
            numbers.append(value)
            continue
        text = str(cell).strip()
        if not text:
            continue
        parts.append(f'"{text}"')
        strings.append(text)
    fact = ", ".join(parts)
    # read back as facts_match reads it: exactly the row's values (a quote inside a text value would end it early)
    read_numbers, read_strings = expected_values(fact)
    if [n.value for n in read_numbers] != numbers or read_strings != list(dict.fromkeys(strings)):
        raise _Unreadable(fact)
    if not parts:
        raise _Unreadable("a row that names no value")
    return fact


def with_key_facts(question: Question, reference: ReferenceResult | None) -> Question:
    """benchmark 1.35 key_facts: the question as grade checks it. A curated question (no key strength) is returned
    as it is, its own facts untouched. A generated item never carries facts of its own: one whose key strength is in
    calibration_strengths and whose key (``reference``, the result of its route recomputed at run start, the rows
    rows_match compares) has 1 to KEY_FACTS_MAX_ROWS rows gets one fact per key row, in the key's row order; any
    other (an errored, empty, larger or unreadable key; an Inferred or routing item) gets none, so facts_match and
    correctness are not_evaluable no_expected_facts. Nothing here is stored: grade recomputes it each time."""
    if question.key_strength is None:
        return question
    facts: list[str] = []
    if (question.key_strength in CALIBRATION_STRENGTHS and reference is not None and reference.error is None
            and not reference.no_access and 1 <= len(reference.rows) <= KEY_FACTS_MAX_ROWS):
        try:
            facts = [_row_fact(reference.columns, list(row)) for row in reference.rows]
        except _Unreadable:
            facts = []
    if facts == list(question.expected_facts):
        return question
    return question.model_copy(update={"expected_facts": facts})


def _same(want: ParsedNumber, got: ParsedNumber) -> bool:
    """Equal at the precision the fact states, with a compatible unit and the same sign."""
    if want.unit == "%" and got.unit != "%":
        return False
    if want.unit not in ("", "%") and got.unit != want.unit:
        return False
    if want.unit == "" and got.unit == "%":
        return False
    q = want.quantum
    return (got.value / q).to_integral_value() == (want.value / q).to_integral_value()


def missing_values(fact: str, answer: str | None) -> list[str]:
    """The values the fact names that the answer doesn't, as the fact writes them. An empty list
    means nothing the exact tier can see is missing; it never means the answer states the fact."""
    text = answer or ""
    found = parse_numbers(text)
    numbers, strings = expected_values(fact)
    return ([n.text for n in numbers if not any(_same(n, g) for g in found)]
            + [s for s in strings if s.casefold() not in text.casefold()])


def facts_verdict(question: Question, obs: Observation) -> tuple[str, str, dict]:
    """(outcome, reason, evidence) of the facts check on one repeat. The outcome is ``fail`` or
    ``not_evaluable``; nothing here passes (ADR-030 option A)."""
    if obs.status == "error":
        return "not_evaluable", errored_reason(obs), {}
    if not question.expected_facts:
        return "not_evaluable", NO_EXPECTED_FACTS, {}
    missing = {f: v for f in question.expected_facts if (v := missing_values(f, obs.final_answer))}
    if missing:
        values = [value for values in missing.values() for value in values]
        return "fail", EXPECTED_VALUE_MISSING, {"missing_values": values, "facts": list(missing)}
    if not any(n or s for n, s in (expected_values(f) for f in question.expected_facts)):
        return "not_evaluable", NO_EXPECTED_VALUES, {}
    return "not_evaluable", VALUES_FOUND, {}


def facts_match(question: Question, observations: list[Observation], ctx: SlotContext) -> list[Score]:
    """One row per repeat: fail when an expected value is missing, else not evaluable."""
    out = []
    for obs in sorted(observations, key=lambda o: o.repeat):
        outcome, reason, evidence = facts_verdict(question, obs)
        out.append(Score(run_id=obs.run_id, question_id=obs.question_id, repeat=obs.repeat, check_id=CHECK_ID,
                         outcome=outcome, reason=reason, grader_ref=GRADER_REF, evidence=evidence))
    return out


def _expected_response(question: Question) -> str | None:
    """The question's expected answer as MLflow's expected_response (ADR-112 phase 2a), or None when it has none."""
    answer = question.expected_answer
    return answer if isinstance(answer, str) and answer.strip() else None


def correctness(question: Question, observations: list[Observation], ctx: SlotContext) -> list[Score]:
    """The Correctness grader, uncalibrated, with MLflow's built-in Correctness inputs (mlflow_conventions
    judges.correctness): expected_facts and/or expected_response.

    - A question with facts: judged on each repeat where the facts check abstained with ``values_found`` or
      ``no_expected_values``, as before; elsewhere no call, and the facts reason recorded. Its expected answer, if
      any, rides along.
    - A question with only an expected answer (a Chat question saved Right): judged on each repeat that
      didn't error.
    - Neither: not evaluable, with no call (``no_expected_facts``)."""
    response = _expected_response(question)
    out = []
    for obs in sorted(observations, key=lambda o: o.repeat):
        _, reason, _ = facts_verdict(question, obs)
        judged = reason in GRADED_AFTER or (reason == NO_EXPECTED_FACTS and response is not None)
        if not judged:
            out.append(Score(run_id=obs.run_id, question_id=obs.question_id, repeat=obs.repeat, check_id="correctness",
                             outcome="not_evaluable", reason=reason, grader_kind="ai", grader_ref=CORRECTNESS.ref))
            continue
        fields: dict = {"question": question.question, "answer": obs.final_answer or ""}
        if question.expected_facts:
            fields["expected_facts"] = list(question.expected_facts)
        if response is not None:
            fields["expected_response"] = response
        out.append(ai_score(obs, "correctness", CORRECTNESS, fields, ctx))
    return out
