"""The run's benchmark corpus: the one list of secrets (package/recommendation.yaml 1.5
``benchmark_corpus``, Q-12).

Built once per run by ``build_corpus`` and read by ``firewall.gate``; no other module builds such a
list (a layering test holds that). Every entry kind of the contract is in it, compared as
``gate.normalize`` says: text folded (Unicode NFKC, casefold, every run of non-word characters to
one space, trimmed) and numbers canonical (sign, grouping, trailing zeros and exponent form dropped).

- ``question_text``: each question's text, whole.
- ``expected_fact``: each expected fact, whole.
- ``fact_value``: every number each fact writes, read as the gate reads the checked text
  (``firewall._numbers_written``: ``_NUMBER`` and ``_NUMBER_BEFORE_LETTER``), bold or not.
- ``reference_sql``: each question's reference SQL, whole (an empty one is skipped).
- ``reference_value``: each distinct cell of each reference query's result.
- ``result_value``: each distinct cell of every result sample (Genie One's and the hand-off's).
- ``answer_sentence``: each sentence of every repeat's ``final_answer``.

Fail closed: a corpus that can't be built raises ``CorpusUnavailable`` (``args[0]`` the reason),
and the caller refuses every text of the run. ``no_question_text``: no question, or a question
whose text folds to nothing (it couldn't be compared). ``unsupported_value_type``: a cell that is
not text, a finite int or float, a boolean or None (a date, bytes, a container, a Decimal, NaN or
inf). ``read_failed``: reading an input raised.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Decimal
from typing import TYPE_CHECKING, Any, Iterable, Mapping

from genie_one_eval.recommend.firewall import _numbers_written, canonical_number, normalize

if TYPE_CHECKING:
    from genie_one_eval.contracts.observation import Observation
    from genie_one_eval.contracts.question_set import Question
    from genie_one_eval.scorers.exact import ReferenceResult

NO_QUESTION_TEXT = "no_question_text"
UNSUPPORTED_VALUE_TYPE = "unsupported_value_type"
READ_FAILED = "read_failed"
REASONS = (NO_QUESTION_TEXT, UNSUPPORTED_VALUE_TYPE, READ_FAILED)
KINDS = ("question_text", "expected_fact", "fact_value", "reference_sql", "reference_value", "result_value",
         "answer_sentence")

_SENTENCE_END = re.compile(r"(?<=[.!?])\s+|\n+")


class CorpusUnavailable(Exception):
    """The corpus can't be built; ``args[0]`` is one of ``REASONS``."""


@dataclass(frozen=True)
class BenchmarkCorpus:
    texts: frozenset[str]  # folded per gate.normalize
    numbers: frozenset[Decimal]  # canonical
    counts: Mapping[str, int]  # distinct entries per benchmark_corpus kind; counts only
    # recommendation 1.11: the fact_value numbers alone (a bare year is refused only as one of these), and
    # each corpus number of at least 1000 rounded to two and to three significant figures (a rounded value is refused).
    fact_numbers: frozenset[Decimal] = frozenset()
    rounded: frozenset[Decimal] = frozenset()


ROUNDED_FIGURES = (2, 3)  # significant figures a corpus number of at least ROUNDED_MIN is also refused at
ROUNDED_MIN = 1000


def rounded_forms(value: Decimal) -> frozenset[Decimal]:
    """``value`` rounded half to even to each of ROUNDED_FIGURES significant figures, canonical (normalized); empty
    below ROUNDED_MIN, where a rounded value is no secret of its own."""
    if abs(value) < ROUNDED_MIN:
        return frozenset()
    return frozenset(value.quantize(Decimal(1).scaleb(value.adjusted() - figures + 1), rounding=ROUND_HALF_EVEN).normalize()
                     for figures in ROUNDED_FIGURES)


class _Builder:
    def __init__(self) -> None:
        self.texts: set[str] = set()
        self.numbers: set[Decimal] = set()
        self.seen: dict[str, set] = {k: set() for k in KINDS}

    def text(self, kind: str, value: str) -> None:
        folded = normalize(value)
        if folded:
            self.texts.add(folded)
            self.seen[kind].add(("t", folded))

    def number(self, kind: str, value: Decimal) -> None:
        self.numbers.add(value)
        self.seen[kind].add(("n", value))

    def cell(self, kind: str, cell: Any) -> None:
        if cell is None:
            return
        if isinstance(cell, bool):
            self.text(kind, str(cell))
        elif isinstance(cell, (int, float)):
            n = canonical_number(repr(cell)) if isinstance(cell, float) else canonical_number(str(cell))
            if n is None:  # NaN, inf
                raise CorpusUnavailable(UNSUPPORTED_VALUE_TYPE)
            self.number(kind, n)
        elif isinstance(cell, str):
            self.text(kind, cell)
            if (n := canonical_number(cell)) is not None:
                self.number(kind, n)
        else:  # a date, bytes, a container, a Decimal...: its values can't be compared
            raise CorpusUnavailable(UNSUPPORTED_VALUE_TYPE)


def sentences(answer: str) -> list[str]:
    """Each sentence of an answer: split after ``.``, ``!`` or ``?`` followed by spacing, and at
    line breaks. Over-splitting only makes shorter entries, which refuse more."""
    return [s for s in _SENTENCE_END.split(answer) if s.strip()]


def build_corpus(questions: Iterable["Question"], observations: Iterable["Observation"],
                 references: Mapping[str, "ReferenceResult | None"] | None) -> BenchmarkCorpus:
    """The run's corpus; raises ``CorpusUnavailable`` when it can't be built (fail closed)."""
    b = _Builder()
    try:
        questions = list(questions)
        if not questions:
            raise CorpusUnavailable(NO_QUESTION_TEXT)
        for q in questions:
            if not isinstance(q.question, str) or not normalize(q.question):
                raise CorpusUnavailable(NO_QUESTION_TEXT)
            b.text("question_text", q.question)
            for fact in q.expected_facts:
                b.text("expected_fact", fact)
                for n in _numbers_written(fact):  # the gate's own reading, bold or not (1.5, Q-12)
                    b.number("fact_value", n)
            if q.reference_sql:
                b.text("reference_sql", q.reference_sql)  # whole, folded; an empty one folds to nothing
        for ref in (references or {}).values():
            for row in (ref.rows if ref is not None else None) or []:
                for cell in row:
                    b.cell("reference_value", cell)
        for o in observations:
            for r in o.result:
                for row in r.rows_sample:
                    for cell in row:
                        b.cell("result_value", cell)
            if o.final_answer:
                for s in sentences(o.final_answer):
                    b.text("answer_sentence", s)
    except CorpusUnavailable:
        raise
    except Exception:  # any read that fails refuses the run's every text
        raise CorpusUnavailable(READ_FAILED) from None
    # the fact_value numbers, read as the builder reads them (each fact's numbers, bold or not)
    fact_numbers = frozenset(n for q in questions for fact in q.expected_facts for n in _numbers_written(fact))
    rounded = frozenset(r for n in b.numbers for r in rounded_forms(n))
    return BenchmarkCorpus(texts=frozenset(b.texts), numbers=frozenset(b.numbers),
                           counts={k: len(v) for k, v in b.seen.items()},
                           fact_numbers=fact_numbers, rounded=rounded)
