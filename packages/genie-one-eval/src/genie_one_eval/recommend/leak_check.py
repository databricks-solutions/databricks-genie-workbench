"""The firewall's benchmark-echo check (step 5), in the engine.

The firewall used to import Auto-Optimize's ``optimization/leakage.py`` for this. The evaluation
job doesn't ship Auto-Optimize, so every proposal was refused ``firewall_error`` on dev. This
module re-implements exactly the part of ``is_benchmark_leak`` the firewall calls, with nothing
from Auto-Optimize at run time. The firewall calls it with one probe as an ``add_example_sql``
proposal's ``example_question``, no ``example_sql`` and no workspace client, so Auto-Optimize
runs only these, and so does this module:

1. **Exact question echo** (Auto-Optimize's deterministic scored-benchmark block): the probe's
   canonical key (lower case, punctuation to spaces, spacing collapsed, no stopword dropped or
   word reordered) equals a benchmark question's.
2. **Near copy**: character trigram Jaccard at or above ``NGRAM_SIMILARITY_THRESHOLD``
   between the probe (lower case, spacing collapsed) and any benchmark question, or between the
   probe and any reference SQL, both with identifier back-quotes folded away.

Nothing else is reached: a fingerprint needs an ``example_sql``, the question-id key needs an
ID, and embeddings need a workspace client. tests/unit/test_wi_m2_10_leak_check_parity.py holds
this module equal to Auto-Optimize's answer on every probe it tries, so it can't drift.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Iterable

NGRAM_SIMILARITY_THRESHOLD = 0.60  # Auto-Optimize's value; the parity test holds them equal
_N = 3
_WHITESPACE = re.compile(r"\s+")
_PUNCT = re.compile(r"[^\w\s]+")


def _trigrams(text: str) -> frozenset[str]:
    t = _WHITESPACE.sub(" ", text.strip().lower())
    return frozenset(t[i:i + _N] for i in range(len(t) - _N + 1)) if len(t) >= _N else frozenset()


def _sql_trigrams(text: str) -> frozenset[str]:
    return _trigrams(text.replace("`", ""))


def canonical_question_key(text: str) -> str:
    return _WHITESPACE.sub(" ", _PUNCT.sub(" ", text.lower())).strip() if text else ""


def _jaccard(a: frozenset[str], b: frozenset[str]) -> float:
    return len(a & b) / len(a | b) if a and b else 0.0


@dataclass(frozen=True)
class Benchmark:
    """The run's questions and reference SQL, precomputed. An entry with neither is left out."""

    question_keys: frozenset[str]
    question_trigrams: tuple[frozenset[str], ...]
    sql_trigrams: tuple[frozenset[str], ...]

    @classmethod
    def from_corpus(cls, entries: Iterable[tuple[str, str]]) -> "Benchmark":
        """``entries``: (question text, reference SQL or "") per question."""
        kept = [(q.strip(), s.strip()) for q, s in ((str(q or ""), str(s or "")) for q, s in entries) if q.strip() or s.strip()]
        return cls(frozenset(canonical_question_key(q) for q, _ in kept),
                   tuple(_trigrams(q) for q, _ in kept), tuple(_sql_trigrams(s) for _, s in kept))

    def __len__(self) -> int:
        return len(self.question_trigrams)


def echoes(probe: str, benchmark: Benchmark) -> bool:
    """True when ``probe`` echoes a benchmark question or reference SQL, by the two rules above."""
    if not isinstance(probe, str) or not probe.strip() or len(benchmark) == 0:
        return False
    key = canonical_question_key(probe)
    if key and key in benchmark.question_keys:
        return True
    as_question, as_sql = _trigrams(probe), _sql_trigrams(probe)
    best = max((_jaccard(as_question, t) for t in benchmark.question_trigrams), default=0.0)
    best = max(best, max((_jaccard(as_sql, t) for t in benchmark.sql_trigrams), default=0.0))
    return best >= NGRAM_SIMILARITY_THRESHOLD
