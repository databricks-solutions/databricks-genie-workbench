"""Recommend/leak_check.py gives Auto-Optimize's answer, so moving the firewall's step 5
into the engine changes no decision.

Auto-Optimize (``optimization/leakage.py``) is the oracle here, offline only: the dev environment
has it, the evaluation job doesn't. Every probe is asked both ways, as the firewall used to ask
it: an ``add_example_sql`` proposal whose ``example_question`` is the probe, ``example_sql`` empty,
no workspace client. The probes reach both sides of the threshold, and the exact-echo rule on
its own, so neither rule can drift unseen.
"""

import random

import pytest
from genie_space_optimizer.optimization import leakage

from genie_one_eval.recommend import leak_check

from .helpers import completed_fixture_names, load_fixture

SQL = [
    "SELECT region, SUM(net_amount) FROM main.finance.orders WHERE month = 10 GROUP BY region",
    "SELECT `origin`, `destination`, load_factor_pct FROM demo_catalog.demo_commercial_gold.t100_segment",
    "",  # a question with no reference SQL
    "SELECT `a`,`b`,`c` FROM `x`.`y`.`z`",  # short and quoted: the back-quote folding decides
]


def _entries():
    questions = sorted({load_fixture(n)["question"] for n in completed_fixture_names()})
    questions += ["How much net revenue did the northern stores book in October?", "", "   "]
    return [(q, SQL[i % len(SQL)]) for i, q in enumerate(questions)]


ENTRIES = _entries()


def _probes():
    rng = random.Random(7)
    out = ["", "  ", "a", "ab", "abc", "???", "SELECT 1"]
    for q, sql in ENTRIES:
        words = q.split()
        out += [q, q.upper(), q.replace("?", "!"), f"  {q}  ", q + " please", "Please tell me: " + q]
        out += [q[:k] for k in range(3, len(q), max(1, len(q) // 12))]  # a prefix of every length
        out += [" ".join(w for j, w in enumerate(words) if j != i) for i in range(len(words))]  # one word dropped
        out += [" ".join(rng.sample(words, len(words))) for _ in range(3)]  # reordered: no exact echo
        out += [" ,;, ".join(words), "!!".join(words)]  # same canonical key, other trigrams: the exact echo alone
        if sql:
            out += [sql, sql.lower(), sql.replace("`", ""), sql[: len(sql) // 2], sql[len(sql) // 3:]]
            out += [" ".join(f"`{w}`" for w in sql.split())]  # every word quoted: equal once folded
    for _ in range(200):  # unrelated text, and text built of the corpus's own words
        pool = [w for q, _ in ENTRIES for w in q.split()] or ["x"]
        out.append(" ".join(rng.choice(pool) for _ in range(rng.randint(1, 12))))
    return out


PROBES = _probes()


def _auto_optimize(probe: str) -> bool:
    corpus = leakage.BenchmarkCorpus.from_benchmarks(
        [{"id": f"q-{i}", "question": q, "expected_sql": s} for i, (q, s) in enumerate(ENTRIES)])
    answer = leakage.is_benchmark_leak({"example_question": probe, "example_sql": ""}, "add_example_sql", corpus)
    assert type(answer) is tuple and len(answer) == 2 and type(answer[0]) is bool, answer
    return answer[0]


BENCHMARK = leak_check.Benchmark.from_corpus(ENTRIES)


def test_wi_m2_10_the_engines_echo_check_answers_as_auto_optimize_on_every_probe():
    differ = [p for p in PROBES if leak_check.echoes(p, BENCHMARK) is not _auto_optimize(p)]
    assert differ == [], differ[:10]


def test_wi_m2_10_the_probes_reach_both_answers_and_the_threshold():
    """Not vacuous: both answers occur often, some probes score just either side of 0.60, and
    some are caught only by the exact-echo rule (a reordering of a question isn't)."""
    answers = [_auto_optimize(p) for p in PROBES]
    assert answers.count(True) >= 50 and answers.count(False) >= 50
    corpus = leakage.BenchmarkCorpus.from_benchmarks(
        [{"id": f"q-{i}", "question": q, "expected_sql": s} for i, (q, s) in enumerate(ENTRIES)])
    scores = [leakage._check_string_against_corpus(p, corpus, is_sql=False)[2] for p in PROBES]
    assert any(0.50 <= s < 0.60 for s in scores) and any(0.60 <= s < 0.70 for s in scores)
    exact_only = [p for p, s in zip(PROBES, scores) if s < 0.60 and _auto_optimize(p)]
    assert exact_only, "no probe exercises the exact-echo rule on its own"


def test_wi_m2_10_some_probes_turn_on_the_back_quote_folding():
    """Not vacuous: a probe that leaks only once back-quotes are folded away (A7's case)."""
    unfolded = [p for p in PROBES if _auto_optimize(p) and not any(
        leak_check._jaccard(leak_check._trigrams(p), leak_check._trigrams(s)) >= leak_check.NGRAM_SIMILARITY_THRESHOLD
        for _, s in ENTRIES if s) and leak_check.canonical_question_key(p) not in BENCHMARK.question_keys
        and max((leak_check._jaccard(leak_check._trigrams(p), t) for t in BENCHMARK.question_trigrams), default=0.0)
        < leak_check.NGRAM_SIMILARITY_THRESHOLD]
    assert unfolded


def test_wi_m2_10_the_engines_threshold_is_auto_optimizes():
    assert leak_check.NGRAM_SIMILARITY_THRESHOLD == leakage.NGRAM_SIMILARITY_THRESHOLD


def test_wi_m2_10_auto_optimize_still_reads_the_field_the_firewall_relied_on():
    """The drift check the firewall made at run time: if Auto-Optimize stopped reading an example
    question, the oracle above would answer False for everything and prove nothing."""
    assert "example_question" in leakage._PATCH_TEXT_FIELDS["add_example_sql"]


@pytest.mark.parametrize("probe", ["How much net revenue did the northern stores book in October?",
                                   "how much net revenue did northern stores book during october"])
def test_wi_m2_10_the_firewall_refuses_what_auto_optimize_would(probe):
    """leak_check is off the run path since F-049 (ADR-110 drops the echo step),
    and kept only for this parity: the engine's copy still answers as Auto-Optimize does."""
    benchmark = leak_check.Benchmark.from_corpus((q, s or "") for q, s in ENTRIES)
    assert _auto_optimize(probe) and leak_check.echoes(probe, benchmark) is True
