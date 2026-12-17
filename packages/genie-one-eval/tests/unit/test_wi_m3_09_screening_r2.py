"""WI-M3-09 review r1, fail closed by design: R1 protected values, R2 one bounded
normalisation before every check (``ambiguous_encoding``), R3 a domain's context must have been read
(``context_unavailable``). The probes are tests/fixtures/wi_m3_09/review_r1_probes.json (synthetic)."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from genie_one_eval.signals.suggest import CONTEXT_UNAVAILABLE, ContextRead, ProductionQuestion, QuestionsRead, suggest

PROBES = json.loads((Path(__file__).resolve().parents[1] / "fixtures" / "wi_m3_09" / "review_r1_probes.json").read_text())
SINCE = datetime(2026, 11, 1, tzinfo=timezone.utc)
UNTIL = datetime(2026, 11, 5, tzinfo=timezone.utc)
WHEN = SINCE + timedelta(days=1)
CTX = {"finance": ContextRead("confirmed_empty")}


def _run(texts, **kw):
    qs = QuestionsRead("ok", None, tuple(ProductionQuestion("finance", t, WHEN) for t in texts))
    return suggest(["finance"], qs, since=SINCE, until=UNTIL, **{"context": CTX, **kw})


def _verdict(text, **kw):
    out = _run([text], **kw)
    if out.by_domain["finance"]:
        return None
    (reason,) = out.dropped
    return reason


# --- R1 ----------------------------------------------------------------------------------------------
@pytest.mark.parametrize("probe", PROBES["protected"], ids=lambda p: p["question"][:32])
def test_wi_m3_09_r2_every_token_of_a_protected_value_is_protected(probe):
    assert _verdict(probe["question"], principals=PROBES["principals"], data_values=PROBES["data_values"]) == probe["drop"]


def test_wi_m3_09_r2_ordinary_questions_survive_realistic_protected_values():
    # The control the lead asked for: a realistic owner, identity and sample-value list over ordinary questions.
    principals = ["Drift Owner", "Grace Hopper", "finance-curators", "app-sp-synthetic"]
    data_values = ["Contoso Ltd", "EMEA", "2026-Q2"]
    ordinary = ["What was net revenue last quarter?", "How did gross margin trend this year?",
                "Which region had the highest sales?", "Top 10 customers by revenue", "What is the average deal size?",
                "How many orders shipped last week?", "Revenue by product line", "Which products are declining?",
                "What is the churn rate?", "How long is the sales cycle?", "What was the finance team's spend?",
                "Show 2026 revenue", "Compare Q2 and Q3 revenue"]
    out = _run(ordinary, principals=principals, data_values=data_values)
    kept = {s.question for s in out.by_domain["finance"]}
    dropped = sorted(set(ordinary) - kept)
    # Three of thirteen go: "finance" (from finance-curators), "2026" and "q2" (from 2026-Q2). That's the ruling's
    # partial policy working as written; the rest of the ordinary questions survive.
    assert dropped == ["Compare Q2 and Q3 revenue", "Show 2026 revenue", "What was the finance team's spend?"]
    assert len(kept) == 10


def test_wi_m3_09_r2_an_empty_value_protects_nothing_and_a_short_one_is_protected():
    assert _verdict("Revenue in q2?", data_values=["Q2"]) == "contains_data_value"  # no length exemption
    assert _verdict("What was net revenue last quarter?", principals=["", "   "], data_values=[None]) is None


# --- R2 ----------------------------------------------------------------------------------------------
@pytest.mark.parametrize("probe", PROBES["encoded"], ids=lambda p: p["question"][:32])
def test_wi_m3_09_r2_normalised_once_and_ambiguous_encoding_refused(probe):
    assert _verdict(probe["question"]) == probe["drop"]


def test_wi_m3_09_r2_an_ambiguous_question_is_refused_before_any_other_check():
    # Encoded text is refused, never classified: an encoded principal or secret reads as ambiguous, not as it.
    out = _run(["Who is grace%40example.com?", "cGFzc3dvcmQ9aHVudGVyMg== for Grace Hopper"],
               principals=["Grace Hopper"])
    assert out.dropped == {"ambiguous_encoding": 2}
    assert "grace" not in repr(out).lower()


@pytest.mark.parametrize("probe", PROBES["shape"], ids=lambda p: p["question"][:32].replace("\n", "\\n").replace("\t", "\\t"))
def test_wi_m3_09_r3_an_encoding_shaped_token_is_refused_by_shape_alone(probe):
    # Round 3: the reviewer's Q29udG9zbyBMdGQ= and its siblings, never decoded; ordinary controls pass.
    assert _verdict(probe["question"]) == probe["drop"]


@pytest.mark.parametrize("probe", PROBES["refused_business_patterns"], ids=lambda p: p["question"][:32])
def test_wi_m3_09_r3_common_business_codes_the_rule_refuses_are_listed_not_exempted(probe):
    # Reported to the lead, not loosened: a mixed letter-digit code of 8+ characters reads as an encoding.
    assert _verdict(probe["question"]) == "ambiguous_encoding"


# --- R2 round 4 (the lead's decision past the cap) -----------------------------------------
@pytest.mark.parametrize("probe", PROBES["edge_punctuation"], ids=lambda p: p["question"][:32])
def test_wi_m3_09_r4_an_encoding_with_edge_punctuation_is_refused(probe):
    # qa's three padded forms (?) and . attached to an unpadded encoding), and padded runs in brackets and quotes.
    assert _verdict(probe["question"]) == probe["drop"]


@pytest.mark.parametrize("probe", PROBES["comparison_operators"], ids=lambda p: p["question"][:32])
def test_wi_m3_09_r4_a_comparison_operator_never_counts_as_padding(probe):
    # A bare =, ==, <=, >= or != is never padding: "Revenue where year = 2025" is kept.
    assert _verdict(probe["question"]) is None


@pytest.mark.parametrize("question, drop", [
    ("Revenue for TQ== please", "ambiguous_encoding"),  # 2 characters then ==: a base64 quantum
    ("Revenue for TWE= please", "ambiguous_encoding"),  # 3 then =
    ("Revenue for TWFu please", None),  # 4 letters, no = and no digit: not padding, under the mixed rule
    ("Revenue for ab= please", None),  # 2 then =: no quantum
    ("Revenue for a== please", None),  # 1 then ==: no quantum
], ids=["2-then-==", "3-then-=", "4-no-=", "2-then-=", "1-then-=="])
def test_wi_m3_09_r4_a_trailing_equals_counts_only_on_a_base64_quantum(question, drop):
    assert _verdict(question) == drop


def test_wi_m3_09_r4_the_shape_test_reads_the_text_before_equals_is_collapsed():
    # Collapsed, "year = 2025" would read "year=", 4 alphabet characters then =. The test sees "=" alone.
    assert _verdict("Revenue where year = 2025") is None
    assert _verdict("Revenue where year=2025") == "ambiguous_encoding"  # written attached: "year=" is a quantum
    assert _verdict("Why does password = hunter2 fail?") == "contains_secret"  # still dropped, by what it is


# --- R2 round 5 (the lead's design fix, 2026-11-05: qa's e46d2720) ----------------------------------------
@pytest.mark.parametrize("probe", PROBES["joined_encodings"], ids=lambda p: p["question"][:32])
def test_wi_m3_09_r5_an_encoding_joined_to_other_text_is_refused(probe):
    # qa's comma-joined and possessive forms, and siblings: any character outside the alphabet ends a run.
    assert _verdict(probe["question"]) == probe["drop"]


@pytest.mark.parametrize("joiner", list(",;:'\"()[]{}<>!?.*&%$#@|\\~`^"), ids=lambda j: f"join-{ord(j)}")
def test_wi_m3_09_r5_every_joiner_outside_the_alphabet_ends_a_run(joiner):
    # The class, not the two cases: whatever is attached on either side, the encoding is read on its own.
    assert _verdict(f"Owner of Contoso{joiner}Q29udG9zbyBMdGQ{joiner}x") == "ambiguous_encoding"


@pytest.mark.parametrize("probe", PROBES["everyday"], ids=lambda p: p["question"][:32])
def test_wi_m3_09_r5_qa_everyday_questions_are_measured(probe):
    # qa's 46 business questions (phrasing.py), each verdict pinned: a rule change that moves one shows here.
    assert _verdict(probe["question"]) == probe["drop"]


def test_wi_m3_09_r5_the_everyday_split_is_recorded():
    # 46 questions: 16 refused by the mixed 8+ rule or a padded run, 30 kept, as round 4 measured on c2c93e33 (qa,
    # phrasing_c2c93e33.txt). Round 3 refused 18: the three = filters round 4 kept.
    verdicts = [p["drop"] for p in PROBES["everyday"]]
    assert len(verdicts) == 46 and verdicts.count("ambiguous_encoding") == 16 and verdicts.count(None) == 30


# --- R3 ----------------------------------------------------------------------------------------------
def _gen():
    yield "Net revenue is gross minus returns."


@pytest.mark.parametrize("texts", [
    ("Net revenue: what was net revenue last quarter?"),  # the missing comma: a str, not a tuple
    "Net revenue: what was net revenue last quarter?",
    {"page": "Net revenue: what was net revenue last quarter?"},
    _gen(),
    ("a page", 42),
    ("a page", None),
    ("a page", b"bytes"),
    frozenset({"a page"}),
    None,
], ids=["missing-comma", "str", "mapping", "generator", "int-item", "none-item", "bytes-item", "frozenset", "none"])
def test_wi_m3_09_r3_a_context_container_other_than_a_tuple_or_list_of_str_is_unavailable(texts):
    read = ContextRead("read", texts)
    out = _run(["What was net revenue last quarter?"], context={"finance": read})
    assert out.context["finance"] == CONTEXT_UNAVAILABLE
    assert out.by_domain["finance"] == () and out.dropped == {CONTEXT_UNAVAILABLE: 1}


def test_wi_m3_09_r3_the_context_is_materialised_once_for_both_uses():
    # A list is copied to one tuple: what certified it is what the leak check reads, so a later change can't slip by.
    texts = ["Net revenue: what was net revenue last quarter?"]
    read = ContextRead("read", texts)
    out = _run(["What was net revenue last quarter?", "What drives net revenue?"], context={"finance": read})
    assert out.context["finance"] == "read" and out.dropped == {"leaks_context": 1}
    assert [s.question for s in out.by_domain["finance"]] == ["What drives net revenue?"]

    class Shifting(list):
        """A list whose iteration changes after the first pass: certified then screened must be one pass."""

        def __init__(self, *a):
            super().__init__(*a)
            self.passes = 0

        def __iter__(self):
            self.passes += 1
            return iter(["harmless"] if self.passes > 1 else list.__iter__(self))

    shifting = Shifting(["Net revenue: what was net revenue last quarter?"])
    out = _run(["What was net revenue last quarter?"], context={"finance": ContextRead("read", shifting)})
    assert out.dropped == {"leaks_context": 1} and shifting.passes == 1


# --- R3 (round 2) ------------------------------------------------------------------------------------
@pytest.mark.parametrize("context, state", [
    ({}, CONTEXT_UNAVAILABLE),
    ({"finance": ContextRead("failed")}, CONTEXT_UNAVAILABLE),
    ({"finance": ContextRead("read", ())}, CONTEXT_UNAVAILABLE),  # "read" with nothing read contradicts itself
    ({"finance": ContextRead("confirmed_empty", ("stray text",))}, CONTEXT_UNAVAILABLE),
    ({"finance": ["a page, not a ContextRead"]}, CONTEXT_UNAVAILABLE),
    ({"finance": ContextRead("confirmed_empty")}, "confirmed_empty"),
    ({"finance": ContextRead("read", ("Net revenue is gross minus returns.",))}, "read"),
])
def test_wi_m3_09_r2_a_domain_gets_suggestions_only_when_its_context_was_read(context, state):
    qs = QuestionsRead("ok", None, (ProductionQuestion("finance", "What was net revenue last quarter?", WHEN),
                                    ProductionQuestion("sales", "How many open deals?", WHEN)))
    out = suggest(["finance", "sales"], qs, since=SINCE, until=UNTIL,
                  context={**context, "sales": ContextRead("confirmed_empty")})
    assert out.context["finance"] == state and out.context["sales"] == "confirmed_empty"
    if state == CONTEXT_UNAVAILABLE:
        assert out.by_domain["finance"] == () and out.dropped == {CONTEXT_UNAVAILABLE: 1}
        assert CONTEXT_UNAVAILABLE in out.reasons
    else:
        assert [s.question for s in out.by_domain["finance"]] == ["What was net revenue last quarter?"]
        assert CONTEXT_UNAVAILABLE not in out.reasons
    assert [s.question for s in out.by_domain["sales"]] == ["How many open deals?"]  # the other domain is unaffected


def test_wi_m3_09_r2_entity_encoded_context_still_catches_a_leak():
    page = "What was net&#32;revenue last quarter? It is gross minus returns."  # the context is decoded too
    out = _run(["What was net revenue last quarter?"], context={"finance": ContextRead("read", (page,))})
    assert out.dropped == {"leaks_context": 1}
