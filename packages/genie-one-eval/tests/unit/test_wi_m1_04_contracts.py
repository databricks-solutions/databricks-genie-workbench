"""Question-set and Observation contracts (package/question_set.yaml@1, package/observation.yaml@1)."""

import re
from pathlib import Path

import pytest
import yaml

from .contract_yaml import load_yaml

from genie_one_eval.contracts import (
    Observation,
    QuestionSetError,
    load_question_set,
    parse_citations,
)
from genie_one_eval.contracts.question_set import parse_question_set
from genie_one_eval.targets.fake import FIXTURE_HOST, observation_from_fixture

from .helpers import fixture_names, load_fixture

CONTRACTS = Path(__file__).resolve().parents[4] / "contracts" / "package"
# Harness/ lives only on the private copy; upstream these contract-file checks skip.
needs_contracts = pytest.mark.skipif(not CONTRACTS.is_dir(), reason="contract files are not in this checkout")

# What the design §6.2 table gives each URL shape, written independently of the parser.
_EXPECTED_KIND = [
    (re.compile(r"^#snippet-"), "snippet"),
    (re.compile(r"^https://workspace\.example\.com/genie/rooms/[0-9a-f]{32}(\?|$)"), "agent"),
    (re.compile(r"^https://workspace\.example\.com/explore/data/[^/?]+/[^/?]+/[^/?]+(\?|$)"), "table_or_metric_view"),
    (re.compile(r"^https://workspace\.example\.com/one/discover/pages/[0-9a-f-]{36}(\?|$)"), "page"),
    (re.compile(r"^https://workspace\.example\.com/one/chat/threads/[^/?#]+(\?[^#]*)?#embed-query_"), "query_result"),
    # observation 1.4: a bare thread link is an earlier conversation
    (re.compile(r"^https://workspace\.example\.com/one/chat/threads/[^/?#]+/?(\?[^#]*)?(#(?!embed-query_).*)?$"), "conversation"),
    (re.compile(r"^https://workspace\.example\.com/"), "unknown"),
    (re.compile(r"^https?://"), "web"),
]


def _expected_kind(url: str) -> str:
    return next(kind for pattern, kind in _EXPECTED_KIND if pattern.search(url))


VALID = {
    "schema_version": 1,
    "scope": "finance-revenue",
    "kind": "target",
    "questions": [
        {
            "id": "q-net-revenue-last-q",
            "question": "What was net revenue last quarter?",
            "expected_facts": ["net revenue last quarter was about 3.9 million"],
            "reference_sql": "SELECT SUM(net_revenue) FROM main.finance.revenue WHERE quarter = '2026-Q2'",
            "order_sensitive": False,
            "expected_sources": [
                {"kind": "page", "ref": "01234567-89ab-cdef-0123-456789abcdef"},
                {"kind": "table_or_metric_view", "ref": "main.finance.mv_revenue"},
            ],
            "expected_route": {"kind": "agent", "ref": "0123456789abcdef0123456789abcdef"},
        }
    ],
}


# --- AC-WI-M1-04.1 -----------------------------------------------------------


@pytest.mark.parametrize("name", fixture_names())
def test_wi_m1_04_every_fixture_parses_with_typed_citations(name):
    fixture = load_fixture(name)
    obs = observation_from_fixture(fixture)
    assert obs.schema_version == 1
    if fixture.get("is_error"):
        assert obs.status == "error" and obs.error.code == "tool_error"
        assert obs.citations == []
        return
    assert obs.status == fixture["status"]
    assert obs.conversation_id == fixture["conversation_id"]
    for c in obs.citations:
        assert c.kind == _expected_kind(c.url), c.url
        if c.kind == "table_or_metric_view":
            assert c.ref.count(".") == 2
        if c.kind in ("unknown", "web"):
            assert c.ref == c.url


def test_wi_m1_04_fixtures_cover_every_m1_citation_kind():
    kinds = {c.kind for n in fixture_names() for c in observation_from_fixture(load_fixture(n)).citations}
    assert {"agent", "table_or_metric_view", "page", "query_result", "snippet", "unknown"} <= kinds


def test_wi_m1_04_error_fixture_has_no_polls_key_and_still_parses():
    fixture = load_fixture("fail-bogus-poll")
    assert "polls" not in fixture and fixture["is_error"] is True
    obs = observation_from_fixture(fixture)
    assert obs.polls == 1  # counted from the exchanges, not read from the file
    assert "Conversation not found" in obs.error.message


def test_wi_m1_04_citation_refs_follow_the_design_table():
    answer = (
        "[Sales](https://workspace.example.com/genie/rooms/0123456789ABCDEF0123456789abcdef?isDbOne=true) "
        "[mv](https://workspace.example.com/explore/data/main/finance/mv_revenue?o=1) "
        "[Net revenue](https://workspace.example.com/one/discover/pages/01234567-89ab-cdef-0123-456789abcdef) "
        "[Query Result](https://workspace.example.com/one/chat/threads/0123456789abcdef0123456789abcdef?o=1#embed-query_ab12cd) "
        "[Snippet](#snippet-00000000-0000-4000-8000-000000000001) "
        "[Dash](https://workspace.example.com/dashboardsv3/abc/published) "
        "[Docs](https://docs.example.org/page) "
        "[Sales again](https://workspace.example.com/genie/rooms/0123456789abcdef0123456789abcdef)"
    )
    got = [(c.kind, c.ref) for c in parse_citations(answer, FIXTURE_HOST)]
    assert got == [
        ("agent", "0123456789abcdef0123456789abcdef"),
        ("table_or_metric_view", "main.finance.mv_revenue"),
        ("page", "01234567-89ab-cdef-0123-456789abcdef"),
        ("query_result", "ab12cd"),
        ("snippet", "00000000-0000-4000-8000-000000000001"),
        ("unknown", "https://workspace.example.com/dashboardsv3/abc/published"),
        ("web", "https://docs.example.org/page"),
    ]  # the second agent link is the same (kind, ref) and is kept once


def test_wi_m1_04_progress_steps_are_kept_once_at_the_first_poll():
    obs = observation_from_fixture(load_fixture("q13"))
    texts = [s.text for s in obs.progress_steps]
    assert len(texts) == len(set(texts)) == 5
    assert obs.progress_steps[0].poll_index == 3  # polls 1 and 2 had no steps
    assert all(a.poll_index <= b.poll_index for a, b in zip(obs.progress_steps, obs.progress_steps[1:]))


# --- AC-WI-M1-04.2 -----------------------------------------------------------


def _load(doc) -> None:
    load_question_set(yaml.safe_dump(doc))


def test_wi_m1_04_missing_id_names_the_field():
    doc = {**VALID, "questions": [{"question": "No id"}]}
    with pytest.raises(QuestionSetError) as e:
        _load(doc)
    assert str(e.value) == "questions[0].id: required"
    assert e.value.path == "questions[0].id"


def test_wi_m1_04_unknown_kind_names_the_field():
    with pytest.raises(QuestionSetError, match=r"^kind: must be target or must_never_break$"):
        _load({**VALID, "kind": "benchmark"})


def test_wi_m1_04_later_invalid_entry_names_its_index():
    q = VALID["questions"][0]
    doc = {**VALID, "questions": [q, {**q, "id": "q2"}, {"id": "q3"}]}
    with pytest.raises(QuestionSetError, match=r"^questions\[2\]\.question: required$"):
        _load(doc)


@pytest.mark.parametrize(
    "doc, message",
    [
        ({**VALID, "scope_typo": "x"}, "scope_typo: unknown key"),
        ({**VALID, "questions": [{**VALID["questions"][0], "expected_fact": []}]}, "questions[0].expected_fact: unknown key"),
        ({**VALID, "questions": [VALID["questions"][0], VALID["questions"][0]]}, "questions[1].id: duplicate id 'q-net-revenue-last-q'"),
        ({**VALID, "questions": []}, "questions: must not be empty"),
        ({**VALID, "schema_version": 2}, "schema_version: must be 1"),
    ],
)
def test_wi_m1_04_other_invalid_sets_name_the_field(doc, message):
    with pytest.raises(QuestionSetError) as e:
        _load(doc)
    assert str(e.value) == message


def test_wi_m1_04_the_question_set_model_itself_rejects_duplicate_ids():
    # Not only the YAML loader: any caller validating the model directly gets the same rule.
    from pydantic import TypeAdapter, ValidationError

    from genie_one_eval.contracts.question_set import QuestionSet

    q = VALID["questions"][0]
    other = {**q, "id": "q-other"}
    with pytest.raises(ValidationError) as e:
        QuestionSet.model_validate({**VALID, "questions": [q, other, dict(q)]})
    [err] = e.value.errors(include_url=False)
    assert (err["type"], err["loc"], err["ctx"]["index"]) == ("duplicate_id", ("questions",), 2)
    with pytest.raises(ValidationError):
        TypeAdapter(QuestionSet).validate_python({**VALID, "questions": [q, dict(q)]})
    assert [x.id for x in QuestionSet.model_validate({**VALID, "questions": [q, other]}).questions] == [q["id"], "q-other"]


@needs_contracts
def test_wi_m1_04_contract_examples_load_and_fail_as_documented():
    contract = load_yaml(CONTRACTS / "question_set.yaml")
    qs = parse_question_set(contract["examples"]["valid"])
    assert qs.questions[0].expected_route.kind == "agent"
    for case in contract["examples"]["invalid"]:
        with pytest.raises(QuestionSetError) as e:
            parse_question_set(case["document"])
        assert str(e.value) == case["error"]


def test_wi_m1_04_version_is_the_sha256_of_the_file_bytes():
    import hashlib

    raw = yaml.safe_dump(VALID).encode()
    loaded = load_question_set(raw)
    assert loaded.version == hashlib.sha256(raw).hexdigest()
    assert loaded.question_set.questions[0].persona == "default"
    assert loaded.question_set.questions[0].expectations()["schema_version"] == 1


# --- AC-WI-M1-04.3 -----------------------------------------------------------


@pytest.mark.parametrize("name", fixture_names())
def test_wi_m1_04_observation_round_trips(name):
    obs = observation_from_fixture(load_fixture(name))
    assert Observation.from_json(obs.to_json()) == obs


@needs_contracts
def test_wi_m1_04_contract_examples_round_trip_and_ignore_reserved_keys():
    contract = load_yaml(CONTRACTS / "observation.yaml")
    for example in contract["examples"]:
        obs = Observation.model_validate(example)
        assert Observation.from_json(obs.to_json()) == obs
    # A later document still parses; readers ignore unknown keys. The keys are read since
    # observation 1.2, genie_one_tool_calls since F-101 (test_wi_m3_08_*).
    later = {**contract["examples"][0], "future_field": 1, "another_future": {"x": [1]}}
    assert Observation.model_validate(later) == Observation.model_validate(contract["examples"][0])
