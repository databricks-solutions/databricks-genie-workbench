"""Contract tests: package/observation.yaml@1.4; fields are
additive and schema_version stays 1. 1.4 adds the `conversation` citation kind.

The SPK-06 fixtures are the mock target: qa maps each recorded call to an
Observation with its own reference rules and checks that the contract holds it.
The engine's `Observation` and `parse_citations` are compared with the same
rules once packages/genie-one-eval/src/genie_one_eval/contracts/observation.py lands.
"""

from __future__ import annotations

import json
import re

import pytest

from ._contracts import (
    G1E_SRC,
    WORKSPACE_HOST,
    assert_pin,
    classify_citation,
    errors,
    fixture_paths,
    has_conversation_kind,
    load_contract,
    load_fixture,
    oracle_citations,
    structured,
    tool_calls,
    validator,
)

REL = "package/observation.yaml"
OBSERVATION_FILE = G1E_SRC / "contracts" / "observation.py"
RUN_ID = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"

needs_engine = pytest.mark.skipif(
    not OBSERVATION_FILE.exists(),
    reason="needs packages/genie-one-eval/src/genie_one_eval/contracts/observation.py (WI-M1-04, F-015), not on the trunk yet",
)

# Design §6.2 example links, with the kind and ref each must get.
DESIGN_LINKS = [
    ("https://workspace.example.com/genie/rooms/0123456789abcdef0123456789abcdef?isDbOne=true",
     "agent", "0123456789abcdef0123456789abcdef"),
    ("https://workspace.example.com/explore/data/main/finance/mv_revenue",
     "table_or_metric_view", "main.finance.mv_revenue"),
    ("https://workspace.example.com/one/discover/pages/01234567-89ab-cdef-0123-456789abcdef",
     "page", "01234567-89ab-cdef-0123-456789abcdef"),
    ("https://workspace.example.com/one/chat/threads/0123456789abcdef0123456789abcdef#embed-query_ab12cd",
     "query_result", "ab12cd"),
    # observation 1.18: the repo's documented dashboard form; not yet proven against a live citation.
    ("https://workspace.example.com/sql/dashboardsv3/01ef0000000000000000000000000000", "dashboard", "01ef0000000000000000000000000000"),
    ("https://docs.example.org/some/page", "web", None),
    # observation.yaml@1.4: a thread link with no #embed-query_ fragment is a
    # conversation, ref = <id>, the query string ignored (unknown before 1.4); an empty <id>, or a longer
    # path, stays unknown.
    *[(url, *(("conversation", "0123456789abcdef0123456789abcdef") if has_conversation_kind() else ("unknown", None)))
      for url in ("https://workspace.example.com/one/chat/threads/0123456789abcdef0123456789abcdef",
                  "https://workspace.example.com/one/chat/threads/0123456789abcdef0123456789abcdef?o=1234567890123456",
                  "https://workspace.example.com/one/chat/threads/0123456789abcdef0123456789abcdef/")],
    ("https://workspace.example.com/one/chat/threads/0123456789abcdef0123456789abcdef?o=1#embed-query_ab12cd",
     "query_result", "ab12cd"),
    ("https://workspace.example.com/one/chat/threads/", "unknown", None),
    # observation.yaml@1.5 ruling: #embed-query_ with no item is unknown, never query_result or conversation.
    ("https://workspace.example.com/one/chat/threads/0123456789abcdef0123456789abcdef#embed-query_", "unknown", None),
    ("https://workspace.example.com/one/chat/threads/0123456789abcdef0123456789abcdef/messages/1", "unknown", None),
    # observation.yaml@1.1, hostless links: #snippet-<id> with no path and a non-empty id, ref as written.
    ("#snippet-00000000-0000-4000-8000-00000000000A", "snippet", "00000000-0000-4000-8000-00000000000A"),
    ("#snippet-", "unknown", None),
    ("/docs#snippet-abc", "unknown", None),
    ("#embed-query_ab12cd", "unknown", None),
]


@pytest.fixture(scope="module")
def contract() -> dict:
    return load_contract(REL)


@pytest.fixture(scope="module")
def v(contract):
    return validator(contract["schema"])


def test_pins_observation_v1(contract):
    assert_pin(REL, contract)
    assert contract["schema"]["properties"]["schema_version"]["enum"] == [1]


def test_examples_validate(contract, v):
    assert len(contract["examples"]) >= 2
    for doc in contract["examples"]:
        assert errors(v, doc) == []


def test_examples_round_trip_through_json(contract, v):
    for doc in contract["examples"]:
        again = json.loads(json.dumps(doc))
        assert again == doc and errors(v, again) == []


def test_example_error_is_a_timeout_after_60_polls(contract):
    err = next(d for d in contract["examples"] if d["status"] == "error")
    assert err["error"]["code"] == "timeout" and err["polls"] == 60


def test_unknown_keys_still_parse(contract, v):
    # Readers ignore unknown keys; adds reserved fields to the same document.
    doc = contract["examples"][0] | {"handoff": None, "gateway": None, "trace_id": None, "future_field": 1}
    assert errors(v, doc) == []


@pytest.mark.parametrize(
    "change,why",
    [
        ({"schema_version": 2}, "only schema_version 1"),
        ({"repeat": 0}, "repeats are 1-based"),
        ({"status": "timeout"}, "timeout is an error code, not a status"),
        ({"asked_at": "2026-10-29T10:00:00"}, "asked_at without an offset"),
        ({"completed_at": "2026-10-29"}, "date-only completed_at"),
        ({"polls": "9"}, "polls as a string"),
        ({"error": {"code": "timeout", "message": "x"}}, "error without retryable"),
        ({"citations": [{"kind": "table", "ref": "a.b.c", "label": "c", "url": "u"}]}, "citation kind outside the enum"),
        ({"query_items": [{"item_id": "i", "sql": "SELECT 1", "source": "web"}]}, "query item source outside the enum"),
        ({"progress_steps": [{"text": "x"}]}, "progress step without poll_index"),
        ({"result": [{"item_id": "i", "columns": [], "row_count": 1, "rows_sample": []}]}, "result without rows_hash"),
    ],
    ids=lambda x: x if isinstance(x, str) else None,
)
def test_rejects(contract, v, change, why):
    assert errors(v, contract["examples"][0] | change), why


@pytest.mark.parametrize("key", ["run_id", "question_id", "repeat", "identity", "status", "asked_at", "polls",
                                 "citations", "progress_steps", "query_items", "result"])
def test_rejects_missing(contract, v, key):
    doc = dict(contract["examples"][0])
    doc.pop(key)
    assert errors(v, doc)


# --- citation kinds -------------------------------------------------------------

@pytest.mark.parametrize("url,kind,ref", DESIGN_LINKS)
def test_citation_rules(url, kind, ref):
    assert classify_citation(url) == (kind, ref if ref is not None else url)


def test_citation_kinds_are_the_contract_enum(contract):
    kinds = contract["schema"]["properties"]["citations"]["items"]["properties"]["kind"]["enum"]
    assert {k for _, k, _ in DESIGN_LINKS} | {"snippet"} == set(kinds)


def _final_poll(fixture: dict) -> dict:
    polls = tool_calls(fixture, "genie_poll_response")
    return structured(polls[-1]) if polls else {}


def test_every_fixture_link_classifies_and_kinds_are_covered():
    seen = set()
    for path in fixture_paths():
        for c in oracle_citations(_final_poll(load_fixture(path)).get("final_answer") or ""):
            seen.add(c["kind"])
            if c["kind"] == "agent":
                assert re.fullmatch(r"[0-9a-f]{32}", c["ref"]), (path.name, c)
            if c["kind"] == "table_or_metric_view":
                assert c["ref"].count(".") == 2, (path.name, c)
    # README coverage: tables or metric views, Genie Agents, query results; Pages are cited too.
    assert {"agent", "table_or_metric_view", "query_result"} <= seen, seen


# --- the fixtures as Observations (mock target) --------------------------------

def observation_from_fixture(fixture: dict) -> dict:
    """qa's reference mapping of one recorded call to an Observation."""
    polls = tool_calls(fixture, "genie_poll_response")
    final = structured(polls[-1]) if polls else {}
    steps, seen = [], set()
    for i, poll in enumerate(polls, start=1):
        for text in structured(poll).get("progress_steps") or []:
            if text not in seen:  # steps are cumulative across polls; keep each once, at first sight
                seen.add(text)
                steps.append({"poll_index": i, "text": text})
    results = []
    for call in tool_calls(fixture, "genie_get_query_result"):
        sc = structured(call)
        rows = sc.get("rows") or []
        results.append({
            "item_id": sc.get("item_id") or call["params"]["arguments"]["item_id"],
            "columns": sc.get("columns") or [],
            "row_count": int(sc.get("total_row_count") or len(rows)),
            "rows_sample": rows[:200],
            "rows_hash": "0" * 64,  # the engine's hash; not the shape under test here
        })
    failed = fixture.get("is_error") or fixture["status"] not in {"completed", "incomplete", "failed"}
    return {
        "schema_version": 1,
        "run_id": RUN_ID,
        "question_id": fixture.get("qid", "fail-bogus-poll"),
        "repeat": 1,
        "identity": "app",
        "conversation_id": final.get("conversation_id") or fixture.get("conversation_id"),
        "response_id": final.get("response_id") or fixture.get("response_id"),
        "status": "error" if failed else final.get("status", fixture["status"]),
        "error": {"code": "tool_error", "message": "recorded failure", "retryable": False} if failed else None,
        "asked_at": "2026-10-29T10:00:00Z",
        "completed_at": None,
        "latency_ms": int(fixture["secs"] * 1000),
        "polls": len(polls),
        "final_answer": final.get("final_answer"),
        "citations": oracle_citations(final.get("final_answer") or ""),
        "progress_steps": steps,
        "query_items": [{"item_id": q["item_id"], "sql": q["sql"], "source": "mcp", "statement_id": None}
                        for q in final.get("query_items") or []],
        "result": results,
        "deep_link": final.get("deep_link"),
        "raw_ref": None,
    }


@pytest.mark.parametrize("path", fixture_paths(), ids=lambda p: p.stem)
def test_fixture_fits_the_contract(v, path):
    obs = observation_from_fixture(load_fixture(path))
    assert errors(v, obs) == []


@pytest.mark.parametrize("path", fixture_paths(), ids=lambda p: p.stem)
def test_fixture_query_results_match_query_items(path):
    obs = observation_from_fixture(load_fixture(path))
    assert {r["item_id"] for r in obs["result"]} <= {q["item_id"] for q in obs["query_items"]}, path.name


def test_error_fixture_has_no_polls_key_and_maps_to_error():
    fixture = load_fixture(next(p for p in fixture_paths() if p.stem == "fail-bogus-poll"))
    assert "polls" not in fixture and fixture["is_error"] is True  # README shape note
    assert observation_from_fixture(fixture)["status"] == "error"


def test_hand_offs_without_sql_have_no_query_items():
    # README: hand-offs whose MCP result carries no SQL (q02, q03, q06, q12) -> the row check is not evaluable.
    for stem in ["q02", "q03", "q06", "q12"]:
        obs = observation_from_fixture(load_fixture(next(p for p in fixture_paths() if p.stem == stem)))
        assert obs["query_items"] == [] and any(c["kind"] == "agent" for c in obs["citations"]), stem


def test_two_query_answers_fetch_two_results():
    for stem in ["q13", "q15", "q22"]:
        obs = observation_from_fixture(load_fixture(next(p for p in fixture_paths() if p.stem == stem)))
        assert len(obs["result"]) == 2, stem


# --- real modules ------------------------------------------------------------------

def _engine_observation():
    from genie_one_eval import Observation

    return Observation


def _as_dict(c) -> dict:
    return c if isinstance(c, dict) else {k: getattr(c, k) for k in ("kind", "ref", "label", "url")}


@needs_engine
def test_engine_observation_round_trips_contract_examples(contract, v):
    from pydantic import TypeAdapter

    adapter = TypeAdapter(_engine_observation())
    for doc in contract["examples"]:
        obj = adapter.validate_python(doc)
        dumped = adapter.dump_python(obj, mode="json")
        assert errors(v, dumped) == []
        assert adapter.validate_python(dumped) == obj  # AC-WI-M1-04.3


@needs_engine
@pytest.mark.parametrize("url,kind,ref", DESIGN_LINKS)
def test_engine_parse_citations_matches_the_rules(url, kind, ref):
    from genie_one_eval.contracts.observation import parse_citations

    got = [_as_dict(c) for c in parse_citations(f"See [link]({url}).", WORKSPACE_HOST)]
    assert [(c["kind"], c["ref"]) for c in got] == [(kind, ref if ref is not None else url)]


@needs_engine
@pytest.mark.parametrize("path", fixture_paths(), ids=lambda p: p.stem)
def test_engine_parse_citations_matches_qa_on_fixtures(path):
    from genie_one_eval.contracts.observation import parse_citations

    answer = _final_poll(load_fixture(path)).get("final_answer") or ""
    # The fixtures' links were scrubbed to WORKSPACE_HOST, the workspace the contract's rules mean.
    got = {(c["kind"], c["ref"]) for c in map(_as_dict, parse_citations(answer, WORKSPACE_HOST))}
    assert got == {(c["kind"], c["ref"]) for c in oracle_citations(answer)}
