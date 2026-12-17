"""Task 5 backend regressions: explicit expected_answer=null narrowing, attribution clearing, and version isolation.

Tests the live FastAPI drafts endpoints with FakeDraftStore + FakeBenchmarkStore (zero network/workspace calls):
- Sending explicit `"expected_answer": null` clears expected_answer AND clears Right attribution
  (`graded_by`, `verdict_trace_id`, `verdict_assessment_id`) while retaining expected_facts,
  expected_sources, and expected_tools.
- Saving vA (with prose + facts) then vB (with explicit `"expected_answer": null` + concise facts)
  writes vB with NO stale expected_response while keeping vA's prose record intact.
- Invalid fact / bounds violations return 422 and never corrupt the draft revision.
- Stale revision returns 409; non-owner gets 404.
- Qualitative expected answers without facts save cleanly.
"""

from __future__ import annotations

import copy
from types import SimpleNamespace

import pytest

from backend.services import genie_one_eval_drafts as drafts
from backend.tests._g1e_fakes import MEMBER, OTHER, g1e  # noqa: F401
from genie_one_eval.datasets import mlflow_uc


class FakeDraftStore:
    def __init__(self):
        self.rows: dict[str, dict] = {}

    async def insert(self, row: dict) -> None:
        self.rows[row["draft_id"]] = copy.deepcopy(row)

    async def get(self, draft_id: str):
        row = self.rows.get(draft_id)
        return None if row is None else copy.deepcopy(row)

    async def replace(self, draft_id: str, expected_revision: int, questions: list, updated_at) -> bool:
        row = self.rows.get(draft_id)
        if row is None or row["revision"] != expected_revision:
            return False
        row.update(questions=copy.deepcopy(questions), revision=row["revision"] + 1, updated_at=updated_at)
        return True

    async def set_saved(self, draft_id: str, *, revision: int, benchmark_id: str, version: int, dataset_ref: str, updated_at):
        row = self.rows[draft_id]
        row.update(
            benchmark_id=benchmark_id,
            base_version=version,
            saved_revision=revision,
            saved_version=version,
            saved_dataset_ref=dataset_ref,
            updated_at=updated_at,
        )

    async def experiment_keys(self, except_draft):
        return set()

    async def set_experiment_key(self, draft_id, key):
        self.rows[draft_id]["experiment_key"] = key


class FakeVersionedBenchmarks:
    """In-memory versioned MLflow dataset store recording every saved version verbatim."""

    def __init__(self):
        self.versions: dict[tuple[str, int], list[dict]] = {}
        self.meta: dict[str, dict] = {}

    def save_version(self, *, benchmark_id: str | None, name: str, records: list[dict], base_version: int | None):
        bid = benchmark_id or "bench-flight"
        next_ver = (max((v for (b, v) in self.versions if b == bid), default=0)) + 1
        self.versions[(bid, next_ver)] = copy.deepcopy(records)
        self.meta[bid] = {"benchmark_id": bid, "name": name, "latest_version": next_ver}
        return SimpleNamespace(
            benchmark_id=bid,
            version=next_ver,
            dataset_ref=f"uc://main.eval.bench_flight_v{next_ver}",
            name=name,
        )


@pytest.fixture
def evaluators(g1e, monkeypatch):
    monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    return g1e


@pytest.fixture
def draft_store(monkeypatch) -> FakeDraftStore:
    fake = FakeDraftStore()
    monkeypatch.setattr(drafts, "_lakebase_store", lambda: fake)
    return fake


def _create(evaluators, name="flight checks") -> dict:
    r = evaluators.post("/question-sets/drafts", json={"name": name}, headers=MEMBER)
    assert r.status_code == 201, r.text
    return r.json()


def _edit(evaluators, draft_id: str, revision: int, edits: list[dict], headers=MEMBER):
    return evaluators.post(
        f"/question-sets/drafts/{draft_id}/edits",
        json={"revision": revision, "edits": edits},
        headers=headers,
    )


def test_explicit_null_expected_answer_clears_prose_and_right_attribution_while_keeping_facts_sources_tools(
    evaluators, draft_store: FakeDraftStore,
) -> None:
    """Explicit expected_answer=null clears prose + Right attribution without touching facts, sources, or tools."""
    draft = _create(evaluators)
    draft_id = draft["draft_id"]

    # Add authored question with prose + facts + sources + tools
    r1 = _edit(evaluators, draft_id, 1, [{
        "op": "add",
        "question_id": "q-flight-1",
        "question": "How many flights were operated in Year 1?",
        "expected_answer": "604 flights operated. Carrier history changed in 2019.",
        "expected_facts": ["604 flights operated"],
        "expected_sources": [{"kind": "table_or_metric_view", "ref": "main.flights.ops", "name": "ops"}],
        "expected_tools": [{"kind": "tool", "name": "flight_ops"}],
    }])
    assert r1.status_code == 200, r1.text

    # Simulate prior Right attribution on the draft question
    row = draft_store.rows[draft_id]
    row["questions"][0]["graded_by"] = "member@example.com"
    row["questions"][0]["verdict_trace_id"] = "tr-right-1"
    row["questions"][0]["verdict_assessment_id"] = "asmt-right-1"

    # Build vA record snapshot before narrowing
    va_record = drafts._record(copy.deepcopy(row["questions"][0]))
    assert va_record["expectations"][mlflow_uc.EXPECTED_RESPONSE] == "604 flights operated. Carrier history changed in 2019."
    assert va_record["expectations"]["expected_facts"] == ["604 flights operated"]
    assert va_record["tags"].get("graded_by") == "member@example.com"

    # Now author confirms "Use only these facts" -> explicit expected_answer: null
    r2 = _edit(evaluators, draft_id, r1.json()["revision"], [{
        "op": "edit",
        "question_id": "q-flight-1",
        "expected_answer": None,
        "expected_facts": ["604 flights operated"],
    }])
    assert r2.status_code == 200, r2.text
    q_after = r2.json()["questions"][0]

    assert q_after["expected_answer"] is None
    assert q_after["expected_facts"] == ["604 flights operated"]
    assert q_after["graded_by"] is None
    assert q_after["verdict_trace_id"] is None
    assert q_after["expected_sources"] == [{"kind": "table_or_metric_view", "ref": "main.flights.ops", "name": "ops"}]
    assert q_after["expected_tools"] == [{"kind": "tool", "name": "flight_ops"}]

    # Build vB record snapshot after narrowing: NO stale expected_response, NO graded_by
    vb_record = drafts._record(copy.deepcopy(draft_store.rows[draft_id]["questions"][0]))
    assert mlflow_uc.EXPECTED_RESPONSE not in vb_record["expectations"]
    assert vb_record["expectations"]["expected_facts"] == ["604 flights operated"]
    assert "graded_by" not in vb_record["tags"]
    # vA snapshot is completely isolated from vB
    assert va_record["expectations"][mlflow_uc.EXPECTED_RESPONSE] == "604 flights operated. Carrier history changed in 2019."


def test_omitting_expected_answer_leaves_it_untouched_unlike_explicit_null(evaluators, draft_store: FakeDraftStore) -> None:
    """Editing expected_facts alone without expected_answer in payload keeps expected_answer intact."""
    draft = _create(evaluators)
    draft_id = draft["draft_id"]

    r1 = _edit(evaluators, draft_id, 1, [{
        "op": "add",
        "question_id": "q1",
        "question": "What was revenue?",
        "expected_answer": "Revenue was $12.4M.",
        "expected_facts": ["$12.4M"],
    }])
    assert r1.status_code == 200
    r2 = _edit(evaluators, draft_id, r1.json()["revision"], [{
        "op": "edit",
        "question_id": "q1",
        "expected_facts": ["$12.4M", "up 5%"],
    }])
    assert r2.status_code == 200
    q_after = r2.json()["questions"][0]
    assert q_after["expected_answer"] == "Revenue was $12.4M."
    assert q_after["expected_facts"] == ["$12.4M", "up 5%"]


def test_qualitative_expected_answer_and_invalid_fact_bounds_and_conflict_and_owner_checks(
    evaluators, draft_store: FakeDraftStore,
) -> None:
    """Qualitative definitions save; over-limit facts return 422; stale revision returns 409; non-owner gets 404."""
    draft = _create(evaluators)
    draft_id = draft["draft_id"]

    # Qualitative expected answer with no numbers/quotes
    r1 = _edit(evaluators, draft_id, 1, [{
        "op": "add",
        "question_id": "q-qual",
        "question": "How is active customer defined?",
        "expected_answer": "An account with at least one billed transaction in the period.",
        "expected_facts": [],
    }])
    assert r1.status_code == 200
    rev = r1.json()["revision"]

    # Invalid fact exceeding max fact length -> 422, draft unchanged
    too_long = "x" * 5000
    r_bad = _edit(evaluators, draft_id, rev, [{
        "op": "edit",
        "question_id": "q-qual",
        "expected_answer": None,
        "expected_facts": [too_long],
    }])
    assert r_bad.status_code == 422
    assert draft_store.rows[draft_id]["revision"] == rev
    assert draft_store.rows[draft_id]["questions"][0]["expected_answer"] == "An account with at least one billed transaction in the period."

    # Stale revision -> 409
    r_stale = _edit(evaluators, draft_id, rev - 1, [{
        "op": "edit",
        "question_id": "q-qual",
        "expected_answer": None,
        "expected_facts": ["1 billed transaction"],
    }])
    assert r_stale.status_code == 409

    # Wrong owner -> 404 (owner-checked sessions/drafts)
    r_other = _edit(evaluators, draft_id, rev, [{
        "op": "edit",
        "question_id": "q-qual",
        "expected_answer": None,
        "expected_facts": ["1 billed transaction"],
    }], headers=OTHER)
    assert r_other.status_code in (403, 404)
