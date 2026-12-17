"""increment 4 (api 1.128 BenchmarkRecordItem.turns and goal): an authored benchmark's conversation
record reads as one question with its numbered turns, each with its own ground truth (mlflow_conventions 1.41
authored_record.conversation). A single question's record has no turns. Synthetic records; the version's read faked."""

from __future__ import annotations

import json

from backend.models import Benchmark
from backend.services import genie_one_eval_benchmarks as benchmarks
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import contract, g1e, validate_against  # noqa: F401 (the fixture)

AUTHORED = Benchmark(benchmark_id="finance_checks", name="Finance checks", owner="me", source="authored", scope_id=None,
                     latest_version=1, created_at="2026-12-05T09:00:00Z")
CONVERSATION = {
    "inputs": json.dumps({"question_id": "c1", "question": "Busiest route?",
                          "turns": [{"turn": 1, "question": "Busiest route?"}, {"turn": 2, "question": "And its load?"}]}),
    "expectations": json.dumps({"turns": [
        {"turn": 1, "expected_response": "JFK to LAX."},
        {"turn": 2, "expected_facts": ["\"91%\""], "expected_sources": [{"kind": "table_or_metric_view", "ref": "main.air.routes"}]}],
        "goal": "Find the busiest route's load"}),
    "tags": json.dumps({"origin": "chat", "item_kind": "conversation"}),
}
SINGLE = {"inputs": json.dumps({"question_id": "q1", "question": "Revenue?"}),
          "expectations": json.dumps({"expected_response": "3.9M"}), "tags": json.dumps({"origin": "chat"})}


def _items(monkeypatch, records):
    monkeypatch.setattr(benchmarks, "read", lambda settings, key: AUTHORED)
    monkeypatch.setattr(benchmarks, "require_owner", lambda *a: None)
    monkeypatch.setattr(benchmarks, "version_records", lambda *a: records)
    return {i.question_id: i for i in benchmarks.items(load_settings(), "finance_checks", 1)}


def test_adr113_screen_a_conversation_record_reads_as_one_question_with_its_numbered_turns(g1e, monkeypatch):  # noqa: F811
    items = _items(monkeypatch, [CONVERSATION, SINGLE])
    c1 = items["c1"]
    assert c1.question == "Busiest route?" and c1.goal == "Find the busiest route's load"
    assert [(t.turn, t.question) for t in c1.turns] == [(1, "Busiest route?"), (2, "And its load?")]
    assert c1.turns[0].expected_answer == "JFK to LAX." and c1.turns[0].expected_facts == []
    assert c1.turns[1].expected_facts == ["\"91%\""] and [s.ref for s in c1.turns[1].expected_sources] == ["main.air.routes"]
    validate_against(contract("api/openapi.yaml"), "BenchmarkRecordItem", json.loads(c1.model_dump_json()))


def test_adr113_screen_a_single_questions_record_has_no_turns(g1e, monkeypatch):  # noqa: F811
    item = _items(monkeypatch, [SINGLE])["q1"]
    assert item.turns is None and item.goal is None and item.expected_answer == "3.9M"
