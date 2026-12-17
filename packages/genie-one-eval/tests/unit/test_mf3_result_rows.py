"""MF3 ("capped rows with the ACL matching run viewers"; mlflow_conventions 1.30):
an ask trace's result rows on its retrieval span, capped, behind one setting that is off by default, so MLflow's own
retrieval reader (what its grounding judges and exact scorers read) finds the evidence, not labels.

Every trace is built into MLflow's local store under a tmp dir (the trace builder's own fixture); nothing reaches a
workspace. Synthetic data only.
"""

from __future__ import annotations

import json
from datetime import date

import pytest
from mlflow.genai.utils.trace_utils import extract_retrieval_context_from_trace

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.contracts.observation import QueryItem, QueryResult
from genie_one_eval.tracing.build import evidence_fingerprint, in_sync, trace_fingerprint

from .test_wi_m2_23_trace_builder import built, handoff_obs, local_mlflow  # noqa: F401 -- the fixture

SETTING = conventions.RESULT_ROWS_SETTING


def _retrieved(trace) -> list[dict]:
    """What MLflow's retrieval judges read from the trace: every top-level retriever span's documents."""
    return [doc for docs in extract_retrieval_context_from_trace(trace).values() for doc in docs]


def _is_row(doc: dict) -> bool:
    try:
        return isinstance(json.loads(doc["content"]), dict)
    except (TypeError, ValueError):
        return False


def _two_items(rows_each: int):
    """An observation with two query items, each with ``rows_each`` stored rows."""
    obs = handoff_obs()
    items = [QueryItem(item_id=f"item-{k}", sql=f"SELECT {k}", source="mcp") for k in (1, 2)]
    results = [QueryResult(item_id=f"item-{k}", columns=[{"name": "region"}, {"name": "net"}], row_count=rows_each,
                           rows_sample=[[f"r{k}-{i}", i] for i in range(rows_each)], rows_hash="ab" * 32) for k in (1, 2)]
    return obs.model_copy(update={"query_items": items, "result": results})


def test_off_by_default_the_retrieval_span_holds_the_citations_only(local_mlflow, monkeypatch):
    monkeypatch.delenv(SETTING, raising=False)
    obs = handoff_obs()
    _, trace = built(obs, local_mlflow)
    retrieved = _retrieved(trace)
    assert len(retrieved) == len(obs.citations)
    assert not [d for d in retrieved if _is_row(d)]


@pytest.mark.parametrize("value", ["false", "1", "yes", ""])
def test_any_value_but_true_keeps_the_rows_off(local_mlflow, monkeypatch, value):
    monkeypatch.setenv(SETTING, value)
    _, trace = built(handoff_obs(), local_mlflow)
    assert not [d for d in _retrieved(trace) if _is_row(d)]


def test_on_the_answers_rows_are_read_by_mlflows_retrieval_reader_by_column_name(local_mlflow, monkeypatch):
    monkeypatch.setenv(SETTING, "true")
    obs = handoff_obs()
    _, trace = built(obs, local_mlflow)
    retrieved = _retrieved(trace)
    rows = [json.loads(d["content"]) for d in retrieved if _is_row(d)]
    (result,) = obs.result
    assert rows == [dict(zip([c.name for c in result.columns], r)) for r in result.rows_sample]
    assert len(retrieved) == len(obs.citations) + len(rows)  # the citations are still there
    retrievers = [s for s in trace.data.spans if s.span_type == "RETRIEVER"]
    assert len(retrievers) == 1  # still the one retrieval span


def test_on_the_rows_are_capped_per_ask_first_rows_first(local_mlflow, monkeypatch):
    monkeypatch.setenv(SETTING, "true")
    cap = conventions.RESULT_ROWS_CAP
    obs = _two_items(rows_each=cap - 5)
    _, trace = built(obs, local_mlflow)
    rows = [json.loads(d["content"]) for d in _retrieved(trace) if _is_row(d)]
    assert len(rows) == cap
    first, second = (obs.result[k].rows_sample for k in (0, 1))
    assert [r["region"] for r in rows] == [r[0] for r in first] + [r[0] for r in second[: cap - len(first)]]


def test_a_value_json_cant_hold_is_kept_as_its_text(local_mlflow, monkeypatch):
    monkeypatch.setenv(SETTING, "true")
    obs = handoff_obs()
    result = obs.result[0].model_copy(update={"rows_sample": [[date(2026, 9, 30)]]})
    _, trace = built(obs.model_copy(update={"result": [result]}), local_mlflow)
    (row,) = [json.loads(d["content"]) for d in _retrieved(trace) if _is_row(d)]
    assert row == {result.columns[0].name: "2026-09-30"}


def test_a_trace_built_under_the_other_setting_is_out_of_sync(local_mlflow, monkeypatch):
    obs = handoff_obs()
    monkeypatch.delenv(SETTING, raising=False)
    q, without = built(obs, local_mlflow)
    assert in_sync(without, obs, q)
    monkeypatch.setenv(SETTING, "true")
    assert not in_sync(without, obs, q)  # grade rebuilds it with the rows
    _, with_rows = built(obs, local_mlflow)
    assert in_sync(with_rows, obs, q)
    assert trace_fingerprint(with_rows, obs, q) == evidence_fingerprint(obs, q)
    monkeypatch.delenv(SETTING)
    assert not in_sync(with_rows, obs, q)  # turned off again: rebuilt without them
