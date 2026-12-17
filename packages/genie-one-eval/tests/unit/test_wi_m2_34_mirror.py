"""WI-M2-34 AC-WI-M2-34.1: contracts/mlflow_conventions.py mirrors
package/mlflow_conventions.yaml, name for name. A key added to or removed from either side fails,
naming the key.

The trunk holds 1.2 since the history round, so nothing here is an expected failure: a missing or
older file fails test_wi_m2_34_the_conventions_file_is_on_disk_at_1_2_or_later, and every test
that reads it fails too (fail closed)."""

from pathlib import Path

import pytest
from .contract_yaml import load_yaml
from mlflow.entities import SpanType
from mlflow.tracing.constant import TraceMetadataKey

from genie_one_eval.contracts import mlflow_conventions as c

CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "package" / "mlflow_conventions.yaml"
DOC = load_yaml(CONTRACT) if CONTRACT.is_file() else None


def test_wi_m2_34_the_conventions_file_is_on_disk_at_1_2_or_later():
    assert DOC is not None, f"{CONTRACT} is missing"
    assert tuple(int(p) for p in str(DOC["version"]).split(".")) >= (1, 2), DOC["version"]


def _keys(rows) -> list[str]:
    return [r["key"] for r in rows]


def _same(name: str, contract: list, mirror: list) -> None:
    missing = [k for k in contract if k not in mirror]
    extra = [k for k in mirror if k not in contract]
    assert not missing and not extra, f"{name}: in the contract only {missing}, in the mirror only {extra}"
    assert list(contract) == list(mirror), f"{name}: same names, another order"


# name -> (the contract's names, from the document; the mirror's names)
PAIRS = {
    "run.tags": (lambda d: _keys(d["run"]["tags"]), lambda: list(c.RUN_TAGS)),
    "trace.tags": (lambda d: _keys(d["trace"]["tags"]), lambda: list(c.TRACE_TAGS)),
    "trace.metadata": (lambda d: _keys(d["trace"]["metadata"]), lambda: list(c.TRACE_METADATA)),
    "trace.spans": (lambda d: [s["name"] for s in d["trace"]["spans"]], lambda: list(c.SPANS)),
    "trace.span types": (lambda d: [s["type"] for s in d["trace"]["spans"]], lambda: list(c.SPANS.values())),
    "trace.document.metadata": (lambda d: d["trace"]["document"]["metadata"], lambda: list(c.DOCUMENT_METADATA)),
    "draft_trace.tags": (lambda d: _keys(d["draft_trace"]["tags"]), lambda: list(c.DRAFT_TRACE_TAGS)),
    "draft_trace.metadata": (lambda d: _keys(d["draft_trace"]["metadata"]), lambda: list(c.DRAFT_TRACE_METADATA)),
    "draft_trace.spans": (lambda d: [s["name"] for s in d["draft_trace"]["spans"]], lambda: list(c.DRAFT_SPANS)),
    "draft_trace.span types": (lambda d: [s["type"] for s in d["draft_trace"]["spans"]],
                               lambda: list(c.DRAFT_SPANS.values())),
    "assessments.feedback.value": (lambda d: d["assessments"]["feedback"]["value"], lambda: list(c.FEEDBACK_VALUES)),
    "assessments.feedback.metadata": (lambda d: _keys(d["assessments"]["feedback"]["metadata"]),
                                      lambda: list(c.FEEDBACK_METADATA)),
    "assessments.expectation.names": (lambda d: d["assessments"]["expectation"]["names"],
                                      lambda: list(c.EXPECTATION_NAMES)),
    "datasets.record.inputs": (lambda d: d["datasets"]["record"]["inputs"], lambda: list(c.DATASET_INPUTS)),
    "datasets.record.expectations": (lambda d: d["datasets"]["record"]["expectations"],
                                     lambda: list(c.DATASET_EXPECTATIONS)),
    "datasets.record.tags": (lambda d: d["datasets"]["record"]["tags"], lambda: list(c.DATASET_RECORD_TAGS)),
    "logged_model.params": (lambda d: d["logged_model"]["params"], lambda: list(c.LOGGED_MODEL_PARAMS)),
    "logged_model.tags": (lambda d: d["logged_model"]["tags"], lambda: list(c.LOGGED_MODEL_TAGS)),
    "prompts.ids": (lambda d: d["prompts"]["ids"], lambda: list(c.PROMPT_IDS)),
    # 1.24: the curator label set's names.
    "curator_labels.parties": (lambda d: [d["curator_labels"]["drafted_by"], d["curator_labels"]["confirmed_by"]],
                               lambda: [c.LABEL_DRAFTED_BY, c.LABEL_CONFIRMED_BY]),
    "curator_labels.keys": (lambda d: d["curator_labels"]["keys"], lambda: dict(c.LABEL_KEYS)),
    "curator_labels.drafted_file": (lambda d: d["curator_labels"]["drafted_file"], lambda: list(c.LABEL_DRAFTED_FILE)),
    "curator_labels.schemas": (lambda d: {k: (v if isinstance(v, str) else v["name"]) for k, v in d["curator_labels"]["schemas"].items()},
                               lambda: dict(c.LABEL_SCHEMAS)),
    "curator_labels.queue_name": (lambda d: d["curator_labels"]["queue_name"], lambda: c.REVIEW_QUEUE_NAME),
    "curator_labels.min_mlflow": (lambda d: d["curator_labels"]["min_mlflow"], lambda: c.REVIEW_QUEUE_MIN_MLFLOW),
    "prompts.registry.version_tags": (lambda d: d["prompts"]["registry"]["version_tags"],
                                      lambda: list(c.PROMPT_VERSION_TAGS)),
    "prompts.registry.errors": (lambda d: list(d["prompts"]["registry"]["errors"]), lambda: list(c.PROMPT_ERRORS)),
    "targets": (lambda d: d["targets"], lambda: list(c.TARGETS)),
    "gateway_tags.keys": (lambda d: d["gateway_tags"]["keys"], lambda: list(c.GATEWAY_TAG_KEYS)),  # 1.15
    "gateway_tags.job": (lambda d: d["gateway_tags"]["job"], lambda: list(c.GATEWAY_JOBS)),
    "gateway_tags.purpose": (lambda d: d["gateway_tags"]["purpose"], lambda: list(c.GATEWAY_PURPOSES)),
    "token_usage.never_set": (lambda d: d["token_usage"]["never_set"], lambda: list(c.COST_NEVER_SET)),
    "generate_trace.tags": (lambda d: _keys(d["generate_trace"]["tags"]),  # 1.16
                            lambda: list(c.GENERATE_TRACE_TAGS)),
    "generate_trace.spans": (lambda d: [s["name"] for s in d["generate_trace"]["spans"]],
                             lambda: list(c.GENERATE_SPANS)),
    "generate_trace.span types": (lambda d: [s["type"] for s in d["generate_trace"]["spans"]],
                                  lambda: list(c.GENERATE_SPANS.values())),
    "generate_trace.call purposes": (lambda d: d["generate_trace"]["spans"][1]["purpose"],
                                     lambda: list(c.GENERATE_CALL_PURPOSES)),
    "generate_trace.call attributes": (lambda d: d["generate_trace"]["spans"][1]["attributes"],
                                       lambda: list(c.GENERATE_CALL_ATTRIBUTES)),
}


@pytest.mark.parametrize("name", list(PAIRS))
def test_wi_m2_34_conventions_mirror_the_contract(name):
    contract, mirror = PAIRS[name]
    _same(name, contract(DOC), mirror())


def test_wi_m2_34_conventions_mirror_the_contracts_single_values():
    assert c.MLFLOW_VERSION == DOC["mlflow_version"]
    assert c.RUN_NAME == DOC["run"]["name"]
    assert (c.RUN_INPUT_CALL, c.RUN_INPUT_CONTEXT) == (DOC["run"]["input"]["call"], DOC["run"]["input"]["context"])
    assert c.DATASET_NAME == DOC["datasets"]["name"]
    assert (c.PROMPT_NAME, c.JUDGE_ROUTE) == (DOC["prompts"]["registry"]["name"], DOC["judges"]["route"])
    assert (c.LOGGED_MODEL_NAME, c.LOGGED_MODEL_KIND) == (DOC["logged_model"]["name"], DOC["logged_model"]["kind"])
    assert c.FEEDBACK_SOURCE == DOC["assessments"]["feedback"]["source"]
    assert c.GATEWAY_TAG_HEADER == DOC["gateway_tags"]["header"]
    assert c.PURPOSE_OF_KIND == DOC["gateway_tags"]["purpose_of_kind"]
    assert c.GENERATE_JOB == next(t["value"] for t in DOC["generate_trace"]["tags"] if t["key"] == c.JOB)
    assert set(c.GENERATE_CALL_PURPOSES) <= set(c.GATEWAY_PURPOSES)
    only_for = {m["key"]: m.get("only_for") for m in DOC["assessments"]["feedback"]["metadata"]}
    assert c.FEEDBACK_METADATA == only_for


def test_wi_m2_34_each_mlflow_metadata_key_is_the_installs_constant():
    for row in DOC["trace"]["metadata"] + DOC["draft_trace"]["metadata"]:
        attr = row["constant"].split(".", 1)[1]
        assert getattr(TraceMetadataKey, attr) == row["key"], row
        assert c.TRACE_METADATA[row["key"]] == attr


def test_wi_m2_34_the_contract_in_force_has_the_emit_row():
    """Proves this file's loader read 1.2 when it is in force: fails with no file or 1.1."""
    assert DOC["allowlist"]["tracing/emit.py"] == ["start_span_no_context", "set_tags"]


def test_wi_m2_34_each_span_type_is_an_mlflow_span_type():
    for t in (*c.SPANS.values(), *c.DRAFT_SPANS.values(), *c.GENERATE_SPANS.values()):
        assert getattr(SpanType, t) == t


def test_wi_m2_34_the_helpers_fill_the_contracts_patterns():
    assert c.agent_tag("0123456789ABCDEF0123456789abcdef") == "g1e.agent.0123456789abcdef0123456789abcdef"
    assert c.poll_span(3) == "poll.3" and c.sql_span("i1") == "sql.i1"
    assert c.run_name("finance", "7c9e6679-7425") == "g1e-finance-7c9e6679"
    assert c.logged_model_name("finance") == "g1e-finance"


def test_wi_m2_34_the_contracts_example_trace_uses_only_mirror_names():
    example = DOC["examples"][0]["trace"]
    assert set(example["tags"]) <= {*c.TRACE_TAGS, c.agent_tag("0123456789abcdef0123456789abcdef")}
    assert set(example["metadata"]) <= set(c.TRACE_METADATA)
