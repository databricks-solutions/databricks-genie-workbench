"""WI-M2-20 AC-35 / AC-WI-M2-20.10: the draft trace (tracing/draft.py), one per draft
attempt, per package/mlflow_conventions.yaml 1.5 ``draft_trace``.

Every trace is built into MLflow's local store under a tmp dir and read back; nothing reaches a
workspace. ``trace_draft`` goes through tracing/emit.py only and never raises. "No trace without a
draft attempt" is the caller's (recommend, W-11): ``trace_draft`` is only called for an attempt.
Synthetic data only.
"""

from __future__ import annotations

import logging
import os
import threading
import uuid
from pathlib import Path

import mlflow
import pytest
from .contract_yaml import load_yaml

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.recommend.artifact import Artifact
from genie_one_eval.recommend.brief import build_draft_brief
from genie_one_eval.tracing import draft as draft_module
from genie_one_eval.tracing import emit
from genie_one_eval.tracing.draft import trace_draft

from .conftest import active_model_guard, active_models, clear_active_models
from .helpers import active_experiment, set_active_experiment

CONTRACT = Path(__file__).resolve().parents[4] / "contracts" / "package" / "mlflow_conventions.yaml"
SPEC = load_yaml(CONTRACT)["draft_trace"]
RUN_ID = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
SOURCE_RUN = "0123456789abcdef0123456789abcdef"
MODEL_ID = "m-0123456789abcdef0123456789abcdef"
TABLE = "demo_catalog.demo_sales.orders"
# A corpus entry the gate matched: it must never reach the trace's gate span.
MATCHED_ENTRY = "planted-corpus-entry-EMEA-4471"


@pytest.fixture(scope="module")
def local_mlflow(tmp_path_factory):
    """MLflow's local store in a tmp dir, one experiment; the tracking URI and the active experiment
    are put back after."""
    previous, active = mlflow.get_tracking_uri(), active_experiment()
    saved = os.environ.get("MLFLOW_TRACKING_URI")
    root = tmp_path_factory.mktemp("mlflow")
    mlflow.set_tracking_uri(f"sqlite:///{root}/mlflow.db")
    experiment_id = mlflow.create_experiment("g1e-draft-test", artifact_location=(root / "artifacts").as_uri())
    mlflow.set_experiment(experiment_id=experiment_id)
    try:
        yield experiment_id
    finally:
        mlflow.set_tracking_uri(previous)
        set_active_experiment(active)
        if saved is None:
            os.environ.pop("MLFLOW_TRACKING_URI", None)
        else:
            os.environ["MLFLOW_TRACKING_URI"] = saved


def brief():
    d = Diagnosis(run_id=RUN_ID, question_id="q-1", step=3, category="missing_context", owner_role="source_owner",
                  asset_ref=f"table:{TABLE}", reason="A synthetic reason.", confidence="exact", provisional=True,
                  inconsistent=False, secondary=[])
    a = Artifact(lever="comment", action="extend_comment", content=f"COMMENT ON TABLE {TABLE} IS 'x';")
    return build_draft_brief(d, a, target_kind="table", current_text="Orders.", schema_names=[TABLE],
                             key_terms=["net revenue"])


def attempt(experiment_id, **kw) -> dict:
    args = dict(run_id=RUN_ID, scope="finance_revenue", experiment_id=experiment_id,
                recommendation_id=uuid.uuid4().hex + uuid.uuid4().hex, lever="comment", brief=brief(),
                draft=f"COMMENT ON TABLE {TABLE} IS 'Orders. One row per order line.';", gate_reason=None,
                status="drafted", reason="drafted", prompt_ref="draft_text@1", prompt_registry="registered",
                grader_model="databricks-claude-sonnet-4-5", source_run=SOURCE_RUN, model_id=MODEL_ID)
    args.update(kw)
    return args


def traces_of(recommendation_id: str) -> list:
    mlflow.flush_trace_async_logging()
    found = mlflow.search_traces(filter_string=f"tag.`{conventions.RECOMMENDATION_ID}` = '{recommendation_id}'",
                                 return_type="list")
    return [mlflow.get_trace(t.info.trace_id) for t in found]


def spans_by_name(trace) -> dict:
    return {s.name: s for s in trace.data.spans}


def test_wi_m2_20_the_draft_trace_follows_draft_trace_and_the_gate_span_holds_no_entry(local_mlflow):
    args = attempt(local_mlflow, gate_reason="corpus_text", status="template", reason="gate_refused",
                   draft=f"COMMENT ON TABLE {TABLE} IS 'Orders. Mostly {MATCHED_ENTRY}.';")
    assert trace_draft(**args) is None
    (trace,) = traces_of(args["recommendation_id"])
    spans = spans_by_name(trace)
    # spans: names, types and parents as the contract's
    assert sorted(spans) == sorted(s["name"] for s in SPEC["spans"])
    root = spans[SPEC["spans"][0]["name"]]
    for s in SPEC["spans"]:
        span = spans[s["name"]]
        assert span.span_type == s["type"]
        assert span.parent_id == (None if s["parent"] is None else spans[s["parent"]].span_id)
    assert root.inputs == {"lever": "comment", "action": "extend_comment", "target_ref": f"table:{TABLE}"}
    assert root.outputs == {"status": "template", "reason": "gate_refused"}
    chat = spans["draft_text"]
    assert chat.inputs == brief().model_dump(mode="json")  # the brief, whole
    assert chat.outputs == {"rejected": True, "reason": "gate_refused"}  # A refused draft is redacted
    gate = spans["gate"]
    assert gate.inputs == {"text_length": len(args["draft"])}
    assert gate.outputs == {"passed": False, "reason": "corpus_text"}  # 1.6: the key is reason
    assert MATCHED_ENTRY not in repr(gate.inputs) + repr(gate.outputs) + repr(gate.attributes)
    # tags and metadata: the contract's keys, the attempt's values
    tags = {k: v for k, v in trace.info.tags.items() if k.startswith("g1e.")}
    assert tags == {
        conventions.RUN_ID: RUN_ID, conventions.SCOPE: "finance_revenue",
        conventions.RECOMMENDATION_ID: args["recommendation_id"], conventions.LEVER: "comment",
        conventions.DRAFT_STATUS: "template", conventions.DRAFT_REASON: "gate_refused",
        conventions.PROMPT: "draft_text@1", conventions.GRADER_MODEL: "databricks-claude-sonnet-4-5",
        conventions.PROMPT_REGISTRY: "registered",  # The draft prompt's registry status
    }
    assert set(tags) == {t["key"] for t in SPEC["tags"]}
    meta = trace.info.trace_metadata
    assert {k: meta.get(k) for k in (m["key"] for m in SPEC["metadata"])} == {
        conventions.SOURCE_RUN: SOURCE_RUN, conventions.MODEL_ID: MODEL_ID}


def _everything_recorded(trace) -> str:
    """Every span's inputs, outputs and attributes, and the trace's tags and metadata, as one text."""
    parts = [repr((s.inputs, s.outputs, s.attributes)) for s in trace.data.spans]
    parts += [repr(trace.info.tags), repr(trace.info.trace_metadata)]
    return "\n".join(parts)


# R11 (redact): a draft that didn't ship may hold the matched value.
SAMPLED_VALUE = "planted-sample-value-NORTH-9917"


@pytest.mark.parametrize("reason,gate_reason", [("gate_refused", "corpus_text"), ("drafter_refused", None)],
                         ids=["gate_refused", "drafter_refused"])
def test_wi_m2_20_r11_a_rejected_draft_never_lands_in_a_span(local_mlflow, reason, gate_reason):
    draft = f"COMMENT ON TABLE {TABLE} IS 'Orders. Mostly {SAMPLED_VALUE}.';"
    args = attempt(local_mlflow, draft=draft, gate_reason=gate_reason, status="template", reason=reason)
    trace_draft(**args)
    (trace,) = traces_of(args["recommendation_id"])
    spans = spans_by_name(trace)
    assert SAMPLED_VALUE not in _everything_recorded(trace)
    assert spans["draft_text"].outputs == {"rejected": True, "reason": reason}
    if gate_reason is not None:  # the gate span keeps its pass and reason code
        assert spans["gate"].outputs == {"passed": False, "reason": gate_reason}


def test_wi_m2_20_r11_a_drafted_draft_is_still_recorded(local_mlflow):  # R11's control
    draft = f"COMMENT ON TABLE {TABLE} IS 'Orders. Mostly {SAMPLED_VALUE}.';"
    args = attempt(local_mlflow, draft=draft)
    trace_draft(**args)
    (trace,) = traces_of(args["recommendation_id"])
    assert spans_by_name(trace)["draft_text"].outputs == {"text": draft}
    assert SAMPLED_VALUE in _everything_recorded(trace)


def test_wi_m2_20_draft_trace_of_a_passing_draft(local_mlflow):
    args = attempt(local_mlflow)
    trace_draft(**args)
    (trace,) = traces_of(args["recommendation_id"])
    spans = spans_by_name(trace)
    assert spans["gate"].outputs == {"passed": True, "reason": None}
    assert spans["recommend.draft"].outputs == {"status": "drafted", "reason": "drafted"}
    assert trace.info.tags[conventions.DRAFT_STATUS] == "drafted"


@pytest.mark.parametrize("reason", ["drafter_error", "drafter_timeout", "drafter_refused"])
def test_wi_m2_20_draft_trace_of_a_failed_draft_has_no_gate_span(local_mlflow, reason):
    args = attempt(local_mlflow, draft=None, status="template", reason=reason)
    trace_draft(**args)
    (trace,) = traces_of(args["recommendation_id"])
    spans = spans_by_name(trace)
    assert sorted(spans) == ["draft_text", "recommend.draft"]
    assert spans["draft_text"].outputs == {"error": reason}  # no class given: the reason code
    assert trace.info.tags[conventions.DRAFT_REASON] == reason


def test_wi_m2_20_draft_trace_of_a_failed_call_records_the_exception_class(local_mlflow):  # 1.6 {error}
    args = attempt(local_mlflow, draft=None, status="template", reason="drafter_error", error_class="DraftFailed")
    trace_draft(**args)
    (trace,) = traces_of(args["recommendation_id"])
    assert spans_by_name(trace)["draft_text"].outputs == {"error": "DraftFailed"}


def test_wi_m2_20_draft_trace_with_no_snapshot_or_source_run_leaves_their_metadata_out(local_mlflow):
    args = attempt(local_mlflow, source_run=None, model_id=None)
    trace_draft(**args)
    (trace,) = traces_of(args["recommendation_id"])
    assert conventions.MODEL_ID not in trace.info.trace_metadata
    assert trace.info.trace_metadata.get(conventions.SOURCE_RUN) != SOURCE_RUN


def _held_in_another_thread(model_id: str) -> int:
    from mlflow.tracking import fluent

    worker = threading.Thread(target=lambda: fluent._ACTIVE_MODEL_CONTEXT.set(fluent.ActiveModelContext(model_id)))
    worker.start()
    worker.join()
    return worker.ident


def test_wi_m2_20_an_active_model_held_by_another_thread_lands_on_a_draft_drafted_with_none(local_mlflow):
    """The flake's cause, made certain: MLflow stamps a new trace with any thread's active model, so a model an
    earlier test leaves held reaches this module's no-model trace. The conftest clears it before each test."""
    _held_in_another_thread(MODEL_ID)
    try:
        args = attempt(local_mlflow, source_run=None, model_id=None)
        trace_draft(**args)
        (trace,) = traces_of(args["recommendation_id"])
        assert trace.info.trace_metadata.get(conventions.MODEL_ID) == MODEL_ID
    finally:
        clear_active_models()


def test_wi_m2_20_the_conftest_finds_an_active_model_in_a_thread_the_env_or_the_prediction_context(monkeypatch):
    from mlflow.pyfunc import context

    ident = _held_in_another_thread("m-thread")
    monkeypatch.setenv("MLFLOW_ACTIVE_MODEL_ID", "m-env")
    token = context._PREDICTION_REQUEST_CTX.set(context.Context(request_id="r-1", model_id="m-predict"))
    try:
        assert active_models() == [f"thread {ident}: m-thread", "env MLFLOW_ACTIVE_MODEL_ID: m-env",
                                   "prediction context: m-predict"]
        clear_active_models()
        assert active_models() == []
    finally:
        context._PREDICTION_REQUEST_CTX.reset(token)
        clear_active_models()


def test_wi_m2_20_a_test_that_leaves_an_active_model_held_fails_naming_it_and_the_next_starts_clear():
    guard = active_model_guard()
    next(guard)
    ident = _held_in_another_thread("m-left")
    with pytest.raises(pytest.fail.Exception, match=rf"left an MLflow active model held: \['thread {ident}: m-left'\]"):
        next(guard)
    assert active_models() == []


def test_wi_m2_20_a_model_held_before_a_test_starts_fails_it_before_it_runs():
    _held_in_another_thread("m-before")
    with pytest.raises(pytest.fail.Exception, match="held before this test started"):
        next(active_model_guard())
    assert active_models() == []


def _raise_at(monkeypatch, where: str):
    real_child = emit.start_child
    seen = []

    def boom(*a, **kw):
        raise RuntimeError(f"tracking store said {MATCHED_ENTRY}")

    if where == "root":
        monkeypatch.setattr(emit, "start_root", boom)
    else:
        target = {"draft_span": conventions.SpanName.DRAFT_TEXT, "gate_span": conventions.SpanName.GATE}[where]

        def child(name, **kw):
            seen.append(name)
            if name is target:
                boom()
            return real_child(name, **kw)

        monkeypatch.setattr(emit, "start_child", child)
    return seen


@pytest.mark.parametrize("where", ["root", "draft_span", "gate_span"])
def test_wi_m2_20_trace_draft_never_raises_and_logs_the_class_only(local_mlflow, monkeypatch, caplog, where):
    _raise_at(monkeypatch, where)
    args = attempt(local_mlflow, gate_reason="corpus_text", status="template", reason="gate_refused")
    raised = None
    with caplog.at_level(logging.WARNING, logger="genie_one_eval.tracing.draft"):
        try:
            trace_draft(**args)
        except Exception as exc:  # noqa: BLE001 -- the assertion below names it
            raised = exc
    assert raised is None
    (record,) = [r for r in caplog.records if r.name == "genie_one_eval.tracing.draft"]
    assert "RuntimeError" in record.getMessage() and MATCHED_ENTRY not in record.getMessage()


def test_wi_m2_20_trace_draft_partial_trace_ends_its_root_as_an_error(local_mlflow, monkeypatch):
    _raise_at(monkeypatch, "gate_span")
    args = attempt(local_mlflow, gate_reason="corpus_text", status="template", reason="gate_refused")
    trace_draft(**args)
    found = traces_of(args["recommendation_id"])
    assert len(found) == 1  # the root was ended, so the partial trace was exported
    assert found[0].info.state.value == "ERROR"
    assert "gate" not in spans_by_name(found[0])


def test_wi_m2_20_trace_draft_never_raises_on_a_bad_brief(local_mlflow):
    raised = None
    try:
        trace_draft(**attempt(local_mlflow, brief={"lever": "comment", "question_text": MATCHED_ENTRY}))
    except Exception as exc:  # noqa: BLE001
        raised = exc
    assert raised is None


def test_wi_m2_20_draft_trace_tags_are_the_mirrors():
    tags = draft_module.draft_tags(run_id="r", scope="s", recommendation_id="x", lever="comment", status="drafted",
                                   reason="drafted", prompt_ref="draft_text@1", grader_model=None,
                                   prompt_registry="off")
    assert sorted(emit.tag_dict(tags)) == sorted(conventions.DRAFT_TRACE_TAGS)
    assert emit.tag_dict(tags)[conventions.GRADER_MODEL] == ""
    assert emit.tag_dict(tags)[conventions.PROMPT_REGISTRY] == "off"
    meta = draft_module.draft_metadata(source_run="a", model_id="b")
    assert sorted(emit.tag_dict(meta)) == sorted(conventions.DRAFT_TRACE_METADATA)
