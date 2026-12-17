"""One MLflow trace per AI draft attempt (package/mlflow_conventions.yaml 1.6 ``draft_trace``;
ADR-110).

``recommend`` calls ``trace_draft`` after ``scorers.ai.draft_text`` returns and the gate has
checked the draft; ``recommend/`` itself makes no MLflow call. Every span and tag goes through
``tracing/emit.py``, the one site that starts spans and sets tags, with the mirror's members only.

The tree: a CHAIN root whose inputs are the brief's lever, action and target ref and whose outputs
are the outcome's status and reason; a CHAT_MODEL child whose inputs are the draft brief, whole
(metadata only, by the brief's construction), and whose outputs are the draft's text when it shipped,
``{"rejected": true, "reason": ...}`` when a draft was rejected (its text is in no span), or
``{"error": <exception class>}`` for a failed call; and, when the gate checked a draft, a GUARDRAIL
child whose inputs are the text's length and whose outputs are ``{passed, reason}``: never the
matched corpus entry, which the gate never returns.

Tracing never changes a recommendation: ``trace_draft`` never raises. A failure is logged with its
class only (no message text, which may carry a value) and the trace may be partial.
"""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.tracing import emit

if TYPE_CHECKING:
    from genie_one_eval.recommend.brief import DraftBrief

log = logging.getLogger("genie_one_eval.tracing.draft")  # tracing/ uses no dunders (WI-M2-27 guard)
Key = conventions.TagKey


def _span_type(name) -> str:
    """The span's type, as the contract's draft_trace.spans gives it (MLflow's SpanType values are
    these strings)."""
    return conventions.DRAFT_SPANS[conventions.span_text(name)]


def draft_tags(*, run_id: str, scope: str, recommendation_id: str, lever: str, status: str, reason: str,
               prompt_ref: str, grader_model: str | None, prompt_registry: str | None = None) -> dict:
    """The trace's tags (draft_trace.tags), keyed by TagKey. ``prompt_registry`` is the status the
    draft prompt's text came from, when known."""
    tags = {
        Key.RUN_ID: run_id,
        Key.SCOPE: scope,
        Key.RECOMMENDATION_ID: recommendation_id,
        Key.LEVER: lever,
        Key.DRAFT_STATUS: status,
        Key.DRAFT_REASON: reason,
        Key.PROMPT: prompt_ref,
        Key.GRADER_MODEL: grader_model or "",
    }
    if prompt_registry is not None:
        tags[Key.PROMPT_REGISTRY] = prompt_registry
    return tags


def draft_metadata(*, source_run: str | None, model_id: str | None) -> dict:
    """The trace's metadata (draft_trace.metadata): each key only when its value is known."""
    out = {}
    if source_run:
        out[Key.SOURCE_RUN] = source_run
    if model_id:
        out[Key.MODEL_ID] = model_id
    return out


def gate_ran(draft: str | None, gate_reason: str | None, status: str) -> bool:
    """Whether the gate checked a draft: there is a text, and the gate refused it or it shipped."""
    return draft is not None and (gate_reason is not None or status == "drafted")


def chat_outputs(draft: str | None, status: str, reason: str, error_class: str | None = None) -> dict:
    """The CHAT_MODEL span's outputs (mlflow_conventions 1.6 draft_trace, the lead's ruling:
    redact). ``{text}`` only when the draft shipped (``drafted``); a draft that didn't ship (refused by
    the gate or invalid for its lever) is ``{rejected: true, reason}``, never its text, which may hold
    the matched value; a failed call (no draft) is ``{error: <exception class>}``, the reason code
    when the caller gave no class."""
    if draft is not None and status == "drafted":
        return {"text": draft}
    if draft is not None:
        return {"rejected": True, "reason": reason}
    return {"error": error_class or reason}


def _build(*, run_id, scope, experiment_id, recommendation_id, lever, brief: DraftBrief, draft, gate_reason, status,
           reason, prompt_ref, grader_model, source_run, model_id, error_class=None, usage=None,
           prompt_registry=None) -> None:
    root_name = conventions.SpanName.DRAFT
    text_name = conventions.SpanName.DRAFT_TEXT
    gate_name = conventions.SpanName.GATE
    start = time.time_ns()
    root = emit.start_root(
        root_name, span_type=_span_type(root_name),
        inputs={"lever": brief.lever, "action": brief.action, "target_ref": brief.target_ref}, attributes={},
        tags=draft_tags(run_id=run_id, scope=scope, recommendation_id=recommendation_id, lever=lever, status=status,
                        reason=reason, prompt_ref=prompt_ref, grader_model=grader_model,
                        prompt_registry=prompt_registry),
        metadata=draft_metadata(source_run=source_run, model_id=model_id), experiment_id=experiment_id,
        start_time_ns=start,
    )
    ended = False
    try:
        # 1.15 token_usage: the call's tokens when its response had them; unknown sets none, never 0.
        span = emit.start_child(text_name, span_type=_span_type(text_name), parent=root,
                                inputs=brief.model_dump(mode="json"),
                                attributes={conventions.TOKEN_USAGE_ATTRIBUTE: usage} if usage else {},
                                start_time_ns=start)
        span.end(outputs=chat_outputs(draft, status, reason, error_class))
        if gate_ran(draft, gate_reason, status):
            gate = emit.start_child(gate_name, span_type=_span_type(gate_name), parent=root,
                                    inputs={"text_length": len(draft)}, attributes={}, start_time_ns=time.time_ns())
            # The gate's reason code only (recommendation gate_reasons), never an entry (1.6: key reason).
            gate.end(outputs={"passed": gate_reason is None, "reason": gate_reason})
        root.end(outputs={"status": status, "reason": reason})
        ended = True
    finally:
        if not ended:  # end what was started, marked as an error
            root.end(status="ERROR")


def trace_draft(*, run_id: str, scope: str, experiment_id: str, recommendation_id: str, lever: str,
                brief: DraftBrief, draft: str | None, gate_reason: str | None, status: str, reason: str,
                prompt_ref: str, grader_model: str | None, source_run: str | None = None,
                model_id: str | None = None, error_class: str | None = None, usage: dict | None = None,
                prompt_registry: str | None = None) -> None:
    """One draft_trace for one attempt. Never raises: a failure is logged with its class only.
    ``error_class``: a failed call's exception class name (never its message), for ``{error}``.
    ``prompt_registry``: the draft prompt's registry status (registered | off), a tag when known."""
    try:
        _build(run_id=run_id, scope=scope, experiment_id=experiment_id, recommendation_id=recommendation_id,
               lever=lever, brief=brief, draft=draft, gate_reason=gate_reason, status=status, reason=reason,
               prompt_ref=prompt_ref, grader_model=grader_model, source_run=source_run, model_id=model_id,
               error_class=error_class, usage=usage, prompt_registry=prompt_registry)
    except Exception as exc:  # tracing never changes a recommendation
        log.warning("draft trace failed: run %s recommendation %s: %s", run_id, recommendation_id, type(exc))
