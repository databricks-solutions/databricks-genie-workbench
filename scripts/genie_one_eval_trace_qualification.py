"""Offline proof for one completed, group-asked Genie One Eval run (not a grader).

Lead interface: call qualify(snapshot) in memory, or pipe one JSON object to
`uv run --offline --frozen --no-sync python -m scripts.genie_one_eval_trace_qualification`.
Exit 0 only on qualification. Never put evidence in arguments, files or logs.

Snapshot (see scripts/tests/test_genie_one_eval_trace_qualification.py for an executable example):
* complete: true only after ALL reads, including UC children and assessments, are complete.
* run: final runs row; questions, observations (outer row + observation JSON), scores,
  diagnoses, recommendations: that run's publication inputs in store types. question_results
  and measure_results: both complete committed result sets, not staged rows.
* asks: independent ask-time projections of run_id, question_id, repeat, persona, turn,
  identity, run_as, conversation_id and response_id. Keep in memory across grade; do not
  reconstruct from the final observations. uc_spans: unified_trace SELECT aliases, before
  deduplication, including parent_span_id. Supply all candidate roots and their descendants.
* evaluation_id: independently captured ID of the evaluate call that produced these scores.
  grader_model: configured grade-time model, required for any trace-linked AI score.
  Never infer either from the assessments. Without the required capture, leave it unqualified.
* traces: one per observation via project_trace(already_loaded_trace), like the pilot reader (trace_id, state, tags,
  metadata = info.trace_metadata), with spans (trace_id, span_id, parent_id, name, span_type,
  inputs, outputs, attributes) and assessments (Assessment.to_dictionary()). No rationale
  or tool result text needed. details: unredacted GET question-detail bodies for this run.

Fail closed for other askers or scripted turns: QuestionDetail.repeats exposes the
question's own asker; ConversationTurnRepeat does not expose a trace or its scores.
No SDK import: even importing the runner's scorers starts MLflow telemetry. Production
join/feedback fixtures pin the reduced projections here; publication uses the actual rules.
"""

from __future__ import annotations

import json
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime

from genie_one_eval.contracts import mlflow_conventions as mc
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.run import scope_key, validate_run_id
from genie_one_eval.contracts.score import Score, combined_outcome, judged_outcome
from genie_one_eval.rules.publication_proofs import (
    base_group,
    unique_fields,
    verification_payload,
)
from genie_one_eval.rules.published_results import (
    bind_verifications,
    build_publication,
    verify_publication_integrity,
)
from genie_one_eval.tracing.location import is_trace_id
from genie_one_eval.tracing.storage_form import storage_value

# Mirrored from unified_trace and scorers.feedback; test_projection_contract pins both.
TURN_SERVICES = ("data-rooms", "Genie One")
ROOT_NAMES = ("invoke_agent GenieOne", "invoke_agent OneChat")
MAX_TOOL_SPANS = 128
ASSESSMENT_RUN = "mlflow.assessment.sourceRunId"
DEFERRED = {
    "correctness": ("facts_match", "fail", "expected_value_missing"),
    "reference_wrong": ("rows_match", "pass", "rows_matched"),
}


class _Unproven(Exception):
    """Only fixed reason codes cross the output boundary."""


def _require(ok, reason):
    if not ok:
        raise _Unproven(reason)


def _json(value):
    return (
        json.loads(value, object_pairs_hook=unique_fields)
        if isinstance(value, str)
        else value
    )


def _id(value):
    return (
        isinstance(value, str)
        and value.strip() == value
        and value.casefold() not in ("", "unknown", "unrecognised", "null")
    )


def _index(rows, key, reason):
    out = {}
    for row in rows:
        k = key(row)
        _require(k not in out, reason)
        out[k] = row
    return out


def _plain(row):
    return row.get("persona") in (None, "base", "default") and (
        row.get("turn") is None or (type(row["turn"]) is int and row["turn"] == 0)
    )


def _attempt(row):
    _require(type(row["repeat"]) is int and _plain(row), "identity")
    return row["question_id"], row["repeat"]


def _attempts(data, run, questions):
    n = run["repeats"]
    _require(type(n) is int and n > 0 and questions, "attempts")
    _require(run["eval_identity"] == "group", "identity")
    group = base_group(_json(run["config_json"]))
    asks = _index(data["asks"], _attempt, "attempts")
    rows = _index(data["observations"], _attempt, "attempts")
    _require(
        len(asks) == len(questions) * n
        and rows.keys() == asks.keys()
        and all(q in questions and 1 <= r <= n for q, r in asks),
        "attempts",
    )
    observations = {}
    for key, row in rows.items():
        ask = asks[key]
        doc = _json(row["observation"])
        _require(
            _attempt(doc) == key
            and row["run_as"] == group.group_name
            and all(r["run_id"] == run["run_id"] for r in (ask, row, doc))
            and all(
                r["identity"] == group.group_id and r["run_as"] == group.group_name
                for r in (ask, doc)
            )
            and all(
                _id(ask[k]) and ask[k] == doc[k]
                for k in ("conversation_id", "response_id")
            ),
            "identity",
        )
        _require(
            row["status"] == doc["status"] == "completed"
            and doc.get("error") is None
            and doc["trace_status"] == "ok"
            and is_trace_id(doc["trace_id"])
            and isinstance(doc.get("final_answer"), str)
            and doc["final_answer"].strip(),
            "observation",
        )
        trace = doc.get("trace") or {}
        _require(trace.get("join_status") != "pending", "turn_pending")
        turn = trace.get("turn") or {}
        _require(
            trace.get("join_status") == "joined"
            and trace.get("reason") is None
            and trace.get("payload_truncated") is False
            and turn.get("response_id_matches") is True
            and turn.get("response_id") == ask["response_id"]
            and turn.get("status") == "completed"
            and not set(doc.get("path_reasons") or ())
            & {
                "trace_span_unrecognised",
                "trace_turn_ambiguous",
                "trace_payload_truncated",
                "trace_turn_not_in_table",
            },
            "observation",
        )
        observations[key] = Observation.model_validate(doc)
    _require(
        len({(o.conversation_id, o.response_id) for o in observations.values()})
        == len(rows)
        and len({o.trace_id for o in observations.values()}) == len(rows),
        "identity",
    )
    return observations


def _children(root, spans, obs):
    """Check every edge, not merely membership in a trace or a matching wall clock."""
    tree = _index(spans, lambda s: s["span_id"], "children")
    _require(1 < len(tree) and all(map(_id, tree)), "children")
    _require(
        len(tree) - 1 < MAX_TOOL_SPANS
        and all(
            s["payload_truncated"] is None
            or str(s["payload_truncated"]).lower() in ("0", "false")
            for s in spans
        ),
        "truncated",
    )
    # An unfinished span has unknown status per unified_trace._span_status. No time comparison or matching.
    _require(
        root["parent_span_id"] is None
        and str(root["_is_root"]).lower() in ("1", "true")
        and str(root["end_time_unix_nano"]).isdecimal()
        and root["genie_status"] == "completed"
        and root["status_code"] in ("STATUS_CODE_OK", "STATUS_CODE_UNSET")
        and not root.get("error_code"),
        "turn_incomplete",
    )
    requesters = {
        s["requester"].strip().casefold() for s in spans if s.get("requester")
    }
    _require(len(requesters) <= 1, "children")  # corroboration, never the join key
    tools, sql, handoffs = [], [], []
    for span in spans:
        if span is root:
            continue
        seen = set()
        node = span
        while node is not root:
            parent = node["parent_span_id"]
            _require(parent in tree and parent not in seen, "children")
            seen.add(parent)
            node = tree[parent]
        name = span["name"]
        tool = span.get("tool_name") or name.removeprefix("execute_tool ")
        _require(
            str(span["_is_root"]).lower() in ("false", "0")
            and str(span["end_time_unix_nano"]).isdecimal()
            and span["service_name"] == root["service_name"]
            and span.get("conversation") in (None, obs.conversation_id)
            and span.get("response_id") in (None, obs.response_id)
            and name == f"execute_tool {tool}"
            and _id(tool)
            and span["status_code"]
            in ("STATUS_CODE_OK", "STATUS_CODE_UNSET", "STATUS_CODE_ERROR"),
            "children",
        )
        status = "error" if span["status_code"] == "STATUS_CODE_ERROR" else "ok"
        if tool == "execute_sql_query":
            # A folded match in the join record isn't proof: case and spaces can be data.
            query = _json(span["arguments"])["query"]
            matched = [q.item_id for q in obs.query_items if q.sql == query]
            _require(
                isinstance(query, str)
                and query.strip()
                and len(matched) <= 1
                and (matched or status == "error"),
                "children",
            )
            sql.append((status, matched[0] if matched else None))
        elif tool == "ask_genie_space":
            args = _json(span["arguments"])
            h = obs.handoff
            _require(
                h
                and h.status == "matched"
                and _id(h.agent_id)
                and h.agent_id == args["space_id"]
                and h.question_as_handed_off
                and h.question_as_handed_off.strip()
                and h.question_as_handed_off == args["question"],
                "children",
            )
            handoffs.append((status, True, True))
        else:
            tools.append((tool, status))
    record = obs.trace
    calls = obs.genie_one_tool_calls
    _require(
        {q.item_id for q in obs.query_items if q.source == "mcp"}
        <= {item for _, item in sql}
        and bool(handoffs) == (obs.handoff is not None)
        and calls is not None
        and all(c.established and c.kind == "tool" for c in record.tool_calls)
        and all(c.source == "trace" and c.trace is True for c in calls)
        and Counter(tools)
        == Counter((c.tool, c.status) for c in record.tool_calls)
        == Counter((c.tool, c.status) for c in calls)
        and Counter(sql)
        == Counter((s.status, s.query_item_id) for s in record.sql_attempts)
        and Counter(handoffs)
        == Counter(
            (h.status, h.agent_matches, h.question_matches) for h in record.handoffs
        ),
        "children",
    )
    return len(tree) - 1


def _turns(rows, observations):
    roots, traces, owners = defaultdict(list), defaultdict(list), defaultdict(set)
    for row in rows:
        traces[row["trace_id"]].append(row)
        if row["service_name"] in TURN_SERVICES:
            key = row.get("conversation"), row.get("response_id")
            owners[key].add(row["trace_id"])
            if row["name"] in ROOT_NAMES:
                roots[key].append(row)
    total = 0
    for obs in observations.values():
        matches = roots[obs.conversation_id, obs.response_id]
        _require(matches, "turn_missing")
        _require(len(matches) == 1 and _id(matches[0]["trace_id"]), "turn_ambiguous")
        root = matches[0]
        _require(len(owners[obs.conversation_id, obs.response_id]) == 1, "children")
        total += _children(root, traces[root["trace_id"]], obs)
    return total


def _scores(rows, run, observations):
    checks = defaultdict(dict)
    for row in rows:
        qid, repeat = _attempt(row)
        _require(
            row["run_id"] == run["run_id"] and (qid, repeat or 1) in observations,
            "identity",
        )
        score = Score.model_validate(
            {
                **row,
                "turn": None,
                "evidence": _json(row.get("evidence_json", row.get("evidence", {}))),
            }
        )
        group = checks[qid, repeat]
        _require(
            _id(score.check_id)
            and score.check_id not in group
            and (repeat or score.trace_id is None),
            "score_link",
        )
        group[score.check_id] = score
    for (qid, repeat), obs in observations.items():
        group = checks[qid, repeat]
        _require(group and group.keys() <= checks[qid, 0].keys(), "score_link")
        for name, score in group.items():
            prior, outcome, reason = DEFERRED.get(name, (None, None, None))
            deferred = (
                prior in group
                and group[prior].outcome == outcome
                and score.outcome == "not_evaluable"
                and score.reason == reason
            )
            _require(
                score.trace_id == (None if deferred else obs.trace_id), "score_link"
            )
    for (qid, repeat), group in checks.items():
        if repeat:
            continue
        for name, score in group.items():
            parts = [checks[qid, i].get(name) for i in range(1, run["repeats"] + 1)]
            if any(parts):
                _require(
                    all(parts)
                    and combined_outcome(p.outcome for p in parts) == score.outcome,
                    "score_link",
                )
    return checks


def project_trace(trace) -> dict:
    """Adapt an already-read MLflow trace without fetching anything or retaining rationales or result rows."""
    info = trace.info
    spans = []
    for span in trace.data.spans:
        row = {
            k: getattr(span, k, None)
            for k in ("trace_id", "name", "span_type", "span_id", "parent_id")
        }
        if span.span_type != "RETRIEVER":
            row.update(inputs=span.inputs, outputs=span.outputs)
        row["attributes"] = {
            k: v
            for k, v in (span.attributes or {}).items()
            if k in ("source", "agent_id", "statement_id", mc.TOOL_SEQ_ATTRIBUTE)
        }
        spans.append(row)
    assessments = []
    for assessment in info.assessments or ():
        entry = assessment.to_dictionary()
        if "feedback" in entry:
            entry.pop("rationale", None)
            assessments.append(entry)
    return {
        "trace_id": info.trace_id,
        "state": str(info.state),
        "tags": info.tags,
        "metadata": info.trace_metadata,
        "spans": spans,
        "assessments": assessments,
    }


def _statement_matches(record, attributes):
    """An explicit null (e.g. MCP) has storage aliases; an omitted field is not evidence."""
    if "statement_id" not in record.model_fields_set:
        return False
    actual = attributes["statement_id"]
    if record.statement_id is None:
        return storage_value(actual) == storage_value(None)
    return _id(record.statement_id) and actual == record.statement_id


def _trace(trace, run, question, obs, set_kind):
    tags = trace["tags"]
    _require(
        trace["state"] == "OK"
        and trace["metadata"][mc.SOURCE_RUN] == run["mlflow_run_id"]
        and mc.TRACE_SESSION not in trace["metadata"]
        and tags[mc.RUN_ID] == obs.run_id
        and tags[mc.QUESTION_ID] == obs.question_id
        and tags[mc.REPEAT] == str(obs.repeat)
        and tags[mc.PERSONA] == "base"
        and tags[mc.SCOPE] == scope_key(run["scope"])
        and tags[mc.SET_KIND] == set_kind
        and tags[mc.TARGET] == mc.GENIE_ONE_MCP
        and tags[mc.OBSERVATION_SCHEMA_VERSION] == str(obs.schema_version)
        and tags[mc.STATUS] == obs.status
        and mc.SESSION_ID not in tags
        and mc.TURN not in tags,
        "mlflow_trace",
    )
    spans = _index(trace["spans"], lambda s: s["span_id"], "mlflow_trace")
    roots = [s for s in spans.values() if s["parent_id"] is None]
    _require(len(roots) == 1 and all(map(_id, spans)), "mlflow_trace")
    root = roots[0]
    _require(
        root["name"] == mc.SPAN_ROOT
        and root["span_type"] == "CHAIN"
        and all(
            (s is root or s["parent_id"] == root["span_id"])
            and s["trace_id"] == obs.trace_id
            for s in spans.values()
        ),
        "mlflow_trace",
    )
    turns = [
        s
        for s in spans.values()
        if s["name"] == mc.SPAN_TURN and s["span_type"] == "CHAT_MODEL"
    ]
    _require(
        len(turns) == 1
        and all(
            storage_value(s["inputs"])["question"]
            == storage_value(question["question"])
            and storage_value(s["outputs"])["final_answer"]
            == storage_value(obs.final_answer)
            for s in (root, turns[0])
        )
        and storage_value(turns[0]["outputs"])[mc.TURN_TOOL_CALLS] == "observed",
        "mlflow_trace",
    )
    tools = [s for s in spans.values() if s["span_type"] == "TOOL"]
    kinds = Counter((s["name"], s["span_type"]) for s in spans.values())
    distinct_polls = {}
    for step in obs.progress_steps:
        distinct_polls.setdefault(step.text, step.poll_index)
    expected_kinds = Counter(
        [
            (mc.SPAN_ROOT, "CHAIN"),
            (mc.SPAN_TURN, "CHAT_MODEL"),
            (mc.SPAN_CITATIONS, "RETRIEVER"),
        ]
    )
    expected_kinds.update(
        (mc.span_text(mc.poll_span_name(i)), "CHAIN") for i in distinct_polls.values()
    )
    expected_kinds.update(
        (mc.span_text(mc.sql_span_name(q.item_id)), "CHAIN") for q in obs.query_items
    )
    expected_kinds.update((c.tool, "TOOL") for c in obs.genie_one_tool_calls)
    handoff = obs.handoff
    handoff_sql = [
        (q.sql, q.statement_id) for q in obs.query_items if q.source == "handoff"
    ]
    if handoff:
        expected_kinds[mc.SPAN_HANDOFF, "AGENT"] += 1
        (h,) = [
            s
            for s in spans.values()
            if s["name"] == mc.SPAN_HANDOFF and s["span_type"] == "AGENT"
        ]
        outputs = _json(h["outputs"])
        _require(
            h["attributes"]["agent_id"] == handoff.agent_id
            and _statement_matches(handoff, h["attributes"])
            and _id(handoff.agent_conversation_id)
            and outputs["agent_conversation_id"] == handoff.agent_conversation_id
            and _id(handoff.message_id)
            and outputs["message_id"] == handoff.message_id
            and _json(h["inputs"])["question_as_handed_off"]
            == handoff.question_as_handed_off,
            "mlflow_trace",
        )
    if handoff and handoff.sql is not None:
        _require(
            handoff.sql.strip()
            and _id(handoff.statement_id)
            and handoff_sql == [(handoff.sql, handoff.statement_id)],
            "mlflow_trace",
        )
    else:
        _require(
            not handoff_sql and (not handoff or handoff.statement_id is None),
            "mlflow_trace",
        )
    _require(kinds == expected_kinds, "mlflow_trace")
    actual = Counter(
        (
            s["name"],
            storage_value(s["inputs"])["call"]["tool_name"],
            storage_value(s["inputs"])["call"]["service"],
            storage_value(s["outputs"])["status"],
            s["attributes"]["source"],
            str(s["attributes"][mc.TOOL_SEQ_ATTRIBUTE]),
        )
        for s in tools
    )
    expected = Counter(
        (c.tool, c.tool, storage_value(c.service), c.status, c.source, str(i))
        for i, c in enumerate(obs.genie_one_tool_calls, 1)
    )
    _require(actual == expected, "mlflow_trace")
    results = _index(obs.result, lambda row: row.item_id, "mlflow_trace")
    by_name = _index(
        [
            s
            for s in spans.values()
            if s["span_type"] == "CHAIN" and s["name"].startswith("sql.")
        ],
        lambda s: s["name"],
        "mlflow_trace",
    )
    _require(results.keys() <= {q.item_id for q in obs.query_items}, "mlflow_trace")
    for item in obs.query_items:
        sql = by_name[mc.span_text(mc.sql_span_name(item.item_id))]
        result = results.get(item.item_id)
        _require(
            sql["attributes"]["source"] == item.source
            and _statement_matches(item, sql["attributes"])
            and _json(sql["inputs"])["sql"] == item.sql
            and storage_value(sql["outputs"])
            == storage_value(
                {
                    "row_count": result.row_count if result else None,
                    "rows_hash": result.rows_hash if result else None,
                }
            ),
            "mlflow_trace",
        )


def _assessments(trace, scores, ml_run, evaluation_id, grader_model):
    expected = {name: row for name, row in scores.items() if row.trace_id is not None}
    entries = [
        a
        for a in trace["assessments"]
        if "feedback" in a
        and (
            a.get("assessment_name") != mc.HUMAN_VERDICT_NAME
            or mc.EVALUATION_ID in (a.get("metadata") or {})
        )
    ]
    landed = _index(entries, lambda a: a["assessment_name"], "assessment")
    _require(expected and landed.keys() == expected.keys(), "assessment")
    for name, row in expected.items():
        a = landed[name]
        meta, source, value = a["metadata"], a["source"], a["feedback"]
        # MLflow serializes None metadata as "None". A judge's own Feedback omits the cascade reason.
        reason = None if row.outcome == "pass" or mc.VERDICT in meta else row.reason
        _require(
            _id(evaluation_id)
            and meta[mc.EVALUATION_ID] == evaluation_id
            and a["trace_id"] == row.trace_id
            and meta[ASSESSMENT_RUN] == ml_run
            and a.get("run_id", ml_run) == ml_run
            and meta.get(mc.REASON) in (reason, str(reason))
            and a.get("valid", True) is True
            and not a.get("overrides")
            and not a.get("span_id")
            and value.get("error") is None
            and value["value"] == row.outcome
            and row.grader_kind in ("exact", "decision", "ai")
            and source["source_type"] == mc.FEEDBACK_SOURCE[row.grader_kind]
            and source["source_id"] == row.grader_ref
            and meta[mc.CHECK_ID] == name
            and re.fullmatch(r"[^@\s]+@[0-9]+", row.grader_ref or "")
            and meta[mc.SCORER_VERSION] == row.grader_ref.rsplit("@", 1)[1],
            "assessment",
        )
        if row.grader_kind == "ai":
            _require(
                meta[mc.PROMPT] == row.grader_ref
                and _id(grader_model)
                and meta[mc.GRADER_MODEL] == grader_model
                and re.fullmatch("[a-f0-9]{64}", meta[mc.PROMPT_HASH])
                and row.evidence.get("prompt_hash", meta[mc.PROMPT_HASH])
                == meta[mc.PROMPT_HASH],
                "assessment",
            )
            if row.outcome in ("pass", "fail"):
                verdict, pick = row.evidence.get("verdict"), row.evidence.get("pick")
                _require(
                    meta.get(mc.VERDICT) == (pick or verdict)
                    and _id(meta.get(mc.VERDICT))
                    and row.evidence.get("prompt_hash") == meta[mc.PROMPT_HASH]
                    and judged_outcome(name, verdict=verdict, pick=pick) == row.outcome,
                    "assessment",
                )
    return len(landed)


def _publication(data, run, observations):
    decisions = data["question_results"]
    ok, _ = verify_publication_integrity(run, decisions, data["measure_results"])
    _require(ok, "publication")
    meta = _json(run["publication_meta_json"])
    _require(
        meta["publication_status"] == "complete"
        and all(
            r["asker_ref"] == "base"
            and not r["blocked"]
            and not r["incomplete"]
            and r["coverage"] == "complete"
            and r["answer_outcome"] in ("pass", "fail")
            and _json(r["evidence_refs_json"]).get("asker_hash")
            for r in decisions
        ),
        "publication",
    )
    # The integrity check alone cannot bind replaceable input rows to the committed digest.
    replay = build_publication(
        run=run,
        questions=data["questions"],
        observations=list(observations.values()),
        scores=data["scores"],
        diagnoses=data["diagnoses"],
        recommendations=data["recommendations"],
        status=run["status"],
        published_at=datetime.fromisoformat(meta["published_at"]),
    )
    proofs = verification_payload(
        meta["verification_proofs"], run["run_id"], run["publication_id"]
    )
    _require(
        bind_verifications(replay, proofs).publication_id == run["publication_id"],
        "publication",
    )
    return {r["question_id"]: r for r in decisions}


def _display(detail, question, decision, observations, checks, n):
    qid = question["question_id"]
    _require(
        all(decision["answer_basis"] in checks[qid, i] for i in range(1, n + 1)),
        "score_link",
    )
    pub = detail["publication"]
    _require(
        detail["run_id"] == decision["run_id"]
        and detail["question"] == question["question"]
        and detail["kind"] == question["kind"]
        and _plain(detail)
        and detail.get("redaction") is None
        and detail.get("access_blocked") is None
        and not detail.get("turns")
        and pub["source"] == "published"
        and pub["publication_id"] == decision["publication_id"]
        and pub["policy_version"] == decision["policy_version"]
        and not pub.get("reason")
        and detail["answer_outcome"] == decision["answer_outcome"]
        and detail["outcome"] == decision["all_checks_outcome"],
        "display",
    )
    repeats = _index(detail["repeats"], lambda r: r["repeat"], "display")
    _require(len(repeats) == n and all(type(i) is int for i in repeats), "display")
    for i in range(n + 1):
        if i:
            view, obs = repeats[i], observations[qid, i]
            _require(
                _plain(view)
                and view["observed"] is True
                and view["status"] == obs.status
                and view.get("error") is None
                and view["trace_id"] == obs.trace_id
                and view["trace_status"] == "ok"
                and view["final_answer"] == obs.final_answer
                and view.get("run_as") in (None, obs.run_as),
                "display",
            )
        shown = _index(
            repeats[i]["scores"] if i else detail["checks"],
            lambda s: s["check_id"],
            "display",
        )
        _require(shown.keys() == checks[qid, i].keys(), "display")
        for name, row in checks[qid, i].items():
            s = shown[name]
            _require(
                s["outcome"] == row.outcome
                and s["reason"] == row.reason
                and (
                    not i
                    or (
                        type(s["repeat"]) is int
                        and s["repeat"] == i
                        and s["trace_id"] == row.trace_id
                        and s["grader_kind"] == row.grader_kind
                        and s["grader_ref"] == row.grader_ref
                    )
                ),
                "display",
            )


def _failure(reason):
    return {
        "qualified": False,
        "reason": reason,
        "questions": None,
        "attempts": None,
        "children": None,
        "assessments": None,
    }


def qualify(snapshot: dict) -> dict:
    """Check a complete snapshot, with no I/O. Unknown coverage is never a zero count."""
    stage = "read_incomplete"
    try:
        _require(snapshot["complete"] is True, stage)
        run = snapshot["run"]
        _require(run["status"] == "succeeded", "run_incomplete")
        stage = "identity"
        validate_run_id(run["run_id"])
        questions = _index(snapshot["questions"], lambda q: q["question_id"], stage)
        kinds = {q["kind"] for q in questions.values()}
        # Match pipeline._trace_run: a mixed set has an empty kind tag.
        set_kind = next(iter(kinds)) if len(kinds) == 1 else ""
        _require(
            kinds <= {"target", "must_never_break"}
            and _id(run["scope"])
            and _id(run["mlflow_run_id"])
            and _id(run["question_set_version"])
            and all(
                _id(qid) and q["run_id"] == run["run_id"] and _plain(q)
                for qid, q in questions.items()
            ),
            stage,
        )
        observations = _attempts(snapshot, run, questions)
        stage = "children"
        children = _turns(snapshot["uc_spans"], observations)
        stage = "score_link"
        checks = _scores(snapshot["scores"], run, observations)
        stage = "mlflow_trace"
        traces = _index(snapshot["traces"], lambda t: t["trace_id"], stage)
        _require(traces.keys() == {o.trace_id for o in observations.values()}, stage)
        assessments = 0
        for key, obs in observations.items():
            stage = "mlflow_trace"
            trace = traces[obs.trace_id]
            _trace(trace, run, questions[obs.question_id], obs, set_kind)
            stage = "assessment"
            assessments += _assessments(
                trace,
                checks[key],
                run["mlflow_run_id"],
                snapshot["evaluation_id"],
                snapshot.get("grader_model"),
            )
        stage = "publication"
        decisions = _publication(snapshot, run, observations)
        _require(decisions.keys() == questions.keys(), stage)
        stage = "display"
        details = _index(snapshot["details"], lambda d: d["question_id"], stage)
        _require(details.keys() == questions.keys(), stage)
        for qid, question in questions.items():
            _display(
                details[qid],
                question,
                decisions[qid],
                observations,
                checks,
                run["repeats"],
            )
        return {
            "qualified": True,
            "reason": None,
            "questions": len(questions),
            "attempts": len(observations),
            "children": children,
            "assessments": assessments,
        }
    except _Unproven as exc:
        return _failure(exc.args[0])
    except (
        ValueError,
        TypeError,
        LookupError,
        AttributeError,
        OverflowError,
        RecursionError,
    ):
        return _failure(stage)


def main() -> int:
    try:
        result = qualify(json.load(sys.stdin, object_pairs_hook=unique_fields))
    except (ValueError, RecursionError):
        result = _failure("invalid_input")
    print(json.dumps(result, sort_keys=True))
    return 0 if result["qualified"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
