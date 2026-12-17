"""Read-only production signal collectors and draft suggested questions
(lanes/contracts/requirements-f102.md, R-01 to R-05; R-24, R-26, R-53).

All rows here are synthetic. Every collector reads as the app service principal, SELECT only, for a
window; every value it returns comes from an allow-list. A suggestion is a draft, never written."""

import ast
import logging
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import PermissionDenied

from genie_one_eval.signals import collectors as col
from genie_one_eval.signals.suggest import (
    DROP_REASONS,
    ContextRead,
    ProductionQuestion,
    QuestionsRead,
    Suggestion,
    suggest,
)
from genie_one_eval.store.sql import SqlError, SqlResult, StatementExecutionExecutor

SIGNALS = Path(__file__).resolve().parents[2] / "src" / "genie_one_eval" / "signals"
SINCE = datetime(2026, 11, 1, tzinfo=timezone.utc)
UNTIL = datetime(2026, 11, 5, tzinfo=timezone.utc)
CANARY = "CANARY-9c1e"


def CTX(*domains):
    """Each domain's context read and confirmed empty (a domain needs a context read)."""
    return {d: ContextRead("confirmed_empty") for d in domains}


def _iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


IN, BEFORE, AFTER = _iso(SINCE + timedelta(days=1)), _iso(SINCE - timedelta(seconds=1)), _iso(UNTIL)

AUDIT = [
    {"event_time": IN, "service_name": "genieChat", "action_name": "createGenieChatResponse",
     "conversation_id": "0000000000000000000000000000c001", "space_id": None, "channel": "slack", "rating": None,
     "status_code": "200"},
    {"event_time": IN, "service_name": "aibiGenie", "action_name": "updateConversationMessageFeedback",
     "conversation_id": "0000000000000000000000000000c002", "space_id": "01ef0000000000000000000000000a01",
     "channel": None, "rating": "THUMBS_DOWN", "status_code": "200"},
    {"event_time": BEFORE, "service_name": "genieChat", "action_name": "steerGenieChatConversation",
     "conversation_id": "0000000000000000000000000000c003", "space_id": None, "channel": None, "rating": None,
     "status_code": "200"},
    {"event_time": AFTER, "service_name": "genieChat", "action_name": "cancelGenieChatConversation",
     "conversation_id": "0000000000000000000000000000c004", "space_id": None, "channel": None, "rating": None,
     "status_code": "200"},
    {"event_time": IN, "service_name": "genieChat", "action_name": "getGenieChatConversation",  # not a signal action
     "conversation_id": "0000000000000000000000000000c005", "space_id": None, "channel": None, "rating": None,
     "status_code": "200"},
]
USAGE = [
    {"event_time": IN, "service_name": "system.ai.genie_one_mcp", "tool_name": "genie_ask",
     "json_rpc_method": "tools/call", "source": "EXTERNAL_CLIENT", "status_code": "200", "latency_ms": "812"},
    {"event_time": BEFORE, "service_name": "system.ai.slack", "tool_name": "slack_read_thread",
     "json_rpc_method": "tools/call", "source": "GENIE_ONE", "status_code": "200", "latency_ms": "90"},
]
BILLING = [
    {"usage_start_time": IN, "usage_end_time": IN, "sku_name": "PREMIUM_GENIE", "usage_unit": "DBU",
     "usage_quantity": "1.250000"},
    {"usage_start_time": AFTER, "usage_end_time": AFTER, "sku_name": "PREMIUM_GENIE", "usage_unit": "DBU",
     "usage_quantity": "3.0"},
]
PAGES = [
    {"event_time": IN, "action_name": "updatePage", "page_id": "01234567-89ab-cdef-0123-456789abcdef",
     "domain_id": None, "status_code": "200"},
    {"event_time": BEFORE, "action_name": "createPage", "page_id": None,
     "domain_id": "00000000-0000-4000-8000-0000000000d1", "status_code": "200"},
    {"event_time": IN, "action_name": "listPages", "page_id": None, "domain_id": None, "status_code": "200"},  # a read
]
FIXTURES = {"audit": AUDIT, "usage": USAGE, "billing": BILLING, "pages": PAGES}
COLLECT = {"audit": col.collect_audit, "usage": col.collect_usage, "billing": col.collect_billing,
           "pages": col.collect_pages}


def _result(rows, incomplete=None):
    keys = list(dict.fromkeys(k for r in rows for k in r)) or ["event_time"]
    return SqlResult([{"name": k} for k in keys], [[r.get(k) for k in keys] for r in rows], incomplete)


def _source_of(sql):
    if "system.billing.usage" in sql:
        return "billing"
    if "system.ai_gateway.usage" in sql:
        return "usage"
    return "pages" if "service_name = 'pages'" in sql else "audit"


class Recording:
    """Answers each collector's statement with its fixture (the window not applied: the collector
    must enforce it), or raises ``fail[source]``; records every statement."""

    def __init__(self, fixtures=FIXTURES, fail=None, incomplete=()):
        self.fixtures, self.fail, self.incomplete = fixtures, fail or {}, set(incomplete)
        self.statements = []

    def execute(self, sql, params=()):
        self.statements.append((sql, list(params)))
        source = _source_of(sql)
        if source in self.fail:
            raise self.fail[source]
        return _result(self.fixtures[source], "truncated" if source in self.incomplete else None)


# --- AC-01 ----------------------------------------------------------------------------------------
def test_wi_m3_09_collectors_return_only_rows_in_the_window():
    ex = Recording()
    reads = col.collect_all(ex, since=SINCE, until=UNTIL)
    assert set(reads) == set(col.SOURCES) == {"audit", "usage", "billing", "pages"}
    for source, read in reads.items():
        assert read.status == "ok" and read.reason is None, source
        times = [r[col.TIME_COLUMN[source]] for r in read.rows]
        assert times and all(SINCE <= t < UNTIL for t in times), source
    assert [r["action_name"] for r in reads["audit"].rows] == ["createGenieChatResponse",
                                                               "updateConversationMessageFeedback"]
    assert len(reads["usage"].rows) == len(reads["billing"].rows) == len(reads["pages"].rows) == 1
    # the window is bound into every statement too
    for sql, params in ex.statements:
        assert {p.name for p in params} >= {"since", "until"}, sql
    with pytest.raises(ValueError):
        col.collect_audit(ex, since=UNTIL, until=SINCE)


def _strip_literals(sql):
    return re.sub(r"'(?:[^'\\]|\\.)*'", "''", sql)


def test_wi_m3_09_every_statement_is_one_select():
    ex = Recording()
    col.collect_all(ex, since=SINCE, until=UNTIL)
    assert len(ex.statements) == 4
    for sql, _ in ex.statements:
        bare = _strip_literals(sql)
        assert bare.startswith("SELECT ") and ";" not in bare, sql
        assert not re.search(r"\b(INSERT|UPDATE|DELETE|MERGE|DROP|ALTER|CREATE|TRUNCATE|REPLACE|COPY|CALL|SET|USE)\b",
                             bare, re.I), sql
    # and the module holds no statement that isn't one: every SQL constant is a SELECT
    for name in dir(col):
        if name.endswith("_SQL"):
            assert _strip_literals(getattr(col, name)).startswith("SELECT "), name


# --- AC-04 and R-01..R-04 ------------------------------------------------------------------------
def test_wi_m3_09_audit_unreadable_is_not_evaluable_and_shown_on_suggestions():
    ex = Recording(fail={"audit": SqlError("PERMISSION_DENIED: no SELECT", access_denied=True)})
    reads = col.collect_all(ex, since=SINCE, until=UNTIL)
    audit = reads["audit"]
    assert (audit.status, audit.reason, audit.rows) == ("not_evaluable", "no_access:app_sp.system_access_audit.select",
                                                        ())
    assert reads["usage"].status == "ok"
    out = suggest(["finance"], _questions(("finance", "What was net revenue last quarter?", 2)), since=SINCE,
                  until=UNTIL, signals=reads.values(), context=CTX("finance"))
    assert "no_access:app_sp.system_access_audit.select" in out.reasons
    # questions that can't be read: no suggestions, and that reason
    unread = suggest(["finance"], QuestionsRead("not_evaluable", "questions_unread", ()), since=SINCE, until=UNTIL,
                     context=CTX("finance"))
    assert unread.by_domain == {"finance": ()} and unread.reasons == ("questions_unread",)


@pytest.mark.parametrize("case", ["denied", "failed", "partial", "truncated"])
@pytest.mark.parametrize("source", ["audit", "usage", "billing", "pages"])
def test_wi_m3_09_each_collector_fails_closed(source, case):
    fixtures = dict(FIXTURES)
    fail, incomplete = {}, ()
    if case == "denied":
        fail = {source: PermissionDenied("denied")}
    elif case == "failed":
        fail = {source: TimeoutError("timed out")}
    elif case == "partial":
        bad = dict(FIXTURES[source][0])
        bad[col.TIME_COLUMN[source]] = None
        fixtures[source] = [*FIXTURES[source], bad]
    else:
        incomplete = (source,)
    read = COLLECT[source](Recording(fixtures, fail, incomplete), since=SINCE, until=UNTIL)
    want = col.NO_ACCESS[source] if case == "denied" else f"{source}_unread"
    assert (read.status, read.reason, read.rows) == ("not_evaluable", want, ())


def test_wi_m3_09_rows_hold_only_allow_listed_keys_and_values():
    weird = {
        "audit": {**AUDIT[0], "channel": f"{CANARY} chan", "conversation_id": f"{CANARY} id", "rating": "MEH",
                  "status_code": "two hundred"},
        "usage": {**USAGE[0], "service_name": f"{CANARY} svc", "tool_name": "x; rm", "source": "SOMEWHERE",
                  "json_rpc_method": "evil/call", "latency_ms": "12ms"},
        "billing": {**BILLING[0], "sku_name": f"{CANARY} sku", "usage_unit": "parsecs", "usage_quantity": "1e9"},
        "pages": {**PAGES[0], "page_id": f"{CANARY} page", "domain_id": "../x", "action_name": "updatePage"},
    }
    reads = col.collect_all(Recording({k: [v] for k, v in weird.items()}), since=SINCE, until=UNTIL)
    for source, read in reads.items():
        (row,) = read.rows
        assert tuple(row) == col.COLUMNS[source], source
        assert CANARY not in repr(row), source
    a, u, b, p = (reads[s].rows[0] for s in ("audit", "usage", "billing", "pages"))
    assert (a["channel"], a["conversation_id"], a["rating"], a["status_code"]) == ("other", None, None, None)
    assert (u["service_name"], u["tool_name"], u["source"], u["json_rpc_method"], u["latency_ms"]) == (
        col.UNRECOGNISED, col.UNRECOGNISED, "other", "other", None)
    assert (b["sku_name"], b["usage_unit"], b["usage_quantity"]) == (col.UNRECOGNISED, "other", None)
    assert (p["page_id"], p["domain_id"]) == (None, None)
    # fullmatch: a trailing newline never passes a pattern (F-101 review r1 N1)
    newline = {"audit": {**AUDIT[0], "conversation_id": "0000000000000000000000000000c001\n", "status_code": "200\n"},
               "usage": {**USAGE[0], "tool_name": "genie_ask\n", "latency_ms": "812\n"},
               "billing": {**BILLING[0], "sku_name": "PREMIUM_GENIE\n", "usage_quantity": "1.25\n"},
               "pages": {**PAGES[0], "page_id": "01234567-89ab-cdef-0123-456789abcdef\n"}}
    nl = col.collect_all(Recording({k: [v] for k, v in newline.items()}), since=SINCE, until=UNTIL)
    assert (nl["audit"].rows[0]["conversation_id"], nl["audit"].rows[0]["status_code"]) == (None, None)
    assert (nl["usage"].rows[0]["tool_name"], nl["usage"].rows[0]["latency_ms"]) == (col.UNRECOGNISED, None)
    assert (nl["billing"].rows[0]["sku_name"], nl["billing"].rows[0]["usage_quantity"]) == (col.UNRECOGNISED, None)
    assert nl["pages"].rows[0]["page_id"] is None
    good = col.collect_all(Recording(), since=SINCE, until=UNTIL)
    assert good["audit"].rows[1]["rating"] == "negative" and good["audit"].rows[0]["channel"] == "slack"
    assert good["billing"].rows[0]["usage_quantity"] == "1.250000"


def _top_level(text):
    """Split on commas outside parentheses and quotes."""
    parts, depth, quote, buf = [], 0, None, ""
    for ch in text:
        if quote:
            quote = None if ch == quote else quote
        elif ch == "'":
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            parts.append(buf)
            buf = ""
            continue
        buf += ch
    return [*parts, buf]


# The exact projection of each read, expression and alias (F-101 review r1 R5): an unlisted column, even
# one no ban names, fails.
PROJECTIONS = {
    "audit": ("event_time", "service_name", "action_name", "request_params['conversation_id'] AS conversation_id",
              "request_params['space_id'] AS space_id",
              "CASE WHEN action_name = 'createGenieChatResponse' THEN request_params['source'] END AS channel",
              "coalesce(request_params['feedback_rating'], request_params['rating']) AS rating",
              "response.status_code AS status_code"),
    "usage": ("event_time", "service_name", "mcp_metadata.tool_name AS tool_name",
              "mcp_metadata.json_rpc_method AS json_rpc_method", "invocation_metadata.source AS source", "status_code",
              "latency_ms"),
    "billing": ("usage_start_time", "usage_end_time", "sku_name", "usage_unit", "usage_quantity"),
    "pages": ("event_time", "action_name",
              "coalesce(request_params['page_id'], get_json_object(request_params['page'], '$.page_id')) AS page_id",
              "coalesce(request_params['domain_id'], get_json_object(request_params['page'], '$.domain_id')) AS domain_id",
              "response.status_code AS status_code"),
}


def test_wi_m3_09_collector_sql_selects_only_allow_listed_columns():
    assert set(PROJECTIONS) == set(col.SOURCES)
    for source in col.SOURCES:
        selected = col.STATEMENTS[source].split(" FROM ", 1)[0]
        assert selected.startswith("SELECT "), source
        projection = tuple(a.strip() for a in _top_level(selected[len("SELECT "):]))
        assert projection == PROJECTIONS[source], source
        assert tuple(p.split(" AS ")[-1] for p in projection) == col.COLUMNS[source], source


# --- AC-02, AC-05 -------------------------------------------------------------------------
def _questions(*items, when=None):
    when = when or SINCE + timedelta(days=1)
    out = []
    for domain, text, n in items:
        out += [ProductionQuestion(domain=domain, question=text, asked_at=when)] * n
    return QuestionsRead("ok", None, tuple(out))


def test_wi_m3_09_suggestions_carry_domain_frequency_and_draft():
    qs = _questions(("finance", "What was net revenue last quarter?", 3), ("finance", "what was  NET revenue last quarter", 1),
                    ("finance", "Top 10 customers by revenue in 2025", 2), ("sales", "How many open deals?", 1),
                    ("hr", "Who is on leave?", 4))  # hr wasn't asked for
    late = QuestionsRead("ok", None, (ProductionQuestion("sales", "How many closed deals?", UNTIL),))
    out = suggest(["finance", "sales"], QuestionsRead("ok", None, qs.questions + late.questions), since=SINCE,
                  until=UNTIL, context=CTX("finance", "sales"))
    assert list(out.by_domain) == ["finance", "sales"]
    assert [(s.domain, s.question, s.frequency, s.draft) for s in out.by_domain["finance"]] == [
        ("finance", "What was net revenue last quarter?", 4, True),  # one question, however it was cased
        ("finance", "Top 10 customers by revenue in 2025", 2, True)]
    assert [(s.question, s.frequency) for s in out.by_domain["sales"]] == [("How many open deals?", 1)]
    assert out.dropped == {"unrecognised_domain": 4, "outside_window": 1}
    assert all(isinstance(s, Suggestion) and s.draft for v in out.by_domain.values() for s in v)
    assert set(out.dropped) <= set(DROP_REASONS)


def test_wi_m3_09_suggestions_write_nothing():
    # Nothing in signals/ can write: no store, dataset, file or volume module is imported, and the
    # only executor call is the collectors' one SELECT read.
    banned = re.compile(r"^genie_one_eval\.(store\.(writer|ddl|fake)|datasets|jobs|pipeline)|^(mlflow|os|shutil|pathlib)\b")
    for path in SIGNALS.rglob("*.py"):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            names = [a.name for a in node.names] if isinstance(node, ast.Import) else \
                [node.module or ""] if isinstance(node, ast.ImportFrom) else []
            assert not [n for n in names if banned.match(n)], (path.name, names)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                assert node.func.id != "open", path.name
            if isinstance(node, ast.Attribute):
                assert node.attr not in ("write_bytes", "write_text", "merge", "upsert_observation", "upload"), path.name
    calls = [n for p in SIGNALS.rglob("*.py") for n in ast.walk(ast.parse(p.read_text()))
             if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "execute"]
    assert len(calls) == 1  # collectors._read, the one read


def test_wi_m3_09_a_question_in_its_context_is_dropped_leaks_context():
    page = "Net revenue: what was net revenue last quarter? It is gross minus returns."
    qs = _questions(("finance", "What was net revenue last quarter?", 2), ("finance", "What drives net revenue?", 1),
                    ("finance", "revenue", 1))
    out = suggest(["finance"], qs, since=SINCE, until=UNTIL, context={"finance": ContextRead("read", (page,))})
    assert [s.question for s in out.by_domain["finance"]] == ["What drives net revenue?"]
    assert out.dropped == {"leaks_context": 3}  # "revenue" is a whole word of the page too


def test_wi_m3_09_a_domain_with_no_questions_has_none_and_no_error():
    out = suggest(["finance", "empty"], _questions(("finance", "What was net revenue last quarter?", 1)), since=SINCE,
                  until=UNTIL, context=CTX("finance", "empty"))
    assert out.by_domain["empty"] == () and out.reasons == () and out.dropped == {}
    none = suggest(["empty"], QuestionsRead("ok", None, ()), since=SINCE, until=UNTIL, context=CTX("empty"))
    assert none.by_domain == {"empty": ()} and none.reasons == ()


def test_wi_m3_09_a_domain_whose_questions_all_fall_outside_the_window_has_none_and_no_error():
    """qa's F-102 AC map, row 09.5: questions only just outside [since, until) are counted, never shown as a reason."""
    asked = _questions(("finance", "What was net revenue last quarter?", 1)).questions
    asked += _questions(("quiet", "How many tickets closed?", 1), when=SINCE - timedelta(microseconds=1)).questions
    asked += _questions(("quiet", "How many tickets closed?", 1), when=UNTIL).questions
    out = suggest(["finance", "quiet"], QuestionsRead("ok", None, asked), since=SINCE, until=UNTIL,
                  context=CTX("finance", "quiet"))
    assert out.by_domain["quiet"] == () and out.reasons == () and out.dropped == {"outside_window": 2}
    assert [s.question for s in out.by_domain["finance"]] == ["What was net revenue last quarter?"]


# --- FAIL CLOSED: what a suggestion may carry -----------------------------------------------------
@pytest.mark.parametrize("text, reason", [
    # an encoding-shaped token is refused before any classification (round 3)
    ("Why does token=abc123def456 fail?", "ambiguous_encoding"),
    ("Use " + "da" + "pi" + "0123456789abcdef" * 2 + " to query", "ambiguous_encoding"),  # built, never a literal token
    ("Is password: hunter2 right?", "contains_secret"),
    ("What is aB3dE5fG7hJ9kL1mN3pQ5rS7tU9 for?", "ambiguous_encoding"),
    ("What did ada.lovelace@example.com ask?", "contains_principal"),
    # R2 round 4: a whole UUID reads as 8+ mixed characters, refused by shape first. Round 5: after id= too, since
    # = ends the run "id=" (no quantum: 2 then =) and the UUID is a run of its own; still dropped, by shape.
    ("Who is 00000000-0000-4000-8000-0000000000e1?", "ambiguous_encoding"),
    ("Who is id=00000000-0000-4000-8000-0000000000e1?", "ambiguous_encoding"),
    ("Who is user:grace.hopper?", "contains_principal"),  # the principal pattern, with no run shaped like one
    ("Show group:finance-curators revenue", "contains_principal"),
    ("What did Grace Hopper sell?", "contains_principal"),
    ("Orders for 'ACME Corp' last week?", "contains_data_value"),
    ("Accounts with balance over 125000?", "contains_data_value"),
    ("Why is margin 0.37?", "contains_data_value"),
    ("Sales for Contoso Ltd?", "contains_data_value"),
    ("", "malformed"),
    ("x" * 501, "malformed"),
])
def test_wi_m3_09_a_suggestion_never_carries_a_secret_principal_or_data_value(text, reason):
    qs = QuestionsRead("ok", None, (ProductionQuestion("finance", text, SINCE + timedelta(days=1)),
                                    ProductionQuestion("finance", "How did revenue change in 2025?", SINCE + timedelta(days=1)),
                                    ProductionQuestion(None, "No domain?", SINCE + timedelta(days=1))))
    out = suggest(["finance"], qs, since=SINCE, until=UNTIL, principals=["Grace Hopper"], data_values=["Contoso Ltd"],
                  context=CTX("finance"))
    assert [s.question for s in out.by_domain["finance"]] == ["How did revenue change in 2025?"]
    assert out.dropped == ({reason: 2} if reason == "malformed" else {reason: 1, "malformed": 1})
    assert text not in repr(out) or not text


class _Sdk:
    """The real StatementExecutionExecutor over a fake SDK that raises ``exc``."""

    @staticmethod
    def executor(exc):
        def execute_statement(**_):
            raise exc

        w = SimpleNamespace(statement_execution=SimpleNamespace(execute_statement=execute_statement))
        return StatementExecutionExecutor(w, "wh", sleep=lambda s: None)


def test_wi_m3_09_upstream_text_reaches_no_log_or_stream(caplog, capfd):
    caplog.set_level(logging.DEBUG)  # every logger, root included
    canary_rows = {source: [{k: (v if k == col.TIME_COLUMN[source] else f"{CANARY} {k}: {{\"q\": 1}}")
                             for k, v in rows[0].items()}] for source, rows in FIXTURES.items()}
    rows = col.collect_all(Recording(canary_rows), since=SINCE, until=UNTIL)
    denied = col.collect_all(_Sdk.executor(PermissionDenied(f"{CANARY} lacks SELECT on system.access.audit")),
                             since=SINCE, until=UNTIL)
    timed = col.collect_all(_Sdk.executor(TimeoutError(f"{CANARY} read timed out")), since=SINCE, until=UNTIL)
    kept = "How did revenue change in 2025?"
    qs = QuestionsRead("ok", None, tuple(ProductionQuestion("finance", t, SINCE + timedelta(days=1)) for t in (
        kept, f"{CANARY} token=abcdef123456", f"What did {CANARY}@example.com ask?", f"Orders for '{CANARY}'?")))
    out = suggest(["finance"], qs, since=SINCE, until=UNTIL, signals=list(denied.values()), context=CTX("finance"))
    seen = capfd.readouterr()
    logs = "\n".join([caplog.text, *(r.getMessage() for r in caplog.records), seen.out, seen.err])
    results = repr((rows, denied, timed, out))
    assert all(r.status == "not_evaluable" for r in (*denied.values(), *timed.values()))
    assert [s.question for s in out.by_domain["finance"]] == [kept]
    assert CANARY not in logs and CANARY not in results
    assert kept not in logs  # suggestion text is recorded only in the result, never logged
