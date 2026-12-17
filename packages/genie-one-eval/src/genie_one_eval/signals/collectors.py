"""Production signal collectors (lanes/contracts/requirements-f102.md R-01 to R-04).

Four reads as the app service principal, each one ``SELECT`` for a window ``[since, until)``:

- ``audit``: Genie One and Genie Agent signal events in ``system.access.audit``: channel volume
  (``createGenieChatResponse``), steering, cancellation and feedback ratings.
- ``usage``: Genie One MCP calls in ``system.ai_gateway.usage``, ours and Genie One's own.
- ``billing``: ``GENIE`` rows of ``system.billing.usage``.
- ``pages``: Page writes in ``system.access.audit``.

Fail closed. A refused read is ``not_evaluable`` with its grant reason. Any other failure, a result
the executor marks incomplete, or a row whose time is missing or won't parse is ``not_evaluable``
with ``<source>_unread``, and no rows: counts used for ranking are never short. A row outside the
window or outside the read's actions is dropped. Rows hold exactly ``COLUMNS[source]``, each value
from an allow-list: free text, principals, names, user agents and bodies are never selected, and an
unexpected value reads as ``other``, ``unrecognised`` or null (patterns by fullmatch). Nothing from a
row or an exception is logged, and the SDK's and transport's own diagnostics are withheld at the read
(``diagnostics.install()``).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Literal

from genie_one_eval import diagnostics
from genie_one_eval.scorers.reference import is_no_access
from genie_one_eval.store.sql import Param, SqlError, SqlExecutor
from genie_one_eval.targets.genie_one_mcp import GATEWAY_PATH

SOURCES = ("audit", "usage", "billing", "pages")
NO_ACCESS = {  # api 1.7 grant IDs, as the other system-table readers record them
    "audit": "no_access:app_sp.system_access_audit.select",
    "usage": "no_access:app_sp.system_ai_gateway_usage.select",
    "billing": "no_access:app_sp.system_billing.select",
    "pages": "no_access:app_sp.system_access_audit.select",
}
UNRECOGNISED = "unrecognised"  # a service, tool or SKU name that isn't a plain identifier
OTHER = "other"  # a value outside an enum's allow-list

AUDIT_ACTIONS = {  # P-03: service -> the signal actions read
    "genieChat": ("createGenieChatResponse", "steerGenieChatConversation", "cancelGenieChatConversation",
                  "updateGenieChatConversationFeedback"),
    "aibiGenie": ("updateConversationMessageFeedback", "genieSendMessageFeedback", "cancelMessage",
                  "genieCancelAgenticResponse"),
}
PAGE_ACTIONS = ("createPage", "updatePage", "deletePage")
CHANNELS = ("webapp", "redash_v2", "managed_mcp_server", "managed_mcp_server_app", "databricks_cli",
            "databricks_mobile", "desktop", "teams", "databricks_webapp", "slack", "excel", "genie-semantic-cache",
            "public_api")  # P-04
RATINGS = {"THUMBS_UP": "positive", "POSITIVE": "positive", "ONE_CHAT_FEEDBACK_RATING_THUMBS_UP": "positive",
           "THUMBS_DOWN": "negative", "NEGATIVE": "negative", "ONE_CHAT_FEEDBACK_RATING_THUMBS_DOWN": "negative"}
USAGE_SOURCES = ("EXTERNAL_CLIENT", "GENIE_ONE")  # ours and Genie One's own, the read's filter
RPC_METHODS = ("tools/call", "tools/list", "initialize", "notifications/initialized", "server/discover")
UNITS = ("DBU",)
SERVICE_NAME = GATEWAY_PATH.rsplit("/", 1)[-1]

COLUMNS = {
    "audit": ("event_time", "service_name", "action_name", "conversation_id", "space_id", "channel", "rating",
              "status_code"),
    "usage": ("event_time", "service_name", "tool_name", "json_rpc_method", "source", "status_code", "latency_ms"),
    "billing": ("usage_start_time", "usage_end_time", "sku_name", "usage_unit", "usage_quantity"),
    "pages": ("event_time", "action_name", "page_id", "domain_id", "status_code"),
}
TIME_COLUMN = {"audit": "event_time", "usage": "event_time", "billing": "usage_start_time", "pages": "event_time"}


def _in(values) -> str:
    return ", ".join(f"'{v}'" for v in values)


AUDIT_SQL = (
    "SELECT event_time, service_name, action_name, request_params['conversation_id'] AS conversation_id, "
    "request_params['space_id'] AS space_id, "
    "CASE WHEN action_name = 'createGenieChatResponse' THEN request_params['source'] END AS channel, "
    "coalesce(request_params['feedback_rating'], request_params['rating']) AS rating, "
    "response.status_code AS status_code "
    "FROM system.access.audit WHERE event_date >= to_date(:since) AND event_date <= to_date(:until) "
    "AND event_time >= :since AND event_time < :until AND ("
    + " OR ".join(f"(service_name = '{s}' AND action_name IN ({_in(a)}))" for s, a in AUDIT_ACTIONS.items()) + ")"
)
USAGE_SQL = (
    "SELECT event_time, service_name, mcp_metadata.tool_name AS tool_name, "
    "mcp_metadata.json_rpc_method AS json_rpc_method, invocation_metadata.source AS source, status_code, latency_ms "
    "FROM system.ai_gateway.usage WHERE event_time >= :since AND event_time < :until "
    "AND (service_name = :service_name OR invocation_metadata.source = 'GENIE_ONE')"
)
BILLING_SQL = (
    "SELECT usage_start_time, usage_end_time, sku_name, usage_unit, usage_quantity "
    "FROM system.billing.usage WHERE billing_origin_product = 'GENIE' AND usage_date >= to_date(:since) "
    "AND usage_date <= to_date(:until) AND usage_start_time >= :since AND usage_start_time < :until"
)
PAGES_SQL = (
    "SELECT event_time, action_name, "
    "coalesce(request_params['page_id'], get_json_object(request_params['page'], '$.page_id')) AS page_id, "
    "coalesce(request_params['domain_id'], get_json_object(request_params['page'], '$.domain_id')) AS domain_id, "
    "response.status_code AS status_code "
    "FROM system.access.audit WHERE service_name = 'pages' AND action_name IN (" + _in(PAGE_ACTIONS) + ") "
    "AND event_date >= to_date(:since) AND event_date <= to_date(:until) AND event_time >= :since AND event_time < :until"
)
STATEMENTS = {"audit": AUDIT_SQL, "usage": USAGE_SQL, "billing": BILLING_SQL, "pages": PAGES_SQL}

# Each used with fullmatch, so a trailing newline never passes (F-101 review r1 N1).
_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")
_SERVICE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,254}")
_TOOL = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}")
_SKU = re.compile(r"[A-Z0-9_]{1,128}")
_DECIMAL = re.compile(r"-?[0-9]{1,18}(\.[0-9]{1,18})?")
_COUNT = re.compile(r"[0-9]{1,12}")


@dataclass(frozen=True)
class SignalRead:
    """One collector's answer. ``rows`` is empty unless ``status`` is ok."""

    source: str
    status: Literal["ok", "not_evaluable"]
    reason: str | None
    rows: tuple[dict, ...]


def _ts(value) -> datetime | None:
    if isinstance(value, datetime):
        t = value
    elif isinstance(value, str) and value.strip():
        try:
            t = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    return t.replace(tzinfo=timezone.utc) if t.tzinfo is None else t.astimezone(timezone.utc)


def _iso(t: datetime) -> str:
    return t.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _pick(value, allowed) -> str | None:
    if value is None:
        return None
    return value if isinstance(value, str) and value in allowed else OTHER


def _name(value, pattern: re.Pattern) -> str | None:
    if value is None:
        return None
    return value if isinstance(value, str) and pattern.fullmatch(value) else UNRECOGNISED


def _id(value) -> str | None:
    return value if isinstance(value, str) and _ID.fullmatch(value) else None


def _count(value) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return int(value) if isinstance(value, str) and _COUNT.fullmatch(value) else None


def _audit(row: dict) -> dict | None:
    service, action = row.get("service_name"), row.get("action_name")
    if action not in AUDIT_ACTIONS.get(service, ()):
        return None  # not one of this read's actions
    rating = row.get("rating")
    return {"service_name": service, "action_name": action, "conversation_id": _id(row.get("conversation_id")),
            "space_id": _id(row.get("space_id")), "channel": _pick(row.get("channel"), CHANNELS),
            "rating": RATINGS.get(rating) if isinstance(rating, str) else None,
            "status_code": _count(row.get("status_code"))}


def _usage(row: dict) -> dict | None:
    return {"service_name": _name(row.get("service_name"), _SERVICE), "tool_name": _name(row.get("tool_name"), _TOOL),
            "json_rpc_method": _pick(row.get("json_rpc_method"), RPC_METHODS),
            "source": _pick(row.get("source"), USAGE_SOURCES), "status_code": _count(row.get("status_code")),
            "latency_ms": _count(row.get("latency_ms"))}


def _billing(row: dict) -> dict | None:
    end = _ts(row.get("usage_end_time"))
    quantity = row.get("usage_quantity")
    return {"usage_end_time": end, "sku_name": _name(row.get("sku_name"), _SKU),
            "usage_unit": _pick(row.get("usage_unit"), UNITS),
            "usage_quantity": quantity if isinstance(quantity, str) and _DECIMAL.fullmatch(quantity) else None}


def _pages(row: dict) -> dict | None:
    action = row.get("action_name")
    if action not in PAGE_ACTIONS:
        return None
    return {"action_name": action, "page_id": _id(row.get("page_id")), "domain_id": _id(row.get("domain_id")),
            "status_code": _count(row.get("status_code"))}


_SHAPE: dict[str, Callable[[dict], dict | None]] = {"audit": _audit, "usage": _usage, "billing": _billing,
                                                     "pages": _pages}


def _not_evaluable(source: str, reason: str) -> SignalRead:
    return SignalRead(source, "not_evaluable", reason, ())


def _read(executor: SqlExecutor, source: str, since: datetime, until: datetime) -> SignalRead:
    if not (isinstance(since, datetime) and isinstance(until, datetime) and since.tzinfo and until.tzinfo
            and since < until):
        raise ValueError("window: since and until must be aware times with since before until")
    params = [Param("since", _iso(since), "TIMESTAMP"), Param("until", _iso(until), "TIMESTAMP")]
    if source == "usage":
        params.append(Param("service_name", SERVICE_NAME))
    # The SDK and its transport log a refused request's body and URL at DEBUG: withheld at the source
    # (F-048's boundary, idempotent; F-101 review r1 R1).
    diagnostics.install()
    try:
        result = executor.execute(STATEMENTS[source], params)
    except SqlError as exc:
        denied = exc.access_denied or is_no_access(str(exc))
        return _not_evaluable(source, NO_ACCESS[source] if denied else f"{source}_unread")
    except PermissionError:
        return _not_evaluable(source, NO_ACCESS[source])
    except Exception as exc:  # the SDK's, the transport's, anything: never the text, never logged
        from databricks.sdk.errors import NotFound, PermissionDenied

        denied = isinstance(exc, (PermissionDenied, NotFound))
        return _not_evaluable(source, NO_ACCESS[source] if denied else f"{source}_unread")
    if result.incomplete is not None:
        return _not_evaluable(source, f"{source}_unread")
    rows = []
    for raw in result.dicts():
        t = _ts(raw.get(TIME_COLUMN[source]))
        if t is None:
            return _not_evaluable(source, f"{source}_unread")  # partial: never a short count
        if not since <= t < until:
            continue
        shaped = _SHAPE[source](raw)
        if shaped is None:
            continue
        shaped[TIME_COLUMN[source]] = t
        rows.append({k: shaped[k] for k in COLUMNS[source]})
    return SignalRead(source, "ok", None, tuple(rows))


def collect_audit(executor: SqlExecutor, *, since: datetime, until: datetime) -> SignalRead:
    return _read(executor, "audit", since, until)


def collect_usage(executor: SqlExecutor, *, since: datetime, until: datetime) -> SignalRead:
    return _read(executor, "usage", since, until)


def collect_billing(executor: SqlExecutor, *, since: datetime, until: datetime) -> SignalRead:
    return _read(executor, "billing", since, until)


def collect_pages(executor: SqlExecutor, *, since: datetime, until: datetime) -> SignalRead:
    return _read(executor, "pages", since, until)


def collect_all(executor: SqlExecutor, *, since: datetime, until: datetime) -> dict[str, SignalRead]:
    """Every collector, one read each; one failing never stops the others."""
    return {source: _read(executor, source, since, until) for source in SOURCES}
