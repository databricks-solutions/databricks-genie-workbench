""""Run these grants as me": a scope's generated GRANT statements, run by the person through the app.

The route takes statement IDs only (decision 1). The statements are re-generated here, by the scope's own
access read (genie_one_eval_scopes.generated_grants), and only those run. Each runs on its own, through the app's SQL
warehouse with the person's own token (OBO, the Statement Execution API under the sql scope), so Unity Catalog checks
the person's own privilege (decision 2). A refused or failed statement is reported in words and the others still run
(decision 4). The access is read again afterwards and that read is returned (decision 5). Each run is logged once, in
uc grant_runs, written as the app's service principal (decision 6). The app's service principal never grants.

SH-1 (api 1.201): a Genie Agent share is not run here. Databricks Apps offers no permissions scope for
an app's user token, so the person's token can't share an agent through the app. A share line's ID is refused as not
runnable (422 not_runnable) before any call; the share is a manual step the access read gives in words, with its CLI
command.

The action is off unless G1E_RUN_GRANTS_AS_ME is set (decision 7): the ship guard, read from the environment with a
default of off sets it in the deploy file once the action is confirmed inside the deployed app.
"""

from __future__ import annotations

import functools
import json
import logging
import os
import re
import time
import uuid
from datetime import UTC, datetime

from genie_one_eval.store.ddl import GRANT_RUNS

from backend.models import GrantRunResult, GrantStatement, GrantStatementResult
from backend.services import genie_one_eval_scopes as scopes
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_diagnostics import contained
from backend.services.genie_one_eval_settings import EvalSettings

logger = logging.getLogger(__name__)

# decision 7: the ship guard's environment name. Unset, empty or any word but a true one is off.
ENV_SWITCH = "G1E_RUN_GRANTS_AS_ME"
_TRUE_WORDS = frozenset({"1", "true", "yes", "on"})

STATEMENT_NOT_GENERATED_DETAIL = "That statement isn't one Genie One generated for this scope. Read the access again."
SHARE_NOT_RUNNABLE_DETAIL = ("A Genie Agent share is a manual step: the app never runs it. Share the agent by hand, as the "
                             "access step shows. Nothing ran.")
DONE_TEXT = "Done."
NOT_A_GRANT_TEXT = "Not run: it isn't a GRANT on a catalog, schema or table, which is all Genie One runs."
REACH_FAILED_TEXT = "Couldn't reach the warehouse for this statement, so it didn't run. Try again."
TIMED_OUT_TEXT = "The warehouse didn't finish the statement in time. Read the access again before you rely on it."
NOT_FOUND_TEXT = "The catalog, schema or table doesn't exist, so the grant didn't run."
FAILED_TEXT = "The warehouse didn't run it, so nothing was granted by it."

# How long one statement may take, and the poll interval: the warehouse may be cold.
POLL_DEADLINE_S = 120.0
POLL_INTERVAL_S = 1.0
TERMINAL_STATES = frozenset({"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"})
# Unity Catalog's refusals, by the words its error carries (the message itself is never returned or logged).
_REFUSAL_MARKERS = ("insufficient_permissions", "permission_denied", "insufficient privileges", "does not have",
                    "not the owner", "must be the owner", "only the owner", "not authorized")
_NOT_FOUND_CLASSES = frozenset({"TABLE_OR_VIEW_NOT_FOUND", "SCHEMA_NOT_FOUND", "CATALOG_NOT_FOUND"})
_SQL_ERROR_CLASS = re.compile(r"\[([A-Z][A-Z0-9_]*)")

# The only statement shape the run accepts: GRANT USE CATALOG | USE SCHEMA | SELECT ON CATALOG | SCHEMA | TABLE, to a
# backtick-quoted grantee. Anything else (REVOKE, DENY, OWNER TO, a list of grants) is refused before a call is made.
_IDENT = r"`(?:[^`]|``)+`"
_GRANT_SHAPE = re.compile(
    rf"^GRANT (USE CATALOG|USE SCHEMA|SELECT) ON (CATALOG|SCHEMA|TABLE) {_IDENT}(?:\.{_IDENT}){{0,2}} TO {_IDENT};$")

def enabled() -> bool:
    """decision 7: the ship guard. Off unless G1E_RUN_GRANTS_AS_ME is a true word."""
    return os.getenv(ENV_SWITCH, "").strip().lower() in _TRUE_WORDS


def _contained(fn):
    """The SDK's and the transport's diagnostics withheld for the call, as every scope entry point is (diagnostics.contained)."""
    @functools.wraps(fn)
    def inner(*args, **kwargs):
        with contained():
            return fn(*args, **kwargs)
    return inner


@_contained
def run(settings: EvalSettings, scope_id: str, statement_ids: list[str], caller: str) -> GrantRunResult:
    """Run the scope's generated statements the IDs name, as the caller, and return each result and the access read after.

    Raises scopes.ScopeRefused: 409 warehouse_not_configured, user_token_missing or scope_not_resolved (nothing runs), and
    422 not_runnable for a share line's ID, and 422 statement_not_generated for any ID the generator didn't produce for
    this scope (nothing runs)."""
    if not settings.warehouse_id:
        raise scopes.ScopeRefused(409, "warehouse_not_configured", scopes.WAREHOUSE_NOT_CONFIGURED_DETAIL)
    try:
        user = scopes._user_client()
    except scopes.UserTokenMissing:
        raise scopes.ScopeRefused(409, "user_token_missing", scopes.USER_TOKEN_MISSING_DETAIL) from None
    answer, generated = scopes.generated_grants(settings, scope_id)
    # SH-1 (api 1.201): a share line's ID is refused before any call, and nothing else in the request runs.
    shares = {line.id for line in answer.run_grants if line.kind == "genie_agent_share"}
    wanted = list(dict.fromkeys(statement_ids))
    if any(statement_id in shares for statement_id in wanted):
        raise scopes.ScopeRefused(422, "not_runnable", SHARE_NOT_RUNNABLE_DETAIL)
    if any(statement_id not in generated for statement_id in wanted):
        raise scopes.ScopeRefused(422, "statement_not_generated", STATEMENT_NOT_GENERATED_DETAIL)
    owners = {a.ref: a.owner for a in answer.assets}
    chosen = [generated[i] for i in wanted]
    results = [_run_one(user, settings.warehouse_id, s, owners.get(s.asset_ref)) for s in chosen]
    run_id = str(uuid.uuid4())
    run_at = datetime.now(UTC)
    logged = _log(settings, run_id, run_at, caller, answer.scope_id, answer.scope_version, chosen, results)
    # decision 5: the row is ready only from this read, never from a GRANT's own success.
    access = scopes.access_after_run(settings, scope_id)
    return GrantRunResult(scope_id=scope_id, scope_version=answer.scope_version, run_id=run_id, run_at=run_at,
                          logged=logged, results=results, access=access)


def _run_one(user, warehouse_id: str, statement: GrantStatement, owner: str | None) -> GrantStatementResult:
    """One statement, alone: done, refused (the owner to ask, in words) or failed (in words). Never raises."""
    if _GRANT_SHAPE.fullmatch(statement.sql) is None:
        return GrantStatementResult(statement_id=statement.id, status="failed", reason=NOT_A_GRANT_TEXT, ask_owner=None)
    try:
        state, message = _execute_as_person(user, warehouse_id, statement.sql)
    except Exception as exc:  # noqa: BLE001 - one statement's failure never stops the others
        logger.info("Grant run: the warehouse call failed (%s)", type(exc).__name__)
        return GrantStatementResult(statement_id=statement.id, status="failed", reason=REACH_FAILED_TEXT, ask_owner=None)
    if state == "SUCCEEDED":
        return GrantStatementResult(statement_id=statement.id, status="done", reason=DONE_TEXT, ask_owner=None)
    if state == "TIMEOUT":
        return GrantStatementResult(statement_id=statement.id, status="failed", reason=TIMED_OUT_TEXT, ask_owner=None)
    if _refused(message):
        # The asset's owner is the one who can grant a table; a catalog or schema's owner isn't known here.
        ask = owner if statement.securable_type == "TABLE" else None
        who = ask if ask else f"the owner of {statement.securable}"
        return GrantStatementResult(statement_id=statement.id, status="refused",
                                    reason=f"You can't grant this, so it didn't run. Ask {who} to run it.",
                                    ask_owner=ask)
    error_class = _error_class(message)
    reason = NOT_FOUND_TEXT if error_class in _NOT_FOUND_CLASSES else FAILED_TEXT
    return GrantStatementResult(statement_id=statement.id, status="failed", reason=reason, ask_owner=None)


def _execute_as_person(user, warehouse_id: str, sql: str) -> tuple[str, str]:
    """(final state, the error's message) of one statement, run with the person's token. The message is read for its
    words only; it is never returned to the caller or logged. TIMEOUT when it doesn't finish by POLL_DEADLINE_S."""
    from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout

    response = user.statement_execution.execute_statement(
        statement=sql, warehouse_id=warehouse_id, wait_timeout="30s",
        on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
    )
    deadline = time.monotonic() + POLL_DEADLINE_S
    while _state(response) not in TERMINAL_STATES and time.monotonic() < deadline:
        time.sleep(POLL_INTERVAL_S)
        response = user.statement_execution.get_statement(response.statement_id)
    state = _state(response)
    if state not in TERMINAL_STATES:
        return "TIMEOUT", ""
    error = getattr(getattr(response, "status", None), "error", None)
    return state, str(getattr(error, "message", None) or "")


def _state(response) -> str:
    value = getattr(getattr(response, "status", None), "state", None)
    return str(getattr(value, "value", value) or "")


def _refused(message: str) -> bool:
    lowered = message.lower()
    return any(marker in lowered for marker in _REFUSAL_MARKERS)


def _error_class(message: str) -> str | None:
    match = _SQL_ERROR_CLASS.search(message)
    return match.group(1) if match else None


def _log(settings: EvalSettings, run_id: str, run_at: datetime, caller: str, scope_id: str, scope_version: int,
         statements: list[GrantStatement], results: list[GrantStatementResult]) -> bool:
    """decision 6: one grant_runs row, as the app's service principal. False when it couldn't be written: the
    results still stand, and the response says so."""
    params = {
        "grant_run_id": run_id,
        "run_by": caller,
        "run_at": run_at,
        "scope_id": scope_id,
        "scope_version": scope_version,
        "statements_json": json.dumps([s.model_dump(mode="json") for s in statements], sort_keys=True),
        "results_json": json.dumps([r.model_dump(mode="json") for r in results], sort_keys=True),
    }
    try:
        store.ensure_table(settings, GRANT_RUNS)
        store.execute(
            settings,
            f"INSERT INTO {settings.table('grant_runs')} (grant_run_id, run_by, run_at, scope_id, scope_version, "
            "statements_json, results_json) VALUES (:grant_run_id, :run_by, :run_at, :scope_id, "
            "CAST(:scope_version AS INT), :statements_json, :results_json)",
            params,
        )
        return True
    except Exception as exc:  # noqa: BLE001 - the run already happened; the response says it wasn't logged
        logger.warning("Grant run: the grant_runs row wasn't written (%s)", type(exc).__name__)
        return False
