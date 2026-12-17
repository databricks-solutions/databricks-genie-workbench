"""A run's cost (uc/genie_one_eval.yaml 1.15 ``runs.cost_json``).

``cost_json`` = ``{schema_version: 1, genie_calls, warehouse_statements, grader_calls: {<kind>: n},
actual: {status: pending | joined | not_evaluable, reason, dbus, list_cost_usd}, components:
{job_compute, genie, warehouse, graders}}``, each component shaped as ``actual``; never 0 for an
unknown cost.

- **Genie calls**: one per question per repeat.
- **Warehouse statements**: every statement the engine's executor ran, in every phase, the
  accounting's own read and write included (F-041 review r1 P1-1). They are counted at the source
  (``CountingExecutor``, under every store and reader of the run). Each phase ends with ``account``:
  it reads the run, adds what the phase ran plus that read and its one write, writes, and checks that
  the write was the one statement left. Publish writes its final count with the run's status, in
  one statement, so the report and ``cost_json`` carry the same value (``final``).
- **Grader calls by kind**: model calls sent, counted where they leave the engine
  (``scorers.ai.ModelCalls``): ``draft`` for the drafter, ticked by ``_route_completion`` before each
  attempt (retries and failed attempts count); ``ai`` for the judges, once per judge call, MLflow's
  own retries inside it (mlflow_conventions 1.9 ``judges.retries``). Added to the run at each phase's
  end like the statements. Never derived from the stored scores.
- **Components** (architect's ruling, uc 1.15), each priced by ``system.billing.list_prices``:
  - ``job_compute``: the ``system.billing.usage`` rows for the run's ``job_run_id``, read at
    publish and so always ``pending`` / ``billing_not_landed`` there: publish's own compute can't
    have landed (D-JOBCOST).
  - ``genie``: the ``GENIE`` rows whose ``identity_metadata.run_as`` is ``config_json.eval_principal``,
    starting in an hour of the run's own asking window (Genie bills hourly per identity): the first
    ask's start to the last ask's end, recorded in ``cost_json.asking_window`` when the ask phase
    finishes, so a grade or publish repair never moves it (review r2 R2-2). ``genie_identity_shared`` with no read when the run has no
    ``eval_principal`` (it asked as app); ``genie_usage_shared`` when another eval_sp run of the
    same principal overlaps one of those hours (``[started_at, finished_at or now]``; an unreadable
    principal or start can't be ruled out, so it overlaps); ``pending`` / ``billing_not_landed``
    until each hour holding one of the run's ``asked_at`` has a row.
  - ``warehouse`` and ``graders``: ``not_evaluable`` / ``not_attributable``, no read: warehouse
    usage bills per warehouse, and pay-per-token model usage carries no run key. Their counts are
    above.
  Every read refused, failed or not shown complete takes the shared reasons; no partial sum.
- **Actual** = ``job_compute`` + ``genie`` only: ``joined`` only when both are (DBUs and list cost
  summed; list cost null if either's is); ``pending`` when either is pending and neither is not
  evaluable; else ``not_evaluable``. When not joined the reason is ``<component>:<reason>`` for each
  part that isn't, and there's no amount, so a part is never shown as the run's cost.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Callable, Iterable

from genie_one_eval.contracts.mlflow_conventions import GATEWAY_PURPOSES, TOKEN_KEYS, TOKENS_UNKNOWN
from genie_one_eval.store.sql import Param, SqlError, SqlExecutor, SqlResult

log = logging.getLogger("genie_one_eval.report.cost")

PENDING = "pending"
JOINED = "joined"
NOT_EVALUABLE = "not_evaluable"
RUN_NOT_FINISHED = "run_not_finished"
BILLING_NOT_LANDED = "billing_not_landed"
NO_JOB_RUN_ID = "no_job_run_id"
BILLING_NO_ACCESS = "no_access:app_sp.system_billing.select"
BILLING_READ_FAILED = "billing_read_failed"
LIST_PRICE_MISSING = "list_price_missing"
DRAFT = "draft"
BILLING_TABLE = "system.billing.usage"
# uc 1.15 runs.cost_json.components, in the order the report and a reason list them.
JOB_COMPUTE, GENIE, WAREHOUSE, GRADERS = "job_compute", "genie", "warehouse", "graders"
COMPONENTS = (JOB_COMPUTE, GENIE, WAREHOUSE, GRADERS)
IN_ACTUAL = (JOB_COMPUTE, GENIE)  # the parts that can be tied to one run: actual is their sum
GENIE_IDENTITY_SHARED = "genie_identity_shared"  # asked as app: the app's own Genie traffic shares the identity
GENIE_USAGE_SHARED = "genie_usage_shared"  # another run of the identity in one of the hours
NOT_ATTRIBUTABLE = "not_attributable"  # warehouse and graders: no run key in billing
RUN_WINDOW_UNKNOWN = "run_window_unknown"  # no start time (or no readable config): no hours to read
RUNS_READ_FAILED = "runs_read_failed"  # the other runs couldn't be read whole: sharing can't be ruled out
HOUR = timedelta(hours=1)
ASKING_WINDOW = "asking_window"  # cost_json: {started_at, ended_at}, written when ask finishes

_PRICED = (
    "FROM system.billing.usage u LEFT JOIN system.billing.list_prices p "
    "ON p.sku_name = u.sku_name AND p.cloud = u.cloud AND p.usage_unit = u.usage_unit "
    "AND u.usage_start_time >= p.price_start_time "
    "AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time) "
)
_BILLING_SQL = (
    "SELECT u.usage_quantity AS dbus, p.pricing.default AS unit_price " + _PRICED
    + "WHERE u.usage_metadata.job_run_id = :job_run_id"
)
_GENIE_SQL = (
    "SELECT u.usage_start_time AS usage_start_time, u.usage_quantity AS dbus, p.pricing.default AS unit_price "
    + _PRICED + "WHERE u.billing_origin_product = 'GENIE' AND u.identity_metadata.run_as = :run_as "
    "AND u.usage_start_time >= :window_start AND u.usage_start_time < :window_end"
)


class CountingExecutor:
    """The executor under every store and reader of a run: counts each statement it runs."""

    def __init__(self, inner: SqlExecutor):
        self.inner = inner
        self.count = 0

    def execute(self, sql: str, params: list[Param] = ()) -> SqlResult:
        self.count += 1  # counted when sent: a refused or failed statement was still run on the warehouse
        return self.inner.execute(sql, params)

    def take(self) -> int:
        """The statements since the last take, and the count starts again."""
        n, self.count = self.count, 0
        return n


def _counted(value) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


def _tokens_shaped(tokens) -> bool:
    """uc 1.24 ``cost_json.tokens``: by purpose, each the three counts or ``unknown`` (never 0 for unknown)."""
    return isinstance(tokens, dict) and all(
        purpose in GATEWAY_PURPOSES and (value == TOKENS_UNKNOWN or (
            isinstance(value, dict) and set(value) == set(TOKEN_KEYS)
            and all(_counted(value[k]) is not None for k in TOKEN_KEYS)))
        for purpose, value in tokens.items())


def add_tokens(tokens: dict, more: dict) -> dict:
    """``tokens`` by purpose with ``more`` added: counts summed, ``unknown`` once either side is, so a purpose
    with one unknown call is never shown as a partial sum (mlflow_conventions 1.15 token_usage)."""
    out = dict(tokens)
    for purpose, value in more.items():
        have = out.get(purpose)
        if have is None:
            out[purpose] = value
        elif TOKENS_UNKNOWN in (have, value):
            out[purpose] = TOKENS_UNKNOWN
        else:
            out[purpose] = {k: have[k] + value[k] for k in TOKEN_KEYS}
    return dict(sorted(out.items()))


def parse(cost_json) -> dict | None:
    """The stored cost, or None when it's absent or not the contract's shape (fail closed: an
    unreadable earlier cost is no earlier count, never a guess)."""
    if not isinstance(cost_json, str) or not cost_json:
        return None
    try:
        cost = json.loads(cost_json)
    except ValueError:
        return None
    if not isinstance(cost, dict) or cost.get("schema_version") != 1:
        return None
    if _counted(cost.get("genie_calls")) is None or _counted(cost.get("warehouse_statements")) is None:
        return None
    calls, actual = cost.get("grader_calls"), cost.get("actual")
    if not isinstance(calls, dict) or any(_counted(n) is None for n in calls.values()) or not isinstance(actual, dict):
        return None
    if "tokens" in cost and not _tokens_shaped(cost["tokens"]):
        return None
    return cost


def _actual(status: str, reason: str | None, dbus=None, list_cost_usd=None) -> dict:
    return {"status": status, "reason": reason, "dbus": dbus, "list_cost_usd": list_cost_usd}


def added(cost_json, statements: int, calls: dict[str, int], *, tokens: dict | None = None) -> dict:
    """The stored cost with ``statements``, the model ``calls`` by kind and their ``tokens`` by purpose added (uc
    1.24; none given leaves the cost without them). An absent or malformed earlier cost starts again from 0
    (logged): never a guessed earlier count."""
    cost = parse(cost_json)
    if cost is None:
        if cost_json:
            log.warning("cost_json isn't the contract's shape: the counts start again")
        cost = {"schema_version": 1, "genie_calls": 0, "warehouse_statements": 0, "grader_calls": {},
                "actual": _actual(PENDING, RUN_NOT_FINISHED)}
    cost["warehouse_statements"] += statements
    merged = dict(cost["grader_calls"])
    for kind, n in calls.items():
        merged[kind] = merged.get(kind, 0) + n
    cost["grader_calls"] = dict(sorted(merged.items()))
    if tokens:
        cost["tokens"] = add_tokens(cost.get("tokens", {}), tokens)
    return cost


_KEEP = object()  # account: leave the recorded asking window as it is (every phase but ask)
KEEP_WINDOW = _KEEP


def asking_window(observations: Iterable, *, phase_end: datetime) -> dict | None:
    """The run's own asking window (F-041 review r2 R2-2): the first ask's start
    to the last ask's end, recorded when the ask phase finishes. An ask's end is its ``asked_at`` plus
    its latency; one whose end isn't known (no latency: it errored or didn't finish) ended by the
    phase's end at the latest. None with no ask, or an ask whose start can't be read."""
    starts, ends = [], []
    for o in observations:
        start = _utc(o.asked_at)
        if start is None:
            return None
        starts.append(start)
        latency = o.latency_ms
        ends.append(start + timedelta(milliseconds=latency) if isinstance(latency, int) and latency >= 0 else _utc(phase_end))
    if not starts or any(e is None for e in ends):
        return None
    return {"started_at": min(starts).isoformat(), "ended_at": max(max(ends), min(starts)).isoformat()}


def window_of(cost_json) -> tuple[datetime, datetime] | None:
    """The recorded asking window, or None when it's absent or can't be read."""
    cost = parse(cost_json)
    window = cost.get(ASKING_WINDOW) if cost is not None else None
    if not isinstance(window, dict):
        return None
    start, end = _utc(window.get("started_at")), _utc(window.get("ended_at"))
    return (start, end) if start is not None and end is not None and end >= start else None


def account(store, run_id: str, counter: "CountingExecutor", calls: dict[str, int], window=_KEEP, *,
            tokens: dict | None = None) -> None:
    """A phase's end: add what it ran and sent to the run, and the ask phase's asking
    window (every other phase keeps the recorded one). The read here is counted by ``counter``
    before the total is taken; the one write is counted ahead (``update_run`` is one statement), and
    checked after: anything else left on the counter is logged, and taken so the next phase on the
    same services doesn't count it twice."""
    run = store.get_run(run_id) or {}
    cost = added(run.get("cost_json"), counter.take() + 1, calls, tokens=tokens)
    if window is not _KEEP:
        cost[ASKING_WINDOW] = window
    store.update_run(run_id, cost_json=json.dumps(cost, sort_keys=True))
    after = counter.take()
    if after != 1:
        log.warning("the cost write ran %d statements, not 1: the count is off by %d", after, after - 1)


class SqlBilling:
    """``system.billing.usage`` and ``list_prices``, read only, as the app service principal: one
    job run's rows, and one identity's Genie rows in a window of hours."""

    def __init__(self, executor: SqlExecutor):
        self.executor = executor

    def usage(self, job_run_id: str) -> list[dict]:
        """Every usage row of the job run with its unit price (None when unpriced). Raises
        PermissionError when billing is unreadable, OSError on a failure or an incomplete read."""
        return self._read(_BILLING_SQL, [Param("job_run_id", job_run_id)])

    def genie_usage(self, run_as: str, window_start: datetime, window_end: datetime) -> list[dict]:
        """The ``GENIE`` rows of ``run_as`` starting in ``[window_start, window_end)``, each with its
        ``usage_start_time`` and unit price. Raises as ``usage``."""
        return self._read(_GENIE_SQL, [Param("run_as", run_as), Param("window_start", window_start.isoformat(), "TIMESTAMP"),
                                       Param("window_end", window_end.isoformat(), "TIMESTAMP")])

    def _read(self, sql: str, params: list[Param]) -> list[dict]:
        try:
            result = self.executor.execute(sql, params)
        except SqlError as exc:
            from genie_one_eval.scorers.reference import is_no_access

            if exc.access_denied or is_no_access(str(exc)):
                raise PermissionError(BILLING_TABLE) from None
            raise OSError(f"{BILLING_TABLE}: read failed") from None
        except PermissionError:
            raise PermissionError(BILLING_TABLE) from None
        except OSError:
            raise OSError(f"{BILLING_TABLE}: read failed") from None
        if result.incomplete is not None:
            raise OSError(f"{BILLING_TABLE}: read incomplete")
        return result.dicts()


def _decimal(value) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        d = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return d if d.is_finite() else None


def _read_rows(read: Callable[[], list[dict]]) -> list[dict] | dict:
    """The rows, or the component's not-evaluable reason for a read refused, failed or partial."""
    try:
        return read()
    except PermissionError:
        return _actual(NOT_EVALUABLE, BILLING_NO_ACCESS)
    except Exception:  # noqa: BLE001 -- a failed or partial read: no sum of part of it
        return _actual(NOT_EVALUABLE, BILLING_READ_FAILED)


def _priced(rows: list[dict]) -> dict:
    """Joined: the rows' DBUs and list cost (null, ``list_price_missing``, when any row is unpriced).
    A row it can't read is ``billing_read_failed``: never a short sum."""
    dbus, cost, unpriced = Decimal(0), Decimal(0), False
    for row in rows:
        quantity = _decimal(row.get("dbus"))
        if quantity is None:
            return _actual(NOT_EVALUABLE, BILLING_READ_FAILED)
        dbus += quantity
        price = _decimal(row.get("unit_price"))
        if price is None:
            unpriced = True
        else:
            cost += quantity * price
    return _actual(JOINED, LIST_PRICE_MISSING if unpriced else None, float(dbus),
                   None if unpriced else round(float(cost), 6))


def job_cost(job_run_id, billing: SqlBilling | None) -> dict:
    """``components.job_compute``, read inside the publish task: ``pending`` / ``billing_not_landed``
    whatever rows have landed, since publish is the run's last task and its own compute can't be in
    billing yet (D-JOBCOST, E-57). Still read, so a refused or unreadable read
    is ``not_evaluable``."""
    if job_run_id is None or str(job_run_id).strip() == "":
        return _actual(NOT_EVALUABLE, NO_JOB_RUN_ID)
    if billing is None:
        return _actual(NOT_EVALUABLE, BILLING_NO_ACCESS)
    rows = _read_rows(lambda: billing.usage(str(job_run_id)))
    if isinstance(rows, dict):
        return rows
    read = _priced(rows)
    return read if read["status"] == NOT_EVALUABLE else _actual(PENDING, BILLING_NOT_LANDED)


def _utc(value) -> datetime | None:
    """A timestamp as an aware UTC datetime (a naive one is UTC, as the engine writes them); None
    for anything else."""
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _hour(at: datetime) -> datetime:
    return at.replace(minute=0, second=0, microsecond=0)


def principal_of(run: dict) -> str | None | bool:
    """``config_json.eval_principal``: the ID, None when the run has none (it asked as app), False
    when the config can't be read."""
    raw = run.get("config_json")
    if raw in (None, ""):
        return None
    try:
        config = json.loads(raw) if isinstance(raw, str) else None
    except ValueError:
        return False
    if not isinstance(config, dict):
        return False
    principal = config.get("eval_principal")
    if principal is None:
        return None
    return principal if isinstance(principal, str) and principal.strip() else False


def genie_cost(run: dict, *, asked_at: Iterable, other_runs: Callable[[], list[dict]],
               billing: SqlBilling | None, now: datetime) -> dict:
    """``components.genie`` (uc 1.15): the evaluation identity's ``GENIE`` rows in the hours of the
    run's own asking window (``cost_json.asking_window``, recorded when ask finished), from its
    first ask's hour through its last ask's hour. Never the run's ``started_at`` or ``finished_at``:
    a grade or publish repair never moves the window. No window recorded is ``run_window_unknown``.
    Other runs are read only once the run's own identity and window are known; billing only once no
    other run shares an hour."""
    principal = principal_of(run)
    if principal is None:
        return _actual(NOT_EVALUABLE, GENIE_IDENTITY_SHARED)  # no read
    window = window_of(run.get("cost_json"))
    if principal is False or window is None:
        return _actual(NOT_EVALUABLE, RUN_WINDOW_UNKNOWN)
    first, last = _hour(window[0]), _hour(window[1]) + HOUR  # [first, last): every hour the run asked in
    try:
        others = other_runs()
    except Exception:  # noqa: BLE001 -- another run of the identity can't be ruled out
        return _actual(NOT_EVALUABLE, RUNS_READ_FAILED)
    for other in others:
        if other.get("run_id") == run.get("run_id"):
            continue
        theirs = principal_of(other)
        if theirs is None:
            continue  # asked as app: not this identity's
        o_start = _utc(other.get("started_at"))
        o_end = _utc(other.get("finished_at")) or now
        # An unreadable principal or start can't be ruled out: it shares.
        if theirs is False or o_start is None or (theirs == principal and o_start < last and o_end >= first):
            return _actual(NOT_EVALUABLE, GENIE_USAGE_SHARED)
    if billing is None:
        return _actual(NOT_EVALUABLE, BILLING_NO_ACCESS)
    rows = _read_rows(lambda: billing.genie_usage(principal, first, last))
    if isinstance(rows, dict):
        return rows
    landed = set()
    for row in rows:
        at = _utc(row.get("usage_start_time"))
        if at is None:
            return _actual(NOT_EVALUABLE, BILLING_READ_FAILED)
        landed.add(_hour(at))
    asked = {_hour(a) for a in (_utc(x) for x in asked_at) if a is not None}
    if asked - landed:
        return _actual(PENDING, BILLING_NOT_LANDED)
    return _priced(rows)


def components(run: dict, *, billing: SqlBilling | None, asked_at: Iterable, other_runs: Callable[[], list[dict]],
               now: datetime) -> dict[str, dict]:
    """``cost_json.components``: job compute and Genie priced; warehouse and graders not attributable,
    with no read (their counts are ``warehouse_statements`` and ``grader_calls``). ``now`` is the
    open end of another run still running."""
    return {JOB_COMPUTE: job_cost(run.get("job_run_id"), billing),
            GENIE: genie_cost(run, asked_at=asked_at, other_runs=other_runs, billing=billing, now=now),
            WAREHOUSE: _actual(NOT_EVALUABLE, NOT_ATTRIBUTABLE), GRADERS: _actual(NOT_EVALUABLE, NOT_ATTRIBUTABLE)}


def actual_cost(parts: dict[str, dict]) -> dict:
    """``cost_json.actual`` = job compute + Genie (``IN_ACTUAL``): joined only when both are; pending
    when either is pending and neither is not evaluable; else not evaluable. Not joined: the reason is
    ``<component>:<reason>`` for each part that isn't, and no amount. A part missing is not evaluable."""
    known = {p: parts.get(p) or _actual(NOT_EVALUABLE, "component_missing") for p in IN_ACTUAL}
    open_ = [p for p in IN_ACTUAL if known[p]["status"] != JOINED]
    if open_:
        status = NOT_EVALUABLE if any(known[p]["status"] != PENDING for p in open_) else PENDING
        return _actual(status, ", ".join(f"{p}:{known[p]['reason']}" for p in open_))
    dbus = sum(Decimal(str(known[p]["dbus"])) for p in IN_ACTUAL)
    usd = [known[p]["list_cost_usd"] for p in IN_ACTUAL]
    priced = all(u is not None for u in usd)
    return _actual(JOINED, None if priced else LIST_PRICE_MISSING, float(dbus),
                   round(float(sum(Decimal(str(u)) for u in usd)), 6) if priced else None)


def run_cost(*, run: dict, questions: int, repeats: int, calls: dict[str, int], billing: SqlBilling | None,
             statements: Callable[[], int], finished_at: datetime, asked_at: Iterable,
             other_runs: Callable[[], list[dict]], tokens: dict | None = None) -> dict:
    """The whole ``cost_json`` publish writes: the counts kept so far plus publish's ``calls``, and
    ``statements()``, publish's statements, called after every read here so they're in it (the
    caller counts its final write in too); the components and ``actual``."""
    cost = added(run.get("cost_json"), 0, calls, tokens=tokens)
    parts = components(run, billing=billing, asked_at=asked_at, other_runs=other_runs, now=finished_at)
    cost["warehouse_statements"] += statements()
    return {**cost, "genie_calls": questions * repeats, "actual": actual_cost(parts), "components": parts}
