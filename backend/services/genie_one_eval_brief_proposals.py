"""A plan proposed from a brief, in the app's background (api 1.212).

POST /plan/brief waits on one model call, which ``GenerateCompleter`` tries twice
with up to 60 s each, and the Databricks Apps proxy and the browser give up on a request at about 30 s. So the screen
starts the same work here and polls: ``start`` answers at once, and a daemon thread (the background probe's pattern,
genie_one_eval_grants._probe_in_background) runs ``scopes.plan_from_brief`` unchanged, so its reads, its model call and
its refusals are the old route's. ``read`` gives the proposal as it stands.

The app runs as one process (app.yaml), so the proposals are held in its memory: a restart loses them, and the poll
reads 404. Each is its caller's and its scope's only, is kept for KEEP_S after it ends, and is never stored: like the old
route's plan, it replaces the saved plan only when the person saves it (PUT /plan). A thread still running at
DEADLINE_S reads failed, proposal_timed_out, and its late answer is dropped.
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from dataclasses import dataclass, field

from backend.models import BriefFailure, BriefProposal
from backend.services import genie_one_eval_scopes as scopes

logger = logging.getLogger(__name__)

DEADLINE_S = 240.0  # two model attempts of up to 60 s each, the scope and semantics reads, and room for a cold warehouse
KEEP_S = 900.0  # how long an ended proposal can still be read
MAX_HELD = 256  # the oldest ended proposals go first past this

# BriefFailure.detail: words a person can read, for the codes that aren't planFromBrief's old refusals.
WORDS = {
    "scope_not_found": "This scope wasn't found.",
    scopes.MODEL_TIMEOUT: "The model didn't answer in time. Try again, or shorten the description.",
    scopes.MODEL_RATE_LIMITED: "The model's route is over its rate limit. Try again in a minute.",
    scopes.MODEL_UNAVAILABLE: "The model can't be reached, or no model route is set for Genie One Eval.",
    scopes.BRIEF_CALL_FAILED: "The model call failed. Try again.",
    "proposal_timed_out": f"Proposing took longer than {int(DEADLINE_S // 60)} minutes, so it was stopped. Try again.",
}
REFUSAL_CODES = frozenset({"scope_not_resolved", "semantics_missing", "asset_outside_scope", "brief_invalid"})


@dataclass
class _Held:
    proposal_id: str
    scope_id: str
    caller: str
    brief: str
    started: float = field(default_factory=time.monotonic)
    ended: float | None = None
    plan: object | None = None
    failure: BriefFailure | None = None


_lock = threading.Lock()
_held: dict[str, _Held] = {}


def clear() -> None:
    """Forget every proposal (tests)."""
    with _lock:
        _held.clear()


def _failure(code: str, detail: str | None = None, *, asset: str | None = None, cell_id: str | None = None,
             rule: str | None = None) -> BriefFailure:
    return BriefFailure(code=code, detail=detail or WORDS[code], asset=asset, cell_id=cell_id, rule=rule)


def failure_of(exc: BaseException) -> BriefFailure:
    """``plan_from_brief``'s exception as a BriefFailure: its refusal with its code, fields and (api 1.213) the
    rule it broke, the model call's reason, or upstream_error naming the error's class only."""
    if isinstance(exc, scopes.ScopeNotFound):
        return _failure("scope_not_found")
    if isinstance(exc, scopes.ScopeRefused) and exc.code in REFUSAL_CODES:
        return _failure(exc.code, exc.detail, asset=exc.fields.get("asset"), cell_id=exc.fields.get("cell_id"),
                        rule=exc.rule if exc.rule in scopes.BRIEF_RULES else None)
    if isinstance(exc, scopes.BriefCallFailed):
        return _failure(exc.reason if exc.reason in WORDS else scopes.BRIEF_CALL_FAILED)
    return _failure("upstream_error", f"Reading the scope failed ({scopes.error_class(exc)}). Try again.")


def _purge(now: float) -> None:
    for key in [k for k, h in _held.items() if h.ended is not None and now - h.ended > KEEP_S]:
        del _held[key]
    ended = sorted((h.ended, k) for k, h in _held.items() if h.ended is not None)
    for _, key in ended[:max(0, len(_held) - MAX_HELD)]:
        del _held[key]


def _view(held: _Held, now: float) -> BriefProposal:
    if held.ended is None and now - held.started > DEADLINE_S:
        held.ended, held.failure = now, _failure("proposal_timed_out")
    status = "proposing" if held.ended is None else ("failed" if held.failure is not None else "proposed")
    return BriefProposal(proposal_id=held.proposal_id, scope_id=held.scope_id, brief=held.brief, status=status,
                         plan=held.plan if status == "proposed" else None, failure=held.failure)


def _run(held: _Held, settings) -> None:
    plan, failure = None, None
    try:
        plan = scopes.plan_from_brief(settings, held.scope_id, held.brief, held.caller)
    except Exception as exc:  # noqa: BLE001 - every failure is the proposal's, in a code; never its message
        failure = failure_of(exc)
        logger.warning("Genie One Eval: proposing a plan from a brief failed (%s)", failure.code)
    with _lock:
        if held.ended is None:  # a proposal that timed out keeps its timeout: a late answer is dropped
            held.ended, held.plan, held.failure = time.monotonic(), plan, failure


def start(settings, scope_id: str, brief: str, caller: str) -> BriefProposal:
    """A new proposal, proposing; the work runs on a daemon thread."""
    held = _Held(proposal_id=str(uuid.uuid4()), scope_id=scope_id, caller=caller, brief=brief)
    with _lock:
        _purge(time.monotonic())
        _held[held.proposal_id] = held
        view = _view(held, time.monotonic())
    threading.Thread(target=_run, args=(held, settings), name="g1e-brief", daemon=True).start()
    return view


def read(scope_id: str, proposal_id: str, caller: str) -> BriefProposal | None:
    """The proposal as it stands, or None: unknown (or lost to a restart), another scope's or another caller's."""
    with _lock:
        now = time.monotonic()
        _purge(now)
        held = _held.get(proposal_id)
        if held is None or held.scope_id != scope_id or held.caller != caller:
            return None
        return _view(held, now)
