"""Chat 3: the live ask as the caller, and the caller's verdict on it (api 1.90's CH1 to CH5).

- The ask is one question to Genie One as the user: the caller's own forwarded token, and nothing else. Without it the
  ask is refused (LiveAskUnauthorized) and the app's service principal is never asked for a credential (C2r).
- The run is the chat session's interactive run (uc 1.43: mode interactive, run_as user, asked_by the caller's Databricks
  user id). A question first asked as this user is marked on the run; a later run as the same user flags it.
- The answer streams as it lands (finish reads the response back if the stream broke or was left early: no cancel, no
  second POST). Each ask writes its observation and its trace (run and session tags) through the package's helpers.
- The verdict is an MLflow assessment with a human source on the answer's trace, one per person per answer (api 1.92).
  A live ask is the asker's only. A run's answer is open to the run's viewer rule (results.question_detail). Anyone else,
  and an unknown ref, is LiveAskNotFound before MLflow is called (genie_one_eval.tracing.verdict).

The routes are in backend/routers/genie_one_eval.py; the event frames, the keepalive and the disconnect handling are here.
"""

from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import os
import re
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from collections import OrderedDict
from typing import Any, AsyncIterator, Callable, Iterator

from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config

from backend.services import genie_one_eval_results as results
from backend.services.auth import get_databricks_host
from backend.services.genie_one_eval_settings import EvalSettings
from genie_one_eval import ask as ask_mod
from genie_one_eval.contracts import live as contract
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.run import ASKS_KEY
from genie_one_eval.targets.genie_one_api import ApiAskTarget, caller_token_provider
from genie_one_eval.tracing import verdict as verdict_mod
from genie_one_eval.tracing.build import TraceRun, end_time, failure_class, landed_trace, record_trace, trace_failed

log = logging.getLogger(__name__)

KEEPALIVE_SECONDS = 15.0
SCOPE = ASKS_KEY  # the experiment key of the chat's asks outside any benchmark (MX-1 G3; contracts.run RESERVED_KEYS)
_REF = re.compile(
    r"^([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}):"
    r"([A-Za-z0-9][A-Za-z0-9_.-]{0,127}):([1-9][0-9]{0,4})$")
_END = object()


class LiveAskUnauthorized(Exception):
    """No usable forwarded token: sign in again. Nothing is asked and nothing is written."""


class LiveAskNotFound(Exception):
    """An unknown ref, or one that isn't the caller's: 404 (the verdict is the asker's only)."""


class LiveAskNoTrace(Exception):
    """The ask has no trace yet (its trace wasn't built): the verdict has no trace to sit on. (the walk's C3):
    ``reason`` says which: ``pending``, the trace is still being written (the build after done, or a re-read that ran
    past its bound), or ``none``, the build ended with no trace."""

    def __init__(self, reason: str = "none"):
        super().__init__(reason)
        self.reason = reason


# (the walk's C3): how long a verdict waits on its trace's re-read before it answers 409. The person is never
# left waiting on the export; a later press finds the trace once it lands.
VERDICT_TRACE_WAIT_SECONDS = 5.0


VERDICT_STEP = "write the verdict assessment"  # the step a 502 names: MLflow's read of the trace, then its one write


class LiveAskUpstream(Exception):
    """MLflow couldn't write the verdict's assessment (or read the trace to decide). Nothing was recorded, so a retry is
    safe; the route answers 502 naming ``step`` and ``error_class`` (api 1.90). The MLflow error's text is never kept."""

    def __init__(self, step: str = VERDICT_STEP, error_class: str = "Exception"):
        super().__init__(f"{step} ({error_class})")
        self.step = step
        self.error_class = error_class


READ_VERDICT_STEP = "read the verdict assessments"  # the step a 502 names when the read-back's MLflow read fails


class LiveAskReadFailed(Exception):
    """The viewer check of a run's answer couldn't be read (the results reader failed). Nothing was recorded or read; the
    route answers 502 naming the error's class only (api 1.92). The reader's message is never kept."""

    def __init__(self, error_class: str = "Exception"):
        super().__init__(error_class)
        self.error_class = error_class


class LiveAskNoWarehouse(Exception):
    """No SQL warehouse is configured for the ask (the run's pin, as runs use it)."""


# --- the caller's credential and identity -----------------------------------------------------------------------------


def require_user_token(token: str | None) -> str:
    """The forwarded token, or LiveAskUnauthorized. Never a substitute: the app's identity is not an option here."""
    if not isinstance(token, str) or not token.strip():
        raise LiveAskUnauthorized()
    return token


def user_target(settings: EvalSettings, user_token: str, *, zone: str | None = None) -> ApiAskTarget:
    """The Genie One API target the caller's ask goes through, pinned to the run's warehouse (the same rule as runs,
    settings.warehouse_id) and the question set's zone (None: the draft has none, so the body omits it)."""
    if not settings.warehouse_id:
        raise LiveAskNoWarehouse()
    return ApiAskTarget(host=get_databricks_host(), token_provider=caller_token_provider(require_user_token(user_token)),
                        warehouse_id=settings.warehouse_id, user_timezone=zone)


def caller_client(user_token: str) -> WorkspaceClient:
    """A client as the caller, from the forwarded token alone (no ContextVar, no service principal)."""
    config = Config(host=get_databricks_host(), token=require_user_token(user_token), auth_type="pat",
                    client_id=None, client_secret=None, http_timeout_seconds=60)  # gitleaks:allow
    return WorkspaceClient(config=config)


def principal_id(user_token: str) -> str:
    """The caller's Databricks user id: the assessment's source id and the run's owner, never an email."""
    try:
        return str(caller_client(user_token).current_user.me().id)
    except LiveAskUnauthorized:
        raise
    except Exception:  # the SDK's own errors: the caller can't be named, so nothing is asked
        raise LiveAskUnauthorized() from None


# --- the events, the ref, the config, the contamination check --------------------------------------------------------


def observation_ref(obs: Observation) -> str:
    return f"{obs.run_id}:{obs.question_id}:{obs.repeat}"


def parse_ref(ref: str | None) -> tuple[str, str, int]:
    """(run_id, question_id, repeat) of an observation_ref, or LiveAskNotFound: nothing else names an observation."""
    match = _REF.match(ref or "")
    if not match:
        raise LiveAskNotFound()
    return match.group(1), match.group(2), int(match.group(3))


def final_event(obs: Observation) -> tuple[str, dict]:
    """The event that ends an ask: done for an answer (completed or incomplete), error in words otherwise. The answer
    itself streamed already; done carries the refs only."""
    ref = observation_ref(obs)
    if obs.status in ("completed", "incomplete"):
        return "done", {"observation_ref": ref, "trace_id": obs.trace_id, "status": obs.status,
                        "trace_status": obs.trace_status,
                        "conversation_id": obs.conversation_id}  # the stored conversation
    code = obs.error.code if obs.error is not None else "response_failed"
    return "error", {"observation_ref": ref, "code": code, "message": ask_mod.error_words(code)}


def _config(text: str | dict | None) -> dict | None:
    if isinstance(text, dict):
        return text
    if not isinstance(text, str):
        return None
    try:
        value = json.loads(text)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def contamination_for(question: str, earlier_rows: list[dict]) -> dict:
    """Whether the question was first asked as this user in an earlier run: ``possibly`` and the run that marked
    it. Keys only: the rows hold the question's key, never its text."""
    key = contract.question_key(question)
    found = contract.earlier_mark(key, ((row.get("run_id"), _config(row.get("config_json"))) for row in earlier_rows))
    return {"possibly": found is not None, "marked_run_id": found}


def run_config(*, asked_by: str, session_id: str | None, zone: str | None) -> dict:
    """The interactive run's config (uc 1.43): the mode, the user as the identity asking, the owner, the session and the
    zone pinned (``unset`` when the draft has none, as runs record it)."""
    return {"mode": contract.MODE_INTERACTIVE, "run_as": contract.RUN_AS_USER, "asked_by": asked_by,
            "session_id": session_id, "asked_as_user": [], "user_timezone": zone or "unset"}


EXPERIMENT_KEYS = "experiment_keys"  # mlflow_conventions experiment.key.ask_record: question_id -> the key it was asked under


def with_experiment_key(config: dict, question_id: str, key: str) -> dict:
    """The config with the question's experiment key recorded (a missing trace is re-read from that experiment)."""
    return {**config, EXPERIMENT_KEYS: {**(config.get(EXPERIMENT_KEYS) or {}), question_id: key}}


def with_mark(config: dict, key: str) -> dict:
    """The config with the question's key marked as first asked as this user (once)."""
    marks = contract.marks_of(config)
    return {**config, contract.MARKS_KEY: marks if key in marks else [*marks, key]}


def sse_frame(name: str, payload: dict) -> str:
    return f"event: {name}\ndata: {json.dumps(payload, default=str)}\n\n"


def new_question_id() -> str:
    return f"ask-{uuid.uuid4().hex[:12]}"


def session_question_set_ref(run_id: str, draft_id: str | None) -> str:
    """The question_set_ref of a chat session's run (uc 1.43): ``draft:<draft_id>`` when the session has a draft, else
    ``interactive:<run_id>``. Both are placeholders no figure reads: a session run is never in a list or a figure."""
    return f"draft:{draft_id}" if draft_id else f"interactive:{run_id}"


# --- the ask: the events, and the recovery on early close ------------------------------------------------------------


class AskDeps:
    """What one ask touches, each a callable a test fakes: the caller and the target, the run's reads and writes, the
    observation writer, the trace's run (None: no experiment, so no trace), and the clock."""

    def __init__(self, *, principal: str, target: ApiAskTarget, run_config_of, create_run, set_run_config, earlier_runs,
                 store, trace_run, now=lambda: datetime.now(timezone.utc), trace=None, owns_conversation=None,
                 title_of=None, experiment_key: str | None = None):
        # the experiment key the ask is asked under: its draft's (None: no draft, so chat.asks)
        self.experiment_key = experiment_key
        self.principal = principal
        self.target = target
        self.run_config_of = run_config_of
        self.create_run = create_run
        self.set_run_config = set_run_config
        self.earlier_runs = earlier_runs
        self.store = store
        self.trace_run = trace_run
        self.now = now
        # the trace step: (observation, question, run_id) -> observation with its trace. Written here, by the run's owner,
        # never by the package's ask; None means no trace (a test, or no experiment).
        self.trace = trace or (lambda obs, question, run_id: obs)
        # (request aa): whether a follow-up's Genie One conversation is one of the caller's own live asks'.
        # None refuses every follow-up: a conversation nobody vouched for is never continued.
        self.owns_conversation = owns_conversation or (lambda conversation_id: False)
        #: (kind, ref) -> a cited agent's or dashboard's title, the caller's own read; None
        # keeps each citation event's own label.
        self.title_of = title_of
        # (run_id, question_id, repeat) -> the store's own observation for the ask now, or None. The trace build
        # reads it before it writes a trace-less result over a row that holds a trace (see _trace).
        self.stored = None


def _record(deps: AskDeps, stream, question: Question, run_id: str):
    """The ask's end, the part done needs: the observation recorded (by the package's ask) and its question row.
    Returns (observation, when it was recorded)."""
    now = deps.now()
    obs = ask_mod.finish_live(stream, store=deps.store, now=now)
    # (the journey's find): the question row beside its observation, so GET /ask/{ref} (a reload) reads the
    # question back; the stream wrote none, and the answer came back with no question. Kind target: uc questions.kind
    # holds a set's kind only, and the session's interactive run is its own target set.
    deps.store.upsert_questions(run_id, "target", [question])
    return obs, now


def _trace(deps: AskDeps, obs, question: Question, run_id: str, now):
    """(the walk's C2): the trace, built after done, and its ID written back onto the observation when the
    trace changed it. A trace failure never fails the ask (record_trace logs it); a late trace is the verdict's re-read
   ."""
    traced = deps.trace(obs, question, run_id)
    # CH1 (chat turn 2's 422): a build that found no trace must not overwrite the row a verdict's re-read gave one. The
    # row is read now; a trace it holds stays, and the build's result is not written over it.
    if traced.trace_id is None and deps.stored is not None:
        held = deps.stored(obs.run_id, obs.question_id, obs.repeat)
        if held is not None and held.trace_id:
            return held
    # (W1 a): a build that recorded the store unreachable (a path reason) is written back too.
    if (traced.trace_id, traced.trace_status, traced.path_reasons) != (obs.trace_id, obs.trace_status, obs.path_reasons):
        deps.store.upsert_observation(traced, created_at=now)
    return traced


def _finish(deps: AskDeps, stream, question: Question, run_id: str):
    """The ask's whole end when nobody waits on done (the consumer went away): the observation, then its trace."""
    obs, now = _record(deps, stream, question, run_id)
    return _trace(deps, obs, question, run_id, now)


def ask_events(deps: AskDeps, *, question: str, run_id: str | None, question_id: str | None,
               conversation_id: str | None, session_id: str | None, zone: str | None = None,
               draft_id: str | None = None) -> Iterator[tuple[str, dict]]:
    """One live ask as ``(event, payload)`` pairs: started, the relay, then done or error. The run is the session's
    interactive run (created when ``run_id`` is None, with ``session_question_set_ref``); a run that isn't the caller's
    interactive run is LiveAskNotFound. If the consumer goes away mid-answer, the response is read back and the
    observation written: never cancelled."""
    if run_id is None:
        run_id = deps.create_run(run_config(asked_by=deps.principal, session_id=session_id, zone=zone), draft_id)
    config = deps.run_config_of(run_id)
    if not contract.is_interactive(config) or str(config.get("asked_by")) != str(deps.principal):
        raise LiveAskNotFound()
    question_id = question_id or new_question_id()
    observation_ref_text = f"{run_id}:{question_id}:1"
    contamination = contamination_for(question, deps.earlier_runs())
    yield "started", {"run_id": run_id, "observation_ref": observation_ref_text, "question_id": question_id,
                      "contamination": contamination,
                      "conversation_id": conversation_id}  # The conversation a follow-up continues, or None
    deps.set_run_config(run_id, with_experiment_key(with_mark(config, contract.question_key(question)), question_id,
                                                    deps.experiment_key or SCOPE))
    stream = ask_mod.live_ask(deps.target, question, identity=deps.principal, run_id=run_id, question_id=question_id,
                              repeat=1, conversation_id=conversation_id)
    question_row = Question(id=question_id, question=question)
    try:
        yield from titled_events(stream.events(), deps.title_of)
    except GeneratorExit:  # the consumer went away: the response is read back and recorded, never cancelled
        _finish(deps, stream, question_row, run_id)
        raise
    # (the walk's C2): done as soon as Genie One finished and the observation is written, so the card's
    # grading row shows at once; the trace is built after it, even if the consumer leaves at done.
    obs, now = _record(deps, stream, question_row, run_id)
    try:
        yield final_event(obs)
    finally:
        _trace(deps, obs, question_row, run_id, now)


def background_frames(events: Iterator[tuple[str, dict]]) -> Callable[[], AsyncIterator[str]]:
    """The SSE frames of ``events``, read on a thread the client can leave: the events keep being read to their end
    after a disconnect (the observation is written), and a quiet stretch gets a keepalive comment every 15 s."""

    async def frames() -> AsyncIterator[str]:
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue = asyncio.Queue()

        def produce() -> None:
            try:
                for item in events:
                    loop.call_soon_threadsafe(queue.put_nowait, item)
            except Exception as exc:  # the ask's own failure is an error event, but a crash must still end the stream
                loop.call_soon_threadsafe(queue.put_nowait, ("error", {"code": type(exc).__name__,
                                                                         "message": "Genie One didn't answer this question."}))
            finally:
                loop.call_soon_threadsafe(queue.put_nowait, _END)

        threading.Thread(target=produce, name="g1e-live-ask", daemon=True).start()
        while True:
            try:
                item = await asyncio.wait_for(queue.get(), timeout=KEEPALIVE_SECONDS)
            except asyncio.TimeoutError:
                yield ": keepalive\n\n"
                continue
            if item is _END:
                return
            name, payload = item
            yield sse_frame(name, payload)

    return frames


# --- the verdict: the asker's only ------------------------------------------------------------------------------------


def _record_default(**kw) -> dict:
    result = verdict_mod.record_verdict(**kw)
    return {"recorded": result.recorded, "trace_id": result.trace_id, "assessment_id": result.assessment_id}


def _current_default(**kw):
    return verdict_mod.current_verdict(**kw)


def _judged_observation(ref: str | None, *, principal: str | None, run_config_of, observation_of, can_view,
                        recover: Callable[[Observation], Observation] | None = None) -> Observation:
    """The one access rule for an answer, for the write and the read-back alike (api 1.92), then the observation it names.
    An answer with no trace is LiveAskNoTrace (a verdict needs the trace; the answer read doesn't)."""
    obs, config = _visible(ref, principal=principal, run_config_of=run_config_of, observation_of=observation_of,
                           can_view=can_view)
    # A live ask's answer with no trace is read again first (``recover``: trace_recoverer); one still with no
    # trace is LiveAskNoTrace.
    if obs.trace_id:
        return obs
    if TRACE_STORE_UNREACHABLE in (obs.path_reasons or []):
        # (W1 a): the ask's own build saw the export fail on the trace store, so the trace can't land: say so
        # at once, with no wait and no re-read (B25's bounds stay for every other case).
        log.warning("verdict trace store unreachable (recorded at the ask): run %s question %s repeat %s", obs.run_id,
                    obs.question_id, obs.repeat)
        raise LiveAskNoTrace("store_unreachable")
    if recover is None or not contract.is_interactive(config):
        log.info("verdict found no trace: run %s question %s repeat %s (no re-read)", obs.run_id, obs.question_id,
                 obs.repeat)
        raise LiveAskNoTrace("none")
    try:
        recovered = _bounded(recover, obs)  # The re-read, bounded, so the verdict never hangs
    except TraceStoreUnreachable:
        log.warning("verdict trace store unreachable: run %s question %s repeat %s", obs.run_id, obs.question_id,
                    obs.repeat)
        raise LiveAskNoTrace("store_unreachable") from None
    if recovered is None:
        log.warning("verdict trace wait timed out: run %s question %s repeat %s after %ss", obs.run_id, obs.question_id,
                    obs.repeat, VERDICT_TRACE_WAIT_SECONDS)
        raise LiveAskNoTrace("pending")
    if recovered.trace_id:
        log.info("verdict trace re-read in time: run %s question %s repeat %s", obs.run_id, obs.question_id, obs.repeat)
        return recovered
    reason = "pending" if obs.trace_status is None else "none"  # None: the build after done hasn't finished
    log.info("verdict found no trace: run %s question %s repeat %s (%s)", obs.run_id, obs.question_id, obs.repeat, reason)
    raise LiveAskNoTrace(reason)


def _bounded(call: Callable[[Observation], Observation], obs: Observation) -> Observation | None:
    """``call(obs)``, waited on at most VERDICT_TRACE_WAIT_SECONDS; None when it ran past that (it finishes, or not, on
    its own: a late re-read still writes the trace back for the next press)."""
    try:
        return _within_bound(lambda: call(obs))
    except _PastBound:
        return None


class _PastBound(Exception):
    """A bounded call ran past VERDICT_TRACE_WAIT_SECONDS."""


class _Stopped(Exception):
    """A bounded call's ``stop`` said so before it ended (a refused connection seen while it ran)."""


_STOP_POLL_SECONDS = 0.1


def _within_bound(call: Callable[[], Any], seconds: float | None = None, *,
                  stop: Callable[[], bool] | None = None) -> Any:
    """(the dev root cause): one of the app's trace reads or writes in a request, on a daemon thread, waited on
    at most VERDICT_TRACE_WAIT_SECONDS. MLflow's own storage calls retry for about a minute on a refused connection, and
    no MLflow setting bounds them, so the request never waits on that: past the bound is _PastBound, and the call
    finishes, or not, on its own. Its own failure is raised here, in the caller's thread. with ``stop``, the
    wait also ends, as _Stopped, as soon as ``stop()`` is true (polled every _STOP_POLL_SECONDS)."""
    done: list[Any] = []
    failed: list[BaseException] = []

    def run() -> None:
        try:
            done.append(call())
        except BaseException as exc:  # noqa: BLE001 - handed back to the caller's thread
            failed.append(exc)

    context = contextvars.copy_context()  # the request's ContextVars (the caller's OBO token) go with the call
    worker = threading.Thread(target=lambda: context.run(run), name="g1e-verdict-trace", daemon=True)
    worker.start()
    bound = VERDICT_TRACE_WAIT_SECONDS if seconds is None else seconds  # The setup probe's own bound
    if stop is None:
        worker.join(bound)
    else:
        deadline = time.monotonic() + bound
        while worker.is_alive() and (left := deadline - time.monotonic()) > 0:
            worker.join(min(_STOP_POLL_SECONDS, left))
            if worker.is_alive() and stop():
                raise _Stopped()
    if failed:
        raise failed[0]
    if not done:
        raise _PastBound()
    return done[0]


def _visible_observation(ref: str | None, *, principal: str | None, run_config_of, observation_of, can_view) -> Observation:
    """The access rule alone (GET /ask/{ref}'s and the verdict's): the asker of an interactive ask, or the run's viewer rule
    for a run's answer. Every refusal is LiveAskNotFound, before the observation is read."""
    return _visible(ref, principal=principal, run_config_of=run_config_of, observation_of=observation_of,
                    can_view=can_view)[0]


def _visible(ref: str | None, *, principal: str | None, run_config_of, observation_of, can_view) -> tuple[Observation, dict]:
    """_visible_observation's rule, with the run's config it read (one read, for _judged_observation's recover).

    - A live ask, and an interactive run's answers: the asker only (the run's asked_by is the caller's id).
    - A run's answer (a non-interactive run): ``can_view(run_id, question_id)``, the run's viewer rule. None: refused.
    Every refusal is LiveAskNotFound, before anything is read from MLflow or written."""
    run_id, question_id, repeat = parse_ref(ref)
    if not principal:
        raise LiveAskNotFound()
    config = run_config_of(run_id)
    if config is None:
        raise LiveAskNotFound()
    if contract.is_interactive(config):
        if str(config.get("asked_by")) != str(principal):
            raise LiveAskNotFound()
    elif can_view is None or not can_view(run_id, question_id):
        raise LiveAskNotFound()
    obs = observation_of(run_id, question_id, repeat)
    if obs is None:
        raise LiveAskNotFound()
    return obs, config


# (the dev root cause): the app's own MLflow requests in a request, bounded in code, never by app.yaml. MLflow
# reads these at each call; setdefault, so a deploy that sets one keeps its own. They bound MLflow's REST calls; its
# storage-host calls take no setting, so a request also bounds them by time (_within_bound).
MLFLOW_REQUEST_BOUNDS = {"MLFLOW_HTTP_REQUEST_MAX_RETRIES": "1", "MLFLOW_HTTP_REQUEST_TIMEOUT": "5",
                         "MLFLOW_HTTP_REQUEST_BACKOFF_FACTOR": "1"}


def bound_mlflow_requests() -> None:
    for name, value in MLFLOW_REQUEST_BOUNDS.items():
        os.environ.setdefault(name, value)


_EXPORTER_LOGGER = "mlflow.tracing.export.mlflow_v3"
_URL = re.compile(r"https?://\S+")
UNREACHABLE_EXPORT_LINE = "trace export failed: the workspace's storage host is unreachable from the app"


class _ExportWatch(logging.Filter):
    """MLflow's own trace-export failure line, watched. The first one in the process that is the storage
    host's connection logs our one line naming the host class; and MLflow's line has its URLs taken out, so a presigned
    URL (its query string a credential) never reaches the app's log."""

    told = False
    # (the walk's W1 a): every such failure counted, so a trace build (or the setup row's probe) can tell
    # that an export failed on the store while it ran.
    unreachable = 0
    _count_lock = threading.Lock()

    def filter(self, record: logging.LogRecord) -> bool:
        text = record.getMessage()
        if text.startswith("Failed to send trace"):
            if any(word in text.lower() for word in _UNREACHABLE_WORDS):
                with _ExportWatch._count_lock:
                    _ExportWatch.unreachable += 1
                if not _ExportWatch.told:
                    _ExportWatch.told = True
                    log.warning(UNREACHABLE_EXPORT_LINE)
            record.msg, record.args = _URL.sub("<url withheld>", text), ()
        return True


_WATCH = _ExportWatch()


_POOL_LOGGER = "urllib3.connectionpool"
_QUERY = re.compile(r"\?\S*")


class _RefusalWatch(logging.Filter):
    """(api 1.136 app_sp.trace_store.write): urllib3's retry line for a refused or unreachable
    connection, counted, so the setup probe says missing at once rather than after MLflow's minute of retries. The
    line's query strings are withheld (a presigned URL's is a credential); its text is read for the class only."""

    refusals = 0
    _count_lock = threading.Lock()

    def filter(self, record: logging.LogRecord) -> bool:
        text = record.getMessage()
        lowered = text.lower()
        if any(word in lowered for word in ("newconnectionerror", "connection refused", "errno 111")):
            with _RefusalWatch._count_lock:
                _RefusalWatch.refusals += 1
        if "?" in text:
            record.msg, record.args = _QUERY.sub("?<withheld>", _URL.sub("<url withheld>", text)), ()
        return True


_REFUSALS = _RefusalWatch()


def watch_trace_export() -> None:
    """Watch MLflow's exporter's log, and urllib3's retry lines, once per process."""
    exporter = logging.getLogger(_EXPORTER_LOGGER)
    if _WATCH not in exporter.filters:
        exporter.addFilter(_WATCH)
    pool = logging.getLogger(_POOL_LOGGER)
    if _REFUSALS not in pool.filters:
        pool.filters.insert(0, _REFUSALS)  # before any filter that withholds the line, so its class is still read


def refused_connections() -> int:
    """How many refused-connection retry lines urllib3 logged in this process (the refusal watch's count)."""
    return _RefusalWatch.refusals


def reset_export_watch_for_tests() -> None:
    _ExportWatch.told = False


def unreachable_exports() -> int:
    """How many of MLflow's trace exports in this process failed on the storage host's connection (the watch's count)."""
    return _ExportWatch.unreachable


# observation 1.26: the path reason a live ask's failed trace build records when the
# trace's export failed on the trace store's connection. Its data never landed, so a verdict says so at once.
TRACE_STORE_UNREACHABLE = "trace_store_unreachable"


def store_unreachable_marked(obs: Observation) -> Observation:
    """``obs`` with TRACE_STORE_UNREACHABLE among its path reasons (appended once; path_reasons is append only)."""
    reasons = list(obs.path_reasons or [])
    if TRACE_STORE_UNREACHABLE in reasons:
        return obs
    return obs.model_copy(update={"path_reasons": [*reasons, TRACE_STORE_UNREACHABLE]})


def trace_noting_store(build: Callable[[], Observation]) -> Observation:
    """(W1 a): ``build``, the live ask's trace build (record_trace, which never raises). A build that ended
    with no trace while MLflow's export failed on the storage host's connection (the export watch counted one during
    it) is marked TRACE_STORE_UNREACHABLE, so the verdict needn't wait on a trace that can't land. The store is the
    app's, so another ask's export failing in the same seconds says the same of this one."""
    seen = unreachable_exports()
    traced = build()
    if traced.trace_id or traced.trace_status != "failed" or unreachable_exports() <= seen:
        return traced
    log.warning("live ask trace not saved: run %s question %s repeat %s: %s", traced.run_id, traced.question_id,
                traced.repeat, TRACE_STORE_UNREACHABLE)
    return store_unreachable_marked(traced)


def _app_mlflow(settings: EvalSettings | None = None) -> None:
    """The app's own MLflow use, set up at its first live ask or verdict: the request bounds, and the export watch.
    1.136: with the settings, the app's traces are bound to its control schema (the
    experiments the app creates from then on), read through its SQL warehouse."""
    bound_mlflow_requests()
    watch_trace_export()
    if settings is not None:
        app_traces(settings)


def app_traces(settings: EvalSettings) -> None:
    """The control schema every experiment the app creates is bound to, and MLflow's tracing warehouse (the app's)."""
    from genie_one_eval.tracing.experiment import bind_traces_to

    bind_traces_to(settings.catalog, settings.schema, settings.warehouse_id)


def chat_experiment(experiment_folder: str, key: str = SCOPE) -> str:
    """The experiment of a Chat ask's key (ensure_experiment; default chat.asks), made the app's trace destination once
    per process when it is bound to the control schema (use_for_traces): MLflow keeps one destination per process, from
    the active experiment."""
    from genie_one_eval.tracing import experiment

    experiment_id = experiment.ensure_experiment(experiment_folder, key)
    experiment.use_for_traces(experiment_id)
    return experiment_id


class TraceStoreUnreachable(Exception):
    """(the dev root cause): MLflow's trace store (the workspace's storage host, where a trace's data is
    written and read) refused or dropped the app's connection."""


_UNREACHABLE_WORDS = ("connection refused", "errno 111", "newconnectionerror", "max retries exceeded",
                      "failed to establish a new connection", "name or service not known", "connecttimeout")


def store_unreachable(exc: BaseException) -> bool:
    """Whether a failure is the trace store's connection, not a refusal: a ConnectionError or an OSError anywhere in its
    chain, or a wrapper (MLflow's) whose text names a refused or dropped connection. Its text is read for the class only,
    never kept or logged."""
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, (ConnectionError, TimeoutError)) or type(current) is OSError:
            return True
        if any(word in str(current).lower() for word in _UNREACHABLE_WORDS):
            return True
        current = current.__cause__ or current.__context__
    return False


def recover_trace(obs: Observation, *, experiment_id: str | None, store) -> Observation:
    """(cause 2): a live ask's answer whose trace read-back ran out inside the stream, read again now, through
    the build's own read (tracing/build.landed_trace). Found: the observation with its trace, written back to the store
    as the ask's end writes it. Not found, or no end time (no trace can exist), or no experiment: unchanged. An MLflow
    failure leaves the answer as it was, so the caller's 409 stands; one that is the trace store's connection
    raises TraceStoreUnreachable, so that 409 says why."""
    if obs.trace_id or not experiment_id or end_time(obs) is None:
        return obs
    run = TraceRun(run_id=obs.run_id, scope=SCOPE, set_kind="interactive", experiment_id=experiment_id, model_id=None)
    try:
        trace_id = landed_trace(obs, run)
    except Exception as exc:  # noqa: BLE001 - the class only; the answer stands with no trace
        log.warning("trace re-read failed: run %s question %s repeat %s: %s", obs.run_id, obs.question_id, obs.repeat,
                    failure_class(exc))
        if store_unreachable(exc):  # The verdict says why, fast (the dev root cause)
            raise TraceStoreUnreachable() from None
        return obs
    if trace_id is None:
        log.warning("trace re-read found none: run %s question %s repeat %s", obs.run_id, obs.question_id, obs.repeat)
        return obs
    log.info("trace re-read found: run %s question %s repeat %s trace %s", obs.run_id, obs.question_id, obs.repeat,
             trace_id)
    traced = obs.model_copy(update={"trace_id": trace_id, "trace_status": "ok"})
    try:
        store.upsert_observation(traced, created_at=end_time(obs))
    except Exception as exc:  # noqa: BLE001 - the trace is found; the next read finds it again
        log.warning("trace re-read not stored: run %s question %s repeat %s: %s", obs.run_id, obs.question_id,
                    obs.repeat, type(exc).__name__)
    return traced


def _asked_under(settings: EvalSettings, obs: Observation) -> str:
    """The experiment key the observation's question was asked under (its run's record, EXPERIMENT_KEYS); chat.asks when
    none is recorded (a run from before the record)."""
    from backend.services import genie_one_eval_store as store

    try:
        config = _config(store.run_config(settings, obs.run_id)) or {}
    except Exception as exc:  # noqa: BLE001 - the class only; the re-read falls back to chat.asks, its own failure logged
        log.warning("trace re-read: the run's asked experiment wasn't read (%s)", type(exc).__name__)
        return SCOPE
    return (config.get(EXPERIMENT_KEYS) or {}).get(obs.question_id) or SCOPE


def trace_recoverer(settings: EvalSettings, *, store=None) -> Callable[[Observation], Observation]:
    """recover_trace with the chat experiment (the live ask's own, trace_run's) and the app's store (the engine's
    Store over the app's executor, as production_deps writes). No experiment folder: no trace, nothing read."""
    from genie_one_eval.tracing.experiment import ensure_experiment

    _app_mlflow(settings)
    if store is None:
        from backend.services.genie_one_eval_schema import AppExecutor
        from genie_one_eval.store import Store

        store = Store(AppExecutor(settings), settings.catalog or "", settings.schema or "")

    def recover(obs: Observation) -> Observation:
        if not settings.experiment_folder:
            return obs
        try:
            experiment_id = ensure_experiment(settings.experiment_folder, _asked_under(settings, obs))
        except Exception as exc:  # noqa: BLE001 - the class only; the answer stands with no trace
            log.warning("trace re-read failed: run %s question %s repeat %s: %s", obs.run_id, obs.question_id,
                        obs.repeat, failure_class(exc))
            return obs
        return recover_trace(obs, experiment_id=experiment_id, store=store)

    return recover


TRACE_STORE_PROBE_SECONDS = 20.0  # api 1.134 app_sp.trace_store.write: at most 20 s
_PROBE_SPAN = "setup probe"


def _probe_trace(experiment_folder: str) -> bool:
    """One probe trace, by the live ask's own path: the chat experiment (chat_experiment, as trace_run finds it: bound
    to the engine schema's trace tables and the app's trace destination), one span written through MLflow's
    tracing as the app, flushed, and read back by its ID with its span. True when it was read back. Its own failure
    raises. never deleted, so the probe writes and reads only (a Unity Catalog trace can't be deleted
    one at a time; one probe trace per check stays)."""
    import mlflow

    experiment_id = chat_experiment(experiment_folder)
    span = mlflow.start_span_no_context(name=_PROBE_SPAN, inputs={"probe": "trace store"}, experiment_id=experiment_id)
    span.end(outputs={"written": True})
    trace_id = span.trace_id
    mlflow.flush_trace_async_logging()
    trace = mlflow.get_trace(trace_id, silent=True)
    return trace is not None and len(trace.data.spans) == 1


def trace_store_check(experiment_folder: str | None, *, probe: Callable[[str], bool] | None = None,
                      settings: EvalSettings | None = None) -> tuple[str, str | None]:
    """(the walk's W1 c; api 1.134 app_sp.trace_store.write): whether an answer's trace can be saved, by one
    real probe trace (_probe_trace), bounded at TRACE_STORE_PROBE_SECONDS. (ok, None) when it was read back; (missing,
    trace_store_unreachable) when its failure is the store's connection, or MLflow's export failed on that connection
    while it ran; (unknown, None) on anything else: past the bound with no such failure, another error, no trace read
    back, or no experiment folder. Never raises. with ``settings``, the app's experiments are bound
    to its engine schema first (_app_mlflow); and a refused connection on any request while the probe runs (urllib3's
    retry line) is missing at once, never after MLflow's minute of retries."""
    if not experiment_folder:
        return "unknown", None
    _app_mlflow(settings)
    write = probe or _probe_trace
    seen, refused = unreachable_exports(), refused_connections()
    try:
        found = _within_bound(lambda: write(experiment_folder), TRACE_STORE_PROBE_SECONDS,
                              stop=lambda: refused_connections() > refused or unreachable_exports() > seen)
    except _Stopped:
        log.warning("trace store probe: %s", TRACE_STORE_UNREACHABLE)
        return "missing", TRACE_STORE_UNREACHABLE
    except _PastBound:
        found = None
    except Exception as exc:  # noqa: BLE001 - the class only, never the message
        if store_unreachable(exc) or unreachable_exports() > seen:
            log.warning("trace store probe: %s", TRACE_STORE_UNREACHABLE)
            return "missing", TRACE_STORE_UNREACHABLE
        log.info("trace store probe couldn't decide: %s", failure_class(exc))
        return "unknown", None
    if found:
        return "ok", None
    if unreachable_exports() > seen:
        log.warning("trace store probe: %s", TRACE_STORE_UNREACHABLE)
        return "missing", TRACE_STORE_UNREACHABLE
    log.info("trace store probe couldn't decide: %s", "past its bound" if found is None else "not read back")
    return "unknown", None


def record_verdict(ref: str | None, *, principal: str | None, verdict: str, note: str | None, run_config_of,
                   observation_of, record: Callable[..., dict] | None = None,
                   can_view: Callable[[str, str], bool] | None = None,
                   recover: Callable[[Observation], Observation] | None = None) -> dict:
    """Record the caller's verdict on the answer ``ref`` names (a live ask or a run's answer; see _judged_observation).
    The same verdict again writes nothing (``recorded`` False). A changed verdict overrides the caller's own earlier one.
    A live ask's answer whose trace hadn't landed inside the stream is read again first (``recover``)."""
    obs = _judged_observation(ref, principal=principal, run_config_of=run_config_of, observation_of=observation_of,
                              can_view=can_view, recover=recover)
    write = record or _record_default
    try:  # The write is bounded too; past the bound is a fast 502 naming TimeoutError
        written = _within_bound(lambda: write(trace_id=obs.trace_id, verdict=verdict, source_id=str(principal), note=note))
    except ValueError:  # a refused verdict or source id: the caller's mistake, not MLflow's
        raise
    except _PastBound:
        log.warning("verdict write timed out: run %s question %s repeat %s after %ss", obs.run_id, obs.question_id,
                    obs.repeat, VERDICT_TRACE_WAIT_SECONDS)
        raise LiveAskUpstream(VERDICT_STEP, "TimeoutError") from None
    except Exception as exc:  # MLflow or its transport: nothing was recorded; only the step and the class leave here
        raise LiveAskUpstream(VERDICT_STEP, type(exc).__name__) from None
    forget_verdict(obs.trace_id, str(principal))  # The list reads this answer's verdict afresh
    return {"ref": ref, "verdict": verdict, "recorded": bool(written["recorded"]), "trace_id": written["trace_id"],
            "assessment_id": written.get("assessment_id")}


def read_verdict(ref: str | None, *, principal: str | None, run_config_of, observation_of,
                 current: Callable[..., Any] | None = None,
                 can_view: Callable[[str, str], bool] | None = None,
                 recover: Callable[[Observation], Observation] | None = None) -> dict:
    """The caller's own current verdict on the answer ``ref`` names: verdict None when they have recorded none. The same
access rule as the write (_judged_observation); nothing is written. CH1: ``recover`` is the write's trace re-read, so
    an answer whose trace the verdict found is read back with it (the note check reads the verdict this way)."""
    obs = _judged_observation(ref, principal=principal, run_config_of=run_config_of, observation_of=observation_of,
                              can_view=can_view, recover=recover)
    read = current or _current_default
    try:  # Bounded, as the write is
        state = _within_bound(lambda: read(trace_id=obs.trace_id, source_id=str(principal)))
    except ValueError:
        raise
    except _PastBound:
        raise LiveAskUpstream(READ_VERDICT_STEP, "TimeoutError") from None
    except Exception as exc:
        raise LiveAskUpstream(READ_VERDICT_STEP, type(exc).__name__) from None
    return {"ref": ref, "verdict": state.verdict, "assessment_id": state.assessment_id, "trace_id": obs.trace_id}


class LiveAskNotRight(Exception):
    """accept_answer: the caller's own current verdict on the answer isn't Right, so nothing is kept."""


def accepted_answer(ref: str | None, *, principal: str | None, run_config_of, observation_of,
                    current: Callable[..., Any] | None = None,
                    can_view: Callable[[str, str], bool] | None = None) -> dict:
    """The answer a Right verdict keeps: the verdict route's own access rule (_judged_observation), then the
    caller's own current verdict, which must be right. Returns the stored observation's final answer and citations
    (each kind, ref and label; the label names a kept source), the
    verdict's trace and assessment IDs, and the caller's Databricks user id as graded_by. Nothing is written."""
    obs = _judged_observation(ref, principal=principal, run_config_of=run_config_of, observation_of=observation_of,
                              can_view=can_view)
    try:
        state = (current or _current_default)(trace_id=obs.trace_id, source_id=str(principal))
    except ValueError:
        raise
    except Exception as exc:
        raise LiveAskUpstream(READ_VERDICT_STEP, type(exc).__name__) from None
    if state.verdict != "right" or not obs.final_answer:
        raise LiveAskNotRight()
    return {"final_answer": obs.final_answer, "citations": [(c.kind, c.ref, c.label) for c in obs.citations],
            "tool_calls": observed_tools(obs),
            "trace_id": obs.trace_id, "assessment_id": state.assessment_id, "graded_by": str(principal)}


class LiveAskNotConversation(Exception):
    """The answer isn't a held live conversation's turn (a run's answer, asked by no person)."""


def conversation_turn(ref: str | None, *, principal: str | None, run_config_of, observation_of, question_of,
                      current: Callable[..., Any] | None = None,
                      can_view: Callable[[str, str], bool] | None = None) -> dict:
    """One turn of a held live conversation, as add_conversation reads it: accept_answer's
    access rule (the asker only; anyone else is LiveAskNotFound before MLflow is read), then the turn's asked text, its
    Genie One conversation and role, and the caller's own current verdict. A Right verdict carries the answer as
    accepted_answer returns it; with no trace, no verdict can exist, so the turn is ungraded. Nothing is written."""
    obs, config = _visible(ref, principal=principal, run_config_of=run_config_of, observation_of=observation_of,
                           can_view=can_view)
    if not contract.is_interactive(config):
        raise LiveAskNotConversation()
    verdict, answer = None, None
    if obs.trace_id:
        try:
            state = (current or _current_default)(trace_id=obs.trace_id, source_id=str(principal))
        except ValueError:
            raise
        except Exception as exc:
            raise LiveAskUpstream(READ_VERDICT_STEP, type(exc).__name__) from None
        verdict = state.verdict
        if verdict == "right" and obs.final_answer:
            answer = {"final_answer": obs.final_answer, "citations": [(c.kind, c.ref, c.label) for c in obs.citations],
                      "tool_calls": observed_tools(obs), "trace_id": obs.trace_id,
                      "assessment_id": state.assessment_id, "graded_by": str(principal)}
    return {"ref": ref, "run_id": obs.run_id, "question": question_of(obs.run_id, obs.question_id),
            "conversation_id": obs.conversation_id, "run_as": obs.run_as, "persona": obs.persona,
            "verdict": verdict, "answer": answer}


def conversation_turn_for_caller(settings: EvalSettings, user_token: str, ref: str, *, viewer=None) -> dict:
    """conversation_turn as the caller: their identity, accept_answer's access rule, their own verdict."""
    return conversation_turn(ref, principal=principal_id(user_token), run_config_of=_run_config_reader(settings),
                             observation_of=_observation_reader(settings), question_of=_question_reader(settings),
                             can_view=_run_answer_viewer(settings, viewer))


def observed_tools(obs: Observation) -> list[dict] | None:
    """The tools the answer called, only when the gateway join observed them all; None otherwise."""
    from genie_one_eval.tracing.build import tool_calls_state

    return ([{"service": c.service, "tool": c.tool} for c in obs.genie_one_tool_calls or []]
            if tool_calls_state(obs) == "observed" else None)


def read_answer(ref: str | None, *, principal: str | None, run_config_of, observation_of, question_of,
                can_view: Callable[[str, str], bool] | None = None) -> dict:
    """GET /ask/{ref} (api 1.122): the answer the stored observation holds, for its asker under the verdict
    route's access rule (_visible_observation). No trace is needed to read it. ``question_of(run_id, question_id)`` is the
    question's text, or None. Nothing is written. An error answer says its error in words, never the message."""
    obs = _visible_observation(ref, principal=principal, run_config_of=run_config_of, observation_of=observation_of,
                               can_view=can_view)
    from genie_one_eval.rules.citations import names_a_source

    error = ask_mod.error_words(obs.error.code) if obs.error is not None and obs.error.code else None
    return {"ref": ref, "run_id": obs.run_id, "question_id": obs.question_id,
            "question": question_of(obs.run_id, obs.question_id),
            "status": obs.status, "answer": obs.final_answer,
            "citations": [{"kind": c.kind, "ref": c.ref, "label": c.label, "url": c.url,
                           "names_a_source": names_a_source(c.kind)} for c in obs.citations],
            "tool_calls": observed_tools(obs), "error": error,
            "conversation_id": obs.conversation_id}  # a card read back on reload can go on


def read_answer_for_caller(settings: EvalSettings, user_token: str, ref: str, *, viewer=None) -> dict:
    """The read's work as the caller: their identity, the access rule, then the stored answer. A store read that fails is
    LiveAskReadFailed with the error's class only: nothing was changed, and the message never leaves."""
    try:
        return read_answer(ref, principal=principal_id(user_token), run_config_of=_run_config_reader(settings),
                           observation_of=_observation_reader(settings),
                           question_of=_question_reader(settings), can_view=_run_answer_viewer(settings, viewer))
    except (LiveAskNotFound, LiveAskUnauthorized, LiveAskReadFailed):
        raise
    except Exception as exc:  # the store's own error: the class names it, never the message. a stored row
        # that doesn't parse (JSON's and pydantic's errors are ValueErrors) is one too; a GET takes no value to refuse
        raise LiveAskReadFailed(type(exc).__name__) from None


def _question_reader(settings: EvalSettings):
    from backend.services import genie_one_eval_store as store

    def question_of(run_id: str, question_id: str) -> str | None:
        row = store.question(settings, run_id, question_id)
        return row.get("question") if row else None

    return question_of


def accepted_answer_for_caller(settings: EvalSettings, user_token: str, ref: str, *, viewer=None) -> dict:
    """accept_answer's read as the caller: their identity, the verdict route's access rule, their own Right verdict."""
    return accepted_answer(ref, principal=principal_id(user_token), run_config_of=_run_config_reader(settings),
                           observation_of=_observation_reader(settings), can_view=_run_answer_viewer(settings, viewer))


VERDICT_READS = 8  # the run list's MLflow reads at once: one trace read per answer, never one request per row
# (the pre-walk review's 2.15): the run list's verdict reads, per (trace, person), kept a short while in a
# bounded cache, so opening one question after another reads each answer once; record_verdict forgets an answer's entry
# as it writes, so a verdict just given is never read stale. Only the list reads through it; the read-back never does.
VERDICT_CACHE_MAX = 4096
VERDICT_CACHE_TTL_S = 120.0
_verdict_cache: "OrderedDict[tuple[str, str], tuple[float, Any]]" = OrderedDict()
_verdict_cache_lock = threading.Lock()


def clear_verdict_cache() -> None:
    with _verdict_cache_lock:
        _verdict_cache.clear()


def forget_verdict(trace_id: str, principal: str) -> None:
    with _verdict_cache_lock:
        _verdict_cache.pop((trace_id, str(principal)), None)


def _cached_current(*, trace_id: str, source_id: str):
    key = (trace_id, source_id)
    now = time.monotonic()
    with _verdict_cache_lock:
        hit = _verdict_cache.get(key)
        if hit is not None and now - hit[0] < VERDICT_CACHE_TTL_S:
            _verdict_cache.move_to_end(key)
            return hit[1]
    state = _current_default(trace_id=trace_id, source_id=source_id)
    with _verdict_cache_lock:
        _verdict_cache[key] = (time.monotonic(), state)
        _verdict_cache.move_to_end(key)
        while len(_verdict_cache) > VERDICT_CACHE_MAX:
            _verdict_cache.popitem(last=False)
    return state


def read_run_verdicts(run_id: str, *, principal: str | None, run_config_of, run_answers, can_view_run,
                      current: Callable[..., Any] | None = None) -> dict:
    """api 1.98: the caller's own current verdict on each of the run's traced answers, in one call.

    The access rule is _judged_observation's, once for the run: an interactive run is the asker's only; any other run
    takes ``can_view_run(run_id)``, the run's viewer rule. A refusal is LiveAskNotFound before MLflow is read. Each
    verdict is read as read_verdict reads it (the caller's own; another person's never); an answer with no trace is
    left out. ``run_answers(run_id)`` gives (question_id, repeat, trace_id) in question then repeat order."""
    if not principal:
        raise LiveAskNotFound()
    config = run_config_of(run_id)
    if config is None:
        raise LiveAskNotFound()
    if contract.is_interactive(config):
        if str(config.get("asked_by")) != str(principal):
            raise LiveAskNotFound()
    elif can_view_run is None or not can_view_run(run_id):
        raise LiveAskNotFound()
    traced = [(q, int(r), t) for q, r, t in run_answers(run_id) if t]
    read = current or _cached_current  # The production reader, cached

    def one(answer: tuple[str, int, str]) -> dict:
        question_id, repeat, trace_id = answer
        state = read(trace_id=trace_id, source_id=str(principal))
        return {"ref": f"{run_id}:{question_id}:{repeat}", "verdict": state.verdict}

    try:
        if len(traced) <= 1:
            verdicts = [one(a) for a in traced]
        else:
            with ThreadPoolExecutor(max_workers=min(VERDICT_READS, len(traced))) as pool:
                verdicts = list(pool.map(one, traced))  # map keeps the answers' order
    except ValueError:
        raise
    except Exception as exc:  # MLflow or its transport: only the step and the class leave here
        raise LiveAskUpstream(READ_VERDICT_STEP, type(exc).__name__) from None
    return {"run_id": run_id, "verdicts": verdicts}


# --- production wiring (the app's store; the caller's credential) ----------------------------------------------------


def production_deps(settings: EvalSettings, user_token: str, *, caller: str | None, session_id: str | None,
                    zone: str | None = None, experiment_key: str | None = None) -> AskDeps:
    """The ask's dependencies with the app's store and the caller's target. Writes the run row through the app's own
    store path, as every app write does; the ask itself is the caller's."""
    from backend.services import genie_one_eval_store as store

    _app_mlflow(settings)
    from backend.services.genie_one_eval_schema import AppExecutor
    from genie_one_eval.store import Store

    principal = principal_id(user_token)
    # The engine's Store over the app's executor: StoreWriter is its writing mixin and has no constructor.
    writer = Store(AppExecutor(settings), settings.catalog or "", settings.schema or "")

    def create_run(config: dict, draft_id: str | None) -> str:
        store.ensure_runs_table(settings)
        run_id = str(uuid.uuid4())
        # A Chat run is asked as the signed-in person, so its kind is ``person``; the person's principal
        # and name ride in config_json (eval_principal, eval_principal_name), never in the kind column.
        record = {**config, "eval_principal": principal, "eval_principal_name": caller or principal}
        store.insert_run(settings, {
            "run_id": run_id, "question_set_ref": session_question_set_ref(run_id, draft_id), "status": "running",
            "triggered_by": caller or principal, "eval_identity": "person", "repeats": 1,
            "config_json": json.dumps(record), "started_at": datetime.now(timezone.utc)})
        return run_id

    def run_config_of(run_id: str) -> dict | None:
        return _config(store.run_config(settings, run_id))

    def trace_run(run_id: str) -> TraceRun | None:
        if not settings.experiment_folder:
            return None
        # Bound, and the app's trace destination; the draft's key (chat.asks with no draft)
        experiment_id = chat_experiment(settings.experiment_folder, experiment_key or SCOPE)
        return TraceRun(run_id=run_id, scope=SCOPE, set_kind="interactive", experiment_id=experiment_id,
                        model_id=None, user=principal, session=session_id)

    def trace_obs(obs, question, run_id: str):
        """The live ask's trace, written here (the run's owner), never by the package's ask (BUILD_CALLERS). :
        a refused experiment lookup is the build's own failure (one log line with its class), never the ask's."""
        try:
            run = trace_run(run_id)
        except Exception as exc:  # noqa: BLE001 - the class is logged; the answer stands, with no trace
            return trace_failed(obs, exc)
        if run is None:
            return obs
        traced = trace_noting_store(lambda: record_trace(obs, question, run))  # (W1 a)
        if traced.trace_status == "ok":  # The smoke's success line (a failure is record_trace's own line)
            log.info("live ask trace ok: run %s question %s repeat %s trace %s", traced.run_id, traced.question_id,
                     traced.repeat, traced.trace_id)
        return traced

    observation_of = _observation_reader(settings)

    def stored_observation(run_id: str, question_id: str, repeat: int) -> Observation | None:
        # The store's row for the ask now (the trace build reads it before a trace-less write over it). A read that
        # fails is no row: the build then writes as it did, and the failure is the class only, never the message.
        try:
            return observation_of(run_id, question_id, repeat)
        except Exception as exc:  # noqa: BLE001 - the class only
            log.warning("trace build: the stored ask wasn't read (%s)", type(exc).__name__)
            return None

    deps = AskDeps(principal=principal, target=user_target(settings, user_token, zone=zone),
                   run_config_of=run_config_of, create_run=create_run,
                   set_run_config=lambda run_id, config: store.set_run_config(settings, run_id, json.dumps(config)),
                   earlier_runs=lambda: store.user_interactive_runs(settings, principal),
                   store=writer, trace_run=trace_run, trace=trace_obs,
                   owns_conversation=lambda cid: store.user_owns_conversation(settings, principal, cid),
                   title_of=_stream_titles(), experiment_key=experiment_key)
    deps.stored = stored_observation
    return deps


def _stream_titles():
    """: the stream's title reader over the caller's own client, taken now, in the request
    (the events are read on a thread of their own); with no client, None: the events keep their labels."""
    from backend.services import genie_one_eval_titles as titles

    try:
        client = titles._caller_client()
    except Exception as exc:  # noqa: BLE001 - no caller client: the citations keep their text
        log.warning("Genie One Eval: no caller client for the stream's titles (%s)", type(exc).__name__)
        return None
    return titles.title_reader(client)


def open_live_ask(settings: EvalSettings, user_token: str, *, caller: str | None, question: str,
                  run_id: str | None, question_id: str | None, conversation_id: str | None,
                  session_id: str | None, zone: str | None = None,
                  draft_id: str | None = None, experiment_key: str | None = None) -> Iterator[tuple[str, dict]]:
    """The live ask's events, opened: the caller's identity is resolved and an existing run is checked now (so a refused
    run is a 404 before the stream starts). (request aa): so is a follow-up's conversation, which must be one
    of the caller's own live asks' (deps.owns_conversation); another person's is never continued. The rest runs as the
    events are read."""
    deps = production_deps(settings, user_token, caller=caller, session_id=session_id, zone=zone,
                           experiment_key=experiment_key)
    if run_id is not None:
        config = deps.run_config_of(run_id)
        if not contract.is_interactive(config) or str(config.get("asked_by")) != str(deps.principal):
            raise LiveAskNotFound()
    if conversation_id is not None and not deps.owns_conversation(conversation_id):
        raise LiveAskNotFound()
    return ask_events(deps, question=question, run_id=run_id, question_id=question_id,
                      conversation_id=conversation_id, session_id=session_id, zone=zone, draft_id=draft_id)


def _run_config_reader(settings: EvalSettings):
    from backend.services import genie_one_eval_store as store

    return lambda run_id: _config(store.run_config(settings, run_id))


def _titled(settings: EvalSettings, obs: Observation) -> Observation:
    """: the stored answer with each cited agent or dashboard named by its title read by its ref
    (genie_one_eval_titles), so the answer read, accept_answer's expected sources and a conversation's turns all name it
    the same way; its final answer stays as Genie One wrote it."""
    from backend.services import genie_one_eval_titles as titles

    found = titles.titles_for(settings, obs.run_id, titles.keys_of(obs.citations or [], obs.path or []))
    if not found:
        return obs
    update = {"citations": titles.named(list(obs.citations or []), found)}
    if obs.path is not None:
        update["path"] = titles.named_path(list(obs.path), found)
    return obs.model_copy(update=update)


def titled_events(events: Iterator[tuple[str, dict]], title_of) -> Iterator[tuple[str, dict]]:
    """: the live ask's events, each citation event naming a cited agent or dashboard by its
    title (``title_of(kind, ref)``, None keeps the event's own label)."""
    for name, payload in events:
        if name == "citation" and title_of is not None:
            title = title_of(payload.get("kind"), payload.get("ref"))
            if title:
                payload = {**payload, "label": title}
        yield name, payload


def _observation_reader(settings: EvalSettings):
    from backend.services import genie_one_eval_store as store

    def observation_of(run_id: str, question_id: str, repeat: int) -> Observation | None:
        for row in store.question_observations(settings, run_id, question_id):
            if int(row["repeat"]) == repeat and row.get("persona") in (None, "base") and row.get("observation"):
                try:
                    return _titled(settings, Observation.from_json(row["observation"]))
                except ValueError as exc:  # The store's row, never the caller's mistake (no 422); class only
                    raise LiveAskReadFailed(type(exc).__name__) from None
        return None

    return observation_of


def _run_answer_viewer(settings: EvalSettings, viewer=None):
    """The run's viewer rule for a run's answer (api 1.92): the check getRunQuestion makes, the results reader's
    question detail, under its view-time redaction: an answer redacted for the caller (``viewer``, or with
    none only the caller's own read checks) is not theirs to grade or keep. No row, or no configured feature: not a
    viewer. A failed read is LiveAskReadFailed (no message kept)."""
    from backend.services import genie_one_eval_redaction as redaction

    def can_view(run_id: str, question_id: str) -> bool:
        if not (settings.catalog and settings.schema):
            return False
        try:
            detail = results.question_detail(settings, run_id, question_id)
            if detail is None:
                return False
            redactor = redaction.Redactor(settings, run_id, viewer)
            return redactor.redaction(c for r in detail.repeats for c in r.citations) is None
        except Exception as exc:  # noqa: BLE001 - the reader's own failure: its class only, never its message
            raise LiveAskReadFailed(type(exc).__name__) from None

    return can_view


def _run_viewer(settings: EvalSettings):
    """The run's viewer rule, at the run's level: the check getRun makes, the results reader's run detail; its
    per-question twin is _run_answer_viewer. A failed read is LiveAskReadFailed (no message kept)."""

    def can_view_run(run_id: str) -> bool:
        if not (settings.catalog and settings.schema):
            return False
        try:
            return results.run_detail(settings, run_id) is not None
        except Exception as exc:  # noqa: BLE001 - the reader's own failure: its class only, never its message
            raise LiveAskReadFailed(type(exc).__name__) from None

    return can_view_run


def _run_answers_reader(settings: EvalSettings):
    from backend.services import genie_one_eval_store as store

    def run_answers(run_id: str) -> list[tuple[str, int, str | None]]:
        try:
            rows = store.answer_traces(settings, run_id)
        except Exception as exc:  # noqa: BLE001 - the store's own failure: its class only
            raise LiveAskReadFailed(type(exc).__name__) from None
        return [(row["question_id"], int(row["repeat"]), row.get("trace_id")) for row in rows]

    return run_answers


def read_run_verdicts_for_caller(settings: EvalSettings, user_token: str, run_id: str, *, viewer=None) -> dict:
    """GET /runs/{run_id}/verdicts' work: the caller's identity, the run's access rule, the reads. Lane
    An answer redacted for the caller (``viewer``, 's owner rule) is left out, as one they may not grade.
    (the pre-walk review's 2.12): a UC trace is read through the app's warehouse, as the single read does.

    PF3b: the caller's id, the run's config, the run's detail, the answers' traces and the caller's owner view need only
    the run's ID, so they're read at once (store.together), and the run's detail once: the viewer rule and the
    redactions read the same one (it was read twice, 12 statements each). Each is used where it was read before and
    its failure raised there, so a refusal is the one it was (the sign-in, then the run, then the viewer rule, then the
    answers). Nothing is returned before the access rule passes; nothing is kept past the request."""
    from backend.services import genie_one_eval_redaction as redaction
    from backend.services import genie_one_eval_store as store

    _app_mlflow(settings)
    principal, config, detail, traces, owner_view = store.together(
        lambda: _outcome(lambda: principal_id(user_token)),
        lambda: _outcome(lambda: _run_config_reader(settings)(run_id)),
        lambda: _outcome(lambda: results.run_detail(settings, run_id) if settings.catalog and settings.schema else None),
        lambda: _outcome(lambda: store.answer_traces(settings, run_id)),
        lambda: _outcome(lambda: redaction.Redactor(settings, run_id, viewer)))

    def can_view_run(_: str) -> bool:  # _run_viewer's rule, over the detail read above
        if not (settings.catalog and settings.schema):
            return False
        try:
            return detail() is not None
        except Exception as exc:  # noqa: BLE001 - the reader's own failure: its class only, never its message
            raise LiveAskReadFailed(type(exc).__name__) from None

    def run_answers(_: str) -> list[tuple[str, int, str | None]]:  # _visible_run_answers', over the reads above
        try:
            rows = [(row["question_id"], int(row["repeat"]), row.get("trace_id")) for row in traces()]
        except Exception as exc:  # noqa: BLE001 - the store's own failure: its class only
            raise LiveAskReadFailed(type(exc).__name__) from None
        try:
            redactor = owner_view()
            if redactor.unredacted:
                return rows
            shown = detail()
            hidden = redactor.redacted_ids(shown) if shown is not None else None
        except Exception as exc:  # noqa: BLE001 - the reader's own failure: its class only, never its message
            raise LiveAskReadFailed(type(exc).__name__) from None
        return [] if hidden is None else [a for a in rows if a[0] not in hidden]

    return read_run_verdicts(run_id, principal=principal(), run_config_of=lambda _: config(), run_answers=run_answers,
                             can_view_run=can_view_run)


def _outcome(call: Callable[[], Any]) -> Callable[[], Any]:
    """``call``'s value, or its failure, read now and given (or raised) where it is used (PF3b)."""
    try:
        value = call()
    except Exception as exc:  # noqa: BLE001 - raised again, unchanged, where the value is used
        failure = exc

        def raised():
            raise failure

        return raised
    return lambda: value


def _visible_run_answers(settings: EvalSettings, viewer=None):
    """The run's answers less those whose question is redacted for the caller; with no run detail, none (fail closed).
    A failed read is LiveAskReadFailed (no message kept)."""
    from backend.services import genie_one_eval_redaction as redaction

    answers = _run_answers_reader(settings)

    def run_answers(run_id: str) -> list[tuple[str, int, str | None]]:
        rows = answers(run_id)
        try:
            redactor = redaction.Redactor(settings, run_id, viewer)
            if redactor.unredacted:
                return rows
            detail = results.run_detail(settings, run_id)
            hidden = redactor.redacted_ids(detail) if detail is not None else None
        except Exception as exc:  # noqa: BLE001 - the reader's own failure: its class only, never its message
            raise LiveAskReadFailed(type(exc).__name__) from None
        return [] if hidden is None else [a for a in rows if a[0] not in hidden]

    return run_answers


def verdict_for_caller(settings: EvalSettings, user_token: str, ref: str, *, verdict: str, note: str | None,
                       viewer=None) -> dict:
    """The verdict route's work (api 1.92: a live ask or a run's answer): the caller's identity, the access rule, the one
    write. ``viewer``: the caller as 's owner rule reads them."""
    return record_verdict(ref, principal=principal_id(user_token), verdict=verdict, note=note,
                          run_config_of=_run_config_reader(settings), observation_of=_observation_reader(settings),
                          can_view=_run_answer_viewer(settings, viewer), recover=trace_recoverer(settings))


def read_verdict_for_caller(settings: EvalSettings, user_token: str, ref: str, *, viewer=None) -> dict:
    """The read-back route's work (api 1.92): the caller's own current verdict on the answer, under the same rule."""
    _app_mlflow(settings)  # A UC trace is read through the app's warehouse
    return read_verdict(ref, principal=principal_id(user_token), run_config_of=_run_config_reader(settings),
                        observation_of=_observation_reader(settings), can_view=_run_answer_viewer(settings, viewer),
                        recover=trace_recoverer(settings))  # The verdict's write re-reads the trace; so does its read
