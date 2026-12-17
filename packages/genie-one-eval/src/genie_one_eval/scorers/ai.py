"""The AI tier's model calls.

Every model call of the engine goes through this module, with its prompt's text read from the
Prompt Registry (``scorers/prompts/registry.py``, mlflow_conventions 1.9). The AI checks are
MLflow judges: ``Judge`` builds a ``make_judge`` on the gateway route for each call, with
the registered instructions, the route's model and chat URL, its cost tag and a fresh token. The
drafter and the generate completers send chat completions through the Auto-Optimize LLM client
and route helper (``optimization.llm_client``, ``optimization.llm_route``), so the gateway route,
model name and cost tag are the repo's. No URL is written here. Those modules are imported
inside the call: importing the engine loads no Auto-Optimize module.

Results are ``uncalibrated`` until the grader passes calibration: the verdict goes in
the evidence, out of every measure. No ``llm_endpoint``, a judge error, or a prompt the
registry can't give makes the check not evaluable with the reason, and the run continues.

The AI drafter is here too: ``draft_text`` sends ``prompts.DRAFT_TEXT`` (``draft_text@2``) and
the closed draft brief (``recommend.brief.DraftBrief``, nothing else) to a ``Drafter``;
``LlmDrafter`` makes the call through the same route helper. A failure is ``DraftFailed`` with
one of ``DRAFT_FAILURES``, and the template ships.
"""

from __future__ import annotations

import dataclasses
import inspect
import json
import os
import re
import threading
import time
import typing
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import partial
from typing import TYPE_CHECKING, Any, Callable, Iterable, Protocol

from genie_one_eval.contracts.mlflow_conventions import sampling_params
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.persona import persona_key
from genie_one_eval.contracts.score import Score, judged_outcome
from genie_one_eval.jobs import execution_limits
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.prompts import DRAFT_TEXT, YES_NO, GraderPrompt, untrusted_inputs
from genie_one_eval.contracts.mlflow_conventions import (
    GATEWAY_JOBS, GATEWAY_PURPOSES, GATEWAY_TAG_HEADER, GATEWAY_TAG_KEYS, PROMPT_ERRORS, PROMPT_IDS, PURPOSE_OF_KIND,
    TAGS_INVALID, TOKEN_KEYS, TOKENS_UNKNOWN,
)
from genie_one_eval.report.cost import add_tokens
from genie_one_eval.scorers.prompts.registry import PromptRegistry, PromptRegistryError, Registered

if TYPE_CHECKING:
    from genie_one_eval.recommend.brief import DraftBrief

NO_LLM_ENDPOINT = "no_llm_endpoint"
GRADER_ERROR = "grader_error"
COMPONENT = "genie-one-eval"
# One call, retries included, stays well inside a grade task (ai-03-build-agent step 8).
TIMEOUT_S = 60.0
from genie_one_eval.contracts.mlflow_conventions import JUDGE_CALL_BUDGET_S  # W63 (contract 1.64 X.next)
from genie_one_eval.scorers.bounded import within

MAX_ATTEMPTS = 2
# A judge call's inference parameters (mlflow_conventions judges.build, JR-1 P2-2): temperature 0 wanted, so a verdict is
# the same on a rerun. FD-11: sent only where judges.sampling accepts it (Opus 5.x refuses temperature, dev 2026-12-07);
# the timeout is a request bound and always sent, so a hung judge has a bound. MLflow passes them to the model call.
JUDGE_WANTED = {"temperature": 0.0}


def require_judge_support() -> None:
    """Refuse the operation, not just its judge: a missing verdict would change the result.

    MLflow 3.17.2's InstructionsJudge calls invoke_judge_model without num_retries
    (default 10). Neither evaluate's retry limit nor the judge iteration limit disables it.
    """
    if execution_limits.single_attempt():
        from genie_one_eval.scorers.single_judge import require_support

        require_support()
        # This process belongs to the bounded job. No rate-limit re-entry
        # around a scorer, independently of the one-send SDK transport.
        os.environ["MLFLOW_GENAI_EVAL_MAX_RETRIES"] = "0"


def judge_inference(model: str | None) -> dict:
    """judges.build's ``inference_params`` for ``model``: temperature 0 only where judges.sampling accepts it for the
    model, and nothing else, since MLflow sends these in the call's body and a model refuses an input it doesn't
    define (mlflow_conventions 1.51). A fresh dict per judge (a caller's edit never reaches the next judge)."""
    return sampling_params(model, dict(JUDGE_WANTED))


class GraderError(Exception):
    """The grader gave no usable verdict (the call failed, or the reply didn't parse). ``reason`` is the scores
    row's reason: ``grader_error``, or a named cause (``no_trace``, ``prompt_registry_unavailable``,
    ``prompt_mismatch``)."""

    reason: str = GRADER_ERROR

    @classmethod
    def because(cls, reason: str, message: str = "") -> "GraderError":
        exc = cls(message)
        exc.reason = reason
        return exc


@dataclass(frozen=True)
class Verdict:
    passed: bool  # a pick-one reply has no yes or no: False
    rationale: str
    pick: str | None = None  # a pick-one prompt's choice
    uri: str | None = None  # the registry version a judge read (mlflow_conventions 1.9 g1e.prompt_uri)


class Grader(Protocol):
    """``at`` is the repeat the fields are for: (question_id, repeat). ``check`` names the check the verdict is for,
    when one prompt judges several checks (each rubric item); None: the prompt's own id."""

    def grade(self, prompt: GraderPrompt, fields: dict[str, Any], *, run_id: str, at: tuple[str, int],
              check: str | None = None) -> Verdict: ...


class _ClientUnavailable(Exception):
    """The client or the route can't be built; ``args[0]`` is the error's class name only."""


class _Exhausted(Exception):
    """Every attempt failed; ``args[0]`` is the last attempt's exception."""


SDK_RETRIES_ON = "sdk_retries_on"  # a client whose own retries didn't turn off: refused
GRADER_CALL_KIND = "ai"  # the graders' requests, by grader_kind (report/cost.py grader_calls)
DRAFT_CALL_KIND = "draft"  # the drafter's


@dataclass(frozen=True)
class CallRecord:
    """One model call made for a generate cell (mlflow_conventions 1.16 generate_trace.subject): what its trace span
    shows. ``usage`` is the sum of its attempts' usage blocks only when every attempt had one, else None (unknown,
    never 0). Holds no prompt text, reply or value."""

    subject: str
    kind: str
    purpose: str
    prompt: str | None  # the pin's ref
    model: str
    attempts: int
    answered: bool
    usage: dict[str, int] | None
    started_ns: int
    ended_ns: int
    prompt_sha256: str | None = None  # X.next (mlflow_conventions generate.<purpose>): the pin's SHA-256
    registry: str | None = None  # Registered | off, the status the call's text came from


@dataclass
class _OpenCall:
    subject: str
    kind: str
    prompt: str | None
    model: str
    started_ns: int
    usages: list = field(default_factory=list)
    attempts: int = 0
    prompt_sha256: str | None = None
    registry: str | None = None


class _ThreadCall(threading.local):
    subject: str | None = None  # every thread starts outside a cell
    call: _OpenCall | None = None


def purpose_of(kind: str) -> str:
    """The purpose a call kind records under (mlflow_conventions 1.15). A kind with none is refused by name, never
    recorded under its own name: cost.parse() would reject that purpose's tokens, and added() would restart every
    count from 0 (review B P3-5)."""
    purpose = PURPOSE_OF_KIND.get(kind)
    if purpose is None:
        raise ValueError(f"unmapped_kind: call kind {kind!r} has no purpose")
    return purpose


class ModelCallCapReached(BaseException):
    """The run's model calls reached its cap: the next call is never sent. ``limit`` is the cap;
    ``partial`` holds what a phase had decided before the stop (qualify's verdicts, for one).

    A ``BaseException``, like the interpreter's own stop signals: every model call sits under ``except Exception``
    handlers (a judge's or a completer's failure becomes an undecidable check), and a stop must pass through them
    rather than turn into one more check. Only the generate job catches it, at its phase boundary."""

    # Raised as ``ModelCallCapReached(limit)``; a phase that caught it sets ``partial`` before raising it again. No
    # ``__init__`` of its own: the package's reflection guard keeps dunders out of the engine.
    partial: tuple | list = ()

    @property
    def limit(self) -> int:
        return self.args[0]


class ModelCalls:
    """The model requests a run's services sent, by kind (WI-M2-12 cost, F-041 review r1 P1-2).
    ``_route_completion`` ticks it before each attempt goes out, so a retry, a failed attempt and a
    refused reply each count; a client that can't be built sends nothing. A judge ticks once per call:
    MLflow retries inside it, and the gateway's usage rows hold each request (mlflow_conventions 1.9
    ``judges.retries``). ``take`` empties it at a phase's end, which adds the counts to the run's
    ``cost_json``. Judges run on evaluate's worker threads, so the counts are locked.

    ``tokens`` holds what those calls used, by purpose (mlflow_conventions 1.15 token_usage, uc 1.24): ``used`` adds
    one call's usage block, or ``unknown``; ``take_tokens`` empties it beside ``take``.

    ``records`` (mlflow_conventions 1.16): each call made while a cell is set with ``about``, one
    ``CallRecord`` per call, for the generate job's traces. The cell is the thread's own; outside one nothing is
    recorded, so evaluate's calls are counted exactly as before.

    ``limit``: the run's cap on sent calls, None for no cap. ``sent`` raises ``ModelCallCapReached``
    before a call past it is counted or sent. Unlike ``counts``, the sent total isn't emptied by ``take``, so the cap
    holds across a run's phases."""

    def __init__(self, limit: int | None = None) -> None:
        self.counts: dict[str, int] = {}
        self.tokens: dict[str, dict[str, int] | str] = {}
        self.records: list[CallRecord] = []
        self.limit = limit
        self._sent_total = 0
        self._lock = threading.Lock()
        self._local = _ThreadCall()

    @property
    def subject(self) -> str | None:
        return self._local.subject

    @contextmanager
    def about(self, subject: str):
        """The calls made inside are this cell's."""
        before, self._local.subject = self.subject, subject
        try:
            yield
        finally:
            self._local.subject = before

    def open(self, kind: str, *, prompt: str | None, model: str, sha256: str | None = None,
             registry: str | None = None) -> _OpenCall | None:
        """A call starting under the thread's cell, which ``sent`` and ``used`` fill; None outside a cell. ``sha256``
        and ``registry`` are the pin's, for the call's span (mlflow_conventions generate.<purpose>)."""
        if self.subject is None:
            return None
        call = self._local.call = _OpenCall(self.subject, kind, prompt, model, time.time_ns(), prompt_sha256=sha256,
                                            registry=registry)
        return call

    def close(self, call: _OpenCall | None, *, answered: bool = False) -> None:
        if call is None:
            return
        self._local.call = None
        whole = bool(call.usages) and all(u is not None for u in call.usages)
        usage = {k: sum(u[k] for u in call.usages) for k in TOKEN_KEYS} if whole else None
        record = CallRecord(call.subject, call.kind, purpose_of(call.kind), call.prompt,
                            call.model, call.attempts, answered, usage, call.started_ns, time.time_ns(),
                            prompt_sha256=call.prompt_sha256, registry=call.registry)
        with self._lock:
            self.records.append(record)

    def _open(self) -> _OpenCall | None:
        return self._local.call

    def sent(self, kind: str) -> None:
        """Counts one request about to go out. The one place the cap is checked: every purpose's request passes
        here before the gateway sees it, so a call past the cap raises and is neither counted nor sent."""
        with self._lock:
            if self.limit is not None and self._sent_total >= self.limit:
                raise ModelCallCapReached(self.limit)
            self._sent_total += 1
            self.counts[kind] = self.counts.get(kind, 0) + 1
        if (call := self._open()) is not None:
            call.attempts += 1

    def used(self, kind: str, usage: dict[str, int] | None) -> None:
        """One call's tokens (``_usage``), under its kind's purpose; None is unknown, never 0."""
        with self._lock:
            self.tokens = add_tokens(self.tokens, {purpose_of(kind): usage or TOKENS_UNKNOWN})
        if (call := self._open()) is not None:
            call.usages.append(usage)

    def take(self) -> dict[str, int]:
        with self._lock:
            counts, self.counts = self.counts, {}
        return counts

    def take_tokens(self) -> dict[str, dict[str, int] | str]:
        with self._lock:
            tokens, self.tokens = self.tokens, {}
        return tokens


def _usage(response) -> dict[str, int] | None:
    """A completion's usage block as ``mlflow.chat.tokenUsage``'s keys, or None when it hasn't all three counts."""
    try:
        usage = response.usage
        counts = {"input_tokens": usage.prompt_tokens, "output_tokens": usage.completion_tokens,
                  "total_tokens": usage.total_tokens}
    except AttributeError:  # no usage block (None), or one without a count
        return None
    whole = all(isinstance(n, int) and not isinstance(n, bool) and n >= 0 for n in counts.values())
    return counts if whole else None


SCOPE_KEY = re.compile(r"^[a-z0-9_]{1,64}$")  # the scope key <s>, as a dataset name holds it (contracts/run.py)


def _tagged(headers: dict[str, str], tags: dict[str, str], *, kind: str, scope: str | None,
            prompt: GraderPrompt | None) -> dict[str, str]:
    """``headers`` with the gateway tag header holding ``tags`` (``llm_route.request_tags``'s output) plus ``job``,
    ``scope``, ``purpose`` and ``prompt`` (mlflow_conventions 1.15 gateway_tags); an empty value is dropped. The
    classic route's ``{}`` stays ``{}``. A value off the contract's lists is ``_ClientUnavailable(tags_invalid)``:
    never sent."""
    if GATEWAY_TAG_HEADER not in headers:
        return headers
    added = {"job": "generate" if kind.startswith("generate_") else "evaluate", "scope": scope,
             "purpose": PURPOSE_OF_KIND.get(kind), "prompt": prompt.ref if prompt is not None else None}
    tags = {**tags, **{k: v for k, v in added.items() if v}}
    prompt_id, _, version = str(tags.get("prompt", "")).partition("@")
    closed = (set(tags) <= set(GATEWAY_TAG_KEYS) and tags.get("job") in GATEWAY_JOBS
              and tags.get("purpose") in GATEWAY_PURPOSES and prompt_id in PROMPT_IDS and version.isdigit()
              and ("scope" not in tags or SCOPE_KEY.fullmatch(str(tags["scope"])) is not None))
    if not closed:
        raise _ClientUnavailable(TAGS_INVALID)
    return {**headers, GATEWAY_TAG_HEADER: json.dumps(tags)}


def _route_completion(w, endpoint: str, messages: list[dict], *, run_id: str, read: Callable[[Any], Any] | None,
                      sleep: Callable[[float], None] | None, calls: ModelCalls | None, kind: str,
                      final: tuple[type[Exception], ...] = (), judge: tuple[GraderPrompt, str] | None = None,
                      scope: str | None = None, prompt: GraderPrompt | None = None, sampling: dict | None = None,
                      attempts: int = MAX_ATTEMPTS, prepared_judge=None, judge_model: str | None = None,
                      response_format: dict | None = None, judge_fields_override: dict[str, Any] | None = None):
    """``read(response)`` of one chat completion on ``endpoint``, tried up to ``attempts`` times (MAX_ATTEMPTS unless the
    caller bounds it lower: lane BR2, the brief planner's own repair is its second call); or, given
    ``judge`` (a prompt and its registered text), no completion: the judge built on the same route. Each request's
    gateway tags name its job, ``scope``, purpose (from ``kind``) and prompt (``prompt``, or the judge's).

    The one function that holds the route import, the route call and the completion call, so the
    route-contract guard can see every request is built from the route; every AI call of
    this module (the judges, the drafter and the generate completers) comes through here. The import is
    here, not at module level: importing the engine loads no Auto-Optimize module. Raises
    ``_ClientUnavailable`` when the client, route or judge can't be built, an exception of a ``final``
    type at once (no retry), and ``_Exhausted`` when every attempt failed. Each attempt is counted in
    ``calls`` under ``kind`` before it is sent; a judge's one call is counted by its caller.

    The SDK's own retries are off (F-041 review r2 R2-1): the OpenAI client
    retries a 429, a 5xx or a timeout inside one ``create``, where no count sees it, so the client
    is used only as ``with_options(max_retries=0)`` (a copy: the cached client is shared) and this
    loop is the only retry. A client still set to retry is refused before anything is sent."""
    if judge is not None:
        require_judge_support()
    try:
        from genie_space_optimizer.optimization import llm_client, llm_route

        # The route decides the model name and the cost tag. The client's base URL already points
        # at the gateway or the serving endpoints, so rc.url isn't used; on classic the model is in it.
        # A judge is built on rc alone: its URL, model and tag.
        rc = llm_route.resolve_chat(w.config.host, endpoint, COMPONENT, run_id=run_id)
        rc = dataclasses.replace(rc, extra_headers=_tagged(
            rc.extra_headers, llm_route.request_tags(COMPONENT, run_id=run_id), kind=kind, scope=scope,
            prompt=judge[0] if judge is not None else prompt))
        if judge is not None:
            built = _make_judge(*judge, rc, w.config.authenticate(), judge_fields_override)
            if not execution_limits.single_attempt():
                return built
            from genie_one_eval.scorers.single_judge import single_judge

            send = partial(_route_completion, w, endpoint, run_id=run_id, kind=kind, scope=scope, prompt=judge[0],
                           prepared_judge=built, sleep=None, calls=None, read=None)
            return single_judge(built, send, route=rc)
        client = llm_client.get_openai_client(w).with_options(max_retries=0)
        retries = client.max_retries
    except (_ClientUnavailable, execution_limits.ExecutionStopped):
        raise
    except Exception as exc:  # the client can't be built (no Auto-Optimize on the job, no token)
        raise _ClientUnavailable(type(exc).__name__) from exc
    if retries != 0:  # an uncounted retry layer: never sent through
        raise _ClientUnavailable(SDK_RETRIES_ON)
    model = rc.model or endpoint
    kwargs = {"extra_headers": rc.extra_headers} if rc.extra_headers else {}
    kwargs.update(sampling_params(model, sampling or {}))  # Every completion's sampling goes through the one rule
    once = execution_limits.single_attempt()
    if prepared_judge is not None or response_format is not None or judge_model is not None:
        if (not once or prepared_judge is None or not response_format or not judge_model
                or not matches_judge_route(prepared_judge, judge_model, rc)
                or str(client.base_url).rstrip("/") + "/chat/completions" != rc.url
        ):
            raise execution_limits.ExecutionStopped("mlflow_route_mismatch")
        kwargs = {"response_format": response_format, "extra_headers": prepared_judge._extra_headers,
                  **prepared_judge.inference_params}
    if once:
        from openai import DefaultHttpxClient

        # A 307/308 can replay even a zero-retry POST. Use a private transport,
        # including for the MLflow judgment already counted by Judge.ask.
        with DefaultHttpxClient(follow_redirects=False) as transport:
            client = client.with_options(http_client=transport, max_retries=0)
            if client.max_retries != 0:
                raise _ClientUnavailable(SDK_RETRIES_ON)
            timeout = min(TIMEOUT_S, execution_limits.remaining_seconds())
            if prepared_judge is None:
                calls.sent(kind)  # direct completion only; Judge.ask counted its own request
            try:
                if prepared_judge is not None:
                    # Validate the envelope before SDK decoding can discard a duplicate choice.
                    from genie_one_eval.rules.publication_proofs import unique_fields

                    raw = client.chat.completions.with_raw_response.create(
                        model=model, messages=messages, timeout=timeout, **kwargs)
                    return json.loads(raw.content, object_pairs_hook=unique_fields)
                reply = client.chat.completions.create(model=model, messages=messages, timeout=timeout, **kwargs)
            except Exception as exc:
                if prepared_judge is None:
                    calls.used(kind, None)
                raise _Exhausted(exc) from exc
            calls.used(kind, _usage(reply))
            try:
                return read(reply)
            except final:
                raise
            except Exception as exc:
                raise _Exhausted(exc) from exc

    last: Exception | None = None
    attempts = max(1, min(attempts, MAX_ATTEMPTS))
    for attempt in range(attempts):
        calls.sent(kind)
        try:
            response = client.chat.completions.create(model=model, messages=messages, timeout=TIMEOUT_S, **kwargs)
        except Exception as exc:  # an SDK or transport failure: no response, so its tokens are unknown
            calls.used(kind, None)
            last = exc
        else:
            calls.used(kind, _usage(response))  # a reply refused or unparsed still spent them
            try:
                return read(response)
            except final:
                raise
            except Exception as exc:  # a parse failure: try once more, then give up
                last = exc
        if attempt + 1 < attempts and sleep:
            sleep(1.0)
    raise _Exhausted(last) from last


JUDGE_NEEDS_GATEWAY = "judge_needs_gateway"


def matches_judge_route(judge, model: str, route) -> bool:
    """Bind both construction and dispatch to the same resolved, tagged route."""
    tags = route.extra_headers.get(GATEWAY_TAG_HEADER)
    return bool(tags and judge._extra_headers.get(GATEWAY_TAG_HEADER) == tags
                and judge._extra_headers.get("Authorization")
                and (judge._base_url, model) == (route.url, route.model))


def judge_fields(prompt: GraderPrompt, text: str) -> dict[str, Any]:
    """The judge's own fields, the registered ``text`` as its instructions (mlflow_conventions 1.9 ``judges.build``)."""
    return {"name": prompt.id, "instructions": text,
            "feedback_value_type": typing.Literal[tuple(prompt.choices or YES_NO)]}


def _make_judge(prompt: GraderPrompt, text: str, rc, auth: dict, fields: dict[str, Any] | None = None):
    """A ``make_judge`` on the gateway route ``rc`` (mlflow_conventions 1.9 ``judges.build``): the registered
    ``text`` as its instructions, the route's model, chat URL and cost tag, and ``auth``, a token read now (an
    OAuth token expires within a run). The classic route names no model: refused."""
    if not rc.model:
        raise _ClientUnavailable(JUDGE_NEEDS_GATEWAY)
    import mlflow

    # MLflow's openai provider config needs a key to exist; the Authorization header is what's sent. MLflow reads it
    # on every judge call, not here, so it can't be scoped to this build; the job's one OpenAI client
    # (llm_client.get_openai_client) passes its own key and never reads this one.
    os.environ.setdefault("OPENAI_API_KEY", "unused")
    # Task 7 B+ (M9-4/5): an offline trial arm supplies its own make_judge fields on this same route; production never
    # passes them, so its judges are built exactly as before.
    fields = fields or judge_fields(prompt, text)
    return mlflow.genai.make_judge(
        name=fields["name"], instructions=fields["instructions"], model=f"openai:/{rc.model}",
        feedback_value_type=fields["feedback_value_type"], base_url=rc.url, extra_headers={**rc.extra_headers, **auth},
        inference_params=judge_inference(rc.model), generate_rationale_first=fields.get("generate_rationale_first", False))


def _judge(w, endpoint: str, prompt: GraderPrompt, text: str, *, run_id: str, scope: str | None = None,
           kind: str = GRADER_CALL_KIND, fields: dict[str, Any] | None = None):
    """The judge for one call, built through the route function. Raises ``GraderError`` when the route can't be
    built or isn't the gateway's."""
    try:
        return _route_completion(w, endpoint, [], run_id=run_id, read=None, sleep=None, calls=None, kind=kind,
                                 judge=(prompt, text), scope=scope, judge_fields_override=fields)
    except _ClientUnavailable as exc:
        raise GraderError(f"{exc.args[0] if exc.args else 'unavailable'}: the judge's route is unavailable") from None


def judge_verdict(prompt: GraderPrompt, feedback) -> Verdict:
    """A judge's Feedback as a Verdict: a yes/no judge's yes or no, a pick-one judge's choice; anything else
    (an error, a value off the choices) is ``GraderError``."""
    if feedback is None or feedback.error is not None:
        raise GraderError("the judge gave no answer")
    value = feedback.value.strip().lower() if isinstance(feedback.value, str) else None
    rationale = feedback.rationale.strip() if isinstance(feedback.rationale, str) else ""
    if value not in (prompt.choices or YES_NO):
        raise GraderError("the judge's answer isn't one of its choices")
    if prompt.choices:
        return Verdict(passed=False, rationale=rationale, pick=value)
    return Verdict(passed=value == "yes", rationale=rationale)


class Judge:
    """The AI checks' judge on the run's ``llm_endpoint``: each call reads the prompt from the registry,
    builds a judge for it, and asks once. ``model`` is the route name it calls. ``scope`` is the scope key its calls
    are tagged with; the pipeline sets it per phase, from the run row."""

    def __init__(self, workspace_client, endpoint: str, prompts: PromptRegistry, *, calls: ModelCalls | None = None,
                 kind: str = "ai", build: Callable | None = None, scope: str | None = None):
        require_judge_support()
        if not endpoint:
            raise ValueError("llm_endpoint: required for the judges")
        self.w = workspace_client
        self.model = endpoint
        self.prompts = prompts
        self.calls = calls if calls is not None else ModelCalls()
        self.kind = kind
        self.scope = scope
        self._prepared: dict = {}  # Each pin's registry outcome, resolved on the main thread by prepare
        self.build = build or self._build  # tests give a fake builder; production builds make_judge

    def _build(self, w, endpoint: str, prompt: GraderPrompt, text: str, *, run_id: str):
        return _judge(w, endpoint, prompt, text, run_id=run_id, scope=self.scope, kind=self.kind)

    def prepare(self, pins: Iterable[GraderPrompt]) -> None:
        """Resolve each pin's registry outcome now, on the calling thread (S1e root cause). evaluate's scorer threads
        then ask without a registry lookup: a lookup there imports inside MLflow's import locks, and about 15 threads
        deadlock on them. A pin that the registry refuses keeps its refusal, raised again by ask."""
        for pin in pins:
            if pin.ref in self._prepared:
                continue
            try:
                self._prepared[pin.ref] = self.prompts.resolve(pin)
            except PromptRegistryError as exc:
                self._prepared[pin.ref] = exc

    def _registered(self, prompt: GraderPrompt) -> Registered:
        hit = self._prepared.get(prompt.ref)
        if hit is None:
            return self.prompts.resolve(prompt)
        if isinstance(hit, Exception):
            raise hit
        return hit

    def ask(self, prompt: GraderPrompt, fields: dict[str, Any], *, run_id: str) -> tuple[Verdict, Registered]:
        try:
            registered = self._registered(prompt)
        except PromptRegistryError as exc:
            raise GraderError.because(exc.code, exc.code) from None
        try:
            judge = self.build(self.w, self.model, prompt, registered.text, run_id=run_id)
        except (GraderError, execution_limits.ExecutionStopped):
            raise
        except Exception as exc:  # a judge that can't be built: its class only, so the check names the cause
            raise GraderError(f"{type(exc).__name__}: the judge could not be built") from None
        call = self.calls.open(self.kind, prompt=prompt.ref, model=self.model, sha256=prompt.sha256,
                               registry=registered.status)
        try:
            self.calls.sent(self.kind)
        except ModelCallCapReached:
            self.calls.close(call)  # refused before it was sent: its record says so, and the thread's call is closed
            raise
        self.calls.used(self.kind, None)  # make_judge hands its usage block only to MLflow's telemetry
        try:
            # JR-1 P1-6: the answer and sources are delimited data. W63: bounded in this process (JUDGE_CALL_BUDGET_S); the
            # bound is not sent in the body (judges.sampling.request_bounds stays empty, contract 1.51).
            feedback = within(JUDGE_CALL_BUDGET_S, lambda: judge(inputs=untrusted_inputs(fields)))
        except Exception as exc:  # MLflow's own retries are spent: the class only, never the text
            self.calls.close(call)
            raise GraderError(f"{type(exc).__name__}: the judge failed") from None
        self.calls.close(call, answered=True)
        return judge_verdict(prompt, feedback), registered


@dataclass
class FakeGrader:
    """A grader for tests: ``answer(prompt, fields)`` gives the verdict, or raises GraderError.
    ``calls`` records (prompt ref, fields, run_id). Never calls a model."""

    answer: Callable[[GraderPrompt, dict], Verdict] = lambda prompt, fields: Verdict(True, "fake")
    calls: list[tuple[str, dict, str]] = field(default_factory=list)

    def grade(self, prompt: GraderPrompt, fields: dict[str, Any], *, run_id: str, at: tuple[str, int] | None = None,
              check: str | None = None) -> Verdict:
        self.calls.append((prompt.ref, fields, run_id))
        return self.answer(prompt, fields)


# --- the AI drafter (package/recommendation.yaml draft_reasons) -------------------

DRAFTER_ERROR = "drafter_error"
DRAFTER_TIMEOUT = "drafter_timeout"
DRAFTER_REFUSED = "drafter_refused"
DRAFT_FAILURES: tuple[str, ...] = (DRAFTER_ERROR, DRAFTER_TIMEOUT, DRAFTER_REFUSED)  # each one of draft_reasons
# A reply that opens like this declines the task rather than writing the lever's text.
REFUSAL_OPENINGS: tuple[str, ...] = (
    "i can't", "i cannot", "i can not", "i won't", "i will not", "i'm sorry", "i am sorry", "sorry,",
    "i'm unable", "i am unable", "i'm not able", "i am not able", "as an ai",
)


class DraftFailed(Exception):
    """No draft: ``args[0]`` is one of ``DRAFT_FAILURES`` (this module raises no other). Carries
    no reply or provider text."""


class Drafter(Protocol):
    usage: dict[str, int] | None  # the last call's tokens (mlflow_conventions 1.15 token_usage), None when unknown

    def complete(self, prompt: GraderPrompt, brief: DraftBrief, *, run_id: str) -> str: ...


def _is_timeout(exc: BaseException) -> bool:
    """A timed-out call: Python's TimeoutError, or any exception class named for a timeout (the
    OpenAI SDK's APITimeoutError, a transport's ReadTimeout), read from the class, never the message."""
    return isinstance(exc, TimeoutError) or any("Timeout" in str(c).rsplit(".", 1)[-1] for c in inspect.getmro(type(exc)))


def _draft_reply(response) -> str:
    """The text of a drafter's reply, or ``DraftFailed(drafter_refused)``: a reply cut off
    (``finish_reason`` length), a model refusal, an empty reply, or one that opens by declining."""
    choice = response.choices[0]
    if choice.finish_reason == "length" or choice.message.refusal:
        raise DraftFailed(DRAFTER_REFUSED)
    text = _reply_text(choice.message.content)  # A list of content blocks is read as its text blocks
    if not isinstance(text, str) or not text.strip():
        raise DraftFailed(DRAFTER_REFUSED)
    if text.strip().casefold().startswith(REFUSAL_OPENINGS):
        raise DraftFailed(DRAFTER_REFUSED)
    return text.strip()


class _AttemptTally:
    """The run's ``ModelCalls``, plus one call's own attempts' usage: the sum when every attempt's is known, else
    None (unknown, never a part as the whole), the rule ``ModelCalls.close`` applies to a record."""

    def __init__(self, calls: ModelCalls):
        self.calls, self.usages = calls, []

    def sent(self, kind: str) -> None:
        self.calls.sent(kind)

    def used(self, kind: str, usage: dict[str, int] | None) -> None:
        self.calls.used(kind, usage)
        self.usages.append(usage)

    def usage(self) -> dict[str, int] | None:
        if not self.usages or any(u is None for u in self.usages):
            return None
        return {k: sum(u[k] for u in self.usages) for k in TOKEN_KEYS}


class LlmDrafter:
    """Drafts on the run's ``llm_endpoint`` through the Auto-Optimize client and route helper, with
    the prompt's registered text. The brief, whole, is the one user message. A prompt the registry can't give
    is ``drafter_error``, before anything is sent."""

    def __init__(self, workspace_client, endpoint: str, prompts: PromptRegistry, *,
                 sleep: Callable[[float], None] | None = None, calls: ModelCalls | None = None,
                 scope: str | None = None):
        if not endpoint:
            raise ValueError("llm_endpoint: required for the AI drafter")
        self.w = workspace_client
        self.endpoint = endpoint
        self.scope = scope  # the scope key its calls are tagged with; the pipeline sets it per phase
        self.usage: dict[str, int] | None = None  # the last draft's tokens over its attempts, for its draft_text span
        self.registry: str | None = None  # The last draft's prompt status (registered | off), for its draft_trace
        self.prompts = prompts
        self.sleep = sleep
        self.calls = calls if calls is not None else ModelCalls()  # the run's tally (Services.model_calls)

    def complete(self, prompt: GraderPrompt, brief: DraftBrief, *, run_id: str) -> str:
        self.usage = None
        try:
            sent = self.prompts.resolve(prompt)  # Off sends the pin's own text, status off on the draft trace
        except PromptRegistryError:
            raise DraftFailed(DRAFTER_ERROR) from None
        self.registry = sent.status
        text = sent.text
        messages = [
            {"role": "system", "content": text},
            {"role": "user", "content": json.dumps(brief.model_dump(mode="json"), sort_keys=True)},
        ]
        tally = _AttemptTally(self.calls)
        try:
            return _route_completion(self.w, self.endpoint, messages, run_id=run_id, sleep=self.sleep,
                                     read=_draft_reply, final=(DraftFailed,), calls=tally, kind=DRAFT_CALL_KIND,
                                     scope=self.scope, prompt=prompt)
        except (DraftFailed, execution_limits.ExecutionStopped):
            raise
        except _Exhausted as exc:
            last = exc.args[0]
            raise DraftFailed(DRAFTER_TIMEOUT if _is_timeout(last) else DRAFTER_ERROR) from None
        except Exception:  # the client or route can't be built, or anything else: no provider text kept
            raise DraftFailed(DRAFTER_ERROR) from None
        finally:
            self.usage = tally.usage()


# --- the generate job's completers (benchmark 1.1 "Model calls") -------------------

# A request kind per completer slot, so cost_json's model counts read by slot (report/cost.py grader_calls).
GENERATE_CALL_KINDS = ("generate_plan", "generate_phrase", "generate_corroborate", "generate_round_trip",
                       "generate_quality", "generate_repair")
GENERATE_CALL_ERRORS = ("client_unavailable", "sdk_retries_on", "exhausted", *PROMPT_ERRORS)


class GenerateCallError(Exception):
    """A generate completer gave no text: ``args[0]`` is one of ``GENERATE_CALL_ERRORS``. Carries no reply,
    provider, route or exception text. ``cause`` (exhausted only) is the last attempt's exception, which route_error
    names by the allow-list alone (benchmark 1.38: ``Exhausted:<its class>``), never by its text."""

    cause: BaseException | None = None


class _NoText(Exception):
    """A reply with no usable text: an attempt that failed, retried like any other."""


class _Truncated(_NoText):
    """benchmark 1.40: the reply stopped at its token cap (finish_reason length), so its text is cut."""


class _ModelRefusal(_NoText):
    """benchmark 1.40: the model refused (the message's refusal is set). Its text is never read."""


def _block_text(block) -> str:
    """One content block's text: a text block's ``text``; any other block (a reasoning block, its summary) is none."""
    if isinstance(block, str):
        return block
    if isinstance(block, dict):
        kind, text = block.get("type"), block.get("text")
    else:  # a typed block object: its two fields, read plainly (no reflection)
        try:
            kind, text = block.type, block.text
        except AttributeError:
            return ""
    return text if kind in (None, "text", "output_text") and isinstance(text, str) else ""


def _reply_text(content) -> str | None:
    """The reply's text: a string as it is, or, for a list of content blocks (a reasoning model's reply on
    Databricks: its reasoning blocks, then its text blocks), the text blocks joined with no separator, so a JSON
    document split across blocks stays whole (as genie_space_optimizer's llm_client reads it). Anything else: None."""
    if isinstance(content, str):
        return content
    if isinstance(content, (list, tuple)):
        return "".join(_block_text(b) for b in content)
    return None


def _generate_reply(response) -> str:
    choice = response.choices[0]
    if choice.message.refusal:
        raise _ModelRefusal()
    if choice.finish_reason == "length":
        raise _Truncated()
    text = _reply_text(choice.message.content)
    if not isinstance(text, str) or not text.strip():
        raise _NoText()
    return text


class GenerateCompleter:
    """One counted completer of the generate job: ``complete(prompt, fields) -> str``, slice 007's shape. It sends
    the prompt's registered text (``prompts``); a prompt the registry can't give is its code, before anything is sent.

    Built only by ``jobs/run_generate.py``. ``model`` is the gateway route's name it calls,
    so qualify records ``model`` and ``family`` (benchmark 1.1). Every request goes through
    ``_route_completion``: the SDK's own retries off, each attempt counted in ``calls`` under ``kind`` before
    it is sent (F-041 R2-1). The prompt's text is the system message and ``fields``, as canonical JSON, the
    one user message; the caller builds ``fields`` from its allow-list."""

    def __init__(self, workspace_client, endpoint: str, prompts: PromptRegistry, *, kind: str, calls: ModelCalls,
                 run_id: str, sleep: Callable[[float], None] | None = None, scope: str | None = None,
                 attempts: int = MAX_ATTEMPTS):
        if not isinstance(endpoint, str) or not endpoint.strip():
            raise ValueError("endpoint: required for a generate completer")
        if kind not in GENERATE_CALL_KINDS:
            raise ValueError(f"kind: must be one of {', '.join(GENERATE_CALL_KINDS)}")
        self.w = workspace_client
        self.model = endpoint
        self.kind = kind
        self.calls = calls
        self.run_id = run_id
        self.sleep = sleep
        self.prompts = prompts
        self.scope = scope  # the scope key its calls are tagged with
        self.attempts = attempts  # The app's brief planner sends 1 (its repair is its retry)

    def __call__(self, prompt: GraderPrompt, fields: dict) -> str:
        # The app's brief planner can start a fresh completer on error or reword a refusal.
        # Neither that operation nor an explicit repair belongs in a single-attempt job.
        if self.kind in ("generate_plan", "generate_repair") and execution_limits.single_attempt():
            raise execution_limits.ExecutionStopped("model_repair_forbidden")
        try:
            sent = self.prompts.resolve(prompt)  # Off sends the pin's own text, status off on the span
        except PromptRegistryError as exc:
            raise GenerateCallError(exc.code) from None
        messages = [{"role": "system", "content": sent.text},
                    {"role": "user", "content": json.dumps(fields, sort_keys=True, default=str)}]
        call = self.calls.open(self.kind, prompt=prompt.ref, model=self.model, sha256=prompt.sha256,
                               registry=sent.status)
        try:
            answer = _route_completion(self.w, self.model, messages, run_id=self.run_id, sleep=self.sleep,
                                       read=_generate_reply, calls=self.calls, kind=self.kind, scope=self.scope,
                                       prompt=prompt, attempts=self.attempts)
        except (ModelCallCapReached, execution_limits.ExecutionStopped):
            self.calls.close(call)
            raise
        except _ClientUnavailable as exc:
            self.calls.close(call)
            code = "sdk_retries_on" if exc.args and exc.args[0] == SDK_RETRIES_ON else "client_unavailable"
            raise GenerateCallError(code) from None
        except Exception as exc:  # every attempt failed, or anything else: a code, never the text
            self.calls.close(call)
            error = GenerateCallError("exhausted")
            error.cause = exc.args[0] if isinstance(exc, _Exhausted) and exc.args else exc  # named, never its text
            raise error from None
        self.calls.close(call, answered=True)
        return answer


# --- the scripted conversation's completer (mlflow_conventions 1.35 gateway_tags) -----------

SIMULATE_CALL_KINDS = ("simulate_user", "simulate_goal")  # the user model's and the goal check's request kinds
SIMULATE_CALL_ERRORS = ("client_unavailable", "sdk_retries_on", "exhausted", *PROMPT_ERRORS)


class SimulationCallError(Exception):
    """A scripted conversation's model call gave no text: ``args[0]`` is one of ``SIMULATE_CALL_ERRORS``. Carries no
    reply, provider, route or exception text."""


class SimulationCompleter:
    """One counted completer of a scripted conversation: ``complete(prompt, fields) -> str`` (the simulated user's next
    message, or the goal check's reply). The same route function, retries and counting as ``GenerateCompleter``, with
    the kind's purpose ``simulate`` on every request's gateway tags. A prompt the registry can't give is its code, before
    anything is sent. Built for ``genie_one_eval.simulate``'s user model and goal check."""

    def __init__(self, workspace_client, endpoint: str, prompts: PromptRegistry, *, kind: str, calls: ModelCalls,
                 run_id: str, sleep: Callable[[float], None] | None = None, scope: str | None = None):
        if not isinstance(endpoint, str) or not endpoint.strip():
            raise ValueError("endpoint: required for a scripted conversation's completer")
        if kind not in SIMULATE_CALL_KINDS:
            raise ValueError(f"kind: must be one of {', '.join(SIMULATE_CALL_KINDS)}")
        self.w = workspace_client
        self.model = endpoint
        self.kind = kind
        self.calls = calls
        self.run_id = run_id
        self.sleep = sleep
        self.prompts = prompts
        self.scope = scope

    def __call__(self, prompt: GraderPrompt, fields: dict) -> str:
        try:
            sent = self.prompts.resolve(prompt)  # Off sends the pin's own text, status off on the span
        except PromptRegistryError as exc:
            raise SimulationCallError(exc.code) from None
        messages = [{"role": "system", "content": sent.text},
                    {"role": "user", "content": json.dumps(fields, sort_keys=True, default=str)}]
        call = self.calls.open(self.kind, prompt=prompt.ref, model=self.model, sha256=prompt.sha256,
                               registry=sent.status)
        try:
            # the keyword order differs from GenerateCompleter's on purpose: each completer's line is its own anchor
            answer = _route_completion(self.w, self.model, messages, run_id=self.run_id, sleep=self.sleep,
                                       read=_generate_reply, kind=self.kind, calls=self.calls, scope=self.scope,
                                       prompt=prompt)
        except (ModelCallCapReached, execution_limits.ExecutionStopped):
            self.calls.close(call)
            raise
        except _ClientUnavailable as exc:
            self.calls.close(call)
            code = "sdk_retries_on" if exc.args and exc.args[0] == SDK_RETRIES_ON else "client_unavailable"
            raise SimulationCallError(code) from None
        except Exception:  # the simulated call failed for good: its code only, never the text
            self.calls.close(call)
            raise SimulationCallError("exhausted") from None
        self.calls.close(call, answered=True)
        return answer


# --- the session judges (MLflow's KnowledgeRetention and ConversationCompleteness text) ----------

def knowledge_retention_verdict(per_turn: list[Verdict]) -> Verdict:
    """KnowledgeRetention's aggregate, MLflow's own rule (genai/scorers/builtin_scorers.py,
    KnowledgeRetention._compute_aggregate): the session is "no" when any turn is "no", else "yes" (worst case). Each
    turn's verdict is the judge of the conversation up to that turn (KnowledgeRetention.__call__'s loop over turns). A
    session with no turns has no verdict."""
    if not per_turn:
        raise GraderError.because("no_trace", "no turns to judge")
    return Verdict(passed=all(v.passed for v in per_turn), rationale="")


class SessionJudge:
    """A session judge: judges a session's traces (``session=``) on the route function, as every AI check does,
    with the prompt's pinned text (MLflow's). ``ask(prompt, traces, run_id=)`` gives the Verdict. A classic route builds
    no judge (``judge_needs_gateway``): a GraderError, so the check is not evaluable, as the other AI checks are.
    Uncalibrated, so its verdict counts in no measure."""

    def __init__(self, workspace_client, endpoint: str, prompts: PromptRegistry, *, calls: ModelCalls | None = None,
                 scope: str | None = None, build: Callable | None = None):
        require_judge_support()
        if not endpoint:
            raise ValueError("llm_endpoint: required for the session judges")
        self.w = workspace_client
        self.model = endpoint
        self.prompts = prompts
        self.calls = calls if calls is not None else ModelCalls()
        self.scope = scope
        self.build = build or self._build

    def _build(self, w, endpoint: str, prompt: GraderPrompt, text: str, *, run_id: str):
        try:
            return _route_completion(w, endpoint, [], run_id=run_id, read=None, sleep=None, calls=None,
                                     kind=GRADER_CALL_KIND, judge=(prompt, text), scope=self.scope)
        except _ClientUnavailable as exc:  # the reason is the code: judge_needs_gateway on the classic route
            raise GraderError.because(exc.args[0] if exc.args else "judge_unavailable",
                                      "the session judge's route is unavailable") from None

    def ask(self, prompt: GraderPrompt, traces, *, run_id: str) -> Verdict:
        if execution_limits.single_attempt():
            raise execution_limits.ExecutionStopped("session_judge_forbidden")
        try:
            registered = self.prompts.resolve(prompt)
        except PromptRegistryError as exc:
            raise GraderError.because(exc.code, exc.code) from None
        judge = self.build(self.w, self.model, prompt, registered.text, run_id=run_id)
        call = self.calls.open(GRADER_CALL_KIND, prompt=prompt.ref, model=self.model, sha256=prompt.sha256,
                               registry=registered.status)
        try:
            self.calls.sent(GRADER_CALL_KIND)
        except ModelCallCapReached:
            self.calls.close(call)
            raise
        self.calls.used(GRADER_CALL_KIND, None)  # make_judge hands its usage block only to MLflow's telemetry
        try:
            feedback = judge(session=list(traces))
        except Exception as exc:  # the session judge gave no answer: its class only, never the text
            self.calls.close(call)
            raise GraderError(f"{type(exc).__name__}: the session judge failed") from None
        try:
            verdict = judge_verdict(prompt, feedback)
        except GraderError:  # a reply off its choices: the call was made, so it is closed before the error goes up
            self.calls.close(call, answered=True)
            raise
        self.calls.close(call, answered=True)
        return verdict


class GenerateJudge:
    """The generate job's question-quality judge as qualify's callable: ``judge(prompt, fields)`` is the pick,
    one of the prompt's choices. ``model`` is the route name it calls. A judge that gives none raises
    ``GraderError``, which qualify reads as undecidable, never its text."""

    def __init__(self, judge: Judge, *, run_id: str):
        self.judge = judge
        self.model = judge.model
        self.run_id = run_id

    def __call__(self, prompt: GraderPrompt, fields: dict) -> str:
        verdict, _ = self.judge.ask(prompt, fields, run_id=self.run_id)
        return verdict.pick


def _no_answer(brief: DraftBrief) -> str:
    raise DraftFailed(DRAFTER_ERROR)


@dataclass
class FakeDrafter:
    """A drafter for tests: ``answer(brief)`` gives the text, or raises DraftFailed. ``calls``
    records (prompt ref, brief, run_id). Never calls a model."""

    answer: Callable[[DraftBrief], str] = _no_answer
    calls: list[tuple[str, DraftBrief, str]] = field(default_factory=list)
    usage: dict[str, int] | None = None
    registry: str | None = None  # the prompt status it reports, as LlmDrafter's

    def complete(self, prompt: GraderPrompt, brief: DraftBrief, *, run_id: str) -> str:
        self.calls.append((prompt.ref, brief, run_id))
        return self.answer(brief)


def draft_text(brief: DraftBrief, *, drafter: Drafter, run_id: str) -> str:
    """The drafter's text for one brief, with ``prompts.DRAFT_TEXT``. The one call site of
    ``Drafter.complete``: ``TypeError`` before any call unless ``brief`` is a ``DraftBrief`` (built by
    ``recommend.brief.build_draft_brief``, the only maker of one). Raises ``DraftFailed`` for no
    usable text; any other drafter exception is ``drafter_error``."""
    from genie_one_eval.recommend.brief import DraftBrief  # here: recommend/ imports this module

    if type(brief) is not DraftBrief:
        raise TypeError("draft_text takes a DraftBrief, built by build_draft_brief")
    try:
        text = drafter.complete(DRAFT_TEXT, brief, run_id=run_id)
    except execution_limits.ExecutionStopped:
        raise
    except DraftFailed as exc:
        if exc.args[:1] and exc.args[0] in DRAFT_FAILURES:
            raise
        raise DraftFailed(DRAFTER_ERROR) from None
    except Exception:  # a drafter's own failure: its class and text stay out of the record
        raise DraftFailed(DRAFTER_ERROR) from None
    if not isinstance(text, str) or not text.strip():
        raise DraftFailed(DRAFTER_REFUSED)
    return text


def ai_score(obs: Observation, check_id: str, prompt: GraderPrompt, fields: dict, ctx: SlotContext) -> Score:
    """One AI check on one repeat: its verdict (pass or fail, JUDGE-1) with the verdict in the evidence, or not
    evaluable with the reason. A grader error never stops the run."""

    def score(outcome: str, reason: str | None = None, **evidence) -> Score:
        return Score(
            run_id=obs.run_id,
            question_id=obs.question_id,
            repeat=obs.repeat,
            check_id=check_id,
            outcome=outcome,
            reason=reason,
            grader_kind="ai",
            grader_ref=prompt.ref,
            evidence=evidence,
        )

    if not ctx.llm_endpoint or ctx.grader is None:
        return score("not_evaluable", NO_LLM_ENDPOINT)
    try:
        verdict = ctx.grader.grade(prompt, fields, run_id=ctx.run_id,
                                   at=(obs.question_id, obs.repeat, persona_key(obs.persona)))
    except GraderError as exc:
        return score("not_evaluable", exc.reason, error=str(exc)[:200], prompt=prompt.ref)
    answer = "pass" if verdict.passed else "fail"
    return score(
        judged_outcome(check_id, verdict=answer),  # JUDGE-1: the verdict is the outcome, counted as any check's
        verdict=answer,
        rationale=verdict.rationale[:1000],
        prompt=prompt.ref,
        prompt_hash=prompt.sha256,
        **({"prompt_uri": verdict.uri} if verdict.uri else {}),
    )
