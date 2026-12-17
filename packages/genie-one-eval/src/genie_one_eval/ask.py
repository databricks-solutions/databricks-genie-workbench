"""One question's ask, as a package function.

The asking run's child (``group_ask.run_child``) loops over questions and personas and calls these functions; the app's
interactive asks (the Chat track) will call the same ones. Nothing here imports ``pipeline``, and nothing here reads
the job's ``Services``: a caller passes the target or token provider, the run's pins, the store and the clock.

The labelling (``persona_ask.labelled``) and the fail-closed record (``persona_ask.unavailable``) live in ``persona_ask``
only, so no caller carries a second copy. A persona never asks through the base target
.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from genie_one_eval import persona_ask
from genie_one_eval.contracts.observation import Observation, ObservationError
from genie_one_eval.contracts.live import RUN_AS_USER
from genie_one_eval.persona_ask import BASE, Route
from genie_one_eval.rules.asks import continued
from genie_one_eval.targets import run_target


@dataclass(frozen=True)
class Pins:
    """The run's pins sent on every API ask: the warehouse, and the question set's zone or None
    (the zone is then absent from the body)."""

    warehouse_id: str
    user_timezone: str | None = None


def persona_key(persona: str | None) -> str:
    """A question's persona as the route reads it: ``base``, or the persona_id. The question set's unset ``default``
    is the base identity."""
    return BASE if persona in (None, "", "default", BASE) else persona


def build_api_target(*, host: str, token_provider, pins: Pins, transport=None, sleep=None):
    """The Genie One API ask target pinned to ``pins`` (serving/genie_one_api 1.2). The base target and every persona's
    token copy come from this one build, so every ask carries the same pins."""
    from genie_one_eval.targets.genie_one_api import ApiAskTarget

    kwargs = {} if sleep is None else {"sleep": sleep}
    return ApiAskTarget(host=host, token_provider=token_provider, warehouse_id=pins.warehouse_id,
                        user_timezone=pins.user_timezone, transport=transport, **kwargs)


# A question the child couldn't ask is that question's observation (status error), never a failed task, and a
# scripted turn the target raised on is its turn's observation the same way: the code is one of these, chosen by the
# error's class; the words are fixed, and the error's own message is never recorded (it may carry a URL).
ASK_ERROR_CODES = ("timeout", "transport", "ask_raised")
ASK_ERROR_WORDS = {
    "timeout": "Genie One took too long to answer, so this question has no answer.",
    "transport": "Genie One couldn't be reached for this question, so it has no answer.",
    "ask_raised": "This question couldn't be asked: an error stopped it before Genie One answered.",
}
ASK_ERROR_RETRYABLE = frozenset({"timeout", "transport"})


def ask_error_code(exc: BaseException) -> str:
    """The allow-listed code for a question the child couldn't ask, by the class of its error (never its message)."""
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, (ConnectionError, OSError)):
        return "transport"
    return "ask_raised"


def failed_ask(exc: BaseException, *, run_id: str, question_id: str, repeat: int, identity: str,
               now: datetime) -> Observation:
    """The observation of one question the child couldn't ask (the per-question failure): status error, the
    fixed words for its code, no polls. The persona and run_as are set by the caller, as for every ask."""
    code = ask_error_code(exc)
    return Observation(run_id=run_id, question_id=question_id, repeat=repeat, identity=identity, status="error",
                       error=ObservationError(code=code, message=ASK_ERROR_WORDS[code],
                                              retryable=code in ASK_ERROR_RETRYABLE),
                       asked_at=now, error_at=now, polls=0)


PREVIEW_OFF = "http_404"  # the Genie One API answers 404 for every call while its workspace preview is off
ROLE_ACCESS_REFUSED = ("http_401", "http_403")  # A persona's ask refused on access, recorded persona_unavailable


def ask_question(question: str, *, run_id: str, identity: str, question_id: str, repeat: int, route: Route, store,
                 now: datetime, alone: bool = False, order_sensitive: bool = False, raw_sink=None,
                 spec: list[dict] | None = None, fallback=None, on_fallback=None,
                 conversation_id: str | None = None, turn: int | None = None,
                 session_id: str | None = None, switch=None, api_target=None) -> Observation:
    """One repeat of one question along its route, recorded through ``store.upsert_observation``. An unavailable
    route is recorded as an error with code ``persona_unavailable`` and asks nothing; any other is asked and labelled
    with its persona (``base`` with no role, or the persona and its role group).

    When the route's API ask answers 404 (preview off), the question is asked through ``fallback`` (the
    MCP target) and ``on_fallback`` is called once, so the run records ``api_target_unavailable``. No other failure
    falls back.

    A scripted conversation's turn passes its Genie One ``conversation_id`` (sent only when it is
    set, so a target without the argument still works for a question outside a conversation), its 1-based ``turn`` and
    its simulated ``session_id``; the observation carries all three."""
    if route.unavailable:
        obs = persona_ask.unavailable(run_id=run_id, question_id=question_id, repeat=repeat, identity=identity,
                                      persona=route.persona, run_as=route.run_as, now=now, reason=route.reason)
    else:
        ask_args = dict(identity=identity, run_id=run_id, question_id=question_id, repeat=repeat,
                        order_sensitive=order_sensitive, raw_sink=raw_sink, spec=spec)
        if conversation_id is not None:
            ask_args["conversation_id"] = conversation_id
        answered = route.target.ask(question, **ask_args)
        if fallback is not None and answered.error is not None and answered.error.code == PREVIEW_OFF:
            answered = fallback.ask(question, **ask_args)
            if on_fallback is not None:
                on_fallback()
        # The in-process path's switch. The MCP route's guardrail refused this repeat; when the run is on the API
        # after it (this refusal switched it, or it had switched already: RunTargetSwitch decides), the repeat is asked
        # again through the API.
        if (switch is not None and api_target is not None and run_target.refuses(answered)
                and switch.reask(question_id=question_id, repeat=repeat)):
            answered = api_target.ask(question, **ask_args)
        if route.persona != BASE and answered.error is not None and answered.error.code in ROLE_ACCESS_REFUSED:
            # A persona whose ask is refused on access is unavailable, never retried as base
            answered = persona_ask.unavailable(run_id=run_id, question_id=question_id, repeat=repeat,
                                               identity=identity, persona=route.persona, run_as=route.run_as,
                                               now=answered.asked_at, reason="role_access_refused")
        answered = continued(conversation_id, answered)  # A follow-up answered outside its conversation
        obs = persona_ask.labelled(answered.model_copy(update={"asked_alone": alone}), route.persona, route.run_as)
    if turn is not None or session_id is not None:  # A scripted conversation's turn (observation 1.7)
        obs = obs.model_copy(update={"turn": turn, "session_id": session_id})
    store.upsert_observation(obs, created_at=now)
    return obs


# --- the live ask (Chat 3; api 1.90, serving genie_one_api 1.2): the one ask path both faces call ------------

ERROR_WORDS = {
    "conversation_busy": "Genie One is still answering an earlier question in this conversation. Wait for it to finish, "
                         "then ask again.",
    "credential_unusable": "Your sign-in to Genie One didn't work. Sign in again, then ask again.",
    "stream_incomplete": "Genie One's answer was cut off. Read it back, or ask again.",
    "timeout": "Genie One is taking too long to answer. Ask again in a moment.",
    "transport": "Genie One couldn't be reached. Ask again in a moment.",
    "response_failed": "Genie One couldn't answer this question.",
    "invalid_request": "This question can't be asked: check that it isn't blank and is under 25,000 bytes.",
    "not_sent": "The question wasn't sent.",
}


def error_words(code: str) -> str:
    """The words for an error class, for the person. Never the response text, a token or a status line of the API."""
    if code in ERROR_WORDS:
        return ERROR_WORDS[code]
    if isinstance(code, str) and code.startswith("http_") and code[5:].isdigit():
        return f"Genie One refused the question (status {code[5:]})."
    return "Genie One didn't answer this question."


def live_ask(target, question: str, *, identity: str, run_id: str, question_id: str, repeat: int = 1,
             conversation_id: str | None = None):
    """One question asked as the caller, through the target's streaming ask. Returns the stream: ``events()`` relays it, ``finish()`` gives its observation."""
    return target.ask_stream(question, identity=identity, run_id=run_id, question_id=question_id, repeat=repeat,
                             conversation_id=conversation_id)


def finish_live(stream, *, store, now=None):
    """The live ask's observation, recorded as the user at the base persona (observation 1.18). Ask writes no trace:
    the trace is written by the caller that owns the run's traces (the app's live-ask service), which then writes the
    trace's ID back onto this observation. ``store`` gets the observation; its return is the observation as recorded."""
    obs = stream.finish().model_copy(update={"persona": BASE, "run_as": RUN_AS_USER})
    store.upsert_observation(obs, created_at=now)
    return obs
