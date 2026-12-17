"""The AI checks as judges inside ``mlflow.genai.evaluate`` (mlflow_conventions 1.9 ``judges.grade``).

grade runs the cascade twice over the same evidence:

1. ``Requests`` is the first pass's grader. It records each AI check's fields for its repeat, and the check is not
   evaluable ``no_trace`` (not judged yet). Those rows go to Delta before any MLflow call, so the exact checks stand
   whatever MLflow does.
2. ``evaluate`` runs one scorer per check (``scorers/feedback.py``). An AI check's scorer judges the recorded fields
   on that repeat's verified trace (``judge_feedback``, through ``scorers.ai.Judge``) and returns its Feedback: the
   value is the row's outcome, pass or fail; ``g1e.verdict`` holds the exact answer, beside the rationale and
   the prompt's ref, hash and registry status.
3. ``verdicts`` reads the answers back from evaluate's result. ``Replay`` is the second pass's grader: it gives each
   AI check its verdict, or the reason it has none, so the cascade's deferrals and repeat-0 verdicts come out as
   before, from the judges' answers.

A repeat with no verified trace isn't judged (``no_trace``). A judge that fails is ``grader_error``, or its named
cause (``prompt_mismatch``, the one registry refusal that is still an error; PR-1: an off registry is not a failure,
the pin's text is judged on, and ``g1e.prompt_registry`` says off). Neither stops the run.
"""

from __future__ import annotations

import hashlib
import json
import threading
from dataclasses import dataclass, field
from typing import Any

from mlflow.entities import AssessmentSource, Feedback

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.contracts.score import LEGACY_UNCALIBRATED, judged_outcome
from genie_one_eval.scorers.ai import GraderError, Judge, Verdict
from genie_one_eval.scorers.context import MetadataReader
from genie_one_eval.scorers.prompts import GraderPrompt

NO_TRACE = "no_trace"
Key = tuple[str, int, str, str]  # (question_id, repeat, check_id, persona); an AI check's id is its prompt's id, a rubric item's its rubric check


def _digest(fields: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(fields, sort_keys=True, default=str).encode()).hexdigest()


@dataclass(frozen=True)
class Asked:
    prompt: GraderPrompt
    fields: dict[str, Any]
    digest: str


def feedback_fields(entry: dict) -> dict:
    """MLflow attaches IDs and metadata when logging; compare only the emitted fields."""
    metadata = entry.get("metadata") or {}
    return {
        "name": entry.get("assessment_name"),
        "source": entry.get("source"),
        "feedback": entry.get("feedback"),
        "rationale": entry.get("rationale"),
        "metadata": {k: metadata.get(k) for k in conventions.FEEDBACK_METADATA if k != conventions.REASON},
    }


def _feedback_digest(asked: Asked, entry: dict) -> str:
    """Bind the exact pick (several picks mean pass) and its evidence to the request, in memory only."""
    return _digest({"request": asked.digest, **feedback_fields(entry)})


@dataclass
class Requests:
    """The first pass's grader: each AI check's fields by repeat, and why a judge call failed (``failed``, set by
    ``judge_feedback`` on evaluate's worker threads)."""

    asked: dict[Key, Asked] = field(default_factory=dict)
    failed: dict[Key, str] = field(default_factory=dict)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    _run_id: str | None = field(default=None, init=False, repr=False)
    _issued: dict[Key, str | None] = field(default_factory=dict, init=False, repr=False)

    def grade(self, prompt: GraderPrompt, fields: dict[str, Any], *, run_id: str, at: tuple[str, int, str],
              check: str | None = None) -> Verdict:
        key = (at[0], int(at[1]), check or prompt.id, at[2])
        request = Asked(prompt, fields, _digest(fields))
        with self._lock:
            if self._run_id is None:
                self._run_id = run_id
            if self._run_id != run_id:
                raise GraderError("requests belong to another run")
            if self.asked.setdefault(key, request) != request:
                self.failed[key] = "grader_error"
                raise GraderError("conflicting judge requests for one check")
        raise GraderError.because(NO_TRACE, "not judged yet: the judge runs in evaluate")

    def fail(self, key: Key, reason: str) -> None:
        with self._lock:
            self.failed[key] = reason


def judge_feedback(requests: Requests, key: Key, judge: Judge, *, run_id: str, evaluation_id: str) -> Feedback:
    """The judge's Feedback for one recorded request. A judge error is recorded on ``requests`` and raised, so
    MLflow logs a scorer error and the row has no verdict."""
    asked = requests.asked[key]
    try:
        if run_id != requests._run_id or asked.digest != _digest(asked.fields):
            raise GraderError("the judge's request changed after the first pass")
        # Scorers can run concurrently. Reserve the request before the call; never hold the lock across it.
        with requests._lock:
            if reason := requests.failed.get(key):
                raise GraderError.because(reason, "the judge request is unavailable")
            if key in requests._issued:
                raise GraderError("the same judge request was dispatched twice")
            requests._issued[key] = None
        verdict, registered = judge.ask(asked.prompt, asked.fields, run_id=run_id)
    except GraderError as exc:
        requests.fail(key, exc.reason)
        raise
    answer = verdict.pick or ("pass" if verdict.passed else "fail")
    # The pin is recorded either way; the registry version only when the registry was on (its uri is None off)
    metadata = {conventions.CHECK_ID: key[2], conventions.SCORER_VERSION: str(asked.prompt.version),
                conventions.EVALUATION_ID: evaluation_id, conventions.REASON: None,
                conventions.GRADER_MODEL: judge.model, conventions.PROMPT: asked.prompt.ref,
                conventions.PROMPT_HASH: asked.prompt.sha256, conventions.PROMPT_REGISTRY: registered.status,
                conventions.VERDICT: answer,
                **({conventions.PROMPT_URI: registered.uri} if registered.uri else {})}
    # JUDGE-1 (mlflow_conventions 1.69): the Feedback's value is the judge's verdict, as its scores row's outcome
    value = judged_outcome(key[2], verdict=answer if verdict.pick is None else None, pick=verdict.pick)
    feedback = Feedback(name=key[2], value=value, rationale=verdict.rationale[:1000] or f"{key[2]} {answer}",
                        source=AssessmentSource(source_type="LLM_JUDGE", source_id=asked.prompt.ref), metadata=metadata)
    digest = _feedback_digest(asked, feedback.to_dictionary())
    with requests._lock:
        requests._issued[key] = digest
    return feedback


def _verdict(prompt: GraderPrompt, assessment: dict) -> Verdict:
    """One landed judge Feedback as the Verdict the cascade reads, or ``GraderError``."""
    metadata = assessment.get("metadata") or {}
    answer, uri = metadata.get(conventions.VERDICT), metadata.get(conventions.PROMPT_URI)
    rationale = assessment.get("rationale") if isinstance(assessment.get("rationale"), str) else ""
    if prompt.choices:
        if answer not in prompt.choices:
            raise GraderError("the judge's answer isn't one of its choices")
        return Verdict(passed=False, rationale=rationale, pick=answer, uri=uri)
    if answer not in ("pass", "fail"):
        raise GraderError("the judge's answer is neither pass nor fail")
    return Verdict(passed=answer == "pass", rationale=rationale, uri=uri)


def verdicts(requests: Requests, landed: dict[tuple[str, str], list[dict]], traced: dict[tuple[str, str, str], str],
             judged: set[str]) -> dict[Key, Verdict | GraderError]:
    """Each request's verdict from evaluate's result (``landed``, by trace and name), or why it has none:
    ``no_trace`` when its repeat has no trace evaluate judged (``judged``), the judge's recorded cause, or
    ``grader_error`` when no single valued Feedback landed."""
    out: dict[Key, Verdict | GraderError] = {}
    for key, asked in requests.asked.items():
        question_id, repeat, check_id, persona = key
        trace_id = traced.get((question_id, str(repeat), persona))
        if trace_id is None or trace_id not in judged:
            out[key] = GraderError.because(NO_TRACE, "the repeat has no verified trace to judge on")
            continue
        if key in requests.failed:
            out[key] = GraderError.because(requests.failed[key], "the judge failed")
            continue
        got = landed.get((trace_id, check_id), [])
        if len(got) != 1 or (got[0].get("feedback") or {}).get("value") is None:
            out[key] = GraderError("no single judge verdict landed")
            continue
        issued = requests._issued.get(key)
        # Historical direct reads have no evaluation key. A current evaluation always needs its own call.
        legacy = (key not in requests._issued and got[0]["feedback"]["value"] == LEGACY_UNCALIBRATED
                  and conventions.EVALUATION_ID not in (got[0].get("metadata") or {}))
        if not legacy and issued != _feedback_digest(asked, got[0]):
            out[key] = GraderError("the landed Feedback isn't the judge's answer for this request")
            continue
        try:
            out[key] = _verdict(asked.prompt, got[0])
        except GraderError as exc:
            out[key] = exc
    return out


def unjudged(requests: Requests, why: str) -> dict[Key, GraderError]:
    """Every request without a verdict, for ``why`` (evaluate didn't run, or failed as a whole)."""
    return {key: GraderError(why) for key in requests.asked}


@dataclass
class Replay:
    """The second pass's grader: the verdict evaluate returned for the same request, or its error. A request the
    first pass didn't make, or made with other fields, has none (``grader_error``): never a guess."""

    requests: Requests
    answers: dict[Key, Verdict | GraderError]

    def grade(self, prompt: GraderPrompt, fields: dict[str, Any], *, run_id: str, at: tuple[str, int, str],
              check: str | None = None) -> Verdict:
        key = (at[0], int(at[1]), check or prompt.id, at[2])
        asked = self.requests.asked.get(key)
        if run_id != self.requests._run_id or asked is None or asked.prompt != prompt or asked.digest != _digest(fields):
            raise GraderError("the replay asked for a request the first pass didn't make")
        got = self.answers.get(key)
        if isinstance(got, Verdict):
            return got
        raise got if isinstance(got, GraderError) else GraderError("no verdict")


class MemoMetadata:
    """A metadata reader whose every read, answer or error, is kept, so the replay reads what the first pass read
    and nothing twice."""

    def __init__(self, inner: MetadataReader):
        self.inner = inner
        self._seen: dict[tuple, tuple[bool, Any]] = {}

    def _read(self, key: tuple, read):
        if key not in self._seen:
            try:
                self._seen[key] = (True, read())
            except Exception as exc:  # noqa: BLE001 -- kept and raised again, as the reader raised it
                self._seen[key] = (False, exc)
        ok, value = self._seen[key]
        if ok:
            return value
        raise value

    def table(self, full_name: str):
        return self._read(("table", full_name), lambda: self.inner.table(full_name))

    def page(self, page_id: str):
        return self._read(("page", page_id), lambda: self.inner.page(page_id))

    def privileges(self, securable_type: str, full_name: str, principal: str):
        return self._read(("privileges", securable_type, full_name, principal),
                          lambda: self.inner.privileges(securable_type, full_name, principal))
