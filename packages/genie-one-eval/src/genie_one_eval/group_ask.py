"""ADR-118 (ID-5 step A): a run's asks as its asking groups, through one-time asking runs.

The ask task (the app service principal) is the submitter and the reader. For each asking group it submits one
one-time run (``POST /api/2.2/jobs/runs/submit`` with ``run_as.group_name``), made of a clearing task and one task per
slice of questions, chained so the group's asks never overlap. Each task runs ``jobs/run_ask_as_group.py`` as the
group. The group never asks who it is (the scim/Me rule): its workspace ID comes from the notebook's context and
everything else from its parameters. The child writes no table; it exits with its observations, and the submitter
reads each task's output through ``runs/get-output`` and writes the observations itself.

Nothing here reads a key: the asking run gets question texts, repeats and the order flag, never expectations, reference
SQL or result shapes. Grade re-hashes large results from the raw answer, so no shape is sent at ask time.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Mapping, Protocol

from genie_one_eval.ask import ASK_ERROR_CODES, ASK_ERROR_RETRYABLE, ASK_ERROR_WORDS, ask_error_code, failed_ask  # noqa: F401
from genie_one_eval.contracts.observation import TARGETS, Observation
from genie_one_eval.contracts.run import KIND_APP, AskingGroup, RunConfig
from genie_one_eval.contracts.target import API, MCP, TargetRecord
from genie_one_eval.errors import PreflightError
from genie_one_eval.jobs import execution_limits

BASE = "base"  # the persona key of a base question (ask.BASE)
SLICE_SIZE = 10  # questions per asking task
MAX_TASKS = 100  # one run's task ceiling: the clearing task and every slice
OUTPUT_LIMIT = 5 * 1024 * 1024  # runs/get-output returns the first 5 MB; a truncated output fails the step
SUBMIT_ATTEMPTS = 3  # a transient submit failure is retried with the same idempotency token
POLL_S = 10.0
MAX_POLLS = 2000  # about five hours at POLL_S: past that the asking run is treated as lost
TERMINAL = ("TERMINATED", "SKIPPED", "INTERNAL_ERROR")
CHILD_NOTEBOOK = "run_ask_as_group"  # beside run_ask.py, in the same jobs/ folder
TASK_TIMEOUT_S = 7200
RUN_TIMEOUT_S = 14400
SINGLE_RUN_CAP_S = 720
SUBMIT_RESERVE_S = 20
SINGLE_QUESTION_COUNTS = (2, 3)
MODE_AGENT = "agent"  # ADR-118 (AU-4 decision 2): one Genie Agent hand-off question, asked as the group; nothing cleared
CHILD_KEYS = ("mode", "run_id", "group_name", "group_id", "warehouse_id", "guard_at", "items", "alone", "concurrency",
              "agent_id", "question", "target")  # target: mcp | api, handed down by the submitter, never decided here
MCP_MISSING = "missing"  # the probe's status when the group can't list Genie One's tools
_MCP_MISSING = re.compile(r"genie_one_mcp missing(?: \(http (\d{3})\))?")


def mcp_missing_words(http_status) -> str:
    """The task's words when the group's probe says missing: nothing is cleared or asked. The HTTP status is a
    number, never the server's text, so the submitter can record the probe from the words."""
    suffix = f" (http {int(http_status)})" if isinstance(http_status, int) else ""
    return f"genie_one_mcp missing{suffix}"


def clearing_words(record: dict) -> str:
    """The clearing task's words when its clearing stops (the asking run's history): a fixed code and the two
    counts, never a conversation ID. The submitter reads the record back from these words (clearing_record)."""
    def count(value) -> str:
        return str(int(value)) if isinstance(value, int) and not isinstance(value, bool) else "unknown"

    return f"genie_one_history {record.get('reason') or 'error'} deleted={count(record.get('deleted'))} " \
           f"failed={count(record.get('failed'))}"


_CLEARING_WORDS = re.compile(r"genie_one_history (\w+) deleted=(\d+|unknown) failed=(\d+|unknown)")


def clearing_record(clear_output: dict | None, failure: str | None) -> dict:
    """The asking run's history (asking_runs[].history, uc comment X.next): the clearing task's own record when it
    cleared, else the record its failure words name, else not_cleared with the reason error and unknown counts."""
    history = (clear_output or {}).get("history")
    if isinstance(history, dict) and history.get("status") == "cleared":
        return {"status": "cleared", "deleted": history.get("deleted"), "failed": 0, "reason": None}
    found = _CLEARING_WORDS.search(failure or "")
    if found is not None:
        counted = [None if c == "unknown" else int(c) for c in found.group(2, 3)]
        return {"status": "not_cleared", "deleted": counted[0], "failed": counted[1], "reason": found.group(1)}
    return {"status": "not_cleared", "deleted": None, "failed": None, "reason": "error"}


def missing_probe(failure: str | None) -> dict | None:
    """The probe record a failed asking run's words name, or None when they name no missing probe."""
    found = _MCP_MISSING.search(failure or "")
    if found is None:
        return None
    return {"status": MCP_MISSING, "http_status": int(found.group(1)) if found.group(1) else None, "tools": []}


class AskingError(PreflightError):
    """The asking run failed or can't be read. The message is the words the run shows (runs.error becomes
    ``ask: <words>``): the asking run's own error and where it stopped, never a traceback or a token. It is a
    PreflightError so run_phase records the words rather than the class name."""


class JobsApi(Protocol):
    """The Jobs calls the submitter makes, as the app service principal."""

    def submit(self, body: dict) -> dict: ...  # POST runs/submit: {"run_id": int}

    def get_run(self, run_id: int) -> dict: ...  # runs/get

    def get_output(self, task_run_id: int) -> dict: ...  # runs/get-output


@dataclass(frozen=True)
class RunnerContext:
    """The runner job's own deployed settings, read from the job (its environment spec, the same wheel and pins) and
    the notebook's context (the child notebook beside this one)."""

    child_notebook_path: str
    environments: tuple[dict, ...]
    environment_key: str


@dataclass(frozen=True)
class Item:
    """One question's repeat, as the asking run receives it. A scripted conversation is one item too: its turns
    (``turns``, the question texts in order) are one session, asked in one Genie One conversation, and never split
    across slices. ``goal`` and ``session_id`` are its scenario's and the session's ID, given by the submitter."""

    question_id: str
    question: str
    repeat: int
    order_sensitive: bool
    persona: str
    alone: bool
    turns: tuple[str, ...] = ()
    goal: str = ""
    session_id: str = ""


# --- who asks what -------------------------------------------------------------------------------------------------

def group_for(persona: str, config: RunConfig, registry: Mapping[str, Any]) -> AskingGroup:
    """The asking group of one question's persona. A base question asks as the run's one chosen (or default) group; a
    persona asks as the group named by its role group, which must be one of the run's asking groups."""
    groups = config.asking_groups
    if persona == BASE:
        base = [g for g in groups if g.source != "persona"]
        if len(base) != 1:
            raise AskingError("asking_groups: a run names one chosen or default group for its base questions")
        return base[0]
    row = registry.get(persona)
    if row is None:
        raise AskingError(f"persona {persona}: not registered for this scope, so no asking group")
    found = [g for g in groups if g.group_name == row.role_group]
    if len(found) != 1:
        raise AskingError(f"persona {persona}: its group is not among the run's asking groups")
    return found[0]


def start_fields(config: RunConfig) -> dict[str, str]:
    """What a new run records as its asker (ID-5 item 4): the kind ``group`` for a run that asks as groups, and the
    chosen group's ID and name, read from the run's asking groups. A run with no groups keeps its kind as it was."""
    if not config.asking_groups:  # refused before any start (no_asking_group); the kind it would keep is the app's
        return {"eval_identity": KIND_APP}
    chosen = [g for g in config.asking_groups if g.source == "chosen"] or [config.asking_groups[0]]
    return {"eval_identity": "group", "eval_principal": chosen[0].group_id, "eval_principal_name": chosen[0].group_name}


# --- planning --------------------------------------------------------------------------------------------------------

def _chunks(seq: list, size: int) -> list[list]:
    return [seq[i:i + size] for i in range(0, len(seq), size)]


def plan_slices(items: list[Item], slice_size: int = SLICE_SIZE) -> list[tuple[bool, list[Item]]]:
    """The asking tasks' slices, in order: ordinary slices first (asked with the group's concurrency), then one slice
    per hand-off-prone item (asked alone). A run stays under MAX_TASKS: the slice size grows if it must."""
    ordinary = [i for i in items if not i.alone]
    alone = [i for i in items if i.alone]
    size = max(1, slice_size)
    while 1 + len(_chunks(ordinary, size)) + len(alone) > MAX_TASKS:
        size += 1
    if not ordinary and not alone:
        return []
    slices = [(False, c) for c in _chunks(ordinary, size)]
    slices += [(True, [i]) for i in sorted(alone, key=lambda i: (i.repeat, i.question_id))]
    return slices


def idempotency_token(run_id: str, group_id: str, attempt: int) -> str:
    """``g1e-<digest>-<attempt>``: 64 characters at most. The same run, group and attempt always give the same token, so a
    retried submit (or a repaired ask task) returns the run it made, never a second one."""
    digest = hashlib.sha256(f"{run_id}|{group_id}".encode()).hexdigest()[:40]
    return f"g1e-{digest}-{attempt}"


def child_params(*, mode: str, run_id: str, group: AskingGroup, warehouse_id: str, guard_at: str, concurrency: int,
                 items: Iterable[Item] = (), alone: bool = False, target: str = MCP) -> dict[str, str]:
    """A child task's base parameters. Strings only (Jobs parameters are strings); the items are the question texts and
    the repeat, never a key. ``target`` is the Genie One target the asks go through, decided by the submitter."""
    if target not in TARGETS:
        raise ValueError("target: must be mcp or api")
    # An old wheel ignores extra widgets, but rejects an unknown mode before probing, clearing or asking.
    if execution_limits.single_attempt():
        mode = execution_limits.bounded_mode(mode)
    return {
        "mode": mode, "run_id": run_id, "group_name": group.group_name, "group_id": group.group_id,
        "warehouse_id": warehouse_id, "guard_at": guard_at, "concurrency": str(max(1, concurrency)),
        "alone": "true" if alone else "false", "target": target,
        "items": json.dumps([_item_doc(i) for i in items], sort_keys=True),
    }


def _item_doc(item: Item) -> dict:
    """One item as the child reads it: the question text and repeat (a conversation's turns, goal and session ID too)."""
    doc = {"question_id": item.question_id, "question": item.question, "repeat": item.repeat,
           "order_sensitive": item.order_sensitive, "persona": item.persona}
    if item.turns:
        doc.update({"turns": list(item.turns), "goal": item.goal, "session_id": item.session_id})
    return doc


def submit_body(*, run_id: str, group: AskingGroup, token: str, ctx: RunnerContext,
                tasks: list[tuple[str, dict]], viewer: str | None = None) -> dict:
    """The one-time run: each task is a child notebook task on the job's own environment, chained in order. Its access
    list gives CAN_VIEW to the group, and to the person who started the run (``runs.triggered_by``, ADR-118 step C): the
    asking run's page and error are theirs to read. No one else is added here."""
    specs = []
    previous = None
    for key, params in tasks:
        spec = {"task_key": key, "environment_key": ctx.environment_key, "timeout_seconds": TASK_TIMEOUT_S,
                "notebook_task": {"notebook_path": ctx.child_notebook_path, "base_parameters": params}}
        if previous is not None:
            spec["depends_on"] = [{"task_key": previous}]
        specs.append(spec)
        previous = key
    acl = [{"group_name": group.group_name, "permission_level": "CAN_VIEW"}]
    if viewer:
        acl.append({"user_name": viewer, "permission_level": "CAN_VIEW"})
    return {"run_name": f"g1e {run_id} as {group.group_name}"[:200], "idempotency_token": token,
            "run_as": {"group_name": group.group_name}, "environments": list(ctx.environments),
            "tasks": specs, "timeout_seconds": RUN_TIMEOUT_S, "access_control_list": acl}


# --- submitting and reading --------------------------------------------------------------------------------------------

def check_single_config(config: RunConfig) -> None:
    """The bounded wheel admits one base group, one repeat and no opt-out from the history check."""
    if (len(config.asking_groups) != 1 or config.asking_groups[0].source not in ("chosen", "default")
            or type(config.repeats) is not int or config.repeats != 1
            or type(config.concurrency) is not int or config.concurrency != 1 or config.clear_history is not True):
        raise AskingError("single_attempt: expected one group, repeat and worker with history checking enabled")


def checked_child_mode(workspace_id: str, mode: str) -> str:
    """Check the wire mode before constructing a notebook client and at direct child dispatch."""
    execution_limits.check_child(workspace_id)
    if execution_limits.single_attempt():
        for operation in ("clear", "ask"):
            if mode == execution_limits.bounded_mode(operation):
                return operation
    elif mode in ("clear", "ask", MODE_AGENT):
        return mode
    raise execution_limits.ExecutionStopped("execution_window_wrong_child")


def _single_items(params: Mapping[str, str], mode: str) -> list[dict]:
    """Validate the same wire shape before submission and in the child, before even the probe."""
    if (params.get("target") != MCP or params.get("concurrency") != "1"
            or params.get("alone") != ("true" if mode == "ask" else "false")
            or not params.get("guard_at") or not params.get("warehouse_id")):
        raise AskingError("single_attempt: expected an isolated MCP task")
    try:
        items = json.loads(params["items"])
    except (KeyError, TypeError, ValueError):
        raise AskingError("single_attempt: unreadable task items") from None
    if not isinstance(items, list) or len(items) != int(mode == "ask"):
        raise AskingError("single_attempt: unexpected task size")
    for item in items:
        if (not isinstance(item, dict) or set(item) != {"question_id", "question", "persona", "order_sensitive", "repeat"}
                or item["persona"] != BASE or type(item["repeat"]) is not int or item["repeat"] != 1
                or not all(isinstance(item[k], str) and item[k].strip() for k in ("question_id", "question"))):
            raise AskingError("single_attempt: expected a single base question")
    return items


def _single_timeout() -> int:
    seconds = min(SINGLE_RUN_CAP_S, execution_limits.remaining_seconds() - SUBMIT_RESERVE_S)
    if seconds <= 0:
        raise AskingError("single_attempt: no time left to submit the asking run")
    return seconds


def _single_request(body: dict) -> dict:
    tasks = body["tasks"]
    ids = set()
    for n, task in enumerate(tasks):
        params = task["notebook_task"]["base_parameters"]
        mode = "ask" if n else "clear"
        if params["mode"] != execution_limits.bounded_mode(mode):
            raise AskingError("single_attempt: expected clearing followed by asks")
        ids.update(item["question_id"] for item in _single_items(params, mode))
    if len(ids) not in SINGLE_QUESTION_COUNTS or len(ids) != len(tasks) - 1:
        raise AskingError("single_attempt: expected two or three distinct questions")
    seconds = _single_timeout()
    return {**body, "timeout_seconds": seconds, "queue": {"enabled": False},
            "tasks": [{**t, "timeout_seconds": seconds, "max_retries": 0, "retry_on_timeout": False,
                       "disable_auto_optimization": True} for t in tasks]}


def _submit(jobs: JobsApi, body: dict, sleep: Callable[[float], None]) -> int:
    """One call for a bounded run; normally retry with the same token."""
    if execution_limits.single_attempt():
        request = _single_request(body)
        try:
            run_id = jobs.submit(request)["run_id"]
        except Exception:  # noqa: BLE001 - an ambiguous receipt must never trigger a second submission
            raise AskingError("single_attempt: asking run submission outcome unknown") from None
        if type(run_id) is not int or run_id <= 0:
            raise AskingError("single_attempt: asking run ID unknown")
        return run_id
    last: Exception | None = None
    for attempt in range(SUBMIT_ATTEMPTS):
        try:
            return int(jobs.submit(body)["run_id"])
        except Exception as exc:  # noqa: BLE001 - any failure of the call is retried, then named by its class
            last = exc
            if attempt + 1 < SUBMIT_ATTEMPTS:
                sleep(2.0 ** attempt)
    raise AskingError(f"submit failed after {SUBMIT_ATTEMPTS} tries; the asking run wasn't started") from last


def _wait(jobs: JobsApi, run_id: int, sleep: Callable[[float], None], poll_s: float) -> dict:
    single = execution_limits.single_attempt()
    for _ in range(MAX_POLLS):
        if single:
            execution_limits.remaining_seconds()
        run = jobs.get_run(run_id)
        if (run.get("state") or {}).get("life_cycle_state") in TERMINAL:
            return run
        sleep(min(poll_s, execution_limits.remaining_seconds()) if single else poll_s)
    raise AskingError(f"asking run {run_id} didn't finish in time")


def _words(run: dict, out: dict, run_id: int) -> str:
    """The asking run's error in words (the step fails with them, so the run page shows them)."""
    state = run.get("state") or {}
    text = out.get("error") or state.get("state_message") or "the asking task stopped without an error message"
    return f"asking run {run_id} failed: {str(text)[:2000]}"


# a task that waits on a failed or cancelled one (Jobs' upstream states), or has no result: never the cause
NOT_RUN = (None, "EXCLUDED", "SKIPPED", "UPSTREAM_FAILED", "UPSTREAM_CANCELED")


def read_outputs(jobs: JobsApi, run: dict, run_id: int) -> tuple[dict[str, dict], str | None]:
    """Each task that succeeded: its exit value, by task key; and the failure words of the first task that failed (None
    when none did). The chain stops at a failed task, so the tasks after it never ran and have nothing to read. A
    truncated or unreadable output of a task that succeeded fails the step."""
    tasks = run.get("tasks") or []
    results: dict[str, dict] = {}
    failure: str | None = None
    single = execution_limits.single_attempt()
    for task in tasks:
        result = (task.get("state") or {}).get("result_state")
        if result in NOT_RUN:
            continue
        if single:
            execution_limits.remaining_seconds()
        out = jobs.get_output(int(task["run_id"]))
        if result != "SUCCESS":
            failure = failure or _words(run, out, run_id)
            continue
        nb = out.get("notebook_output") or {}
        if nb.get("truncated") or len(str(nb.get("result") or "")) > OUTPUT_LIMIT:
            raise AskingError(f"asking run {run_id}: a task's output was truncated, so it can't be read whole")
        try:
            results[task["task_key"]] = json.loads(nb.get("result") or "{}")
        except ValueError:
            raise AskingError(f"asking run {run_id}: a task's output isn't a result") from None
    if failure is None and (run.get("state") or {}).get("result_state") not in (None, "SUCCESS"):
        failure = _words(run, {}, run_id)
    return results, failure


# --- the submitter's run for one group ---------------------------------------------------------------------------

def record_entry(doc: dict, entry: dict) -> dict:
    """``asking_runs`` (uc 1.61, and generate_runs.config_json 1.65): ``doc`` with one entry per asking run, the entry
    replacing the one with its (group, run) key. The runs and the generate run record through this one function."""
    runs = [r for r in doc.get("asking_runs", []) if not (r.get("group_id") == entry["group_id"]
                                                         and r.get("asking_run_id") == entry["asking_run_id"])]
    return {**doc, "asking_runs": runs + [entry]}


def _record(store, run_id: str, entry: dict) -> None:
    """``runs.config_json.asking_runs`` (uc 1.61): one entry per asking run, replaced by its (group, run) key."""
    row = store.get_run(run_id) or {}
    doc = record_entry(json.loads(row.get("config_json") or "{}"), entry)
    store.update_run(run_id, config_json=json.dumps(doc, sort_keys=True, default=str))


def _recorded_open_run(store, run_id: str, group: AskingGroup) -> dict | None:
    """A recorded asking run of this group that hasn't finished: a repaired ask task reads it, never submits again."""
    row = store.get_run(run_id) or {}
    doc = json.loads(row.get("config_json") or "{}")
    open_runs = [r for r in doc.get("asking_runs", []) if r.get("group_id") == group.group_id and r.get("status") == "submitted"]
    return open_runs[-1] if open_runs else None


@dataclass(frozen=True)
class GroupResult:
    """One group's asking run as the submitter reads it: each asked single repeat's (item, observation dict) in slice
    order, the clearing task's history record, the raw answers, each scripted conversation's (item, session dict), and
    the failure words of the first ask the child couldn't make (None when every ask was made). The completed asks come
    back with a failure too: the caller writes them, then fails the step with the words.

    ``asked`` holds every observation a task returned, the questions it couldn't ask included (status error, with its
    code). ``failure`` is set only when a task itself failed (an infrastructure failure: it never got to ask, or its
    output can't be read), with the asking run's words."""

    asked: list[tuple[Item, dict]]
    history: dict
    raws: list[dict]
    sessions: list[tuple[Item, dict]]
    failure: str | None = None
    probe: dict | None = None  # the group's MCP probe, as its tasks recorded it (preflight.genie_one_mcp)


def _check_single_outputs(run: dict, outputs: dict, slices: list[tuple[bool, list[Item]]],
                          run_id: str, group: AskingGroup) -> None:
    """Don't record success for a missing task or for an older wheel's delete, retry or error observation."""
    record = outputs.get("clear", {}).get("history") or {}
    counts = ("before", "deleted", "failed", "kept_recent")
    if (record.get("status") != "cleared" or any(type(record.get(k)) is not int or record[k] != 0 for k in counts)):
        raise AskingError("single_attempt: empty history unconfirmed")
    if ((run.get("state") or {}).get("result_state") != "SUCCESS"
            or len(run.get("tasks") or []) != len(outputs) or len(outputs) != len(slices) + 1):
        raise AskingError("single_attempt: asking run completion unconfirmed")
    for n, (_, items) in enumerate(slices, 1):
        out = outputs.get(f"ask_{n}") or {}
        observations = out.get("observations") or []
        if len(observations) != 1 or out.get("sessions"):
            raise AskingError("single_attempt: expected one answer per task")
        obs = observations[0]
        if (obs.get("run_id") != run_id or obs.get("identity") != group.group_id or obs.get("run_as") != group.group_name
                or obs.get("question_id") != items[0].question_id or type(obs.get("repeat")) is not int or obs["repeat"] != 1
                or obs.get("target") != MCP or obs.get("asked_alone") is not True or obs.get("persona") != BASE
                or obs.get("status") != "completed" or obs.get("error") is not None):
            raise AskingError("single_attempt: isolated MCP answer unconfirmed")


def ask_as_group(*, run_id: str, group: AskingGroup, slices: list[tuple[bool, list[Item]]], config: RunConfig,
                 store, jobs: JobsApi, ctx: RunnerContext, guard_at: str, now: Callable[[], datetime],
                 sleep: Callable[[float], None] = time.sleep, poll_s: float = POLL_S,
                 viewer: str | None = None, target: str = MCP) -> GroupResult:
    """One group's asking run, submitted, waited for and read (see GroupResult). Writes the asking run's entry to
    ``asking_runs``. Raises AskingError with the asking run's words when the asking run itself fails."""
    single = execution_limits.single_attempt()
    if single:
        check_single_config(config)
        # The parent records its initial target as intent before dispatch. Never resume a prior child.
        doc = json.loads((store.get_run(run_id) or {}).get("config_json") or "{}")
        if (config.asking_groups != (group,) or target != MCP or doc.get("target") != TargetRecord().as_doc()
                or doc.get("asking_runs", []) != []):
            raise AskingError("single_attempt: unconfirmed first submission")
    recorded = None if single else _recorded_open_run(store, run_id, group)
    if recorded is not None:  # repaired: the run it made is read, never a second submit (ID-4 idempotency)
        asking_run_id = int(recorded["asking_run_id"])
        entry = dict(recorded)
    else:
        attempt = 1
        if not single:
            attempt += len([r for r in json.loads((store.get_run(run_id) or {}).get("config_json") or "{}")
                            .get("asking_runs", []) if r.get("group_id") == group.group_id])
        tasks = [("clear", child_params(mode="clear", run_id=run_id, group=group, warehouse_id=config.warehouse_id or "",
                                        guard_at=guard_at, concurrency=1))]
        for n, (alone, items) in enumerate(slices):
            # a slice with a conversation runs its sessions one at a time, as the replay always did (one conversation
            # of one identity at a time)
            sequential = alone or any(i.turns for i in items)
            tasks.append((f"ask_{n + 1}", child_params(mode="ask", run_id=run_id, group=group,
                                                         warehouse_id=config.warehouse_id or "", guard_at=guard_at,
                                                         concurrency=1 if sequential else config.effective_concurrency,
                                                         items=items, alone=alone, target=target)))
        body = submit_body(run_id=run_id, group=group, token=idempotency_token(run_id, group.group_id, attempt),
                           ctx=ctx, tasks=tasks, viewer=viewer)
        asking_run_id = _submit(jobs, body, sleep)
        entry = {"group_name": group.group_name, "group_id": group.group_id, "asking_run_id": asking_run_id,
                 "run_page_url": None, "status": "submitted", "error": None,
                 "submitted_at": now().isoformat()}
        _record(store, run_id, entry)  # before the wait, so a repair finds it
    run = _wait(jobs, asking_run_id, sleep, poll_s)
    entry["run_page_url"] = run.get("run_page_url")
    try:
        outputs, cause = read_outputs(jobs, run, asking_run_id)
        if single and cause is None:
            _check_single_outputs(run, outputs, slices, run_id, group)
    except AskingError as exc:
        entry.update(status="failed", error=str(exc)[:2000])
        _record(store, run_id, entry)
        raise
    by_id = {(item.question_id, item.repeat): item for _, items in slices for item in items}
    asked: list[tuple[Item, dict]] = []
    sessions: list[tuple[Item, dict]] = []
    raws: list[dict] = []
    for key in (f"ask_{n + 1}" for n in range(len(slices))):
        raws.extend(outputs.get(key, {}).get("raw", []))
        for obs in outputs.get(key, {}).get("observations", []):
            item = by_id.get((obs.get("question_id"), obs.get("repeat")))
            if item is None:
                raise AskingError(f"asking run {asking_run_id}: an observation names no question it was asked")
            asked.append((item, obs))
        for sess in outputs.get(key, {}).get("sessions", []):
            item = by_id.get((sess.get("question_id"), sess.get("repeat")))
            if item is None or not item.turns:
                raise AskingError(f"asking run {asking_run_id}: a session names no conversation it was asked")
            sessions.append((item, sess))
    failure = cause[:2000] if cause else None  # a failed task: the step fails after the completed asks are written
    history = clearing_record(outputs.get("clear"), failure)  # this asking run's clearing, on its own entry (uc)
    entry.update(status="failed" if failure else "succeeded", error=failure, history=history)
    _record(store, run_id, entry)
    probe = next((out["genie_one_mcp"] for out in outputs.values() if isinstance(out.get("genie_one_mcp"), dict)), None)
    return GroupResult(asked=asked, history=history, raws=raws, sessions=sessions, failure=failure, probe=probe)


class GroupAgentAsker:
    """The route's ``AskAgent`` for a generate run's hand-off cell (AU-4 decision 2): each question is one
    one-time asking run as the group (the agent mode), submitted, waited for and read here, by the app service
    principal. Its record goes through ``record`` (generate_runs.config_json.asking_runs), one entry per asking run, in
    a run's words. A question the agent couldn't answer raises the route's class for it (AgentUnanswered), so the cell
    is excluded by class; an asking run that failed raises AskingError with its words, the same exclusion, never a
    failed step. ``base`` numbers the attempts past those already recorded for the group (the idempotency token)."""

    def __init__(self, *, run_id: str, group: AskingGroup, ctx: RunnerContext, jobs: JobsApi,
                 record: Callable[[dict], None], now: Callable[[], datetime], base: int = 0,
                 sleep: Callable[[float], None] = time.sleep, poll_s: float = POLL_S):
        self.run_id, self.group, self.ctx, self.jobs = run_id, group, ctx, jobs
        self.record, self.now, self.base = record, now, base
        self.sleep, self.poll_s = sleep, poll_s
        self.asked = 0

    def __call__(self, agent_id: str, question: str):
        if execution_limits.single_attempt():
            raise AskingError("single_attempt: generation hand-off refused")
        from genie_one_eval.contracts.benchmark import Key
        from genie_one_eval.generate.route import AgentReply, AgentUnanswered

        self.asked += 1
        params = {**child_params(mode=MODE_AGENT, run_id=self.run_id, group=self.group, warehouse_id="", guard_at="",
                                 concurrency=1), "agent_id": agent_id, "question": question}
        body = submit_body(run_id=self.run_id, group=self.group,
                           token=idempotency_token(self.run_id, self.group.group_id, self.base + self.asked),
                           ctx=self.ctx, tasks=[("ask_1", params)])
        asking_run_id = _submit(self.jobs, body, self.sleep)
        entry = {"group_name": self.group.group_name, "group_id": self.group.group_id, "asking_run_id": asking_run_id,
                 "run_page_url": None, "status": "submitted", "error": None, "question_error": None,
                 "submitted_at": self.now().isoformat()}
        self.record(entry)  # before the wait, so a repair finds it
        run = _wait(self.jobs, asking_run_id, self.sleep, self.poll_s)
        entry["run_page_url"] = run.get("run_page_url")
        try:
            outputs, cause = read_outputs(self.jobs, run, asking_run_id)
        except AskingError as exc:
            entry.update(status="failed", error=str(exc)[:2000])
            self.record(entry)
            raise
        if cause:
            entry.update(status="failed", error=cause[:2000])
            self.record(entry)
            raise AskingError(cause)
        answer = outputs.get("ask_1") or {}
        entry.update(status="succeeded", question_error=answer.get("error"))
        self.record(entry)
        if answer.get("error") is not None:
            if answer["error"] == "AgentUnanswered":
                raise AgentUnanswered()
            raise AskingError(f"asking run {asking_run_id}: the question wasn't answered")
        doc = answer.get("reply")
        if not isinstance(doc, dict):
            raise AskingError(f"asking run {asking_run_id}: its output isn't an answer")
        key = Key.model_validate(doc["key"]) if doc.get("key") else None
        return AgentReply(doc.get("conversation_id"), doc.get("message_id"), doc.get("sql"), key)


class WorkspaceJobs:
    """The Jobs calls over the app service principal's client (the submitter's identity, never a group's). The SDK's
    typed calls, built from the same dict shapes the submit body has: no raw HTTP in this package."""

    def __init__(self, workspace_client):
        self._jobs = workspace_client.jobs

    def submit(self, body: dict) -> dict:
        from databricks.sdk.service import jobs as sdk

        tasks = [sdk.SubmitTask.from_dict(t) for t in body["tasks"]]
        timeout = body["timeout_seconds"]
        options = {}
        if execution_limits.single_attempt():
            queue = sdk.QueueSettings.from_dict(body["queue"])
            if queue.enabled is not False or [t.as_dict() for t in tasks] != body["tasks"]:
                raise AskingError("single_attempt: SDK did not preserve asking run controls")
            options["queue"] = queue
            timeout = min(timeout, _single_timeout())
            for task in tasks:
                task.timeout_seconds = timeout
        waiter = self._jobs.submit(
            run_name=body["run_name"], idempotency_token=body["idempotency_token"],
            run_as=sdk.JobRunAs.from_dict(body["run_as"]),
            environments=[sdk.JobEnvironment.from_dict(e) for e in body["environments"]],
            tasks=tasks, timeout_seconds=timeout,
            access_control_list=[sdk.JobAccessControlRequest.from_dict(a) for a in body.get("access_control_list", [])],
            **options)
        return {"run_id": int(waiter.run_id)}

    def get_run(self, run_id: int) -> dict:
        return self._jobs.get_run(run_id=run_id).as_dict()

    def get_output(self, task_run_id: int) -> dict:
        return self._jobs.get_run_output(run_id=task_run_id).as_dict()


def runner_context(workspace_client, *, job_id: str, notebook_path: str) -> RunnerContext:
    """The runner job's own settings: its environment spec (the same wheel and pins the asking run needs) and the
    task's environment key, read from the job; the child notebook sits beside this task's notebook."""
    settings = workspace_client.jobs.get(job_id=int(job_id)).settings
    environments = tuple(e.as_dict() for e in (settings.environments or []))
    keys = {t.task_key: t.environment_key for t in (settings.tasks or [])}
    key = keys.get("ask") or next(iter(keys.values()), "")
    if not environments or not key:
        raise AskingError("the runner job has no environment spec for an asking run")
    return RunnerContext(child_notebook_path=notebook_path.rsplit("/", 1)[0] + "/" + CHILD_NOTEBOOK,
                         environments=environments, environment_key=key)


# --- the child: what runs as the group (jobs/run_ask_as_group.py) ----------------------------------------------

def reply_doc(reply) -> dict:
    """An AgentReply as the agent mode's exit value carries it: JSON, the answer's key as its model's dump."""
    key = reply.key.model_dump(mode="json") if reply.key is not None else None
    return {"conversation_id": reply.conversation_id, "message_id": reply.message_id, "sql": reply.sql, "key": key}


def agent_child(params: Mapping[str, str], *, workspace_client, asker=None) -> dict:
    """ADR-118 (AU-4 decision 2): one Genie Agent hand-off question, asked as the group with this task's own token (the
    group's identity, never the app's). Nothing is cleared, probed or written. A question the agent couldn't answer is
    that question's own answer, named by the route's class (AgentUnanswered, else other), so the task exits normally
    with it; the submitter raises it for the route. Only a missing parameter fails the task."""
    if execution_limits.single_attempt():
        raise AskingError("single_attempt: generation hand-off refused")
    from genie_one_eval.generate.agent_ask import SdkAgentAsker
    from genie_one_eval.generate.route import AgentUnanswered

    agent_id, question = params.get("agent_id") or "", params.get("question") or ""
    if not agent_id or not question.strip():
        raise AskingError("asking run: parameter agent_id or question is missing")
    ask = asker if asker is not None else SdkAgentAsker(workspace_client)
    try:
        reply = ask(agent_id, question)
    except Exception as exc:  # noqa: BLE001 - this question's failure is its answer; the class only, never the message
        return {"mode": MODE_AGENT, "reply": None, "error": "AgentUnanswered" if isinstance(exc, AgentUnanswered) else "other"}
    return {"mode": MODE_AGENT, "reply": reply_doc(reply), "error": None}


def run_child(params: Mapping[str, str], *, workspace_client, workspace_id: str, target=None, api=None,
              ask_api=None) -> dict:
    """The asking run's task, as the group. It never calls ``current_user.me()`` or ``get_workspace_id()``: the
    workspace ID comes from the notebook's context (``workspace_id``), the principal name is the group name given in
    the parameters. ``target`` and ``api`` are the MCP target and its history client, built here unless a test gives them.
    """
    from genie_one_eval.persona_ask import Route, labelled
    from genie_one_eval.targets.genie_one_mcp import GenieOneMcpTarget, sdk_token_provider

    missing = [k for k in ("mode", "run_id", "group_name", "group_id") if not params.get(k)]
    if missing:
        raise AskingError(f"asking run: parameter {missing[0]} is missing")
    mode = checked_child_mode(workspace_id, params["mode"])
    run_id, group_name, group_id = params["run_id"], params["group_name"], params["group_id"]
    single = execution_limits.single_attempt()
    if single:
        items = _single_items(params, mode)
        execution_limits.remaining_seconds()
    if mode == MODE_AGENT:  # a hand-off question: no MCP probe and no clearing, which are Genie One's
        return agent_child(params, workspace_client=workspace_client)
    if target is None:
        target = GenieOneMcpTarget(host=workspace_client.config.host, workspace_id=workspace_id,
                                   token_provider=sdk_token_provider(workspace_client),
                                   concurrency=max(1, int(params.get("concurrency") or 1)))
        target.workspace_client = workspace_client  # the history client, built from the same credentials
    # Probe as the group before clearing or asking. A bounded task also stops on unknown.
    probe = target.probe(run_id=run_id)
    if probe.get("status") == MCP_MISSING:
        raise AskingError(mcp_missing_words(probe.get("http_status")))
    if single and probe.get("status") != "ok":
        raise AskingError("single_attempt: MCP probe unconfirmed")
    if mode == "clear":
        from genie_one_eval.history import HistoryNotCleared, clear_as_group

        guard_at = datetime.fromisoformat(params["guard_at"])
        history = api if api is not None else target.history_api()
        try:
            record = clear_as_group(history, run_id, guard_at)
        except HistoryNotCleared as stopped:  # the words carry the record; a failed task never exits with it
            raise AskingError(clearing_words(stopped.record)) from None
        return {"mode": "clear", "history": record, "genie_one_mcp": probe}
    # The asks go through the target the submitter handed down (params.target), built here from the same
    # credentials. The child takes it as given; it never checks the API or changes it.
    chosen = params.get("target") or MCP
    if chosen not in TARGETS:
        raise AskingError("asking run: parameter target must be mcp or api")
    asker = target
    if chosen == API:
        if ask_api is not None:
            asker = ask_api
        else:
            from genie_one_eval.targets.genie_one_api import ApiAskTarget

            warehouse = params.get("warehouse_id") or ""
            if not warehouse:
                raise AskingError("asking run: parameter warehouse_id is missing")
            asker = ApiAskTarget.from_workspace_client(workspace_client, warehouse_id=warehouse)
    if not single:
        items = json.loads(params.get("items") or "[]")
    alone = params.get("alone") == "true"
    raws: list[dict] = []
    singles = [it for it in items if not it.get("turns")]
    conversations = [it for it in items if it.get("turns")]

    def ask_one(item: dict) -> dict:
        repeat = int(item["repeat"])
        qid = item["question_id"]
        persona = item.get("persona") or BASE
        if single:
            execution_limits.remaining_seconds()
        try:
            obs = asker.ask(item["question"], identity=group_id, run_id=run_id, question_id=qid, repeat=repeat,
                            order_sensitive=bool(item.get("order_sensitive")),
                            raw_sink=lambda raw: raws.append({"question_id": qid, "repeat": repeat, "raw": raw}))
        except Exception as exc:  # noqa: BLE001 -- this question's failure is its observation; the others go on
            if single:
                raise AskingError("single_attempt: MCP ask stopped") from None
            obs = failed_ask(exc, run_id=run_id, question_id=qid, repeat=repeat, identity=group_id,
                             now=datetime.now(timezone.utc)).model_copy(update={"target": chosen})
        if single and (obs.status != "completed" or obs.error is not None):
            raise AskingError("single_attempt: MCP ask did not complete")
        obs = labelled(obs.model_copy(update={"asked_alone": alone}), persona, group_name)
        return {"observation": obs.model_dump(mode="json")}

    def ask_session(item: dict) -> dict:
        """One scripted conversation: its turns in order, in one Genie One conversation, as the group. The
        observations are captured here and returned; the submitter writes them and judges the session."""
        from genie_one_eval.simulate.replay import replay_turns

        persona = item.get("persona") or BASE
        captured = _CapturingStore()
        session = replay_turns(item["turns"], question_id=item["question_id"],
                               route=Route(persona=persona, run_as=group_name, target=asker), run_id=run_id,
                               identity=group_id, store=captured, now=datetime.now(timezone.utc),
                               repeat=int(item["repeat"]), goal=item.get("goal") or "",
                               session_id=item.get("session_id") or None)
        return {"question_id": item["question_id"], "persona": persona, "repeat": int(item["repeat"]),
                "session_id": session.session_id, "target": session.target, "ended": session.ended,
                "messages": list(session.messages), "observations": captured.observations()}

    # Only an infrastructure failure raises here (the parameters, the clearing, the output): a question that couldn't be
    # asked came back as its own observation above, and the task exits normally with every observation it made.
    workers = 1 if alone else max(1, int(params.get("concurrency") or 1))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        answered = list(pool.map(ask_one, singles))
    observations = [a["observation"] for a in answered]
    sessions = [ask_session(item) for item in conversations]  # one conversation at a time
    return {"mode": "ask", "observations": observations, "sessions": sessions, "raw": raws, "genie_one_mcp": probe}


class _CapturingStore:
    """The child's store for a conversation's turns: it holds each observation ``ask.ask_question`` records, in order,
    and writes nothing anywhere (the submitter writes them)."""

    def __init__(self):
        self._rows: list[dict] = []

    def upsert_observation(self, obs, created_at=None) -> None:
        self._rows.append(obs.model_dump(mode="json"))

    def observations(self) -> list[dict]:
        return list(self._rows)
