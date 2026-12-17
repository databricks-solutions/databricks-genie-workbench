"""The asking runs' Jobs calls, in process, for tests.

``InProcessJobs`` stands in for ``group_ask.WorkspaceJobs``: a submitted one-time run runs each of its tasks through
``group_ask.run_child`` in this process, as the group (the child's own code path, with no scim/Me call), against the
test's fake MCP target. Its task states and outputs are what the child returned or raised, so the submitter's read
path (runs/get, runs/get-output, the failure words) is the real one.

``install()`` (called from conftest.py) binds that submitter into every services object a test builds with
``pipeline.services_from_workspace``, the same way production's entry point binds the real one. Production wiring is
``jobs/entry.run_task`` and is tested on its own.
"""

from __future__ import annotations

import json

from genie_one_eval import group_ask, pipeline
from genie_one_eval.group_ask import RunnerContext

CHILD = "/Workspace/synthetic/jobs/run_ask_as_group"
TASK_STRIDE = 1000  # a task's run ID is its run's ID times this, plus its index: a run has up to 100 tasks
CONTEXT = RunnerContext(child_notebook_path=CHILD, environments=({"environment_key": "default",
                                                                  "spec": {"environment_version": "4"}},),
                        environment_key="default")


class InProcessJobs:
    def __init__(self, target):
        # ``target`` is a callable: a test may swap ``services.target`` after binding, and each submit runs against the
        # target the services hold at that moment (as production's submitter has no target at all: the child builds its own)
        self._target = target if callable(target) else (lambda: target)
        self.bodies: list[dict] = []
        self._runs: dict[int, tuple[dict, dict, dict]] = {}

    def submit(self, body: dict) -> dict:
        """The tasks run in their chain: once one fails, the tasks after it never run (Jobs' upstream_failed)."""
        run_id = 900 + len(self.bodies)
        self.bodies.append(body)
        results: dict[str, dict | None] = {}
        errors: dict[str, str] = {}
        not_run: set[str] = set()
        for task in body["tasks"]:
            key = task["task_key"]
            if errors:
                not_run.add(key)
                continue
            try:
                results[key] = group_ask.run_child(task["notebook_task"]["base_parameters"], workspace_client=None,
                                                   workspace_id="1", target=self._target())
            except Exception as exc:  # the child's failure is the task's, with its words
                errors[key] = str(exc) or type(exc).__name__
        self._runs[run_id] = (body, results, errors, not_run)
        return {"run_id": run_id}

    def get_run(self, run_id: int) -> dict:
        body, _, errors, not_run = self._runs[run_id]

        def state(key: str) -> str:
            return "FAILED" if key in errors else ("UPSTREAM_FAILED" if key in not_run else "SUCCESS")

        tasks = [{"task_key": t["task_key"], "run_id": run_id * TASK_STRIDE + n, "state": {"result_state": state(t["task_key"])}}
                 for n, t in enumerate(body["tasks"])]
        return {"run_id": run_id, "run_page_url": f"https://synthetic.example/run/{run_id}",
                "state": {"life_cycle_state": "TERMINATED", "result_state": "FAILED" if errors else "SUCCESS"},
                "tasks": tasks}

    def get_output(self, task_run_id: int) -> dict:
        run_id, n = divmod(task_run_id, TASK_STRIDE)
        body, results, errors, _ = self._runs[run_id]
        key = body["tasks"][n]["task_key"]
        if key in errors:
            return {"error": errors[key]}
        return {"notebook_output": {"result": json.dumps(results[key], default=str), "truncated": False}}


_original = pipeline.services_from_workspace
_original_build = pipeline.build_services


def _bind(services):
    if services.target is not None:
        services.group_jobs = InProcessJobs(lambda: services.target)
        services.group_context = CONTEXT
    return services


def _bound(workspace_client, config, target=None, **kwargs):
    return _bind(_original(workspace_client, config, target, **kwargs))


def _bound_build(executor, files, config, target=None):
    """build_services (the engine's direct build, which tests and the job's own builder use) with the same binding."""
    return _bind(_original_build(executor, files, config, target))


def install() -> None:
    pipeline.services_from_workspace = _bound
    pipeline.build_services = _bound_build
    import genie_one_eval.api as api

    api.services_from_workspace = _bound
