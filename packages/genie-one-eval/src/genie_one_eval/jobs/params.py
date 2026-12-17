"""Job parameters (contract package/job_params.yaml@1.2, and 1.3's optional clear_history).

Declared at job level and passed to every task as strings. Every key must be
declared, so an unknown key is an error rather than silently ignored. The keys
are optional, and their default ``""`` means none.
"""

from __future__ import annotations

import re
from typing import Mapping

from genie_one_eval.contracts.run import RunConfig, validate_run_id

# job_params 1.6: eval_identity and eval_secret_scope are retired from the runner. A run asks as its
# asking groups (runs.config_json.asking_groups), so no job parameter names an identity, and an old router's key is an
# unknown job parameter.
REQUIRED = ("run_id", "catalog", "schema", "question_set_ref", "repeats", "concurrency", "warehouse_id")
OPTIONAL = ("llm_endpoint", "experiment_folder", "clear_history")  # M2 1.1; clear_history 1.3
DEFAULTS = {
    "clear_history": "true",
    "schema": "genie_one_eval",
    "repeats": "2",
    "concurrency": "4",
    "llm_endpoint": "",
    "experiment_folder": "",
}
_POSITIVE = re.compile(r"^[1-9][0-9]*$")
_EXPERIMENT_FOLDER = re.compile(r"^($|/(?!Shared(/|$)).+)")


class JobParamsError(ValueError):
    pass


def parse_job_params(params: Mapping[str, str]) -> tuple[str, RunConfig]:
    """(run_id, RunConfig) from the task's job parameters."""
    unknown = sorted(set(params) - set(REQUIRED) - set(OPTIONAL))
    if unknown:
        raise JobParamsError(f"{unknown[0]}: unknown job parameter")
    values = {**DEFAULTS, **{k: v for k, v in params.items() if v not in (None, "")}}
    for key in REQUIRED:
        if key not in values:
            raise JobParamsError(f"{key}: required")
    for key in ("repeats", "concurrency"):
        if not _POSITIVE.match(str(values[key])):
            raise JobParamsError(f"{key}: must be a positive integer")
    if values["clear_history"] not in ("true", "false"):
        raise JobParamsError("clear_history: must be true or false")
    if not _EXPERIMENT_FOLDER.match(values["experiment_folder"]):
        raise JobParamsError("experiment_folder: must be a workspace folder outside /Shared")
    try:
        run_id = validate_run_id(values["run_id"])
        config = RunConfig(
            question_set_ref=values["question_set_ref"],
            catalog=values["catalog"],
            schema=values["schema"],
            repeats=int(values["repeats"]),
            concurrency=int(values["concurrency"]),
            warehouse_id=values["warehouse_id"],
            llm_endpoint=values["llm_endpoint"] or None,
            experiment_folder=values["experiment_folder"] or None,
            clear_history=values["clear_history"] == "true",
        )
    except ValueError as exc:
        raise JobParamsError(str(exc)) from None
    return run_id, config
