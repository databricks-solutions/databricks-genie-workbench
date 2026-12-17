"""Genie One Eval app settings, read from the environment on every call.

The values come from ``app.yaml`` (human-gated): ``GENIE_ONE_EVAL_ENABLED``,
``GENIE_ONE_EVAL_GROUP``, ``G1E_JOB_ID`` and ``G1E_SCHEMA``. The catalog is the
Auto-Optimize catalog (``GSO_CATALOG``) and the warehouse is the app's ``sql-warehouse``
resource, as uc/genie_one_eval.yaml@1 says. An unpatched installer placeholder such as
``__G1E_JOB_ID__`` counts as unset.
"""

from __future__ import annotations

import logging
import os
import re
from dataclasses import dataclass

logger = logging.getLogger(__name__)

DEFAULT_SCHEMA = "genie_one_eval"
JOB_NAME = "genie-one-eval-runner"

# Names go into SQL as backticked identifiers and into volume paths, so only plain ones pass.
_IDENTIFIER = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_-]{0,254}$")
_PLACEHOLDER = re.compile(r"^__[A-Z0-9_]+__$")
_JOB_ID = re.compile(r"[0-9]+")


def _setting(name: str) -> str | None:
    value = (os.environ.get(name) or "").strip()
    if not value or _PLACEHOLDER.match(value):
        return None
    return value


def _identifier(name: str, default: str | None = None) -> str | None:
    value = _setting(name) or default
    if value is None:
        return None
    if not _IDENTIFIER.match(value):
        logger.warning("Genie One Eval: %s is not a plain identifier; treating it as unset", name)
        return None
    return value


@dataclass(frozen=True)
class EvalSettings:
    enabled: bool
    group: str  # lower-cased; "" means admins only
    catalog: str | None
    schema: str | None
    job_id: int | None
    warehouse_id: str | None
    # job parameters (package/job_params.yaml 1.1); "" means none, as their defaults.
    llm_endpoint: str = ""
    experiment_folder: str = ""
    # M3-G (package/job_params.yaml 1.5 generate_job): the generate job, found by
    # G1E_GENERATE_JOB_ID, and its round-trip model route; None and "" mean not set.
    generate_job_id: int | None = None
    round_trip_endpoint: str = ""
    # SU-1 (b), (ID-4 item 2): app.yaml's G1E_DEFAULT_ASK_GROUP, the default asking group's STARTING value only.
    # Nothing reads it for a run: genie_one_eval_default_group.group(settings) is the one reader (the newest app_settings
    # row wins; this value is saved once when no row exists). "" means unset.
    app_yaml_default_ask_group: str = ""
    # WI-(app.yaml G1E_TRACE_TABLE): the unified trace table, catalog.schema.table; None means off.
    trace_table: str | None = None

    @property
    def configured(self) -> bool:
        """Job ID and schema settings are present (GenieOneEvalConfig.configured)."""
        return bool(self.catalog and self.schema and self.job_id is not None)

    def table(self, name: str) -> str:
        return f"`{self.catalog}`.`{self.schema}`.{name}"

    @property
    def schema_full_name(self) -> str:
        return f"{self.catalog}.{self.schema}"

    @property
    def question_sets_dir(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schema}/question_sets"


def _three_part(value: str | None) -> str | None:
    """A ``catalog.schema.table`` name whose parts are plain identifiers, else None (the setting is then off)."""
    if not value:
        return None
    parts = value.split(".")
    if len(parts) != 3 or not all(_IDENTIFIER.match(p) for p in parts):
        logger.warning("Genie One Eval: G1E_TRACE_TABLE is not a catalog.schema.table name; treating it as unset")
        return None
    return value


def load_settings() -> EvalSettings:
    job_id = _setting("G1E_JOB_ID")
    generate_job_id = _setting("G1E_GENERATE_JOB_ID")
    return EvalSettings(
        enabled=(os.environ.get("GENIE_ONE_EVAL_ENABLED") or "").strip().lower() == "true",
        group=(os.environ.get("GENIE_ONE_EVAL_GROUP") or "").strip().lower(),
        catalog=_identifier("GSO_CATALOG"),
        schema=_identifier("G1E_SCHEMA", DEFAULT_SCHEMA),
        job_id=int(job_id) if job_id and job_id.isdigit() else None,
        warehouse_id=_setting("SQL_WAREHOUSE_ID") or _setting("GSO_WAREHOUSE_ID"),
        llm_endpoint=_setting("G1E_LLM_ENDPOINT") or _setting("LLM_MODEL") or "",
        experiment_folder=_setting("G1E_EXPERIMENT_FOLDER") or "",
        generate_job_id=(int(generate_job_id)
                         if generate_job_id and _JOB_ID.fullmatch(generate_job_id) else None),
        round_trip_endpoint=_setting("G1E_ROUND_TRIP_ENDPOINT") or "",
        app_yaml_default_ask_group=_setting("G1E_DEFAULT_ASK_GROUP") or "",
        trace_table=_three_part(_setting("G1E_TRACE_TABLE")),
    )
