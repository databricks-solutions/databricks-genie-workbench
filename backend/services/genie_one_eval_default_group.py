"""SU-1 (b) (api 1.206, uc 1.80): the default asking group as an admin setting.

One home: the newest app_settings row for setting_key default_asking_group, read through genie_one_eval.app_settings (the
rule the engine and the app share). This module is the backend's only reader and writer of it, and ``group`` is the one
function every caller uses for the default group (the run start, the scope's asking group, Setup's Act as rows, the
default group's grant probe).
- ``current``: the row; with none, app.yaml's G1E_DEFAULT_ASK_GROUP is saved once (source app_yaml) and the row wins.
- ``group``: the name a run asks as by default, "" for none. A failed read stands app.yaml's value in (never raises).
- ``save``: a person's new value as a new row, never an update; the name's shape is checked (422 in the route).
- ``view``: the API's DefaultAskingGroupSetting for a row.
- ``step_words``: a save's check, in words: the account-console steps Setup and the save name (never SQL).
"""

from __future__ import annotations

import logging
import threading
import time
from datetime import UTC, datetime

from genie_one_eval import app_settings as app
from genie_one_eval.store.ddl import APP_SETTINGS

from backend.models import DefaultAskingGroupSetting, GroupCheck
from backend.services import genie_one_eval_asking as asking
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings

logger = logging.getLogger(__name__)

CACHE_S = 30.0  # the read is cached briefly (Setup, the start and the probes all read it); a save clears it
_cache: dict[tuple[str, str], tuple[float, dict | None]] = {}
_lock = threading.Lock()
APP_YAML = "app.yaml"
INVALID_DETAIL = (
    "Name the account group by its display name: up to 255 characters, with no control characters, quotes, backslashes "
    "or placeholder text. Leave it empty for no default group.")
ADMIN_DETAIL = "Only an admin can set the default asking group."
NOT_CHECKED_STEP = (
    "Genie One Eval's Act as on this group isn't checked yet: the first run that asks as the group records whether the "
    "app can act as it. Nothing to do first.")


class DefaultGroupRefused(Exception):
    def __init__(self, status: int, code: str, detail: str):
        super().__init__(detail)
        self.status, self.code, self.detail = status, code, detail


def clear_cache() -> None:
    with _lock:
        _cache.clear()


def _key(settings: EvalSettings) -> tuple[str, str]:
    return settings.catalog or "", settings.schema or ""


def _read_row(settings: EvalSettings) -> dict | None:
    # a read issues no DDL; no table yet is no row (the trace setting's rule)
    rows = store._rows_or_empty(settings, app.newest_sql(settings.table(app.TABLE)),
                                {"setting_key": app.DEFAULT_ASKING_GROUP})
    return app.newest(rows)


def _insert(settings: EvalSettings, *, value: str | None, source: str, set_by: str) -> dict:
    row = {"setting_key": app.DEFAULT_ASKING_GROUP, "value": value, "reads": value, "source": source,
           "set_by": set_by, "set_at": datetime.now(UTC)}
    store.ensure_table(settings, APP_SETTINGS)
    store.execute(settings, app.insert_sql(settings.table(app.TABLE)), row)
    clear_cache()
    return row


def _read(settings: EvalSettings) -> dict | None:
    """The newest row, read through the cache. A read never writes: runs and probes call it."""
    key = _key(settings)
    with _lock:
        hit = _cache.get(key)
    if hit is not None and time.monotonic() - hit[0] < CACHE_S:
        return hit[1]
    row = _read_row(settings)
    with _lock:
        _cache[key] = (time.monotonic(), row)
    return row


def current(settings: EvalSettings) -> dict | None:
    """The setting for Setup (GET): its newest row. With none, app.yaml's starting value is saved once (source app_yaml)
    and returned; None when there is no row and app.yaml is empty. Raises on a failed read."""
    row = _read(settings)
    starting = settings.app_yaml_default_ask_group or ""
    if row is None and starting:
        row = _insert(settings, value=starting, source="app_yaml", set_by=APP_YAML)
    return row


def group(settings: EvalSettings) -> str:
    """The default asking group's name, "" for none: the one reader every run, probe and Setup row calls. With a row, its
    value; with none yet, app.yaml's starting value (not saved here: Setup's read saves it once). A row that can't be read
    (no warehouse, a failed read) stands the starting value in, so a run still has the default the installer set."""
    try:
        row = _read(settings)
    except Exception as exc:  # noqa: BLE001 - a failed read is never a failed run; app.yaml's value stands in
        logger.info("Default asking group unread (%s); app.yaml's value stands in", type(exc).__name__)
        return getattr(settings, "app_yaml_default_ask_group", "") or ""
    if row is None:
        return getattr(settings, "app_yaml_default_ask_group", "") or ""
    return row.get("value") or ""


def save(settings: EvalSettings, value: str | None, caller: str) -> dict:
    """A person's new value as a new row (source app); an empty value saves "none". DefaultGroupRefused 422 when the
    name's shape is refused."""
    try:
        name = app.valid_group_name(value)
    except ValueError:
        raise DefaultGroupRefused(422, "invalid_default_asking_group", INVALID_DETAIL) from None
    return _insert(settings, value=name, source="app", set_by=caller)


def view(row: dict | None, *, act_as=None, steps: list[str] | None = None) -> DefaultAskingGroupSetting:
    """The API's DefaultAskingGroupSetting for a row (None: no row and app.yaml empty)."""
    if row is None:
        return DefaultAskingGroupSetting(group_name=None, source="none", set_by=None, set_at=None, act_as=None, steps=[])
    at = row.get("set_at")
    return DefaultAskingGroupSetting(
        group_name=row.get("value") or None, source=row.get("source") or "app", set_by=row.get("set_by"),
        set_at=store.as_datetime(at) if at else None, act_as=act_as, steps=list(steps or []))


def step_words(check: GroupCheck) -> list[str]:
    """What a save's check says is missing, in words, with the step that fixes it. Never SQL: Act as is an account-console
    step. Empty when the app can act as the group."""
    if check.status in ("not_found", "not_eligible"):
        return [asking.act_as_detail(check)]
    if check.app_can_act == "missing":
        return [(f"Genie One Eval's service principal can't act as {check.name} yet. In the account console, open the "
                 "group and give the app's service principal Act as on it. The app can't do this step for you.")]
    if check.app_can_act == "unknown":
        return [NOT_CHECKED_STEP]
    return []
