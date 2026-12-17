"""WI-M3-18 at 5.2: the run's timezone and warehouse pins.

The zone a run pins is its question set's ``user_timezone`` (validated as an IANA name when the set is read), or
``unset``. The run records it, so a compare can refuse two runs whose zones differ (lead's decision L7).
The warehouse is checked in prepare with ``SELECT 1`` as the evaluation identity, the identity that asks: a
warehouse it can't use fails the run before any ask, naming ``warehouse_id`` and never the SDK's text.
"""

from __future__ import annotations

from genie_one_eval.errors import PreflightError

UNSET = "unset"


def run_timezone(user_timezone: str | None) -> str:
    """The zone the run records: the question set's zone, or ``unset`` when it pins none."""
    return user_timezone if isinstance(user_timezone, str) and user_timezone.strip() else UNSET


def check_warehouse(client, warehouse_id: str) -> None:
    """Runs ``SELECT 1`` on the warehouse as the evaluation identity's client. Any failure is one PreflightError naming
    the field; the SDK's message is dropped (raised from None)."""
    try:
        client.statement_execution.execute_statement(warehouse_id=warehouse_id, statement="SELECT 1",
                                                     wait_timeout="30s")
    except Exception:  # noqa: BLE001 -- the warehouse can't be used by this identity; the text stays out of the record
        raise PreflightError("warehouse_id unusable") from None
