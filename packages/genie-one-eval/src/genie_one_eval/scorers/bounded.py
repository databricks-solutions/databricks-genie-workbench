"""A call bounded in total, in this process. Past its seconds the caller gets a TimeoutError and the call is left on a
daemon thread, so a call that never returns can't hold the caller past its budget. The call keeps the caller's context
(the active run and experiment). Its own error, when it finishes in time, is raised as it was."""

from __future__ import annotations

import contextvars
import threading
from collections.abc import Callable
from typing import Any


def within(seconds: float, call: Callable[[], Any]) -> Any:
    outcome: dict = {}
    ctx = contextvars.copy_context()

    def target() -> None:
        try:
            outcome["value"] = ctx.run(call)
        except BaseException as exc:  # noqa: BLE001 - re-raised on the caller below, whatever it is
            outcome["error"] = exc

    worker = threading.Thread(target=target, name="g1e-bounded-call", daemon=True)
    worker.start()
    worker.join(seconds)
    if worker.is_alive():
        raise TimeoutError(f"the call ran past its {seconds:.0f} s budget")
    if "error" in outcome:
        raise outcome["error"]
    return outcome["value"]
