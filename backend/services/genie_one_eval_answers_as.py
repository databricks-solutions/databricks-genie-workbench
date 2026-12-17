"""The app service principal's display name, for the screens that name it (api 1.135; DI-1 B).

the eval_sp mode and its evaluation_identity are removed. A run asks as the group it names, and the
app's own name is read here as ``current_user.me()`` on the app's own client, for the manager request and the Setup
rows.

Nothing here reads a secret, and no application ID is ever returned as a name. A read that fails is no name, never
another one, and never raises.
"""

from __future__ import annotations

import logging
import re
import threading
import time

from backend.services.auth import get_service_principal_client

logger = logging.getLogger(__name__)

_APPLICATION_ID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")

# The app's own service principal doesn't change while the process runs: a name, once read, is kept. A read that
# names nothing is kept for UNNAMED_TTL_S, so GET /config's 60 s cache isn't undone by a lookup on every request.
UNNAMED_TTL_S = 300.0
_app_name: list[tuple[float, str | None]] = []
_lock = threading.Lock()


def _shown(name: object) -> str | None:
    """A name fit to show: a non-empty string that isn't an application ID."""
    if not isinstance(name, str) or not name.strip():
        return None
    name = name.strip()
    return None if _APPLICATION_ID.search(name) else name


def app_sp_name() -> str | None:
    """The app service principal's display name (``current_user.me()`` on its own client); None when unread."""
    with _lock:
        if _app_name:
            at, name = _app_name[0]
            if name is not None or time.monotonic() - at < UNNAMED_TTL_S:
                return name
    try:
        me = get_service_principal_client().current_user.me()
        name = _shown(getattr(me, "display_name", None))
    except Exception as exc:  # noqa: BLE001 - an unread name is no name
        logger.info("Genie One Eval: the app service principal's name wasn't read (%s)", type(exc).__name__)
        name = None
    with _lock:
        _app_name[:] = [(time.monotonic(), name)]
    return name


def clear_cache() -> None:
    with _lock:
        _app_name.clear()
