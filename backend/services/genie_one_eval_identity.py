"""Who the caller is, for Genie One Eval's access check.

Databricks Apps forwards the caller's user, email and username, but not their
group memberships, so ``X-Forwarded-Groups`` is empty in a real deployment and a
header-only check refuses every admin. This module reads the groups from the
workspace directory instead:

1. ``X-Forwarded-Groups`` when present, but only outside Databricks Apps (local
   dev modes and tests send it). Inside Apps it is ignored whatever it holds: the
   Apps docs don't say the proxy strips a client-sent copy;
2. the signed-in user's own identity (``current_user.me()`` on the OBO client),
   used only when it names the forwarded email, so an SP fallback can't stand in
   for the user;
3. the app service principal looking the user up by the forwarded email
   (SCIM ``userName eq``, ``groups`` attribute).

Results are cached per email for ``CACHE_SECONDS``. A lookup that fails returns
no groups, so the caller is refused, never let in.
"""

from __future__ import annotations

import logging
import os
import re
import threading
import time
from collections.abc import Callable

from fastapi import Request

from backend.services.auth import get_service_principal_client, get_workspace_client

logger = logging.getLogger(__name__)

CACHE_SECONDS = 300
# A plain address only: the value goes into a SCIM filter.
_EMAIL = re.compile(r"^[A-Za-z0-9._%+'-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")

_cache: dict[str, tuple[float, frozenset[str]]] = {}
_lock = threading.Lock()


def in_databricks_app() -> bool:
    """Running in Databricks Apps: the runtime sets ``DATABRICKS_APP_NAME`` in every
    app. Not ``DATABRICKS_WORKSPACE_ID``, which dev sessions and CI set too."""
    return bool(os.environ.get("DATABRICKS_APP_NAME", "").strip())


def _names(groups) -> frozenset[str]:
    out = set()
    for g in groups or []:
        name = getattr(g, "display", None) if not isinstance(g, dict) else g.get("display")
        if name and name.strip():
            out.add(name.strip().lower())
    return frozenset(out)


def _from_obo(email: str) -> frozenset[str] | None:
    try:
        me = get_workspace_client().current_user.me()
    except Exception as exc:  # scope not granted, or no OBO token: try the next source
        logger.info("genie-one-eval identity: current_user.me() unavailable (%s)", type(exc).__name__)
        return None
    if (me.user_name or "").strip().lower() != email:
        return None
    return _names(me.groups)


def _from_directory(email: str) -> frozenset[str] | None:
    try:
        ws = get_service_principal_client()
        users = list(ws.users.list(filter=f'userName eq "{email}"', attributes="userName,groups"))
    except Exception as exc:
        logger.warning("genie-one-eval identity: directory lookup failed (%s)", type(exc).__name__)
        return None
    match = [u for u in users if (u.user_name or "").strip().lower() == email]
    return _names(match[0].groups) if len(match) == 1 else None


def _local_groups(request: Request) -> frozenset[str]:
    if not in_databricks_app():
        header = (request.headers.get("X-Forwarded-Groups") or "").lower()
        return frozenset(name.strip() for name in header.split(",") if name.strip())
    return frozenset()


def delegated_request(request: Request) -> Request:
    """One disclosure's membership only. Neither read nor populate the ordinary directory cache."""
    groups = _local_groups(request)
    if not groups:
        email = (request.headers.get("X-Forwarded-Email") or "").strip().lower()
        groups = _from_obo(email) if _EMAIL.fullmatch(email) else None
    if not groups:
        raise ValueError("Current membership unavailable")
    # The same snapshot must govern the feature gate, owner checks and all redaction on this read.
    state = {**request.scope["state"], "eval_access_checked": False, "eval_delegated_groups": groups}
    return Request({**request.scope, "state": state})


def caller_groups(request: Request, *, now: Callable[[], float] = time.monotonic) -> frozenset[str]:
    """The caller's group names, lower-cased."""
    delegated = getattr(request.state, "eval_delegated_groups", None)
    if delegated is not None:
        return delegated
    if from_header := _local_groups(request):
        return from_header
    email = (request.headers.get("X-Forwarded-Email") or "").strip().lower()
    if not _EMAIL.match(email):
        return frozenset()
    with _lock:
        hit = _cache.get(email)
        if hit and now() - hit[0] < CACHE_SECONDS:
            return hit[1]
    groups = _from_obo(email)
    source = "user token"
    if groups is None:
        groups, source = _from_directory(email), "directory"
    if groups is None:
        return frozenset()
    logger.info("genie-one-eval identity: %d groups for the caller from the %s", len(groups), source)
    with _lock:
        _cache[email] = (now(), groups)
    return groups


def clear_cache() -> None:
    with _lock:
        _cache.clear()
