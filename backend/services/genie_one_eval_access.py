"""Genie One Eval's access gate: the one implementation every eval route runs, the Screens router's
and the Chat router's alike (chat-lead-g; lists this module in Chat's calls_into).

- ``require_eval_access``: 404 with the feature flag off, a workspace admin or a member of
``GENIE_ONE_EVAL_GROUP`` passes, anyone else gets 403 (permissions.md §2);
- ``AccessBeforeBodyRoute``: runs that check, and an ``x-access: admins only`` route's admin check,
  before FastAPI reads the body, inside ``contained()``;
- ``contained()``: the SDK and transport containment every route enters (defined once, in
  ``genie_one_eval_diagnostics``; re-exported here, not copied).

Routers take these by name from here. Nothing else defines them.
"""

from __future__ import annotations

import os

from fastapi import HTTPException, Request
from fastapi.responses import Response
from fastapi.routing import APIRoute
from starlette.concurrency import run_in_threadpool

from backend.services import genie_one_eval_identity as identity
from backend.services.genie_one_eval_diagnostics import contained
from backend.services.genie_one_eval_settings import load_settings

__all__ = [
    "ADMINS_ONLY",
    "AccessBeforeBodyRoute",
    "FORBIDDEN_DETAIL",
    "PERSONA_ADMIN_ONLY_DETAIL",
    "caller_groups",
    "contained",
    "is_workspace_admin",
    "require_eval_access",
    "require_persona_admin",
]

FORBIDDEN_DETAIL = "Genie One Eval access requires a workspace admin or the configured group"
ADMINS_ONLY = "admins only"  # api 1.15's x-access on upsertScopePersona
PERSONA_ADMIN_ONLY_DETAIL = "Only a workspace admin can edit personas."


def caller_groups(request: Request) -> set[str]:
    """The caller's group names, lower-cased and whole, so the match is on exact group
    names: ``eval`` doesn't match ``eval-readers``. Databricks Apps doesn't forward
    groups, so they come from the workspace directory (``genie_one_eval_identity``)."""
    return set(identity.caller_groups(request))


def is_workspace_admin(request: Request) -> bool:
    """A workspace admin: an exact group-name match on ``admins`` in the caller's groups,
    or the local dev modes ``/api/auth/me`` honours (``DEV_ADMIN=true``, or
    ``DEV_USER_EMAIL`` with no forwarded user). In Databricks Apps a request with no
    forwarded user isn't a dev session, so only ``DEV_ADMIN`` could apply there, and
    ``app.yaml`` doesn't set it: no deployed app has the bypass."""
    if "admins" in caller_groups(request):
        return True
    if os.environ.get("DEV_ADMIN", "").lower() == "true":
        return True
    if identity.in_databricks_app():
        return False
    has_obo_user = bool(
        request.headers.get("X-Forwarded-User") or request.headers.get("X-Forwarded-Email"))
    return not has_obo_user and bool(os.environ.get("DEV_USER_EMAIL"))


def require_eval_access(request: Request) -> None:
    """FastAPI dependency on every route: 404 with the flag off, else admin or group. The
    route class has already run it, before the body is read, unless a route was built some
    other way."""
    if getattr(request.state, "eval_access_checked", False):
        return
    settings = load_settings()
    if not settings.enabled:
        raise HTTPException(status_code=404, detail="Not Found")
    if is_workspace_admin(request):
        return
    if settings.group and settings.group in caller_groups(request):
        return
    raise HTTPException(status_code=403, detail=FORBIDDEN_DETAIL)


def require_persona_admin(request: Request) -> None:
    """An ``x-access: admins only`` route: a workspace admin only, even inside the group, with the
    contract's 403 detail: api 1.15 upsertScopePersona. the owner entries' add and
    end, the other admins-only routes, are retired with the app's gate for domain owners. Nothing is written."""
    if not is_workspace_admin(request):
        raise HTTPException(status_code=403, detail=PERSONA_ADMIN_ONLY_DETAIL)


class AccessBeforeBodyRoute(APIRoute):
    """Runs the access check, and an ``x-access: admins only`` route's admin check, before
    FastAPI reads the body. FastAPI parses JSON before it runs dependencies, so otherwise a
    malformed body with the flag off, or from a caller without access, would get a 422 that
    shows the route exists (404 and 403 come first). Every route enters the
    containment before either check and keeps it through the handler: at DEBUG the SDK logs
    each response body, an upstream refusal's text among them (UPSTREAM-502, CP1 review r1
    P1-3)."""

    def get_route_handler(self):
        handler = super().get_route_handler()
        admins_only = (self.openapi_extra or {}).get("x-access") == ADMINS_ONLY

        async def check_then_handle(request: Request) -> Response:
            with contained():
                await run_in_threadpool(require_eval_access, request)
                if admins_only:
                    await run_in_threadpool(require_persona_admin, request)
                request.state.eval_access_checked = True
                return await handler(request)

        return check_then_handle
