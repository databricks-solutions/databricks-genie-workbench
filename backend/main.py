"""
Genie Workbench - Main entry point.

Unified Databricks Genie Agent management platform combining:
- GenieRx: Deep LLM analysis, optimization suggestions
- GenieIQ: Org-wide IQ scoring, Lakebase persistence, admin dashboard
"""

import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(dotenv_path=".env.local", override=True)
load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def _validate_mlflow_experiment() -> bool:
    """Validate that MLFLOW_EXPERIMENT_ID exists in the tracking server."""
    experiment_id = os.environ.get("MLFLOW_EXPERIMENT_ID", "").strip()

    if not experiment_id:
        logger.warning(
            "MLFLOW_EXPERIMENT_ID is not set. MLflow tracing will be disabled."
        )
        return False

    try:
        import mlflow

        tracking_uri = os.environ.get("MLFLOW_TRACKING_URI")
        if tracking_uri:
            mlflow.set_tracking_uri(tracking_uri)

        experiment = mlflow.get_experiment(experiment_id)
        if experiment is None:
            raise ValueError(f"Experiment {experiment_id} not found")

        logger.info(f"MLflow experiment validated: {experiment.name} (ID: {experiment_id})")
        return True

    except Exception as e:
        logger.warning(
            f"MLflow experiment ID '{experiment_id}' is not valid: {e}. "
            "MLflow tracing will be disabled."
        )
        os.environ.pop("MLFLOW_EXPERIMENT_ID", None)
        return False


_mlflow_configured = _validate_mlflow_experiment()

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from fastapi.routing import APIRoute
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.datastructures import MutableHeaders
from starlette.middleware.gzip import GZipMiddleware
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import Match

from backend.app_version import read_version
from backend.services.auth import is_running_on_databricks_apps, set_obo_user_token, clear_obo_user_token
from backend.routers.analysis import router as analysis_router
from backend.routers.spaces import router as spaces_router
from backend.routers.admin import router as admin_router
from backend.routers.app_info import router as app_info_router
from backend.routers.auth import router as auth_router
from backend.routers.create import router as create_router
from backend.routers.auto_optimize import router as auto_optimize_router
from backend.routers.genie_one_eval import router as genie_one_eval_router
from backend.routers.genie_one_eval_chat import router as genie_one_eval_chat_router
from backend.watch.routers import (
    watch_admin_router,
    watch_cost_router,
    watch_feedback_router,
    watch_resources_router,
    watch_settings_router,
    watch_spaces_router,
    watch_traffic_gaps_router,
    watch_usage_router,
)
from backend.watch.services.system_tables import warm_cost_overview_cache


class OBOAuthMiddleware(BaseHTTPMiddleware):
    """Extract the user's access token and set a per-request OBO client.

    On Databricks Apps the platform forwards the user's OAuth token in the
    ``x-forwarded-access-token`` header (NOT the standard Authorization
    header).  We store it in a ContextVar so that every
    ``get_workspace_client()`` call in the request path returns a client
    authenticated as the user — not the service principal.

    Ref: https://docs.databricks.com/aws/en/dev-tools/databricks-apps/auth#user-authorization

    For streaming endpoints (SSE), the ContextVar is NOT cleared after
    ``call_next`` because the response body streams lazily. Instead,
    streaming handlers must call ``set_obo_user_token`` themselves from
    within the generator (the token is stashed on ``request.state``).
    """

    async def dispatch(self, request: Request, call_next) -> Response:
        if request.url.path.startswith("/api/"):
            token = request.headers.get("x-forwarded-access-token", "")
            if token:
                set_obo_user_token(token)
                logger.info("OBO: using user token for %s", request.url.path)
            else:
                logger.info("OBO: no x-forwarded-access-token, using SP for %s", request.url.path)
            request.state.user_token = token

            # Version Control observe surface: derive the per-request VC actor from
            # the Databricks Apps forwarded-identity headers, only when the observe
            # runtime is integrated (else the VC routers are not mounted at all). This
            # MUST run on the /api/ path — every VC route is under /api/version-control.
            observe = getattr(request.app.state, "vc_observe", None)
            if observe is not None:
                from backend.services.version_control.platform.app_observe import (
                    vc_auth_from_request,
                )

                vc_auth = vc_auth_from_request(
                    request.headers, observe.workspace_id,
                    dev_email=os.environ.get("DEV_USER_EMAIL"))
                if vc_auth is not None:
                    request.state.vc_auth = vc_auth
        else:
            request.state.user_token = ""

        response = await call_next(request)

        is_streaming = getattr(response, "media_type", "") == "text/event-stream"
        if not is_streaming:
            clear_obo_user_token()
        return response


class GzipAssetsAndEval:
    """gzip, when the client accepts it, for the built assets and Genie One Eval's API only.
    GZipMiddleware never compresses an event stream."""

    _PATHS = ("/assets/", "/api/genie-one-eval/")

    def __init__(self, app) -> None:
        self.app = app
        self.gzip = GZipMiddleware(app, minimum_size=1024, compresslevel=6)

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] == "http" and scope["path"].startswith(self._PATHS):
            await self.gzip(scope, receive, send)
        else:
            await self.app(scope, receive, send)


class EvalServerTiming:
    """A Server-Timing header on Genie One Eval's API: the response's time and its statements'."""

    def __init__(self, app) -> None:
        self.app = app

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http" or not scope["path"].startswith("/api/genie-one-eval/"):
            await self.app(scope, receive, send)
            return
        from backend.services import genie_one_eval_store as store

        start = time.monotonic()
        spans, token = store.record_statements()

        async def send_timed(message) -> None:
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message).append(
                    "Server-Timing", store.server_timing(spans, time.monotonic() - start))
            await send(message)

        try:
            await self.app(scope, receive, send_timed)
        finally:
            store.stop_recording(token)


class SecurityHeadersMiddleware(BaseHTTPMiddleware):
    """Add security headers to all responses."""

    async def dispatch(self, request: Request, call_next) -> Response:
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["X-XSS-Protection"] = "1; mode=block"
        response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
        return response


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    from backend.services.lakebase import init_pool
    await init_pool()
    from backend.services.genie_one_eval_chat.review_qualification import (
        install_review_runtime,
    )
    # One installation's admin binding (app_settings advisor_binding) may supply the
    # deployment. Bounded, read-only and off on any failure; the rest of the app starts as usual.
    import threading
    from backend.services.genie_one_eval_chat.review_single_install import install_single_install_deployment
    _advisor_stop = threading.Event()
    try:
        await asyncio.wait_for(
            asyncio.to_thread(install_single_install_deployment, app, stop=_advisor_stop), timeout=90)
    except (asyncio.TimeoutError, Exception):  # noqa: BLE001 - the Advisor stays off
        _advisor_stop.set()
    if getattr(app.state, "advisor_single_install", False):
        from backend.services.genie_one_eval_chat import review_session
        from backend.services.genie_one_eval_chat.review_single_install import ensure_reservation_tables
        await ensure_reservation_tables(review_session.pool())
    install_review_runtime(app)  # Disabled unless the deployment supplied independently governed evidence.
    # Pending verdict writes in Lakebase when it's configured, in this process when it isn't
    from backend.services.genie_one_eval_pending_verdicts import install as install_pending_verdicts
    install_pending_verdicts(asyncio.get_running_loop())
    from backend.services.create_agent_session import _ensure_table
    await _ensure_table()
    # The draft question set's table (additive, as agent_sessions is); the drafts refuse without it.
    from backend.services.genie_one_eval_drafts import ensure_table as ensure_draft_table
    await ensure_draft_table()
    _ensure_gso_job_run_as()
    _ensure_g1e_job_run_as()
    _ensure_g1e_generate_job_run_as()
    from backend.services.genie_one_eval_schema import start_ensure_schema
    start_ensure_schema()  # Genie One Eval: the job's additive schema step, once, in the background
    from backend.services.genie_one_eval_benchmarks import start_warm_saved_grades
    start_warm_saved_grades()  # Genie One Eval: recent runs' saved grades, read ahead so a first view doesn't wait
    try:
        # Bug #2 schema probe — synchronous Delta SELECT (a few seconds worst
        # case on a cold warehouse). Run in a worker thread so we don't pin
        # the event loop during startup and stall healthcheck responses.
        from backend.routers.auto_optimize import probe_iterations_schema
        await asyncio.to_thread(probe_iterations_schema)
    except Exception:
        logger.warning("iterations schema probe failed", exc_info=True)

    # Pre-warm the Cost-tab overview cache in the background since it
    # takes a long time to run.
    asyncio.create_task(asyncio.to_thread(warm_cost_overview_cache, 7))
    _warm_g1e_grants()

    yield

    # Shutdown
    from backend.services.lakebase import close_pool
    await close_pool()


app = FastAPI(
    title="Genie Workbench",
    description="Unified Databricks Genie Agent management platform",
    version=read_version(),
    lifespan=lifespan,
)

from backend.services.version_control.platform import compose
from backend.services.version_control.platform.app_observe import observe_config_from_env
from backend.services.version_control.platform.observe_seams import resolve_observe_runtime

app.state.version_control = compose()

# Version Control observe-only surface. Fully fail-closed: unless the trusted-workspace
# control-plane env vars are set (deploy-only), this resolves to None and no VC routes
# are mounted, so the app behaves exactly as before. See platform/app_observe.py.
app.state.vc_observe = resolve_observe_runtime(observe_config_from_env(os.environ))
if app.state.vc_observe is not None:
    logger.info("VC observe surface integrated (workspace=%s)", app.state.vc_observe.workspace_id)
else:
    logger.info("VC observe surface not configured; VC routes disabled")

def setup_git_version_tracking() -> bool:
    """MLflow's git-based version tracking, guarded: an MLflow without the call, or one whose call
    raises, logs a warning and returns False; startup never fails on it. True when the call ran."""
    try:
        from mlflow.genai.agent_server import setup_mlflow_git_based_version_tracking
        setup_mlflow_git_based_version_tracking()
    except Exception as e:  # noqa: BLE001 - any failure here is a warning, never a failed startup
        logger.warning(f"MLflow git-based version tracking not configured: {e}")
        return False
    return True


if _mlflow_configured:
    setup_git_version_tracking()

app.add_middleware(GzipAssetsAndEval)
app.add_middleware(EvalServerTiming)
app.add_middleware(SecurityHeadersMiddleware)
app.add_middleware(OBOAuthMiddleware)

if not is_running_on_databricks_apps():
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["http://localhost:5173", "http://127.0.0.1:5173"],
        allow_credentials=True,
        allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
        allow_headers=["Content-Type", "Authorization"],
    )

# Lakebase connection pool lifecycle
def _ensure_gso_job_run_as() -> None:
    """Ensure the GSO optimization job's run_as matches this app's SP.

    Ported from the standalone GSO app's _JobRunAsBootstrap (app.py).
    The app runs as the SP, so it can update its own job's run_as
    without needing the "Service Principal User" role on the deployer.
    """
    job_id_str = os.environ.get("GSO_JOB_ID", "")
    if not job_id_str.isdigit():
        return
    try:
        from backend.services.auth import get_service_principal_client
        from genie_space_optimizer.backend.job_launcher import ensure_job_run_as

        ws = get_service_principal_client()
        sp_client_id = ws.config.client_id or os.environ.get("DATABRICKS_CLIENT_ID", "")
        if sp_client_id:
            ensure_job_run_as(ws, int(job_id_str), sp_client_id)
    except Exception:
        logger.warning("Could not verify GSO job run_as", exc_info=True)


def _ensure_g1e_job_run_as() -> None:
    """Ensure the Genie One Eval job's run_as matches this app's SP.

    The same step as ``_ensure_gso_job_run_as``, for ``G1E_JOB_ID``: the bundle job sets
    no run_as, and a run must evaluate as the app SP (eval_identity=app). A
    no-op while the feature flag is off or the job ID is unset or still a placeholder.
    """
    if os.environ.get("GENIE_ONE_EVAL_ENABLED", "").strip().lower() != "true":
        return
    job_id_str = os.environ.get("G1E_JOB_ID", "")
    if not job_id_str.isdigit():
        return
    try:
        from backend.services.auth import get_service_principal_client
        from genie_space_optimizer.backend.job_launcher import ensure_job_run_as

        ws = get_service_principal_client()
        sp_client_id = ws.config.client_id or os.environ.get("DATABRICKS_CLIENT_ID", "")
        if sp_client_id:
            ensure_job_run_as(ws, int(job_id_str), sp_client_id)
    except Exception:
        logger.warning("Could not verify Genie One Eval job run_as", exc_info=True)


def _warm_g1e_grants() -> None:
    """Start Genie One Eval's grant probes in the background, so the first GET /config after a
    deploy needn't run them all while a screen waits. A no-op while the flag is off."""
    try:
        from backend.services import genie_one_eval_grants
        from backend.services.genie_one_eval_settings import load_settings

        genie_one_eval_grants.warm(load_settings())
    except Exception:
        logger.warning("Could not start the Genie One Eval grant probes", exc_info=True)


def _ensure_g1e_generate_job_run_as() -> None:
    """Ensure the Genie One Eval generate job's run_as matches this app's SP.

    The same step as ``_ensure_g1e_job_run_as``, for ``G1E_GENERATE_JOB_ID``: the bundle's
    generate job sets no run_as, so without it a terminal install would generate as the
    deployer. A no-op while the feature flag is off or the job ID is unset or still a placeholder.
    """
    if os.environ.get("GENIE_ONE_EVAL_ENABLED", "").strip().lower() != "true":
        return
    job_id_str = os.environ.get("G1E_GENERATE_JOB_ID", "")
    if not job_id_str.isdigit():
        return
    try:
        from genie_space_optimizer.backend.job_launcher import ensure_job_run_as

        from backend.services.auth import get_service_principal_client

        ws = get_service_principal_client()
        sp_client_id = ws.config.client_id or os.environ.get("DATABRICKS_CLIENT_ID", "")
        if sp_client_id:
            ensure_job_run_as(ws, int(job_id_str), sp_client_id)
    except Exception:
        logger.warning("Could not verify Genie One Eval generate job run_as", exc_info=True)


# Mount all routers
app.include_router(analysis_router)
app.include_router(spaces_router)
app.include_router(admin_router)
app.include_router(app_info_router)
app.include_router(auth_router)
app.include_router(create_router)
app.include_router(auto_optimize_router)
app.include_router(genie_one_eval_router)
app.include_router(genie_one_eval_chat_router)  # the Chat face (api 1.86)

# GenieWatch (observability) — all routes under /api/watch/*
app.include_router(watch_spaces_router)
app.include_router(watch_traffic_gaps_router)
app.include_router(watch_cost_router)
app.include_router(watch_usage_router)
app.include_router(watch_feedback_router)
app.include_router(watch_resources_router)
app.include_router(watch_settings_router)
app.include_router(watch_admin_router)

# Version Control observe surface routers — only when the runtime is integrated.
if app.state.vc_observe is not None:
    from backend.services.version_control.platform.app_observe import mount_observe_routers

    mount_observe_routers(app, app.state.vc_observe)

class PageRoute(APIRoute):
    """The SPA catch-all, which never matches a path under ``/api``.

    ``/api`` and every ``/api/...`` path that no router matched fall through to
    FastAPI's 404 JSON (``{"detail": "Not Found"}``) for every method, instead of
    the page (GET) or a 405 (other methods). The first path segment is compared
    exactly, so ``/apix`` and ``/api-docs`` still get the page.
    """

    def matches(self, scope):
        match, child_scope = super().matches(scope)
        if match is not Match.NONE and child_scope["path_params"]["full_path"].split("/", 1)[0] == "api":
            return Match.NONE, {}
        return match, child_scope


def mount_frontend(app: FastAPI, dist: Path) -> None:
    """Serve the React build in ``dist``, or a debug root when it isn't built.

    Call after every router is included: the catch-all must come last.
    """
    dist_resolved = dist.resolve()

    if dist.exists():
        if (dist / "assets").exists():
            app.mount(
                "/assets", StaticFiles(directory=dist / "assets"), name="assets"
            )

        _NO_CACHE = {"Cache-Control": "no-store, must-revalidate"}

        @app.get("/")
        async def serve_root():
            return FileResponse(dist / "index.html", headers=_NO_CACHE)

        async def serve_spa(full_path: str):
            # Serve static files from dist/ (e.g. favicon.svg) if they exist
            # .resolve() + .is_relative_to() prevents path traversal via encoded ..
            static_file = (dist / full_path).resolve()
            if static_file.is_file() and static_file.is_relative_to(dist_resolved):
                return FileResponse(static_file)
            return FileResponse(dist / "index.html", headers=_NO_CACHE)

        app.router.routes.append(PageRoute("/{full_path:path}", serve_spa, methods=["GET"]))

    else:
        @app.get("/")
        async def serve_root_debug():
            return {
                "error": "Frontend not built or not deployed",
                "expected_path": str(dist),
                "hint": "Run: cd frontend && npm run build",
            }


# Serve static files from React build
FRONTEND_DIST = Path(__file__).parent.parent / "frontend" / "dist"
mount_frontend(app, FRONTEND_DIST)


def main():
    """Start the Genie Workbench server."""
    import uvicorn
    uvicorn.run(
        "backend.main:app",
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "8000")),
        reload=not is_running_on_databricks_apps(),
    )


if __name__ == "__main__":
    main()
