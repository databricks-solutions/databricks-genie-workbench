"""Create Genie Agent — LLM-driven conversational workflow for building Genie Agents.

Uses a tool-calling loop: the LLM decides which tools to call and when,
guided by the system prompt (SKILL.md workflow + schema reference).

The loop itself is the shared agent runtime's (``backend/services/agent_runtime``, contract f); this module is
Create's AgentSpec: its steps, tool tiers, stop tools, fast path, auto-chain, plan and config logic.
"""

import asyncio
import functools
import json
import logging
import re
from pathlib import Path
from typing import AsyncGenerator, Callable, Generator

from backend.models import MAX_DESCRIPTION_CHARS
from backend.services.agent_runtime import AgentSpec, run_round
from backend.services.agent_runtime import llm, messages
from backend.services.llm_utils import get_llm_model
from backend.services.auth import get_service_principal_client, get_workspace_client, run_in_context
from backend.services.create_agent_session import AgentSession
from backend.services.create_agent_tools import TOOL_DEFINITIONS, handle_tool_call, _present_plan
from backend.services import plan_builder
from backend.services.llm_route import MODEL_UNAVAILABLE_MESSAGE  # noqa: F401 - the message Create's callers read here
from backend.prompts_create import assemble_system_prompt, detect_step

logger = logging.getLogger(__name__)

MAX_TOOL_ROUNDS = 15

# MAX_DESCRIPTION_CHARS (imported from models) is the hard ceiling on any space description
# written on the live create/update path — the same limit the wizard endpoint enforces.
# PURPOSE_SUMMARY_CHARS is a deliberately shorter cap for the ## PURPOSE fallback, which is a
# one-line summary rather than a full description.
PURPOSE_SUMMARY_CHARS = 500

STEP_LABELS: dict[str, str] = {
    "requirements": "Understanding requirements",
    "discovery": "Discovering data sources",
    "feasibility": "Assessing feasibility",
    "inspection": "Inspecting tables",
    "profiling": "Profiling the data",
    "plan": "Building plan",
    "config_create": "Generating configuration",
    "post_creation": "Finalizing agent",
}

STEP_THINKING: dict[str, str] = {
    "requirements": "Understanding your requirements…",
    "discovery": "Exploring your data catalog…",
    "feasibility": "Assessing data feasibility…",
    "inspection": "Analyzing table structure and data quality…",
    "profiling": "Profiling the data…",
    "plan": "Designing your Genie Agent plan…",
    "config_create": "Generating the configuration…",
    "post_creation": "Finalizing your Genie Agent…",
}

# Tools allowed per step — each step is a cumulative superset of all preceding
# steps so the agent never loses capabilities as the workflow advances.
# The prompt guides the agent on what to focus on; STEP_TOOLS is a safety net.
_DISCOVERY = {"search_tables", "discover_catalogs", "discover_schemas", "discover_tables"}
_INSPECTION = _DISCOVERY | {"describe_table", "profile_columns", "assess_data_quality", "profile_table_usage", "test_sql"}
_PROFILING = _INSPECTION | {"assess_readiness"}
_PLAN = _PROFILING | {"generate_plan", "present_plan"}
_CONFIG = _PLAN | {"discover_warehouses", "generate_config", "validate_config", "create_space"}
_POST = _CONFIG | {"update_config", "update_space"}

STEP_TOOLS: dict[str, set[str]] = {
    "requirements": _DISCOVERY,
    "discovery": _DISCOVERY,
    "feasibility": _INSPECTION,
    "inspection": _INSPECTION,
    "profiling": _PLAN,  # needs generate_plan/present_plan so agent can advance from profiling
    "plan": _PLAN,
    "config_create": _CONFIG,
    "post_creation": _POST,
}

STEP_ORDER = [
    "requirements",
    "discovery",
    "feasibility",
    "inspection",
    "profiling",
    "plan",
    "config_create",
    "post_creation",
]


class CreateGenieAgent(AgentSpec):
    """Conversational agent that guides users through Genie Agent creation."""

    component = "create-agent"
    max_rounds = MAX_TOOL_ROUNDS
    stop_tools = frozenset({"generate_plan", "present_plan", "create_space"})
    failure_log = "Create agent chat failed"

    def __init__(self):
        self._schema_content: str | None = None

    @staticmethod
    def _effective_model(session: AgentSession) -> str:
        return session.llm_model or get_llm_model()

    def _get_schema_content(self) -> str:
        if self._schema_content is None:
            schema_path = Path(__file__).parent.parent / "references" / "schema.md"
            self._schema_content = schema_path.read_text()
        return self._schema_content

    async def chat(
        self,
        session: AgentSession,
        user_message: str,
        selections: dict | None = None,
        vc_capture: Callable[[str], None] | None = None,
    ) -> AsyncGenerator[dict, None]:
        """Process a user message (or empty continuation) and stream events: one round of the shared loop
        (``agent_runtime.run_round``), driven by this agent's hooks below.

        Args:
            session: The agent session.
            user_message: User's message (may include embedded selections for LLM context).
            selections: Structured selections from frontend (passed directly, not parsed
                from message string). Used for fast path detection.
            vc_capture: The best-effort initial-capture hook for a just-created space.

        Events are the runtime's (see ``agent_runtime.loop``) plus Create's own:
            {"event": "created", "data": {"space_id": str, "url": str, "display_name": str}}
            {"event": "updated", "data": {"space_id": str, "url": str}}
        """
        async for event in run_round(self, session, user_message, selections=selections,
                                     extras={"vc_capture": vc_capture}):
            yield event

    # ── The loop's hooks (AgentSpec) ────────────────────────────────────────

    def before_round(self, session, message, selections, rnd):
        """Fast path: deterministic create (no LLM needed).

        When the user clicks "Approve & Create", selections contain action: "create" + the edited plan.
        Instead of 3 LLM round trips (generate_config → validate_config → create_space), run them directly.
        This cuts ~60-90s of LLM latency. Structured selections first (reliable), then the message string
        (backward compatibility)."""
        sel = selections or self._extract_selections(message)
        if sel and sel.get("action") == "create" and sel.get("edited_plan"):
            logger.info("Fast path triggered: action=create, plan keys=%s", list(sel["edited_plan"].keys()))
            return self._fast_create(session, sel, rnd.extras.get("vc_capture"))
        return None

    def step(self, session):
        return detect_step(session)

    def step_event(self, step):
        return {
            "step": step,
            "label": STEP_LABELS.get(step, step),
            "index": STEP_ORDER.index(step) if step in STEP_ORDER else 0,
            "total": len(STEP_ORDER),
        }

    def thinking(self, step):
        return STEP_THINKING.get(step, "Processing…")

    def build_messages(self, session):
        return self._build_messages(session)

    def tools(self, session, step):
        """The step's tools (STEP_TOOLS is a safety net; the prompt guides the focus); every tool for a step
        STEP_TOOLS doesn't name."""
        allowed = STEP_TOOLS.get(step)
        if allowed is None:
            return TOOL_DEFINITIONS
        return [td for td in TOOL_DEFINITIONS if td.get("function", {}).get("name") in allowed]

    def stream(self, messages, tools, session):
        return self._async_stream_llm(messages, tools=tools, model=self._effective_model(session),
                                      space_id=session.space_id)

    def ui_elements(self, session):
        return self._extract_ui_hints(session)

    def prepare_args(self, session, name, args):
        if name in ("generate_config", "present_plan"):
            injected = self._backfill_generate_config_args(session, args)
            if injected:
                logger.info("Backfilled %s args from session: %s", name, ", ".join(injected))
                return True
        return False

    def before_tool(self, session, name, args, rnd):
        if session.space_config is None and name in (
            "update_config", "validate_config", "create_space", "update_space",
        ):
            recovered = self._recover_config_from_history(session)
            if recovered:
                session.space_config = recovered
                logger.info("Recovered space_config from session history for %s", name)

        # Guard: skip duplicate create_space if space already exists (#67). Only tool_result (not "created"):
        # the first creation already sent "created" to the frontend — re-sending would trigger duplicate
        # navigation.
        if name == "create_space" and session.space_id:
            logger.info("Skipping duplicate create_space — space %s already exists", session.space_id)
            return {
                "success": True,
                "space_id": session.space_id,
                "space_url": session.space_url or "",
                "display_name": args.get("display_name", ""),
                "already_existed": True,
            }
        return None

    def tool_runner(self, session, name, args, rnd):
        if name in ("generate_plan", "present_plan"):
            plan_item_count = sum(len(v) for v in args.values() if isinstance(v, list))
            if name == "generate_plan" or plan_item_count < 15:
                if name == "present_plan":
                    logger.info("Redirecting sparse present_plan (%d items) to parallel generate_plan",
                                plan_item_count)
                return functools.partial(self._run_generate_plan, session, args)
        return functools.partial(handle_tool_call, name, args, session.space_config)

    async def after_tool(self, session, name, args, result, rnd):
        if name == "create_space" and result.get("success"):
            session.space_id = result.get("space_id")
            session.space_url = result.get("space_url")
            yield {"event": "created", "data": {
                "space_id": result["space_id"],
                "url": result["space_url"],
                "display_name": result.get("display_name", ""),
            }}
            await self._maybe_capture(session, rnd.extras.get("vc_capture"))

        if name == "update_space" and result.get("success"):
            yield {"event": "updated", "data": {
                "space_id": result["space_id"],
                "url": result["url"],
            }}

        if name in ("generate_config", "update_config") and "config" in result:
            session.space_config = result["config"]

    async def after_record(self, session, name, args, result, rnd):
        """Auto-chain: config tools → deploy. Once generate_config or update_config succeeds, the remaining
        steps are deterministic; chain them here instead of burning extra LLM round trips (~30s each)."""
        if name not in ("generate_config", "update_config") or "config" not in result:
            return
        config = result["config"]
        loop = asyncio.get_event_loop()
        vc_capture = rnd.extras.get("vc_capture")

        if session.space_id:
            # Space already exists → update it (include display metadata if provided). Description is only
            # written when the user explicitly asked — never a derived fallback, which would overwrite
            # create-time / human-authored wording.
            update_args: dict = {"space_id": session.space_id}
            dn = self._derive_display_name(None, args, session)
            desc = self._explicit_description(None, args, session)
            if dn and dn != "New Genie Agent":
                update_args["display_name"] = dn
            if desc:
                update_args["description"] = desc
            yield {"event": "tool_call", "data": {"tool": "update_space", "args": update_args}}
            u_result = await loop.run_in_executor(
                None, run_in_context(handle_tool_call, "update_space", update_args, config)
            )
            yield {"event": "tool_result", "data": {"tool": "update_space", "result": u_result}}
            rnd.tools_used.append("update_space")

            if u_result.get("success"):
                yield {"event": "updated", "data": {
                    "space_id": u_result["space_id"],
                    "url": u_result["url"],
                }}
        else:
            # New space: validate → create
            yield {"event": "tool_call", "data": {"tool": "validate_config", "args": {}}}
            v_result = await loop.run_in_executor(
                None, run_in_context(handle_tool_call, "validate_config", {}, config)
            )
            yield {"event": "tool_result", "data": {"tool": "validate_config", "result": v_result}}
            rnd.tools_used.append("validate_config")

            if not v_result.get("errors"):
                dn = self._derive_display_name(None, args, session)
                desc = self._derive_description(None, args, session, config)
                async for event in self._create_space_with_repair(session, config, dn, desc, vc_capture):
                    yield event
                rnd.tools_used.append("create_space")

    async def _maybe_capture(self, session, vc_capture) -> None:
        """Fire the best-effort initial-capture hook for a just-created space.
        Runs in a thread with the current context (OBO token) propagated; never
        breaks the SSE stream."""
        if not vc_capture or not session.space_id:
            return
        try:
            loop = asyncio.get_event_loop()
            await loop.run_in_executor(None, run_in_context(vc_capture, session.space_id))
        except Exception:
            logger.warning("initial VC capture failed for %s", session.space_id, exc_info=True)

    _TOOL_RESULT_CHAR_LIMIT = 3000
    _COMPRESSIBLE_TOOLS = frozenset({
        "describe_table", "profile_columns", "profile_table_usage",
        "assess_data_quality", "test_sql",
    })

    @classmethod
    def _compress_tool_result(cls, tool_name: str, content: str) -> str:
        """Trim large tool results to keep the conversation within token limits.

        Only compresses results from data-heavy profiling tools; leaves
        plan/config tool results untouched since those are needed verbatim.
        """
        if tool_name not in cls._COMPRESSIBLE_TOOLS:
            return content
        if len(content) <= cls._TOOL_RESULT_CHAR_LIMIT:
            return content

        try:
            data = json.loads(content)
        except (json.JSONDecodeError, TypeError):
            return content[:cls._TOOL_RESULT_CHAR_LIMIT] + "\n...(truncated)"

        if tool_name == "describe_table":
            # Keep column metadata but cap sample rows
            if "sample_rows" in data:
                data["sample_rows"] = data["sample_rows"][:2]
            if "columns" in data and len(data["columns"]) > 30:
                data["columns"] = data["columns"][:30]
                data["_note"] = "Showing first 30 columns only"

        elif tool_name == "profile_columns":
            # Limit distinct values per column
            for col, profile in data.get("profiles", {}).items():
                vals = profile.get("distinct_values", [])
                if len(vals) > 8:
                    profile["distinct_values"] = vals[:8]
                    profile["has_more"] = True

        elif tool_name == "profile_table_usage":
            # Trim query history per table
            for tbl, info in data.get("tables", {}).items():
                qs = info.get("recent_queries", [])
                if len(qs) > 3:
                    info["recent_queries"] = qs[:3]

        elif tool_name == "assess_data_quality":
            # Only keep the summary, drop per-column detail if large
            for tbl, info in data.get("tables", {}).items():
                if isinstance(info, dict) and "columns" in info:
                    cols = info["columns"]
                    if len(cols) > 20:
                        info["columns"] = {k: v for i, (k, v) in enumerate(cols.items()) if i < 20}
                        info["_note"] = "Showing first 20 columns only"

        elif tool_name == "test_sql":
            # Cap data rows
            if "data" in data:
                data["data"] = data.get("data", [])[:3]

        compressed = json.dumps(data, default=str)
        if len(compressed) > cls._TOOL_RESULT_CHAR_LIMIT:
            return compressed[:cls._TOOL_RESULT_CHAR_LIMIT] + "\n...(truncated)"
        return compressed

    _COMPRESSIBLE_TOOLS_SET = frozenset({
        "describe_table", "profile_columns", "profile_table_usage",
        "assess_data_quality", "test_sql",
    })

    def _build_messages(self, session: AgentSession) -> list[dict]:
        """Build the full message list for the LLM call (the runtime's ``messages.build``: orphans healed,
        Create's prompt, the history with data-heavy tool results compressed, then sanitised).

        Individual tool results are compressed (capped at 3000 chars) for data-heavy tools, but the full
        conversation history is always preserved so the LLM can see which tools have already been called.
        """
        return messages.build(
            session.history,
            lambda: assemble_system_prompt(session, self._get_schema_content()),
            self._compress_tool_result,
        )

    def _repair_config(self, config: dict, error_msg: str, model: str | None = None) -> dict | None:
        """Use the LLM to repair a config that failed space creation.

        Sends the error message and the failing config section to the LLM,
        which returns a corrected config.  Returns None if repair fails.
        """
        from backend.services.llm_utils import call_serving_endpoint, parse_json_from_llm_response
        try:
            # Send both sections — use a generous limit so the LLM sees the full config
            repair_context = {
                "instructions": config.get("instructions", {}),
                "data_sources": config.get("data_sources", {}),
            }
            config_json = json.dumps(repair_context, default=str)
            # Truncate only if truly enormous (>24k chars); 16k is typical for 9 tables
            if len(config_json) > 24000:
                config_json = config_json[:24000] + "\n... (truncated)"
            prompt = (
                "The following Genie Agent config failed with this API error:\n\n"
                f"**Error:** {error_msg}\n\n"
                f"**Config (relevant sections):**\n```json\n{config_json}\n```\n\n"
                "Fix ONLY the specific issue described in the error. Return the FULL corrected config "
                "(with both 'instructions' and 'data_sources' sections intact).\n"
                "Return ONLY valid JSON: {\"instructions\": {...}, \"data_sources\": {...}}"
            )
            response = call_serving_endpoint(
                [{"role": "user", "content": prompt}],
                model=model or get_llm_model(),
                max_tokens=16000,
                component="create-agent",
            )
            repaired = parse_json_from_llm_response(response)
            # Merge repaired sections back into original config
            fixed = {**config}
            if "instructions" in repaired:
                fixed["instructions"] = repaired["instructions"]
            if "data_sources" in repaired:
                fixed["data_sources"] = repaired["data_sources"]
            return fixed
        except Exception as e:
            logger.warning("Config repair failed: %s", e)
            return None

    @staticmethod
    def _extract_selections(user_message: str) -> dict | None:
        """Extract the [User selections: <json>] payload from a user message.

        Format: ...text...[User selections: <json>]
        The JSON object starts with { and we find its end by matching braces,
        rather than relying on the trailing ] which could appear inside the JSON.
        """
        marker = "[User selections: "
        idx = user_message.find(marker)
        if idx < 0:
            return None
        json_start = idx + len(marker)
        # Find the JSON object by matching braces (the value is always a dict)
        remainder = user_message[json_start:]
        brace_start = remainder.find("{")
        if brace_start < 0:
            return None
        depth = 0
        in_string = False
        escape = False
        for i, ch in enumerate(remainder[brace_start:], start=brace_start):
            if escape:
                escape = False
                continue
            if ch == "\\":
                escape = True
                continue
            if ch == '"':
                in_string = not in_string
                continue
            if in_string:
                continue
            if ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    try:
                        return json.loads(remainder[brace_start:i + 1])
                    except (json.JSONDecodeError, ValueError):
                        return None
        return None

    @staticmethod
    def _explicit_selection(
        key: str,
        selections: dict | None,
        tool_args: dict | None,
        session: AgentSession,
    ) -> str:
        """Return an explicitly-provided value for ``key``, or "".

        Covers the three sources that represent explicit user/LLM intent, in priority
        order: current ``selections`` → current ``tool_args`` → the most recent user
        selection in history. Shared by display-name and description derivation, and
        used on its own by the update path (which must only write metadata the user
        explicitly asked to change, never a derived fallback).
        """
        if selections and selections.get(key):
            return selections[key]
        if tool_args and tool_args.get(key):
            return tool_args[key]
        for m in reversed(session.history):
            if m["role"] != "user":
                continue
            sel = CreateGenieAgent._extract_selections(m.get("content", ""))
            if sel and sel.get(key):
                return sel[key]
        return ""

    @staticmethod
    def _derive_display_name(
        selections: dict | None,
        tool_args: dict | None,
        session: AgentSession,
    ) -> str:
        """Derive a display name from the best available source."""
        # 1-3. Explicit intent (selections / tool_args / history user selection)
        explicit = CreateGenieAgent._explicit_selection("display_name", selections, tool_args, session)
        if explicit:
            return explicit
        # 4. Derive from table names
        tables = (tool_args or {}).get("tables") or []
        if not tables:
            for m in reversed(session.history):
                if m["role"] != "tool":
                    continue
                try:
                    r = json.loads(m.get("content", "{}"))
                    if isinstance(r, dict) and r.get("table"):
                        tables.append({"identifier": r["table"]})
                except (json.JSONDecodeError, KeyError):
                    continue
        if tables:
            short = [t.get("identifier", "").split(".")[-1] for t in tables[:3]]
            return " + ".join(n for n in short if n) + " Agent"
        return "New Genie Agent"

    @staticmethod
    def _explicit_description(
        selections: dict | None,
        tool_args: dict | None,
        session: AgentSession,
    ) -> str:
        """Description the user/LLM explicitly provided, clamped, or "".

        Used on the update path: an existing space's description is only rewritten when
        the user actually asked to change it — never from a derived (plan / PURPOSE)
        fallback, which would clobber create-time or human-authored wording.
        """
        explicit = CreateGenieAgent._explicit_selection("description", selections, tool_args, session)
        return str(explicit)[:MAX_DESCRIPTION_CHARS] if explicit else ""

    @staticmethod
    def _derive_description(
        selections: dict | None,
        tool_args: dict | None,
        session: AgentSession,
        config: dict | None = None,
    ) -> str:
        """Derive a space description from the best available source (CREATE path).

        Prefers explicit intent, then the plan-time suggestion, then the config's
        ## PURPOSE section. Falls back to "" — create_genie_space then uses its generic
        default. The derived (plan/PURPOSE) fallbacks are for creation only; on update
        use _explicit_description so an existing description is not overwritten.
        """
        # 1-3. Explicit intent (selections / tool_args / history user selection)
        explicit = CreateGenieAgent._explicit_selection("description", selections, tool_args, session)
        if explicit:
            return str(explicit)[:MAX_DESCRIPTION_CHARS]
        # 4. From the latest plan result in history (LLM-suggested at plan time)
        for m in reversed(session.history):
            if m["role"] != "tool":
                continue
            try:
                r = json.loads(m.get("content", "{}"))
            except (json.JSONDecodeError, ValueError):
                continue
            if isinstance(r, dict) and r.get("suggested_description"):
                return str(r["suggested_description"])[:MAX_DESCRIPTION_CHARS]
        # 5. Distill the config's ## PURPOSE section
        purpose = CreateGenieAgent._purpose_from_config(config or session.space_config)
        if purpose:
            return purpose
        return ""

    @staticmethod
    def _purpose_from_config(config: dict | None) -> str:
        """Build a one-line description from the ## PURPOSE section of text_instructions."""
        if not config:
            return ""
        instructions = config.get("instructions")
        if not isinstance(instructions, dict):
            return ""
        ti = instructions.get("text_instructions") or []
        chunks: list[str] = []
        for entry in ti:
            if isinstance(entry, dict):
                content = entry.get("content")
                if isinstance(content, str):
                    chunks.append(content)
                elif isinstance(content, list):
                    chunks.extend(str(c) for c in content)
            elif isinstance(entry, str):
                chunks.append(entry)
        blob = "\n".join(chunks)
        m = re.search(
            r"^##\s+PURPOSE\s*\n(.*?)(?=^##\s|\Z)",
            blob,
            re.MULTILINE | re.DOTALL | re.IGNORECASE,
        )
        if not m:
            return ""
        lines = []
        for line in m.group(1).splitlines():
            line = line.strip()
            if line.startswith("- "):
                line = line[2:].strip()
            if line:
                lines.append(line)
        # Defensive cap — the description is a short summary, not the full instructions.
        return " ".join(lines).strip()[:PURPOSE_SUMMARY_CHARS].strip()

    async def _create_space_with_repair(
        self,
        session: AgentSession,
        config: dict,
        display_name: str,
        description: str = "",
        vc_capture: Callable[[str], None] | None = None,
    ) -> AsyncGenerator[dict, None]:
        """Run create_space with automatic LLM repair on config errors.

        Yields SSE events (tool_call, tool_result, thinking, created).
        Updates session.space_config/space_id/space_url on success.

        Idempotent: if session.space_id is already set (space already created),
        returns immediately without calling the API again (#67).
        """
        create_args: dict = {"display_name": display_name}
        if description:
            create_args["description"] = description
        # Guard: space already created in this session — skip duplicate API call (#67).
        # Emits both tool_result AND "created" because direct callers (e.g. _fast_create)
        # bypass the tool-call loop, so no prior "created" event was sent to the frontend.
        if session.space_id:
            logger.info("Space %s already created — skipping duplicate create_space", session.space_id)
            result = {
                "success": True,
                "space_id": session.space_id,
                "display_name": display_name,
                "space_url": session.space_url or "",
                "already_existed": True,
            }
            yield {"event": "tool_result", "data": {"tool": "create_space", "result": result}}
            yield {"event": "created", "data": {
                "space_id": session.space_id,
                "url": session.space_url or "",
                "display_name": display_name,
            }}
            return

        from backend.services.create_agent_tools import handle_tool_call
        loop = asyncio.get_event_loop()

        yield {"event": "tool_call", "data": {"tool": "create_space", "args": create_args}}
        # The dispatcher injects config into its arguments; keep a fresh dict per attempt.
        result = await loop.run_in_executor(
            None, run_in_context(handle_tool_call, "create_space", create_args.copy(), config)
        )

        # If creation failed with a config error, try LLM-assisted repair once
        if not result.get("success") and result.get("error"):
            err = result["error"]
            if "Invalid" in err or "configuration" in err.lower() or "proto" in err.lower():
                yield {"event": "thinking", "data": {"message": "Config rejected by API — repairing automatically...", "step": "create", "round": 0}}

                fixed = await loop.run_in_executor(
                    None,
                    run_in_context(self._repair_config, config, err, self._effective_model(session)),
                )
                if fixed:
                    config = fixed
                    session.space_config = config
                    yield {"event": "thinking", "data": {"message": "Retrying agent creation with repaired config...", "step": "create", "round": 0}}
                    result = await loop.run_in_executor(
                        None, run_in_context(handle_tool_call, "create_space", create_args.copy(), config)
                    )

        yield {"event": "tool_result", "data": {"tool": "create_space", "result": result}}

        if result.get("success"):
            session.space_id = result.get("space_id")
            session.space_url = result.get("space_url")
            yield {"event": "created", "data": {
                "space_id": result["space_id"],
                "url": result["space_url"],
                "display_name": result.get("display_name", display_name),
            }}
            await self._maybe_capture(session, vc_capture)
        elif result.get("error"):
            yield {"event": "error", "data": {"message": result["error"]}}

    async def _fast_create(
        self,
        session: AgentSession,
        selections: dict,
        vc_capture: Callable[[str], None] | None = None,
    ) -> AsyncGenerator[dict, None]:
        """Deterministic create path — skips the LLM entirely.

        Runs generate_config → validate_config → create_space directly using
        the edited plan from selections.  This eliminates 3 LLM round trips
        (~60-90s) for what are purely programmatic operations.
        """
        from backend.services.create_agent_tools import handle_tool_call

        edited_plan = selections["edited_plan"]
        display_name = self._derive_display_name(selections, None, session)

        yield {"event": "step", "data": {
            "step": "create",
            "label": "Creating Agent",
            "index": STEP_ORDER.index("config_create") if "config_create" in STEP_ORDER else len(STEP_ORDER) - 1,
            "total": len(STEP_ORDER),
        }}

        # Build config args from edited plan, then backfill gaps from session
        config_args: dict = {}
        for key in ("tables", "sample_questions", "text_instructions", "example_sqls",
                     "join_specs", "measures", "filters", "expressions", "benchmarks"):
            val = edited_plan.get(key)
            if val:
                config_args[key] = val
        # text_instructions: frontend sends as single string, backend expects list
        ti = config_args.get("text_instructions")
        if isinstance(ti, str):
            config_args["text_instructions"] = [ti] if ti.strip() else []
        # Backfill tables + any missing sections from session history
        self._backfill_generate_config_args(session, config_args)

        try:
            loop = asyncio.get_event_loop()

            # Step 1: generate_config
            yield {"event": "tool_call", "data": {"tool": "generate_config", "args": {"tables": f"({len(config_args.get('tables', []))} tables)"}}}
            config_result = await loop.run_in_executor(
                None, run_in_context(handle_tool_call, "generate_config", config_args, session.space_config)
            )
            yield {"event": "tool_result", "data": {"tool": "generate_config", "result": config_result}}

            if "error" in config_result:
                yield {"event": "error", "data": {"message": f"Config generation failed: {config_result['error']}"}}
                yield {"event": "done", "data": {"needs_continuation": False}}
                return

            config = config_result.get("config")
            session.space_config = config

            if session.space_id:
                # Space already exists → update it (include display metadata). Description is
                # only written on explicit user intent — never a derived fallback, which would
                # overwrite create-time / human-authored wording.
                update_args: dict = {"space_id": session.space_id}
                description = self._explicit_description(selections, None, session)
                if display_name and display_name != "New Genie Agent":
                    update_args["display_name"] = display_name
                if description:
                    update_args["description"] = description
                yield {"event": "tool_call", "data": {"tool": "update_space", "args": update_args}}
                u_result = await loop.run_in_executor(
                    None, run_in_context(handle_tool_call, "update_space", update_args, config)
                )
                yield {"event": "tool_result", "data": {"tool": "update_space", "result": u_result}}
                if u_result.get("success"):
                    yield {"event": "updated", "data": {"space_id": u_result["space_id"], "url": u_result["url"]}}
                    yield {"event": "message", "data": {"content": f"Agent **{display_name}** updated successfully!", "ui_elements": None}}
                else:
                    yield {"event": "error", "data": {"message": f"Agent update failed: {u_result.get('error', 'unknown')}"}}
            else:
                # Step 2: validate_config
                yield {"event": "tool_call", "data": {"tool": "validate_config", "args": {}}}
                validate_result = await loop.run_in_executor(
                    None, run_in_context(handle_tool_call, "validate_config", {}, config)
                )
                yield {"event": "tool_result", "data": {"tool": "validate_config", "result": validate_result}}

                if validate_result.get("errors"):
                    yield {"event": "error", "data": {"message": f"Config validation failed: {validate_result['errors']}"}}
                    yield {"event": "done", "data": {"needs_continuation": False}}
                    return

                # Step 3: create_space (with LLM repair on failure)
                description = self._derive_description(selections, None, session, config)
                async for event in self._create_space_with_repair(session, config, display_name, description, vc_capture):
                    yield event

                if session.space_id:
                    yield {"event": "message", "data": {
                        "content": f"Agent **{display_name}** created successfully!",
                        "ui_elements": None,
                    }}

        except Exception as e:
            logger.exception("Fast create failed")
            yield {"event": "error", "data": {"message": str(e)}}

        yield {"event": "done", "data": {"needs_continuation": False}}

    _MAX_LLM_RETRIES = llm.MAX_LLM_RETRIES
    _RETRY_BACKOFF_BASE = llm.RETRY_BACKOFF_BASE  # seconds

    def _stream_llm(
        self,
        messages: list[dict],
        tools: list[dict] | None = None,
        model: str | None = None,
        space_id: str | None = None,
    ) -> Generator[dict, None, None]:
        """Stream LLM response chunks (sync) through the shared client, tagged ``create-agent``; every tool when
        ``tools`` is None."""
        yield from llm.stream_chat(
            messages,
            tools=tools if tools is not None else TOOL_DEFINITIONS,
            model=model or get_llm_model(),
            component=self.component,
            space_id=space_id,
            get_client=lambda: get_workspace_client(),
            get_sp_client=lambda: get_service_principal_client(),
            max_retries=self._MAX_LLM_RETRIES,
            backoff_base=self._RETRY_BACKOFF_BASE,
        )

    async def _async_stream_llm(
        self,
        messages: list[dict],
        tools: list[dict] | None = None,
        model: str | None = None,
        space_id: str | None = None,
    ) -> AsyncGenerator[dict, None]:
        """The sync stream bridged to async under one captured context."""
        async for chunk in llm.aiter_sync(self._stream_llm(messages, tools=tools, model=model, space_id=space_id)):
            yield chunk

    @staticmethod
    def _run_generate_plan(session: AgentSession, tool_args: dict) -> dict:
        """Run parallel plan generation using plan_builder.

        Extracts tables_context and inspection_summaries from session history,
        then calls plan_builder.generate_plan() which makes 4 parallel LLM calls.
        Wraps the result through _present_plan for frontend rendering.
        """
        tables_context = []
        inspection_summaries: dict = {}

        for msg in session.history:
            if msg["role"] != "tool":
                continue
            try:
                result = json.loads(msg.get("content", "{}"))
                if not isinstance(result, dict):
                    continue

                # describe_table results → tables_context
                table_id = result.get("table")
                if table_id and "columns" in result:
                    existing_ids = {t.get("table") or t.get("table_name") for t in tables_context}
                    if table_id not in existing_ids:
                        tables_context.append(result)

                # assess_data_quality results — returns {"tables": {...}, "summary": {"tables_assessed": N, ...}}
                summary_val = result.get("summary")
                if isinstance(summary_val, dict) and "tables_assessed" in summary_val:
                    inspection_summaries["quality"] = result

                # profile_table_usage results — tables is a dict keyed by table id
                # (discover_tables also has "tables" but as a list — guard with isinstance)
                tables_val = result.get("tables")
                if isinstance(tables_val, dict) and any(
                    "recent_queries" in v for v in tables_val.values() if isinstance(v, dict)
                ):
                    inspection_summaries["usage"] = result

                # profile_columns results — accumulate across tables
                if "profiles" in result and result.get("table"):
                    if "profiles" not in inspection_summaries:
                        inspection_summaries["profiles"] = {}
                    inspection_summaries["profiles"][result["table"]] = result["profiles"]

            except (json.JSONDecodeError, KeyError, TypeError, AttributeError):
                continue

        user_requirements = tool_args.get("user_requirements", "")

        # If the LLM specified which tables to include (e.g., after user removed some),
        # filter tables_context to only those tables.
        requested_tables = tool_args.get("tables")
        if requested_tables and isinstance(requested_tables, list):
            requested_ids = set()
            for t in requested_tables:
                if isinstance(t, str):
                    requested_ids.add(t)
                elif isinstance(t, dict):
                    requested_ids.add(t.get("identifier", ""))
            if requested_ids:
                tables_context = [
                    t for t in tables_context
                    if (t.get("table") or t.get("table_name") or "") in requested_ids
                ]
                logger.info("Filtered tables_context to %d tables (requested: %s)", len(tables_context), requested_ids)

        if not tables_context:
            return {
                "error": "No table inspection data found in session. Run describe_table first.",
                "hint": "Call describe_table on each table before calling generate_plan.",
            }

        logger.info(
            "Running parallel plan generation: %d tables, %d inspection sections, requirements=%d chars",
            len(tables_context), len(inspection_summaries), len(user_requirements),
        )

        raw_plan = plan_builder.generate_plan(
            tables_context,
            inspection_summaries,
            user_requirements,
            model=session.llm_model,
        )

        if "error" in raw_plan and "tables" not in raw_plan:
            return raw_plan

        warnings = raw_plan.pop("_generation_warnings", None)

        _PLAN_KEYS = {
            "tables", "sample_questions", "text_instructions", "example_sqls",
            "measures", "filters", "expressions", "join_specs", "benchmarks",
            "metric_views",
        }
        plan_args = {k: v for k, v in raw_plan.items() if k in _PLAN_KEYS}

        total_items = sum(len(v) for v in plan_args.values() if isinstance(v, list))
        if total_items == 0:
            logger.error("generate_plan produced an empty plan. raw_plan keys: %s, warnings: %s", list(raw_plan.keys()), warnings)
            return {
                "error": "Plan generation produced empty results. This usually means the parallel LLM calls failed.",
                "details": warnings or "No warnings captured — check server logs.",
                "hint": "Try again, or use present_plan with manually constructed data.",
            }

        result = _present_plan(**plan_args)
        if raw_plan.get("suggested_display_name"):
            result["suggested_display_name"] = raw_plan["suggested_display_name"]
        if raw_plan.get("suggested_description"):
            result["suggested_description"] = raw_plan["suggested_description"]
        if warnings:
            result["_generation_warnings"] = warnings
        return result

    @staticmethod
    def _backfill_generate_config_args(session: AgentSession, tool_args: dict) -> list[str]:
        """Backfill missing generate_config arguments from session history.

        Scans for describe_table results (tables + columns) and the most
        recent present_plan result (tables, sample_questions, text_instructions,
        example_sqls, join_specs, measures, filters, expressions, benchmarks, metric_views).

        Mutates tool_args in-place and returns the list of keys that were injected.
        """
        injected: list[str] = []

        # --- Extract tables and metric_views from session history ---
        tables_by_id: dict[str, dict] = {}
        mvs_by_id: dict[str, dict] = {}
        for msg in session.history:
            if msg["role"] != "tool":
                continue
            try:
                result = json.loads(msg.get("content", "{}"))
                if not isinstance(result, dict):
                    continue
                # describe_table results → tables or metric_views
                table_id = result.get("table")
                if table_id and "columns" in result:
                    cols = []
                    for col in result["columns"]:
                        entry: dict = {"column_name": col["name"]}
                        if col.get("description"):
                            entry["description"] = col["description"]
                        cols.append(entry)
                    ttype = str(result.get("table_type", "")).upper()
                    if "METRIC_VIEW" in ttype:
                        # Metric views go into mvs_by_id with column_configs
                        # (only enable_format_assistance, NOT enable_entity_matching)
                        mv_cols = [{"column_name": c["column_name"], "enable_format_assistance": True} for c in cols]
                        mvs_by_id[table_id] = {
                            "identifier": table_id,
                            "description": result.get("comment") or "",
                            "column_configs": mv_cols,
                        }
                    else:
                        tables_by_id[table_id] = {
                            "identifier": table_id,
                            "description": result.get("comment") or "",
                            "column_configs": cols,
                        }
                # discover_tables results → metric_views (dedup by identifier)
                mvs = result.get("metric_views")
                if isinstance(mvs, list) and mvs:
                    for mv in mvs:
                        full_name = mv.get("full_name") or mv.get("identifier")
                        if full_name and full_name not in mvs_by_id:
                            mvs_by_id[full_name] = {
                                "identifier": full_name,
                                "description": mv.get("description", ""),
                            }
            except (json.JSONDecodeError, KeyError, TypeError):
                continue
        # Strip string-only tables so plan sections (with LLM-generated descriptions) can fill them in
        tables_val = tool_args.get("tables")
        if tables_val and all(isinstance(t, str) for t in tables_val):
            del tool_args["tables"]

        # --- Extract user's edited plan from selections (preferred source) ---
        edited_plan: dict | None = None
        last_user_msg = next(
            (m for m in reversed(session.history) if m["role"] == "user"), None
        )
        if last_user_msg:
            sel = CreateGenieAgent._extract_selections(last_user_msg.get("content", ""))
            if sel and "edited_plan" in sel:
                edited_plan = sel["edited_plan"]

        # --- Extract plan data from the most recent present_plan result ---
        plan_sections: dict | None = None
        for msg in reversed(session.history):
            if msg["role"] != "tool":
                continue
            try:
                result = json.loads(msg.get("content", "{}"))
                if isinstance(result, dict) and "sections" in result:
                    plan_sections = result["sections"]
                    break
            except (json.JSONDecodeError, KeyError, TypeError):
                continue

        # Merge: edited_plan overrides plan_sections where present
        merged: dict = {}
        if plan_sections:
            merged.update(plan_sections)
        if edited_plan:
            # text_instructions comes as a single string from frontend; convert to list
            if "text_instructions" in edited_plan:
                ti = edited_plan["text_instructions"]
                if isinstance(ti, str):
                    edited_plan["text_instructions"] = [ti] if ti.strip() else []
            merged.update({k: v for k, v in edited_plan.items() if v})

        if merged:
            mapping = {
                "tables": "tables",
                "sample_questions": "sample_questions",
                "text_instructions": "text_instructions",
                "example_sqls": "example_sqls",
                "join_specs": "join_specs",
                "measures": "measures",
                "filters": "filters",
                "expressions": "expressions",
                "benchmarks": "benchmarks",
                "metric_views": "metric_views",
            }
            source = "edited_plan" if edited_plan else "plan_sections"
            for plan_key, arg_key in mapping.items():
                if arg_key not in tool_args:
                    val = merged.get(plan_key)
                    if val:
                        tool_args[arg_key] = val
                        count = len(val) if isinstance(val, list) else 1
                        injected.append(f"{arg_key}({count}|{source})")

        # Fall back to raw describe_table data for anything plan sections didn't provide
        if "tables" not in tool_args and tables_by_id:
            tool_args["tables"] = list(tables_by_id.values())
            injected.append(f"tables({len(tables_by_id)}|describe_table)")
        if "metric_views" not in tool_args and mvs_by_id:
            tool_args["metric_views"] = list(mvs_by_id.values())
            injected.append(f"metric_views({len(mvs_by_id)}|describe_table)")

        return injected

    @staticmethod
    def _recover_config_from_history(session: AgentSession) -> dict | None:
        """Scan session history for the most recent generate_config or update_config result
        that contains a 'config' key, and return it.

        This covers the case where session.space_config was lost (e.g. server
        restart, session restore) but the config is still in the tool results.
        """
        for msg in reversed(session.history):
            if msg["role"] != "tool":
                continue
            try:
                result = json.loads(msg.get("content", "{}"))
                if isinstance(result, dict) and "config" in result and isinstance(result["config"], dict):
                    cfg = result["config"]
                    if "tables" in cfg or "instructions" in cfg:
                        return cfg
            except (json.JSONDecodeError, KeyError, TypeError):
                continue
        return None

    def _extract_ui_hints(self, session: AgentSession) -> list[dict] | None:
        """Extract UI hint metadata from tool results in the current turn.

        Called right after session.add_message("assistant", content), so the
        latest entry in history is the current assistant response. We skip it
        and scan backward through tool results + tool-call-only assistant
        messages. We stop at the previous turn's real text response.

        Mergeable multi-select elements (catalogs, schemas, tables) accumulate
        across multiple tool calls and emit one combined UI element each.
        """
        ui_elements = []
        seen_ids: set[str] = set()
        merged_catalogs: list[dict] = []
        merged_schemas: list[dict] = []
        merged_tables: list[dict] = []
        skipped_current = False

        for msg in reversed(session.history):
            if msg["role"] == "assistant" and not skipped_current:
                skipped_current = True
                continue

            if msg["role"] == "tool":
                try:
                    result = json.loads(msg["content"])
                    if isinstance(result, dict) and "ui_hint" in result:
                        hint = dict(result["ui_hint"])

                        if hint.get("type") == "multi_select" and "catalogs" in result:
                            for c in result["catalogs"]:
                                merged_catalogs.append({
                                    "value": c["name"],
                                    "label": c["name"],
                                    "description": c.get("comment", ""),
                                })
                            continue

                        if hint.get("type") == "multi_select" and "schemas" in result:
                            for s in result["schemas"]:
                                cat = s.get("catalog_name", "")
                                full = f"{cat}.{s['name']}" if cat else s["name"]
                                merged_schemas.append({
                                    "value": full,
                                    "label": full,
                                    "description": s.get("comment", ""),
                                })
                            continue

                        if hint.get("type") == "multi_select" and "tables" in result:
                            for t in result["tables"]:
                                full = t.get("full_name", t.get("name", ""))
                                merged_tables.append({
                                    "value": full,
                                    "label": full,
                                    "description": t.get("comment", ""),
                                })
                            continue

                        hint_id = hint.get("id", "")
                        if hint_id in seen_ids:
                            continue
                        seen_ids.add(hint_id)

                        if hint.get("type") == "single_select" and "warehouses" in result:
                            hint["options"] = [
                                {"value": w["id"], "label": f"{w['name']} ({w['type']})", "description": w.get("state", "")}
                                for w in result["warehouses"]
                            ]
                        elif hint.get("type") == "config_preview" and session.space_config:
                            hint["config"] = session.space_config

                        if hint.get("options") or hint.get("config"):
                            ui_elements.append(hint)
                except (json.JSONDecodeError, KeyError):
                    pass
            elif msg["role"] == "assistant":
                has_text = bool(msg.get("content") and msg["content"].strip())
                if has_text:
                    break

        def _dedupe_and_sort(options: list[dict]) -> list[dict]:
            seen: set[str] = set()
            deduped: list[dict] = []
            for opt in reversed(options):
                if opt["value"] not in seen:
                    seen.add(opt["value"])
                    deduped.append(opt)
            deduped.reverse()
            deduped.sort(key=lambda o: o["value"])
            return deduped

        if merged_catalogs:
            ui_elements.append({
                "type": "multi_select",
                "id": "catalog_selection",
                "label": "Select catalogs",
                "options": _dedupe_and_sort(merged_catalogs),
            })
        if merged_schemas:
            ui_elements.append({
                "type": "multi_select",
                "id": "schema_selection",
                "label": "Select schemas",
                "options": _dedupe_and_sort(merged_schemas),
            })
        if merged_tables:
            ui_elements.append({
                "type": "multi_select",
                "id": "table_selection",
                "label": "Select tables to include",
                "options": _dedupe_and_sort(merged_tables),
            })

        ui_elements.reverse()
        return ui_elements if ui_elements else None


_agent: CreateGenieAgent | None = None


def get_create_agent() -> CreateGenieAgent:
    global _agent
    if _agent is None:
        _agent = CreateGenieAgent()
    return _agent
