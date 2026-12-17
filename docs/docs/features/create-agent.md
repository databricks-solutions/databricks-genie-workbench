---
sidebar_position: 1
description: "Multi-turn, tool-calling LLM agent that builds Genie Agents from requirements."
---

# Create Agent

The Create Agent is a multi-turn, tool-calling LLM agent that walks users from business requirements to a fully configured and deployed Genie Agent. It handles data discovery, profiling, plan generation, config assembly, validation, and agent creation — all through a conversational interface.

Its LLM calls go through Unity AI Gateway by default, as the signed-in user, tagged `create-agent` (and `plan-builder` for plan generation). See [LLM calls](/docs/getting-started/architecture-overview#llm-calls).

## How It Works

The agent follows a structured progression through eight steps. Each step focuses on gathering specific information before moving to the next:

```mermaid
flowchart LR
    req["Requirements"] --> disc["Discovery"]
    disc --> feas["Feasibility"]
    feas --> insp["Inspection"]
    insp --> prof["Profiling"]
    prof --> plan["Plan"]
    plan --> cfg["Config Create"]
    cfg --> post["Post-Creation"]
```

### Step Descriptions

| Step | Label | What Happens |
|------|-------|-------------|
| `requirements` | Understanding requirements | Agent gathers business context, use case, terminology, and target audience |
| `discovery` | Discovering data sources | Agent searches for tables by keywords from the requirements, or browses Unity Catalog directly when the user knows the path |
| `feasibility` | Assessing feasibility | LLM-only assessment of whether the discovered data can answer the stated requirements |
| `inspection` | Inspecting tables | Agent examines table structure and data quality |
| `profiling` | Profiling the data | Agent profiles columns against the business questions from the requirements step |
| `plan` | Building plan | Agent generates a structured plan with tables, questions, example SQLs, benchmarks |
| `config_create` | Generating configuration | Agent builds the `serialized_space` config, validates it, and creates the Genie Agent |
| `post_creation` | Finalizing agent | Agent provides a summary, the agent URL, and suggests next steps (e.g., run IQ Scan) |

The canonical order is `STEP_ORDER` in `backend/prompts_create/__init__.py`; the display labels are `STEP_LABELS` in `backend/services/create_agent.py`.

Step detection is automatic — the agent infers the current step from conversation history using `detect_step()` in `backend/prompts_create/`.

## Tool Inventory

The agent has access to 19 tools organized into six categories:

### UC Discovery

| Tool | Purpose |
|------|---------|
| `search_tables` | Keyword search across Unity Catalog to find candidate tables from the stated requirements |
| `discover_catalogs` | List Unity Catalog catalogs accessible to the user |
| `discover_schemas` | List schemas within a catalog |
| `discover_tables` | List tables within a catalog.schema |
| `describe_table` | Get full table metadata (columns, types, comments) |

### Profiling & Quality

| Tool | Purpose |
|------|---------|
| `profile_columns` | Statistical profiling: distinct counts, nulls, min/max, sample values |
| `assess_data_quality` | Data quality assessment: completeness, consistency, anomalies |
| `profile_table_usage` | Usage patterns: query frequency, access patterns |
| `assess_readiness` | Judge whether the selected data can answer the requirements (feasibility step) |

### SQL

| Tool | Purpose |
|------|---------|
| `test_sql` | Execute a SQL query on the warehouse (throttled to 8 concurrent) |
| `discover_warehouses` | List available SQL warehouses |

### Schema & Config

| Tool | Purpose |
|------|---------|
| `get_config_schema` | Return the Genie Agent JSON schema reference |
| `generate_config` | Build a `serialized_space` config from the plan |
| `validate_config` | Validate a config against the Genie API schema (errors + warnings) |
| `update_config` | Modify an existing agent's config |

### Plan

| Tool | Purpose |
|------|---------|
| `generate_plan` | Generate a structured plan (delegates to parallel plan builder) |
| `present_plan` | Present the plan to the user for review/editing |

### Deploy

| Tool | Purpose |
|------|---------|
| `create_space` | Create a new Genie Agent via the Databricks API |
| `update_space` | Update an existing Genie Agent |

## Parallel Plan Generation

When the agent calls `generate_plan`, the request is routed to `backend/services/plan_builder.py`, which splits the work into five parallel sections:

| Section | Content Generated |
|---------|-------------------|
| `tables` | Table selection, descriptions, column configs |
| `questions` | Sample questions, text instructions, plus a suggested display name and space description |
| `example_sqls` | Example question-SQL pairs with usage guidance |
| `benchmarks` | Benchmark question-answer pairs for accuracy measurement |
| `analytics` | Join specs, measures, filters, expressions |

These sections are generated concurrently using a `ThreadPoolExecutor` with 3 workers. After all sections complete, `_assemble()` merges the results and `_validate_plan_sqls()` runs SQL validation with 8 concurrent checks to catch syntax errors.

The suggested space description refreshes when the plan is regenerated. If you
edit the description, your edit is preserved across later plans and used whether
you approve creation in chat or with the Create button.

## Fast Path

When the user reviews the plan in the UI and clicks "Create" (sending `action: "create"` with `edited_plan`), the agent uses `_fast_create` to skip additional LLM rounds. It directly:

1. Calls `generate_config` to build the `serialized_space` from the plan
2. Calls `validate_config` to check for errors
3. Calls `create_space` (or `update_space` if modifying an existing agent)

This avoids unnecessary LLM inference and completes in seconds.

## Auto-Chain

After certain tool calls, the agent automatically chains to the next logical step without requiring another LLM turn:

- After `generate_config` → automatically calls `validate_config`
- After `validate_config` (if clean) → automatically calls `create_space` or `update_space`

This reduces latency and keeps the flow smooth.

If the creation API rejects the configuration, the agent attempts one automatic
repair and retries with the repaired configuration, preserving the display name
and description.

## Streaming Protocol

The create agent uses SSE (Server-Sent Events) to stream progress to the frontend. Each event is a JSON object with a `type` field:

| Event Type | Purpose |
|------------|---------|
| `session` | Session ID for reconnection |
| `step` | Current step label and thinking status |
| `thinking` | Agent is processing (shows thinking indicator) |
| `tool_call` | Agent is calling a tool (name + arguments) |
| `tool_result` | Tool execution result |
| `message_delta` | Incremental text from the LLM (streamed token-by-token) |
| `message` | Complete message from the agent |
| `created` | Genie Agent was created (includes space ID and URL) |
| `updated` | Existing agent was updated |
| `heartbeat` | Keep-alive ping (every 15s to prevent proxy timeout) |
| `error` | Something went wrong |
| `done` | Stream complete (may include `needs_continuation: true`) |

Databricks Model Serving can return assistant content either as a plain string
or as structured content blocks. Claude 5 models use the structured form for
some streamed deltas. The backend normalizes both forms into plain text before
emitting `message_delta`; the frontend treats a non-string text event as a
protocol error rather than coercing it into visible `[Object Object]` text.

### Continuation Protocol

Each HTTP request performs exactly **one** LLM inference plus **one** batch of tool calls, then closes. This keeps each response under the Databricks Apps reverse proxy timeout (~120s).

When the LLM requests tools, the `done` event carries `needs_continuation: true`. The frontend immediately opens a new SSE stream with an empty message to start the next round. This creates a seamless multi-turn experience while respecting HTTP timeout limits.

## Session Persistence

Agent sessions are persisted across page refreshes:

- **L1 (in-memory)**: Fast access for active sessions
- **L2 (Lakebase)**: Durable storage; sessions survive app restarts

The shared agent runtime's session store (`backend/services/agent_runtime/session.py`; Create's sessions are kind `create`, through `create_agent_session.py`) manages the two-tier cache. Sessions store the full message history and current step, enabling reconnection via `GET /api/create/agent/sessions/{session_id}`. A session belongs to the user who started it: anyone else gets 404 when reading, continuing or deleting it.

## Source Files

- `backend/services/create_agent.py` — agent orchestration and streaming
- `backend/services/create_agent_tools.py` — all 19 tool definitions
- `backend/services/plan_builder.py` — parallel plan generation
- `backend/services/create_agent_session.py` — session persistence
- `backend/routers/create.py` — HTTP endpoints
- `backend/prompts_create/` — prompt templates for each step

## Related Documentation

- [IQ Scanner](/docs/features/iq-scanner) — run after creating an agent to assess quality
- [Architecture Overview](/docs/getting-started/architecture-overview) — how the create agent fits in the app
