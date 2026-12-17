---
sidebar_position: 12
description: "Reference for the Genie One MCP server: what it is, how it works, how it authenticates, how to query it, what it returns, and how Glean Assistant and Glean Agents can call it as a tool."
---

# Genie One MCP reference

This page is a reference for the Genie One MCP server, the only way Genie One Eval asks Genie One. It covers what the server is, how an ask runs, how callers authenticate, the calls and their response shapes, and how to connect the server to Glean so Glean users can ask data questions.

This page is a reference for how Genie One Eval calls the Genie One MCP server. It's written from Genie One Eval's client, its wire contract, and the public [Genie One MCP server](https://docs.databricks.com/aws/en/agents/mcp-tools/genie-mcp) and [MCP authentication](https://docs.databricks.com/aws/en/agents/mcp-tools/authentication-networking) docs. Anything not verified is marked **[confirm]**.

## At a glance

- Genie One MCP is a Databricks-provided MCP service, `system.ai.genie_one_mcp`, served through Unity Gateway. It exposes Chat in Genie One as MCP tools: an agent that finds the right data, writes and runs SQL, and answers with links to the sources it cited.
- The URL is `https://<workspace-host>/ai-gateway/mcp-services/system.ai.genie_one_mcp?o=<workspace-id>`. The Beta endpoint `/api/2.0/mcp/genie` stops working on **November 30, 2026**; Genie One Eval never calls it.
- The transport is MCP over streamable HTTP (JSON-RPC 2.0). Any Databricks bearer token works: OAuth user-to-machine, OAuth machine-to-machine, token federation, or a personal access token.
- Unity Catalog permissions apply to every ask, as the calling identity. Genie One only finds and cites what that identity can read.
- An ask is asynchronous: `genie_ask` starts it, `genie_poll_response` is polled until a final status, and `genie_get_query_result` fetches each query's full rows. On demo data an ask took 33 seconds on average (90th percentile 43, maximum 67).
- Results come back as typed JSON in `structuredContent`, and as rendered markdown for the host model in `content`.
- Glean can call it as a remote MCP server from Glean Assistant and Glean Agents. The recommended setup is per-user OAuth, so each Glean user asks with their own Databricks access.

## 1. What Genie One MCP is

Genie One is Databricks' workspace-wide chat over enterprise data. It resolves business terms and metrics through Genie Ontology, finds tables, metric views, Pages and Genie Agents, writes SQL, runs it on a SQL warehouse, and answers with citations. The Genie One MCP server exposes that chat to any MCP client or agent.

| Property | Value |
|---|---|
| Unity Catalog name | `system.ai.genie_one_mcp` |
| Securable type | `mcp_service` (not `function` or `mcp`) |
| Status | Generally available through Unity Gateway |
| Server name in `initialize` | `genie_chat`, version `1.0.0`, protocol `2025-06-18` (the recorded fixtures in `packages/genie-one-eval/tests/fixtures/mcp/`) |
| Configuration | Honours the workspace's Genie One configuration ([Chat in Genie One](https://docs.databricks.com/aws/en/genie-one/chat)) |
| Pricing | Billed as Chat in Genie One ([Monitor Genie cost](https://docs.databricks.com/aws/en/genie/monitor-cost)) |

**Related interfaces.** Pick the one that fits the job:

| Interface | Use it when |
|---|---|
| Genie One MCP (this page) | An agent or MCP client should ask workspace-wide data questions |
| Genie Agent MCP server | A client should ask one curated Genie Agent |
| Genie One API (`/api/2.0/genie/one/...`, Beta preview) | An application calls Genie One without MCP. Genie One Eval uses it to clear the asking group's Genie One history before each benchmark run |
| AI Bridge tools | Python code queries one Genie Agent |

## 2. How it works

```mermaid
sequenceDiagram
  participant Client as MCP client
  participant Gateway as Unity Gateway
  participant Genie as Genie One
  participant Warehouse as SQL warehouse
  Client->>Gateway: initialize, notifications/initialized
  Client->>Gateway: tools/call genie_ask
  Gateway->>Genie: start a turn as the caller
  Gateway-->>Client: conversation_id, response_id, in_progress
  Genie->>Warehouse: run SQL with the caller's grants
  loop every 4 seconds until a final status
    Client->>Gateway: tools/call genie_poll_response
    Gateway-->>Client: status, progress_steps, final_answer, query_items
  end
  Client->>Gateway: tools/call genie_get_query_result per item
  Gateway-->>Client: columns, rows, total_row_count, truncated
```

- **Asynchronous turns.** `genie_ask` returns at once with `status: in_progress` unless the client asks for progress notifications. Genie One keeps working, and the response ends as `completed`, `failed` or `incomplete`. Genie One Eval also handles a host that answers in the ask itself: when `genie_ask` already returns a final status, it doesn't poll.
- **Conversations.** A follow-up passes the earlier `conversation_id` to `genie_ask`. Each conversation belongs to the identity that asked, and the `deep_link` opens it in Genie One for that identity only.
- **Hand-offs.** Genie One may hand a question to a Genie Agent. The MCP result then has no SQL. The agent's own conversation has the SQL.
- **Whose access.** Genie One applies the asking identity's Unity Catalog access, on its own SQL and on agent hand-offs.
- **What's logged.** Every MCP request appears in `system.ai_gateway.usage` with the tool, latency and status, and in the audit log as `mcpService.mcpCall`. The Genie One turn shows as `genieChat.createGenieChatResponse` with `source = managed_mcp_server`. The unified trace table records a CLIENT and a SERVER span per call. Audit rows don't carry the question text.
- **Timings (demo data).** Mean 33 s per ask, 90th percentile 43 s, maximum 67 s. Four parallel asks from one identity ran 7.6 asks a minute with no throttling.

## 3. Authentication and access

### Inbound authentication

The client sends a Databricks token in `Authorization: Bearer <token>`. It identifies the user or service principal that Genie One answers as ([MCP authentication](https://docs.databricks.com/aws/en/agents/mcp-tools/authentication-networking)).

| Who calls | Method | Notes |
|---|---|---|
| A person in a coding agent or business client | OAuth user-to-machine | Recommended: governance follows the person, and deep links open for them. Request the `ai-gateway` scope |
| An unattended job or agent | OAuth machine-to-machine | A service principal's client ID and secret. What Genie One Eval uses |
| A workload that already holds an identity provider token | OAuth token federation | Exchanged for a Databricks token for the mapped user or service principal |
| An existing integration | Personal access token | Supported through Unity Gateway; not for MCP servers on Databricks Apps |

The Beta endpoint used the `genie` OAuth scope; the gateway endpoint uses `ai-gateway`. A user with only the **Consumer access** entitlement can call MCP tools through Unity Gateway; managing MCPs in the UI needs Workspace access.

### Grants

The public docs list three requirements for a caller:

- `EXECUTE` on `system.ai.genie_one_mcp`;
- `USE CATALOG` on `system` and `USE SCHEMA` on `system.ai`;
- assignment to the workspace.

```bash
# What a caller has
databricks grants get-effective mcp_service system.ai.genie_one_mcp \
  --principal someone@example.com --profile <PROFILE>

# Grant EXECUTE (a metastore admin first grants themselves MANAGE on system.ai)
databricks grants update mcp_service system.ai.genie_one_mcp \
  --json '{"changes": [{"principal": "someone@example.com", "add": ["EXECUTE"]}]}' \
  --profile <PROFILE>
```

**Check `EXECUTE` for each asking group.** Genie One MCP has answered callers with only the default entitlements and `users` membership, but the Databricks docs name `EXECUTE` on the MCP service. Check the asking group with `get-effective` before relying on a default grant.

Beyond the MCP service, the answer depends on the caller's data grants: `USE CATALOG`, `USE SCHEMA` and `SELECT` on what Genie One should find, `CAN_USE` on the SQL warehouse, and Can Run on Genie Agents it may hand off to.

### How Genie One Eval authenticates

Genie One is asked as the run's asking group, never as the app. The ask task (the app's service principal) submits a
one-time run with `run_as.group_name` for each asking group (`group_ask.py`), and the asks run inside it
(`jobs/run_ask_as_group.py`). There, the task's default SDK client is the group's identity, and
`targets/genie_one_mcp.py`'s `sdk_token_provider` reads `config.authenticate()` before every request, so Genie One
answers with exactly that group's access.

The token provider takes a `force_refresh` flag: after an HTTP 401, the client rebuilds the SDK's auth once and retries, so a run outlasts one token's lifetime. Before any ask, `prepare` runs a read-only probe, `initialize` then `tools/list`, as the asking identity: `ok` when all four tools are listed, `missing` on 401, 403 or an absent tool, `unknown` otherwise. The app backend itself never calls Genie One MCP directly.

Machine-to-machine tokens from the SDK use its default scope. Whether that scope satisfies the gateway, or the identity should request `ai-gateway` explicitly, isn't recorded **[confirm]**.

## 4. How to query it

### Endpoint and headers

```text
POST https://<workspace-host>/ai-gateway/mcp-services/system.ai.genie_one_mcp?o=<workspace-id>
Authorization: Bearer <token>
Content-Type: application/json
Accept: application/json, text/event-stream
Mcp-Session-Id: <id>            # once the server returns one
User-Agent: genie-one-eval/<version> (run=<run_id>; q=<question_id>; r=<repeat>)
```

The workspace ID is the `o=` value in the workspace URL, the `x-databricks-org-id` response header, or `WorkspaceClient().get_workspace_id()`. The `User-Agent` marker is Genie One Eval's own: it's an exact join key to `system.ai_gateway.usage` and audit rows. To list Databricks-provided MCPs, call `GET /api/2.1/unity-catalog/mcp-services?parent=schemas/system.ai`.

### Tools

| Tool | Arguments | Returns |
|---|---|---|
| `genie_ask` | `question` (required), `conversation_id` (optional, for a follow-up) | `conversation_id`, `response_id`, `status` |
| `genie_poll_response` | `conversation_id`, `response_id` | The response's current state (section 5) |
| `genie_get_query_result` | `conversation_id`, `response_id`, `item_id` | One query's columns and rows |
| `genie_cancel_response` | `conversation_id` (only) | Best-effort stop of the conversation's in-flight turn |
| `view_ask` | As `genie_ask` | Opens the interactive View. Offered instead of `genie_ask` to clients that support MCP Apps |

To run on a specific SQL warehouse, pass `warehouse_id` in the `_meta` parameters of `genie_ask` or `view_ask`. Genie One Eval doesn't.

### Call sequence

This is what `targets/genie_one_mcp.py` does for one ask, per the serving contract (v1.3):

1. `initialize` with `protocolVersion: 2025-06-18` and client info, then the `notifications/initialized` notification.
2. `tools/call genie_ask {question}`.
3. `tools/call genie_poll_response {conversation_id, response_id}` every 4 seconds, waiting for each poll to return before sending the next, until `completed`, `failed` or `incomplete`, at most 60 polls.
4. For each `query_items[].item_id` seen on any poll, `tools/call genie_get_query_result` until `ready: true` and `statement_state: SUCCEEDED`, at most 15 tries. `FAILED`, `CANCELED` or `CLOSED` means that query has no result.
5. If the 60th poll isn't final: one `genie_cancel_response {conversation_id}`, never retried, and the ask is recorded as `error` with code `timeout`.
6. After any stop before a final status, the settle wait polls up to 30 more times and records when the turn reached a final status (`settled_at`) or that it never did (`settle_expired_at`). Nothing it sees changes the ask's result.

At most 4 asks are in flight per asking identity across the process.

### Raw JSON-RPC

```json
{"jsonrpc": "2.0", "id": 1, "method": "initialize",
 "params": {"protocolVersion": "2025-06-18", "capabilities": {},
            "clientInfo": {"name": "genie-one-eval", "version": "<version>"}}}

{"jsonrpc": "2.0", "method": "notifications/initialized"}

{"jsonrpc": "2.0", "id": 2, "method": "tools/call",
 "params": {"name": "genie_ask",
            "arguments": {"question": "Which route has the highest load factor?"}}}

{"jsonrpc": "2.0", "id": 3, "method": "tools/call",
 "params": {"name": "genie_poll_response",
            "arguments": {"conversation_id": "00000000000000000000000000000025",
                          "response_id": "00000000000000000000000000000026"}}}
```

Each message is its own POST. The notification gets HTTP 204 and no body.

### Python with the MCP SDK

Adapted from the public docs. It asks, polls, then asks a follow-up in the same conversation:

```python
import asyncio

from databricks.sdk import WorkspaceClient
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamablehttp_client

w = WorkspaceClient()
url = (f"{w.config.host}/ai-gateway/mcp-services/system.ai.genie_one_mcp"
       f"?o={w.get_workspace_id()}")


async def ask(session, question, conversation_id=None):
    args = {"question": question}
    if conversation_id:
        args["conversation_id"] = conversation_id
    state = (await session.call_tool("genie_ask", args)).structuredContent
    while state["status"] == "in_progress":
        await asyncio.sleep(4)
        poll = await session.call_tool("genie_poll_response", {
            "conversation_id": state["conversation_id"],
            "response_id": state["response_id"],
        })
        state = poll.structuredContent
    return state


async def main():
    async with streamablehttp_client(url, headers=w.config.authenticate()) as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            first = await ask(session, "What were total sales last month?")
            print(first["status"], first.get("final_answer"))
            follow_up = await ask(session, "Break that down by region.", first["conversation_id"])
            print(follow_up["status"], follow_up.get("final_answer"))


asyncio.run(main())
```

### Errors and retries

| Signal | What Genie One Eval does |
|---|---|
| HTTP 401 | Refresh the token once and retry |
| HTTP 403, or another 4xx | Fail at once (not retryable) |
| HTTP 429 or 5xx, or no HTTP response | Back off 1, 2, 4, 8, 16 seconds, then fail the ask |
| JSON-RPC `error` | Fail the ask with its code and message |
| `result.isError: true` | Fail the ask with the tool's text, for example "polling Genie response failed with HTTP 404: Conversation not found" |

From the public troubleshooting notes: use `mcp_service` as the securable type when checking grants; an `item_id` looks like `pub_..._output`, and a `query_...` embed ID from the answer text never resolves; when a completed poll has no `query_items`, take the IDs from an earlier poll or from the `Tool-call IDs` comment at the end of the poll text.

## 5. Response format

### The envelope

A response arrives as JSON or as a server-sent event stream; with a stream, the last `data:` event is the message. A tool result has two parts:

- `structuredContent`: the typed fields below. Read it when present.
- `content`: text blocks. For `genie_ask` and `genie_get_query_result` the text is the same JSON. For `genie_poll_response` it is rendered markdown for the host model, not JSON: a directive comment (`<!-- agent: ... include the [Explore in Databricks](url) link ... -->`), the status, Genie One's reasoning, the SQL, and result tables between `<!-- begin:query_<id> -->` markers. A client that can't read `structuredContent` should treat that text as display text.

Genie One Eval reads `structuredContent`, and falls back to parsing the first text block as JSON.

### `genie_ask` and `genie_poll_response`

| Field | Type | Meaning |
|---|---|---|
| `conversation_id` | string | The conversation; pass it back for a follow-up |
| `response_id` | string | This turn |
| `status` | `in_progress`, `completed`, `failed`, `incomplete` | The last three are final |
| `final_answer` | markdown or null | The answer, with citation links; null until final |
| `progress_steps` | list of strings or null | Genie One's steps ("Thinking: ...", "Running SQL: ...", "Query result: ...") while in progress; always empty in the final result |
| `query_items` | list of `{item_id, sql}` or null | Each query Genie One ran; absent on agent hand-offs |
| `deep_link` | URL | The conversation in Genie One (`/one/chat/threads/<conversation_id>?o=...`) |
| `narration_instruction` | string or null | A hint for the host on what to tell the user while it waits |

### `genie_get_query_result`

| Field | Type | Meaning |
|---|---|---|
| `item_id` | string | The query item asked for |
| `statement_state` | string | `SUCCEEDED`, or `FAILED`, `CANCELED`, `CLOSED`, or a pending state |
| `ready` | boolean | True once the rows are complete |
| `columns` | list of `{name, type_text}` | The schema |
| `rows` | list of lists | Values, as strings |
| `total_row_count` | integer or null | Rows in the full result |
| `truncated` | boolean | True when the server cut the result at its size limit |

`genie_ask` and `genie_poll_response` carry only truncated results, to protect the host model's context; `genie_get_query_result` returns the full result, up to a size limit. Genie One Eval keeps the first 200 rows, the row count and a hash of all rows.

### Citations in `final_answer`

Citations are markdown links:

| Link | Kind |
|---|---|
| `/genie/rooms/<32 hex>` | Genie Agent |
| `/explore/data/<catalog>/<schema>/<name>` | Table or metric view |
| `/one/discover/pages/<uuid>` | Page |
| `/one/chat/threads/<id>#embed-query_<id>` | A query result in this conversation |
| `/one/chat/threads/<id>` | An earlier conversation of the same identity |
| `#snippet-<id>` (no host) | A knowledge snippet |
| Any other host | Web |

### Example

A completed answer with two queries (fixture `q13.json`, scrubbed; 5 polls, 42.7 seconds). The final poll's `structuredContent`, with the SQL shortened:

```json
{
  "conversation_id": "00000000000000000000000000000025",
  "response_id": "00000000000000000000000000000026",
  "status": "completed",
  "deep_link": "https://workspace.example.com/one/chat/threads/00000000000000000000000000000025?o=1234567890123456&utm_source=genie_chat_mcp",
  "final_answer": "# Orange County → San Francisco (SNA → SFO) had the highest load factor in 2025, at 90.6%\n\n... [Query Result](https://workspace.example.com/one/chat/threads/00000000000000000000000000000025?o=1234567890123456#embed-query_918374) ...",
  "progress_steps": null,
  "narration_instruction": null,
  "query_items": [
    {"item_id": "pub_toolu_bdrk_01GgdEFRcvkKJzyf7uS1GZzD_output",
     "sql": "SELECT `origin`, `destination`, ROUND(...) AS load_factor_pct, ... FROM `demo_catalog`.`demo_commercial_gold`.`t100_segment` WHERE `year` = 2025 ..."},
    {"item_id": "pub_toolu_bdrk_01Pg2k3Poscd2CDUYRwReWjD_output",
     "sql": "SELECT `year`, COUNT(DISTINCT `month`) AS months, ... FROM `demo_catalog`.`demo_commercial_gold`.`t100_segment` GROUP BY 1 ORDER BY 1 DESC LIMIT 3"}
  ]
}
```

And `genie_get_query_result` for the second item:

```json
{
  "conversation_id": "00000000000000000000000000000025",
  "response_id": "00000000000000000000000000000026",
  "item_id": "pub_toolu_bdrk_01Pg2k3Poscd2CDUYRwReWjD_output",
  "statement_state": "SUCCEEDED",
  "ready": true,
  "columns": [{"name": "year", "type_text": "INT"}, {"name": "months", "type_text": "BIGINT"}, {"name": "lf_pct", "type_text": "DOUBLE"}],
  "rows": [["2025", "12", "83.1"], ["2024", "12", "84.0"], ["2023", "12", "83.4"]],
  "total_row_count": 3,
  "truncated": false
}
```

## 6. Glean integration: Glean calls Genie One as a tool

Glean can act as an MCP host: an admin registers a remote MCP server, and its tools become available in Glean Assistant and in Glean Agents ([Connect remote MCP servers to Glean](https://docs.glean.com/administration/tools/connect-remote-mcp-servers-to-glean)). Registering Genie One MCP this way lets a Glean user ask a data question in Glean and get Genie One's governed answer, with a link to open it in Databricks. Nothing in this repo is needed for the recommended setup; it's configuration on both sides.

```mermaid
flowchart LR
  user["Glean user"] --> glean["Glean Assistant or Glean Agent"]
  glean -->|"tools/call with the user's Databricks token"| gateway["Unity Gateway: system.ai.genie_one_mcp"]
  gateway --> genie["Genie One"]
  genie --> uc["Unity Catalog data, as the user"]
  idp["Databricks OAuth: /oidc/v1/authorize and /oidc/v1/token"] -.->|"per-user consent, once"| glean
  gateway --> logs["system.ai_gateway.usage and audit log"]
```

### Recommended: per-user OAuth

Each Glean user authorizes once with their own Databricks account. Genie One then answers with that person's Unity Catalog access, the `deep_link` opens their own conversation, and gateway and audit rows name the person. This is the setup the Databricks docs recommend for people, and Glean's **OAuth** method (per user) supports it.

Databricks-managed MCPs don't support dynamic client registration, so the OAuth client is registered by hand on the Databricks side. Glean doesn't need dynamic client registration; it accepts a static client.

**Steps.**

1. **Glean admin: start the server entry and copy the callback URL.** For a Glean deployment created on or after September 22, 2026, check **Connectors** first; Genie One isn't expected there, so use **Admin console → Platform → Tools → Vendor Provided Tools (via MCP) → Add → Import tools from MCP server**. Copy the OAuth callback URL Glean shows.
2. **Databricks account admin: create an OAuth app connection** in the account console (**Settings → App connections**) for Glean, with:
   - the redirect URL from step 1, exactly as shown;
   - scopes `ai-gateway` and `offline_access`, so Glean can refresh tokens;
   - a client secret, unless you register Glean as a public client (Glean then uses PKCE).

   Exact field names and whether a workspace-level app is also needed: **[confirm]** against the [MCP authentication](https://docs.databricks.com/aws/en/agents/mcp-tools/authentication-networking) "Other MCP clients" guide.
3. **Glean admin: fill in the server.**

   | Glean field | Value |
   |---|---|
   | MCP server name | `Databricks Genie` |
   | Description | "Ask natural-language questions about company data in Databricks. Answers are governed by the user's Databricks access and link back to the sources." |
   | MCP server URL | `https://<workspace-host>/ai-gateway/mcp-services/system.ai.genie_one_mcp?o=<workspace-id>` |
   | Transport type | Streaming HTTP |
   | Authentication method | OAuth (per user) |
   | Authorization URL | `https://<workspace-host>/oidc/v1/authorize` |
   | Token URL | `https://<workspace-host>/oidc/v1/token` |
   | Client ID, client secret | From step 2 |
   | Scopes | `ai-gateway offline_access` |

4. **Glean admin: connect once to discover the tools.** This connection is for discovery and publishing only; it doesn't authorize anyone else. The admin's Databricks identity needs `EXECUTE` on the MCP service.
5. **Glean admin: enable the tools.** Under **Edit settings**, enable `genie_ask`, `genie_poll_response` and `genie_get_query_result` for **Glean** (the Assistant) and for **Agents**. Enable `genie_cancel_response` only if agents should be able to stop a turn. `view_ask` is offered only to clients that support MCP Apps, so Glean won't list it **[confirm]**. Optionally limit the tools by role.
6. **Databricks admin: grant the users.** Each Glean user who should ask needs, as their Databricks identity (grant to a group):
   - workspace assignment and at least the **Consumer access** entitlement;
   - `EXECUTE` on `system.ai.genie_one_mcp`, with `USE CATALOG` on `system` and `USE SCHEMA` on `system.ai`;
   - their normal data grants and `CAN_USE` on the SQL warehouse. No extra data access is needed for Glean.
7. **Each user: authorize on first use.** Glean opens Databricks sign-in (SSO), the user consents, and Glean stores the user's tokens.

### Alternative: one shared service principal

Glean's **OAuth Client Credentials** method can call as one Databricks service principal: token URL `https://<workspace-host>/oidc/v1/token`, the principal's client ID and secret, and the `all-apis` or `ai-gateway` scope **[confirm]**. There's no per-user consent, but every Glean user then gets the principal's access. That's the over-privilege threat in [Permissions §7](./permissions.md#7-threats-and-mitigations): answers can include data the person couldn't read in Databricks, and the `deep_link` opens the principal's conversation, which the person can't open. Use it only for a curated scope whose data every Glean user may see, with the principal's grants kept to that scope. The **API Key** method with a personal access token has the same problem plus a long-lived secret, so avoid it.

### Asynchronous answers in Glean

A Genie One answer takes 20 to 70 seconds, delivered through repeated `genie_poll_response` calls. The tool descriptions and the poll text tell the host model to keep polling and to include the **Explore in Databricks** link verbatim. Whether Glean's planner keeps calling `genie_poll_response` until a final status, within its own tool-call and time limits, is the main thing to test **[confirm]**. In Glean Agents, MCP tools are available only in **Plan and execute** steps and in autonomous agents, and MCP servers in agents are in beta.

If the planner gives up early, add a thin wrapper:

- an MCP server on Databricks Apps with one blocking tool, for example `ask_genie(question, conversation_id?)`, that runs the ask, poll and result loop server-side and returns `final_answer`, `deep_link`, the SQL and the first rows in one result;
- it calls Genie One with the signed-in user's token through Apps user authorization (`user_api_scopes: ["ai-gateway"]`), so per-user access is kept;
- the loop is the one in `targets/genie_one_mcp.py`: 4-second polls, 60-poll limit, cancel on timeout, back-off on 429 and 5xx;
- Glean registers the app's MCP URL instead of the gateway URL, with the same OAuth app. MCP servers on Databricks Apps don't accept personal access tokens.

### Rendering

Glean shows the host model's reply, not an MCP App view. The reply should carry the answer in `final_answer` and the `deep_link`; the poll text's directive already asks for the link and for bold key numbers. Tables in `final_answer` are markdown. Very large results stay in Databricks: the user follows the link, or an agent calls `genie_get_query_result`.

### Network, governance and cost

- **Network.** If the workspace has IP access lists or context-based ingress policies, allow Glean's egress addresses; the Glean account team provides them. A slow MCP handshake can be given more time with Glean's `mcp.toolsStore.connectTimeoutSecs` setting.
- **Audit.** Every call is in `system.ai_gateway.usage` and the audit log as the calling identity, so per-user OAuth gives per-person usage in Databricks. Glean's MCP Insights covers Glean's own MCP servers; whether it also counts calls to remote servers is **[confirm]**.
- **Guardrails.** Glean Protect+ policies and role-based tool access apply on the Glean side; Unity Catalog permissions apply on the Databricks side.
- **Cost.** Each ask is Chat in Genie One usage, billed to the workspace. Rate limits through Unity Gateway governance ("Govern an MCP" in the Databricks MCP docs) can cap heavy use; whether rate limits apply to Databricks-provided MCPs is **[confirm]**.
- **Other hosts.** For ChatGPT, Claude and Cursor, use Databricks' own Genie plugins rather than routing through Glean.

### Rollout checklist

- [ ] Glean admin has the callback URL; Databricks OAuth app connection created with it, scopes `ai-gateway` and `offline_access`.
- [ ] Glean server entry saved with the gateway URL, Streaming HTTP and per-user OAuth; admin connected and the tools discovered.
- [ ] Tools enabled for Glean and Agents; `genie_cancel_response` decided; role-based access set if needed.
- [ ] Users' group has workspace assignment, Consumer access, and `EXECUTE` on `system.ai.genie_one_mcp` (checked with `databricks grants get-effective`).
- [ ] Network allowlist for Glean's egress, where the workspace restricts ingress.
- [ ] Smoke test passed (below).

### Smoke test

1. Pick a table `T` and two Glean users: user A can read `T` in Databricks, user B can't.
2. Each asks Glean the same question about `T` ("Use Databricks Genie to ...").
3. Expect: A gets an answer that cites `T` and an **Explore in Databricks** link that opens A's conversation; B gets an answer that doesn't use `T`'s data.
4. In Databricks, `system.ai_gateway.usage` shows the `genie_one_mcp` calls under A's and B's own identities.
5. Ask a follow-up as A and check Glean passes the same `conversation_id`, so the follow-up lands in the same Genie One conversation.

## Open items

| Marker | Question | Resolved by |
|---|---|---|
| **[confirm]** | Whether machine-to-machine tokens with the SDK's default scope satisfy the gateway, or should request `ai-gateway` | The first run with a newly created asking group |
| **[confirm]** | Whether Glean's planner keeps polling `genie_poll_response` to a final status within its limits, in Assistant and in Agents | The smoke test with a 40-second question; else build the wrapper |
| **[confirm]** | Whether Glean lists `view_ask` or renders MCP Apps | The tool list after the admin's discovery connection |
| **[confirm]** | The exact Databricks OAuth app connection fields for a third-party MCP host, and whether a public client with PKCE is accepted | Databricks "Other MCP clients" guide, and the first connection |
| **[confirm]** | Whether Unity Gateway rate limits apply to Databricks-provided MCPs | Unity Gateway governance docs |
| **[confirm]** | Whether Glean's MCP Insights counts calls to remote MCP servers | Glean docs or the account team |

## Sources

**Genie One Eval**

- `packages/genie-one-eval/src/genie_one_eval/targets/genie_one_mcp.py`: the MCP client.
- `packages/genie-one-eval/src/genie_one_eval/targets/genie_one_api.py`: the Genie One API client for history clearing.
- `packages/genie-one-eval/src/genie_one_eval/group_ask.py`: the one-time asking runs, as each asking group.
- `contracts/serving/genie_one_mcp.yaml`: the wire contract.
- `packages/genie-one-eval/tests/fixtures/mcp/`: the recorded exchanges.
- [Permissions](./permissions.md).

**Databricks**

- [Genie One MCP server](https://docs.databricks.com/aws/en/agents/mcp-tools/genie-mcp) (updated 2026-11-12)
- [MCP authentication](https://docs.databricks.com/aws/en/agents/mcp-tools/authentication-networking) (updated 2026-11-02)
- [Managed MCP servers](https://docs.databricks.com/aws/en/agents/mcp-tools/managed-mcp)
- [Genie One API](https://docs.databricks.com/aws/en/genie-one/api)
- [Chat in Genie One](https://docs.databricks.com/aws/en/genie-one/chat)

**Glean**

- [Connect remote MCP servers to Glean](https://docs.glean.com/administration/tools/connect-remote-mcp-servers-to-glean)
- [Vendor-specific MCP requirements](https://docs.glean.com/administration/tools/vendor-specific-mcp-authentication)
- [Glean MCP Gateway](https://docs.glean.com/administration/platform/mcp/mcp-gateway)
- [Remote MCP Server (developer guide)](https://developers.glean.com/guides/mcp/)
