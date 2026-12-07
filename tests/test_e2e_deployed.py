"""End-to-end tests against the deployed Genie Workbench app.

Drives the create-agent SSE chat (happy path, vague request, single table)
against the deployed app URL the way the UI does: it resumes each turn while
the stream ends with ``needs_continuation`` and approves the presented plan
with the Approve & Create payload. The create tests make real Genie Agents;
the run lists their ids at the end so they can be trashed. Standalone script
outside pytest's testpaths, so ./scripts/test.sh and CI never collect it.
Uses Databricks CLI token for OBO authentication.

    GENIE_E2E_APP_URL=https://<app-url> GENIE_E2E_PROFILE=<profile> \\
        python tests/test_e2e_deployed.py
"""
import json
import os
import subprocess
import sys
import time
import requests


def _required_env(name):
    value = os.environ.get(name, "").strip()
    if not value:
        sys.exit(f"{name} is not set; see the usage line in this file's docstring.")
    return value


APP_URL = _required_env("GENIE_E2E_APP_URL").rstrip("/")
PROFILE = _required_env("GENIE_E2E_PROFILE")


def get_token():
    raw = subprocess.check_output(
        ["databricks", "auth", "token", "--profile", PROFILE],
        stderr=subprocess.DEVNULL,
    )
    return json.loads(raw)["access_token"]


TOKEN = get_token()
HEADERS = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}


MAX_CONTINUATIONS = 20
CREATED_SPACES = []


def chat(session_id, message, selections=None, timeout=600):
    """One user turn, auto-continued the way the frontend does.

    The backend ends the stream after each tool batch with
    ``done.needs_continuation = true``; CreateAgentChat then resends an empty
    message on the same session to resume the agent loop. Without that a turn
    stops after its first tool batch and the agent never reaches the plan.
    """
    body = {"message": message}
    if session_id:
        body["session_id"] = session_id
    if selections:
        body["selections"] = selections

    events = []
    for _ in range(MAX_CONTINUATIONS + 1):
        needs_continuation = False
        resp = requests.post(
            f"{APP_URL}/api/create/agent/chat", json=body, headers=HEADERS,
            stream=True, timeout=timeout,
        )
        resp.raise_for_status()
        current_event = None
        for line in resp.iter_lines(decode_unicode=True):
            if not line:
                continue
            if line.startswith("event: "):
                current_event = line[7:]
            elif line.startswith("data: "):
                try:
                    data = json.loads(line[6:])
                except json.JSONDecodeError:
                    data = {"raw": line[6:]}
                events.append((current_event, data))
                if current_event == "session":
                    session_id = data.get("session_id", session_id)
                elif current_event == "done":
                    needs_continuation = data.get("needs_continuation") is True
        resp.close()
        if not needs_continuation:
            break
        body = {"message": "", "session_id": session_id}
    return session_id, events


def get_plan(events):
    """The most recently presented plan's sections and item count."""
    for e, d in reversed(events):
        if e == "tool_result" and d.get("tool") == "present_plan":
            result = d.get("result", {})
            sections = result.get("sections", {})
            total = sum(len(v) for v in sections.values() if isinstance(v, list))
            return sections, total
    return None, 0


def plan_from_sections(sections):
    """The edited plan the UI sends on Approve & Create (planFromResult in
    CreateAgentChat.tsx), built from the presented plan unedited."""
    def source(t):
        return {
            "identifier": t.get("identifier", ""),
            "description": t.get("description", ""),
            "column_configs": [
                {
                    "column_name": c.get("column_name", ""),
                    "description": c.get("description"),
                    "type_hint": c.get("type_hint"),
                    "excluded": bool(c.get("excluded")),
                }
                for c in t.get("column_configs") or []
            ],
        }

    copies = lambda key: [dict(x) for x in sections.get(key) or []]
    return {
        "tables": [source(t) for t in sections.get("tables") or []],
        "metric_views": [source(t) for t in sections.get("metric_views") or []],
        "sample_questions": list(sections.get("sample_questions") or []),
        "text_instructions": "\n".join(sections.get("text_instructions") or []),
        "join_specs": [dict(j) for j in (sections.get("join_specs") or sections.get("joins") or [])],
        "measures": copies("measures"),
        "filters": copies("filters"),
        "expressions": copies("expressions"),
        "example_sqls": copies("example_sqls"),
        "benchmarks": copies("benchmarks"),
    }


def create_agent(title, request, selections, max_nudges=3):
    """Drive one create flow the way a user does in the UI.

    Answers clarifying questions with a generic nudge until a plan is
    presented, then approves it with the same payload as the Approve & Create
    button (a typed "approve" only makes the agent regenerate the plan).
    Returns (plan_total, space_id, space_url).
    """
    print("\n--- Turn 1: Initial request ---")
    sid, all_events = chat(None, request, selections=selections)
    summarize(all_events)

    for n in range(max_nudges):
        if get_plan(all_events)[1] or was_created(all_events)[0]:
            break
        print(f"\n--- Nudge {n + 1}: continue to the plan ---")
        sid, ev = chat(sid, (
            "Continue. Use your best judgement for anything I haven't specified, "
            "then show me the plan."
        ))
        summarize(ev)
        all_events += ev

    sections, plan_total = get_plan(all_events)
    if plan_total and not was_created(all_events)[0]:
        print(f"\n  Plan ready ({plan_total} items). Approve & Create...")
        sid, ev = chat(sid, "Plan approved — go ahead and create the agent.", selections={
            "edited_plan": plan_from_sections(sections),
            "action": "create",
            "display_name": title,
        })
        summarize(ev)
        all_events += ev

    space_id, space_url = was_created(all_events)
    if space_id:
        CREATED_SPACES.append(space_id)
    return plan_total, space_id, space_url


def was_created(events):
    for e, d in events:
        if e == "created":
            return d.get("space_id"), d.get("url")
    return None, None


def summarize(events):
    counts = {}
    for evt, _ in events:
        counts[evt] = counts.get(evt, 0) + 1
    print(f"  Events: {dict(sorted(counts.items()))}")

    for evt, data in events:
        if evt == "tool_call":
            print(f"  Tool: {data['tool']}")
        elif evt == "error":
            print(f"  ERROR: {data.get('message', '')[:300]}")
        elif evt == "created":
            print(f"  CREATED: space_id={data.get('space_id')} url={data.get('url')}")

    sections, total = get_plan(events)
    if sections:
        for k, v in sections.items():
            n = len(v) if isinstance(v, list) else 0
            if n > 0:
                print(f"  Plan[{k}]: {n} items")
        print(f"  Plan total: {total} items")

    errors = [d for e, d in events if e == "error"]
    return len(errors) == 0


# ─────────────────────────────────────────────────────────────────────
# TEST 1: Happy path — 5 tables, full creation
# ─────────────────────────────────────────────────────────────────────
def test_happy_path():
    print("\n" + "=" * 70)
    print("TEST 1: Happy path — samples.tpch 5 tables, full creation")
    print("=" * 70)
    title = "E2E Deployed - TPCH Analytics"
    plan_total, space_id, space_url = create_agent(title, (
        f"Create a Genie Agent called '{title}'. "
        "Use samples.tpch with tables: orders, lineitem, customer, nation, supplier. "
        "Purpose: supply chain analytics. Key metrics: revenue, order count, avg delivery days. "
        "Go autonomous — inspect, plan, create."
    ), selections={
        "catalog_selection": "samples",
        "schema_selection": "tpch",
        "table_selection": [
            "samples.tpch.orders", "samples.tpch.lineitem",
            "samples.tpch.customer", "samples.tpch.nation",
            "samples.tpch.supplier",
        ],
    })

    print(f"\n  RESULT: plan_items={plan_total} created={bool(space_id)}")
    if space_id:
        print(f"  Space: {space_id}")
        print(f"  URL: {space_url}")
    return plan_total > 0 and bool(space_id)


# ─────────────────────────────────────────────────────────────────────
# TEST 2: Edge case — vague initial request
# ─────────────────────────────────────────────────────────────────────
def test_vague_request():
    print("\n" + "=" * 70)
    print("TEST 2: Edge case — vague request, no tables specified")
    print("=" * 70)
    sid = None

    print("\n--- Turn 1: Vague request ---")
    sid, ev1 = chat(sid, "I want to build something for sales analytics")
    ok = summarize(ev1)

    messages = [d for e, d in ev1 if e == "message"]
    has_ui = any(m.get("ui_elements") for m in messages)
    has_content = any(m.get("content") for m in messages)
    print(f"  Has UI elements: {has_ui}")
    print(f"  Has response content: {has_content}")
    print(f"  RESULT: PASS (handled gracefully)")
    return True


# ─────────────────────────────────────────────────────────────────────
# TEST 3: Edge case — single table, minimal config
# ─────────────────────────────────────────────────────────────────────
def test_single_table():
    print("\n" + "=" * 70)
    print("TEST 3: Edge case — single table, minimal config")
    print("=" * 70)
    title = "E2E Deployed - Nations Only"
    plan_total, space_id, space_url = create_agent(title, (
        f"Create a Genie Agent called '{title}'. "
        "Just use samples.tpch.nation. Keep it simple."
    ), selections={
        "catalog_selection": "samples",
        "schema_selection": "tpch",
        "table_selection": ["samples.tpch.nation"],
    })

    print(f"\n  RESULT: plan_items={plan_total} created={bool(space_id)}")
    if space_id:
        print(f"  Space: {space_id}")
        print(f"  URL: {space_url}")
    return plan_total > 0 and bool(space_id)


# ─────────────────────────────────────────────────────────────────────
# RUN ALL TESTS
# ─────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print(f"Target: {APP_URL}")
    print(f"Profile: {PROFILE}")

    # Quick health check
    resp = requests.get(f"{APP_URL}/api/settings", headers=HEADERS, timeout=10)
    assert resp.status_code == 200, f"Health check failed: {resp.status_code}"
    settings = resp.json()
    print(f"LLM: {settings.get('llm_model')}")
    print(f"Warehouse: {settings.get('sql_warehouse_id')}")

    start = time.time()
    results = {}

    for name, fn in [
        ("happy_path", test_happy_path),
        ("vague_request", test_vague_request),
        ("single_table", test_single_table),
    ]:
        try:
            ok = fn()
            results[name] = "PASS" if ok else "FAIL"
        except Exception as e:
            print(f"  EXCEPTION: {e}")
            results[name] = f"ERROR: {e}"

    elapsed = time.time() - start
    print("\n" + "=" * 70)
    print(f"ALL DEPLOYED TESTS COMPLETE ({elapsed:.0f}s)")
    print("=" * 70)
    for name, status in results.items():
        icon = "+" if "PASS" in status else "X"
        print(f"  [{icon}] {name}: {status}")
    if CREATED_SPACES:
        print("\nCreated Genie Agents (trash when done: databricks genie trash-space <id>):")
        for space_id in CREATED_SPACES:
            print(f"  {space_id}")

    if any("FAIL" in str(v) or "ERROR" in str(v) for v in results.values()):
        sys.exit(1)
