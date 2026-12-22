// @vitest-environment jsdom
/** 2026-12-22: a live answer's Used: line, from its trace's tool calls (GET /ask/{ref}): the calls, none, or not
 * confirmed yet with Check again. */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, expect, it, vi } from "vitest"
import type { LiveAnswerTool, LiveAnswerView } from "@/types"
import { ToolsUsed } from "./LiveAnswerCard"
import { LIVE_TOOLS_NONE_TEXT, LIVE_TOOLS_PENDING_TEXT } from "./chat-copy"

vi.mock("@/hooks/useWorkspaceHost", () => ({ useWorkspaceHost: () => null }))

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const REF = "run-1:q1:1"
const line = () => host.querySelector<HTMLElement>('[data-testid="g1e-live-tools"]')
const view = (tool_calls: LiveAnswerTool[] | null, ref = REF): LiveAnswerView => ({
  ref, run_id: "run-1", question_id: "q1", question: null, status: "completed", answer: "x", citations: [], tool_calls,
  error: null, conversation_id: null,
} as LiveAnswerView)
const flush = () => act(async () => { await new Promise((r) => setTimeout(r, 0)) })

it("names each call once: an MCP server's with its tool, a plain tool's alone", async () => {
  const read = vi.fn(async () => view([{ service: "sales_mcp", tool: "lookup" }, { service: "sales_mcp", tool: "lookup" },
    { service: null, tool: "execute_sql" }]))
  await act(async () => root.render(<ToolsUsed observationRef={REF} read={read} />))
  await flush()
  expect(read).toHaveBeenCalledWith(REF)
  expect(line()?.dataset.state).toBe("used")
  expect([...host.querySelectorAll('[data-testid="g1e-live-tool"]')].map((e) => e.textContent))
    .toEqual(["MCP server sales_mcp (tool lookup)", "Tool execute_sql"])
})

it("an answer that used none says so", async () => {
  await act(async () => root.render(<ToolsUsed observationRef={REF} read={async () => view([])} />))
  await flush()
  expect(line()?.dataset.state).toBe("none")
  expect(line()?.textContent).toBe(LIVE_TOOLS_NONE_TEXT)
})

it("unconfirmed calls (or a failed read) say so, and Check again reads them again", async () => {
  const read = vi.fn().mockRejectedValueOnce(new Error("down")).mockResolvedValueOnce(view([{ service: null, tool: "lookup" }]))
  await act(async () => root.render(<ToolsUsed observationRef={REF} read={read} />))
  await flush()
  expect(line()?.dataset.state).toBe("pending")
  expect(line()?.textContent).toContain(LIVE_TOOLS_PENDING_TEXT)
  await act(async () => host.querySelector<HTMLButtonElement>('[data-testid="g1e-live-tools-recheck"]')!.click())
  await flush()
  expect(read).toHaveBeenCalledTimes(2)
  expect(line()?.dataset.state).toBe("used")
})

it("a read-back answer's own calls show without another read; with no read and none known, nothing shows", async () => {
  const read = vi.fn()
  await act(async () => root.render(<ToolsUsed observationRef={REF} read={read} initial={[]} />))
  expect(read).not.toHaveBeenCalled()
  expect(line()?.dataset.state).toBe("none")
  await act(async () => root.render(<ToolsUsed key="b" observationRef={REF} />))
  expect(line()).toBeNull()
})

it("a read answering for another answer is never shown as this one's", async () => {
  await act(async () => root.render(<ToolsUsed observationRef={REF} read={async () => view([{ service: null, tool: "x" }], "other:q9:1")} />))
  await flush()
  expect(line()?.dataset.state).toBe("pending")
})
