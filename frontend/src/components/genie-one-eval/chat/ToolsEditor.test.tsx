// @vitest-environment jsdom
/** 2026-12-22: a question's expected tools are always on its card, each removable; a skill says it isn't graded yet. */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, expect, it, vi } from "vitest"
import type { DraftTool } from "@/types"
import { ToolsRow } from "./ToolsEditor"
import { SKILL_UNGRADED_TEXT, TOOLS_FROM_ANSWER_TEXT, TOOLS_NONE_EXPECTED_TEXT } from "./chat-copy"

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

const all = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid="${id}"]`)]
const one = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const TOOLS: DraftTool[] = [{ name: "sales_mcp", kind: "mcp", display_name: "Sales MCP" }, { name: "lookup", kind: "tool" }]

it("with no tools it says None expected, never nothing", async () => {
  await act(async () => root.render(<ToolsRow tools={[]} onRemove={() => {}} />))
  expect(one("g1e-chat-draft-tools-row")).not.toBeNull()
  expect(one("g1e-chat-draft-tools-none")?.textContent).toBe(TOOLS_NONE_EXPECTED_TEXT)
})

it("each tool is a chip with its kind, and Remove saves the rest", async () => {
  const onRemove = vi.fn()
  await act(async () => root.render(<ToolsRow tools={TOOLS} onRemove={onRemove} />))
  const chips = all("g1e-chat-draft-tool-chip")
  expect(chips.map((c) => c.textContent)).toEqual(["MCP serverSales MCP", "Toollookup"])
  expect(chips.map((c) => c.dataset.kind)).toEqual(["mcp", "tool"])
  await act(async () => all("g1e-chat-draft-tool-remove")[0].click())
  expect(onRemove).toHaveBeenCalledWith([{ name: "lookup", kind: "tool" }])
})

it("without an editor there's no Remove; busy disables it", async () => {
  await act(async () => root.render(<ToolsRow tools={TOOLS} />))
  expect(all("g1e-chat-draft-tool-remove")).toHaveLength(0)
  await act(async () => root.render(<ToolsRow tools={TOOLS} onRemove={() => {}} busy />))
  expect(all("g1e-chat-draft-tool-remove").every((b) => (b as HTMLButtonElement).disabled)).toBe(true)
})

it("tools saved from a kept answer say so; a skill says it isn't graded yet", async () => {
  await act(async () => root.render(<ToolsRow tools={[{ name: "pricing", kind: "skill" }]} fromAnswer onRemove={() => {}} />))
  expect(one("g1e-chat-draft-tools-from-answer")?.textContent).toBe(TOOLS_FROM_ANSWER_TEXT)
  expect(one("g1e-chat-draft-skill-ungraded")?.textContent).toBe(SKILL_UNGRADED_TEXT)
  await act(async () => root.render(<ToolsRow tools={[]} fromAnswer />))
  expect(one("g1e-chat-draft-tools-from-answer")).toBeNull()
  expect(one("g1e-chat-draft-skill-ungraded")).toBeNull()
})
