// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"

import type { RunTarget } from "@/types"
import { RunTargetNote } from "./RunTargetNote"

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

const SWITCHED: RunTarget = {
  initial: "mcp",
  switched_to: "api",
  at: { question_id: "q3", repeat: 2 },
  reason: "guardrail_refused",
  words: "Asked through the Genie One API after the MCP route's policy refused (2 asks)",
}

describe("RunTargetNote (FD-17)", () => {
  it("shows the engine's words for a run that switched to the API", async () => {
    await act(async () => root.render(<RunTargetNote target={SWITCHED} />))
    const note = host.querySelector('[data-testid="g1e-run-target"]')
    expect(note?.textContent).toContain("Asked through the Genie One API after the MCP route's policy refused (2 asks)")
    expect(note?.getAttribute("data-switched-to")).toBe("api")
  })

  it("shows nothing for a run that stayed on MCP, or has no recorded target", async () => {
    const plain: RunTarget = { initial: "mcp", switched_to: null, at: null, reason: null, words: null }
    await act(async () => root.render(<RunTargetNote target={plain} />))
    expect(host.querySelector('[data-testid="g1e-run-target"]')).toBeNull()
    await act(async () => root.render(<RunTargetNote target={null} />))
    expect(host.querySelector('[data-testid="g1e-run-target"]')).toBeNull()
  })
})
