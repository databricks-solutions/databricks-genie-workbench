// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import * as scopeTabs from "./scope-tabs"
import { SCOPE_PAGE_TABS } from "./scope-tabs"
import { ScopeTabs } from "./ScopeTabs"
import type { ScopePageTab } from "./scope-tabs"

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

const tab = (t: ScopePageTab) => host.querySelector<HTMLButtonElement>(`[data-testid="g1e-scope-tab-${t}"]`)!

async function render(onSelect = vi.fn()) {
  await act(async () => root.render(<ScopeTabs active="benchmark" onSelect={onSelect} />))
  return onSelect
}

describe("wi_ux2_13 the scope's tab row (AC-WI-UX2-13.1)", () => {
  it("wi_ux2_13 lists Overview, Runs, Benchmark, Fixes, Map and Settings, the current one selected", async () => {
    await render()
    const tabs = [...host.querySelectorAll('[role="tab"]')]
    expect(tabs.map((t) => t.querySelector("[data-tab-label]")?.textContent)).toEqual(["Overview", "Runs", "Benchmark", "Fixes", "Map", "Settings"])
    expect(host.querySelector('[role="tablist"]')?.getAttribute("aria-label")).toBe("Scope views")
    expect(tab("benchmark").getAttribute("aria-selected")).toBe("true")
    expect(tabs.filter((t) => t.getAttribute("aria-selected") === "true")).toHaveLength(1)
  })

  it("W2-1 every tab is open: none disabled, none with a note, and none names a slice (the human's walk 2)", async () => {
    await render()
    for (const t of SCOPE_PAGE_TABS) {
      expect(tab(t).disabled).toBe(false)
      expect(tab(t).hasAttribute("aria-describedby")).toBe(false)
      expect(tab(t).textContent).toBe(tab(t).querySelector("[data-tab-label]")?.textContent)
    }
    expect(host.textContent).not.toMatch(/slice|comes later/i)
  })

  it("W2-1 nothing holds a tab back any more: scope-tabs has no later list", () => {
    expect(Object.keys(scopeTabs)).not.toContain("SCOPE_TAB_LATER")
  })

  it("W2-1 Fixes, Map and Settings each select", async () => {
    const onSelect = await render()
    for (const t of ["fixes", "map", "settings"] as const) await act(async () => tab(t).click())
    expect(onSelect.mock.calls).toEqual([["fixes"], ["map"], ["settings"]])
  })

  it("W2-1 arrow keys, Home and End move between the tabs and select (WAI-ARIA tabs)", async () => {
    const onSelect = await render()
    const key = async (k: string) => act(async () => { tab("benchmark").dispatchEvent(new KeyboardEvent("keydown", { key: k, bubbles: true })) })
    for (const k of ["ArrowRight", "ArrowLeft", "Home", "End"]) await key(k)
    expect(onSelect.mock.calls).toEqual([["fixes"], ["runs"], ["overview"], ["settings"]])
  })

  it("wi_ux2_27 Overview and Runs are open, with no slice note, and each selects (AC-WI-UX2-27.3, 27.4)", async () => {
    const onSelect = await render()
    for (const t of ["overview", "runs"] as const) {
      expect(tab(t).disabled).toBe(false)
      expect(tab(t).textContent).toBe(t === "overview" ? "Overview" : "Runs")
    }
    expect(host.textContent).not.toContain("Comes with slice 2")
    await act(async () => tab("overview").click())
    await act(async () => tab("runs").click())
    expect(onSelect.mock.calls).toEqual([["overview"], ["runs"]])
  })

  it("wi_ux2_13 the open tab is the one tab stop", async () => {
    await render()
    expect(SCOPE_PAGE_TABS.filter((t) => tab(t).tabIndex === 0)).toEqual(["benchmark"])
  })
})
