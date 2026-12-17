// @vitest-environment jsdom
/**
 * How It Works: one page with two tabs, Agents (the six-stage guide) and Genie One Eval (the v2 guide, reused as is).
 * The Genie One Eval tab shows only when the page is told Genie One Eval is visible; otherwise the page is today's.
 */
import { act, useState } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { HowItWorks } from "./HowItWorks"
import type { HowItWorksTab } from "@/lib/navigation"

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

const q = <T extends HTMLElement = HTMLElement>(testId: string) => host.querySelector(`[data-testid="${testId}"]`) as T | null
const tab = (name: HowItWorksTab) => host.querySelector(`[role="tab"][data-tab="${name}"]`) as HTMLButtonElement | null
const tablist = () => host.querySelector('[role="tablist"]') as HTMLElement | null
const panel = (name: HowItWorksTab) => host.querySelector(`[role="tabpanel"][data-tab="${name}"]`) as HTMLElement | null
const key = (el: Element | null, k: string) => act(async () => {
  el!.dispatchEvent(new KeyboardEvent("keydown", { key: k, bubbles: true }))
})
/** The Genie One Eval guide is a lazy module: its first load settles after the render. */
async function settle() {
  for (let i = 0; i < 60; i++) {
    await act(async () => { await new Promise((resolve) => setTimeout(resolve, 5)) })
    if (q("g1e-how-it-works") != null) return
  }
}

/** A host that keeps the tab in state, as the app's route does. */
function Controlled({ visible, initial, onChange }: { visible: boolean; initial: HowItWorksTab; onChange?: (t: HowItWorksTab) => void }) {
  const [current, setCurrent] = useState<HowItWorksTab>(initial)
  return <HowItWorks tab={current} genieOneEvalVisible={visible} onTabChange={(t) => { onChange?.(t); setCurrent(t) }} />
}

describe("How It Works: the hero and the Agents guide", () => {
  it("the hero keeps its title and the Agents guide shows", async () => {
    await act(async () => root.render(<HowItWorks tab="agents" genieOneEvalVisible={false} />))
    expect(host.querySelector("h1")?.textContent).toContain("How")
    expect(host.querySelector("h1")?.textContent).toContain("Genie Workbench")
    expect(host.textContent).toContain("Everything You Need for Genie Agents")
  })

  it("without Genie One Eval visible, there is no tablist and no Genie One Eval tab: the page is today's", async () => {
    await act(async () => root.render(<HowItWorks tab="agents" genieOneEvalVisible={false} />))
    expect(tablist()).toBeNull()
    expect(host.querySelectorAll('[role="tab"]').length).toBe(0)
    expect(host.textContent).not.toContain("Genie One Eval")
  })

  it("without Genie One Eval visible, a Genie One Eval tab in the route still shows the Agents guide, with no tablist", async () => {
    await act(async () => root.render(<HowItWorks tab="genie-one-eval" genieOneEvalVisible={false} />))
    expect(tablist()).toBeNull()
    expect(host.textContent).toContain("Everything You Need for Genie Agents")
    expect(q("g1e-how-it-works")).toBeNull()
  })
})

describe("How It Works: the tablist", () => {
  it("shows two tabs, Agents selected, each wired to its panel", async () => {
    await act(async () => root.render(<Controlled visible initial="agents" />))
    const agents = tab("agents")!
    const g1e = tab("genie-one-eval")!
    expect(tablist()).not.toBeNull()
    expect(agents.textContent).toBe("Agents")
    expect(g1e.textContent).toBe("Genie One Eval")
    expect(agents.getAttribute("aria-selected")).toBe("true")
    expect(g1e.getAttribute("aria-selected")).toBe("false")
    expect(agents.getAttribute("tabindex")).toBe("0")
    expect(g1e.getAttribute("tabindex")).toBe("-1")
    for (const name of ["agents", "genie-one-eval"] as const) {
      const t = tab(name)!
      const p = panel(name)!
      expect(t.getAttribute("aria-controls")).toBe(p.id)
      expect(p.getAttribute("aria-labelledby")).toBe(t.id)
    }
    expect(panel("agents")!.hidden).toBe(false)
    expect(panel("genie-one-eval")!.hidden).toBe(true)
  })

  it("the Agents panel holds the guide; the Genie One Eval panel holds its guide once the tab is chosen", async () => {
    await act(async () => root.render(<Controlled visible initial="agents" />))
    expect(panel("agents")!.textContent).toContain("Everything You Need for Genie Agents")
    expect(q("g1e-how-it-works")).toBeNull()

    await act(async () => tab("genie-one-eval")!.click())
    await settle()
    expect(panel("agents")!.hidden).toBe(true)
    expect(panel("genie-one-eval")!.hidden).toBe(false)
    expect(q("g1e-how-it-works")).not.toBeNull()
    expect(tab("genie-one-eval")!.getAttribute("aria-selected")).toBe("true")
  })

  it("the Genie One Eval guide is the v2 component, reused: its own headline is there", async () => {
    await act(async () => root.render(<HowItWorks tab="genie-one-eval" genieOneEvalVisible />))
    await settle()
    expect(host.querySelector("#g1e-how-title")?.textContent).toBe("How Genie One Eval works")
    expect(q("g1e-how-diagram")).not.toBeNull()
  })

  it("clicking a tab reports its name", async () => {
    const onChange = vi.fn()
    await act(async () => root.render(<Controlled visible initial="agents" onChange={onChange} />))
    await act(async () => tab("genie-one-eval")!.click())
    expect(onChange).toHaveBeenLastCalledWith("genie-one-eval")
  })

  it("the page follows the route's tab, so back and forward move between tabs", async () => {
    await act(async () => root.render(<HowItWorks tab="agents" genieOneEvalVisible onTabChange={() => {}} />))
    expect(tab("agents")!.getAttribute("aria-selected")).toBe("true")
    await act(async () => root.render(<HowItWorks tab="genie-one-eval" genieOneEvalVisible onTabChange={() => {}} />))
    await settle()
    expect(tab("genie-one-eval")!.getAttribute("aria-selected")).toBe("true")
    expect(tab("agents")!.getAttribute("aria-selected")).toBe("false")
  })
})

describe("How It Works: keys on the tablist (the standard tab pattern)", () => {
  it("ArrowRight and ArrowLeft move between the two tabs, wrapping, and focus the tab they reach", async () => {
    const onChange = vi.fn()
    await act(async () => root.render(<Controlled visible initial="agents" onChange={onChange} />))
    await key(tab("agents"), "ArrowRight")
    expect(onChange).toHaveBeenLastCalledWith("genie-one-eval")
    expect(document.activeElement).toBe(tab("genie-one-eval"))
    await key(tab("genie-one-eval"), "ArrowRight")
    expect(onChange).toHaveBeenLastCalledWith("agents")
    await key(tab("agents"), "ArrowLeft")
    expect(onChange).toHaveBeenLastCalledWith("genie-one-eval")
  })

  it("Home and End go to the first and last tab", async () => {
    const onChange = vi.fn()
    await act(async () => root.render(<Controlled visible initial="genie-one-eval" onChange={onChange} />))
    await key(tab("genie-one-eval"), "Home")
    expect(onChange).toHaveBeenLastCalledWith("agents")
    await key(tab("agents"), "End")
    expect(onChange).toHaveBeenLastCalledWith("genie-one-eval")
  })

  it("the arrow keys on the tablist do not step the Agents guide", async () => {
    const onChange = vi.fn()
    await act(async () => root.render(<HowItWorks tab="agents" genieOneEvalVisible onTabChange={onChange} />))
    await key(tab("agents"), "ArrowRight")
    expect(onChange).toHaveBeenCalledWith("genie-one-eval")
    expect(panel("agents")!.querySelector("h2")?.textContent).toBe("Everything You Need for Genie Agents")
  })

  it("other keys on the tablist do nothing", async () => {
    const onChange = vi.fn()
    await act(async () => root.render(<Controlled visible initial="agents" onChange={onChange} />))
    await key(tab("agents"), "a")
    expect(onChange).not.toHaveBeenCalled()
  })
})

describe("How It Works: the Agents guide's arrow keys are scoped to its own panel", () => {
  it("ArrowRight in the Agents panel steps to the next stage, and ArrowLeft steps back", async () => {
    await act(async () => root.render(<Controlled visible initial="agents" />))
    const p = panel("agents")!
    await key(p, "ArrowRight")
    expect(panel("agents")!.querySelector("h2")?.textContent).toBe("Create Agent")
    await key(p, "ArrowLeft")
    expect(panel("agents")!.querySelector("h2")?.textContent).toBe("Everything You Need for Genie Agents")
  })

  it("the arrow keys do nothing to the Agents guide outside its panel, with no tablist either", async () => {
    await act(async () => root.render(<HowItWorks tab="agents" genieOneEvalVisible={false} />))
    const before = host.querySelector("h2")?.textContent
    await act(async () => { window.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowRight", bubbles: true })) })
    expect(host.querySelector("h2")?.textContent).toBe(before)
  })
})
