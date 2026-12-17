// @vitest-environment jsdom
// The coordinator's Owners change: Setup has no Owners panel. A scope's Settings tab lists the scope's owners
// and where each comes from (its owners list, its benchmark creator), from the owner resolution the scope already has (no
// new read). Domain owners aren't shown on any screen: the guide's permissions page says so. Synthetic data only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"

const api = vi.hoisted(() => ({ listGenieOneEvalOwnerEntries: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))
const me = vi.hoisted(() => ({ email: null as string | null }))
vi.mock("@/components/genie-one-eval/v2/shell/useMe", () => ({ useMe: () => me.email }))

import { OwnersSection } from "./OwnersSection"
import { OWNERS_PURPOSE_TEXT, OWNERS_LIST_EMPTY_TEXT } from "./owners-copy"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid='${id}']`)
const qa = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid='${id}']`)]
const settle = async () => { for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) }) }

async function render(scope: { owners: string[]; createdBy: string }, viewer?: string) {
  me.email = viewer ?? null
  await act(async () => root.render(<OwnersSection scope={scope} />))
  await settle()
}

describe("Owners: a scope's owners, and where each comes from", () => {
  it("lists the owners list's owners as from the owners list, and the creator as the benchmark creator", async () => {
    await render({ owners: ["fin-leads", "data-eng"], createdBy: "creator@corp.example" })
    expect(qa("g1e-owner-scope-entry").map((e) => e.textContent)).toEqual([
      "fin-leads (owners list)", "data-eng (owners list)", "creator@corp.example (benchmark creator)",
    ])
  })

  it("names the viewer as you when the viewer created the benchmark", async () => {
    await render({ owners: [], createdBy: "me@corp.example" }, "me@corp.example")
    expect(qa("g1e-owner-scope-entry").map((e) => e.textContent)).toEqual(["you (benchmark creator)"])
  })

  it("an empty owners list says so, and the creator still shows", async () => {
    await render({ owners: [], createdBy: "creator@corp.example" })
    expect(q("g1e-owners-list-empty")?.textContent).toBe(OWNERS_LIST_EMPTY_TEXT)
    expect(qa("g1e-owner-scope-entry")).toHaveLength(1)
  })

  it("says what owners are for, in one plain line", async () => {
    await render({ owners: ["fin-leads"], createdBy: "creator@corp.example" })
    expect(q("g1e-owners-purpose")?.textContent).toBe(OWNERS_PURPOSE_TEXT)
    expect(OWNERS_PURPOSE_TEXT).toMatch(/benchmark/)
    expect(OWNERS_PURPOSE_TEXT).toMatch(/fixes/)
  })

  it("reads nothing new: no domain, Catalog Explorer or owner-entry read, and no domain words on the screen", async () => {
    await render({ owners: ["fin-leads"], createdBy: "creator@corp.example" })
    expect(api.listGenieOneEvalOwnerEntries).not.toHaveBeenCalled()
    expect(host.textContent).not.toMatch(/Domain|Catalog Explorer|Business owner|Technical owner/)
    expect(q("g1e-owner-sources")).toBeNull()
  })
})
