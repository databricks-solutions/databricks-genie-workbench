// @vitest-environment jsdom
/**
 * a start refused for its asking group showed "Ask an
 * admin to run: GRANT …" inline in a sentence. The words carry no SQL now; the statements are the one copyable grant
 * block, from run_grants, or from unreadable's statements when the refusal's run list couldn't be read. Synthetic names.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { MissingGrantsError } from "@/types"
import { StartRefusalBlock } from "./GrantBlock"

const GROUP = "finance-askers" // synthetic asking group
const CATALOG = "GRANT USE CATALOG ON CATALOG `main` TO `finance-askers`;"
const SCHEMA = "GRANT USE SCHEMA ON SCHEMA `main`.`demo` TO `finance-askers`;"
const select = (t: string) => `GRANT SELECT ON TABLE \`main\`.\`demo\`.\`${t}\` TO \`finance-askers\`;`
const refusal = (over: Partial<MissingGrantsError>): { body: MissingGrantsError } => ({ body: {
  detail: `The asking group ${GROUP} can't read main.demo.orders, so this run's answers would fail. Ask an admin to run the grants shown with this message.`,
  missing_grants: [], code: "asking_group_cannot_read", unreadable: [], run_grants: [], scope_id: null, ...over,
} })

let host: HTMLDivElement
let root: Root
const writeText = vi.fn()
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})
const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)

describe("GR3 a start refusal's statements are the one copyable block", () => {
  it("GR3 with no run list, the unreadable blocks' statements are the block, each once, with Copy", async () => {
    const error = refusal({ unreadable: [
      { asset: "main.demo.orders", missing: ["USE_CATALOG", "USE_SCHEMA", "SELECT"], grant_sql: [CATALOG, SCHEMA, select("orders")] },
      { asset: "main.demo.lines", missing: ["USE_CATALOG", "USE_SCHEMA", "SELECT"], grant_sql: [CATALOG, SCHEMA, select("lines")] },
    ] })
    await act(async () => root.render(<StartRefusalBlock error={error} />))
    expect(q("g1e-access-sql")?.textContent).toBe([CATALOG, SCHEMA, select("orders"), select("lines")].join("\n"))
    expect(q("g1e-access-sql")?.hasAttribute("data-code")).toBe(true)
    await act(async () => q("g1e-access-copy")!.click())
    expect(writeText).toHaveBeenCalledWith([CATALOG, SCHEMA, select("orders"), select("lines")].join("\n"))
  })

  it("GR3 a refusal with no statements at all shows no block", async () => {
    await act(async () => root.render(<StartRefusalBlock error={refusal({})} />))
    expect(q("g1e-refusal-grants")).toBeNull()
  })
})
