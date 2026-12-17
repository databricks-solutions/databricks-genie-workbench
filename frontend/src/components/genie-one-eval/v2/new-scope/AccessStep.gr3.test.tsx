// @vitest-environment jsdom
/**
 * one place for a scope's grants. The
 * Access step shows each owner's grant SQL open, with Copy; and the app's own read (the scope check's request_access
 * grants, which the Plan step used to repeat in its own block) is its own block here, each USE CATALOG and USE SCHEMA
 * once. Synthetic owners, names and IDs only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { AssetAccess, CurationAction, Scope, ScopeAccess } from "@/types"
import { SCOPE_EXAMPLE, SCOPE_ID } from "../../fixtures-m3"
import { TermScope } from "../shell/Term"

const api = vi.hoisted(() => ({
  getGenieOneEvalScope: vi.fn(),
  getGenieOneEvalScopeAccess: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { AccessStep } from "./AccessStep"
import { APP_GRANTS_ID } from "./access-view"

const APP = "11111111-2222-4333-8444-555555555555"
const PERSON = "dana.lee@corp.example"
const grant = (table: string) => `GRANT SELECT ON TABLE \`main\`.\`demo\`.\`${table}\` TO \`eval-identity\`;`
const ORDERS: AssetAccess = {
  kind: "table", ref: "main.demo.orders", owner: PERSON, owner_kind: "user", status: "missing",
  missing: ["SELECT"], grant_sql: [grant("orders")], app_read: null,
}
const appGrant = (schema: string, table: string) => [
  `GRANT USE CATALOG ON CATALOG \`main\` TO \`${APP}\`;`,
  `GRANT USE SCHEMA ON SCHEMA \`main\`.\`${schema}\` TO \`${APP}\`;`,
  `GRANT SELECT ON TABLE \`main\`.\`${schema}\`.\`${table}\` TO \`${APP}\`;`,
].join("\n")
const requestAccess = (ref: string, grantText: string | null): CurationAction => ({
  action: "request_access", owner_role: "source_owner", asset_ref: ref, grant: grantText,
  questions: null, raises_to: null, strong_share_after: null,
})
const withAppUnread = (actions: CurationAction[]): Scope => ({
  ...SCOPE_EXAMPLE,
  resolution: { ...SCOPE_EXAMPLE.resolution! },
  readiness: {
    ...SCOPE_EXAMPLE.readiness!,
    scope_check: {
      verdict: "thin", refusal: null,
      forecast: { questions: 0, held_out: 0, certified: null, defined: null, inferred: null, strong: null },
      reasons: [{ code: "assets_unread", number: actions.length, actions }],
      thresholds: { questions: 25, held_out: 5, strong_share: 0.6, label: "Proposed" },
    },
  },
})
const access = (assets: AssetAccess[]): ScopeAccess => ({
  scope_id: SCOPE_ID, scope_version: 2, identity: "observed", checked_at: "2026-11-14T09:00:00Z", assets,
})

let host: HTMLDivElement
let root: Root
const writeText = vi.fn()
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true })
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE_EXAMPLE })
  api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([ORDERS]) })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const handlers = { onForbidden: vi.fn(), onBack: vi.fn(), onContinue: vi.fn(), onOpenChoose: vi.fn(), onBackToBenchmarks: vi.fn() }
async function show(over: { focusAppGrants?: boolean } = {}) {
  await act(async () => root.render(<TermScope><AccessStep scopeId={SCOPE_ID} {...handlers} {...over} /></TermScope>))
  for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}
const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const qa = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid="${id}"]`)]
const click = async (id: string) => { await act(async () => q(id)!.click()) }

describe("GR3 Access: the owner's grant SQL is open by default", () => {
  it("GR3 shows the owner's statements without a click, with Copy, and Hide SQL folds them", async () => {
    await show()
    expect(q("g1e-access-sql")?.textContent).toBe(grant("orders"))
    expect(q("g1e-access-group-sql")?.textContent).toBe("Hide SQL")
    await click("g1e-access-copy")
    expect(writeText).toHaveBeenCalledWith(grant("orders"))
    await click("g1e-access-group-sql")
    expect(q("g1e-access-sql")).toBeNull()
    expect(q("g1e-access-group-sql")?.textContent).toBe("Show SQL (1)")
  })

  it("GR3 Show all SQL shows the one combined block in place of the owners' blocks, never both", async () => {
    await show()
    await click("g1e-access-show-all-sql")
    expect(qa("g1e-access-sql")).toHaveLength(1)
    await click("g1e-access-show-all-sql")
    expect(qa("g1e-access-sql")).toHaveLength(1) // back to the owner's own block
  })
})

describe("GR3 Access: the app's own read is its block here, the one place", () => {
  it("GR3 lists the scope check's request_access grants once, each USE CATALOG and USE SCHEMA once, at its anchor", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: withAppUnread([
      requestAccess("main.sales.orders", appGrant("sales", "orders")),
      requestAccess("main.sales.lines", appGrant("sales", "lines")),
      requestAccess("main.hr.staff", appGrant("hr", "staff")),
    ]) })
    await show()
    const block = q("g1e-access-app-read")!
    expect(block.id).toBe(APP_GRANTS_ID)
    expect(block.textContent).toContain("3 tables")
    const sql = block.querySelector("[data-code]")!.textContent!.split("\n")
    expect(sql).toEqual([
      `GRANT USE CATALOG ON CATALOG \`main\` TO \`${APP}\`;`,
      `GRANT USE SCHEMA ON SCHEMA \`main\`.\`sales\` TO \`${APP}\`;`,
      `GRANT USE SCHEMA ON SCHEMA \`main\`.\`hr\` TO \`${APP}\`;`,
      `GRANT SELECT ON TABLE \`main\`.\`sales\`.\`orders\` TO \`${APP}\`;`,
      `GRANT SELECT ON TABLE \`main\`.\`sales\`.\`lines\` TO \`${APP}\`;`,
      `GRANT SELECT ON TABLE \`main\`.\`hr\`.\`staff\` TO \`${APP}\`;`,
    ])
    expect(sql.join("\n")).not.toContain("<app-sp-application-id>")
  })

  it("GR3 shows no app block when the app reads everything", async () => {
    await show()
    expect(q("g1e-access-app-read")).toBeNull()
  })

  it("routes definition checks to the right reader once, without treating a missing tag result as a SELECT grant", async () => {
    const scope = withAppUnread([requestAccess("agent", null), requestAccess("dash", null), requestAccess("finance", null)])
    scope.resolution = { ...scope.resolution!, excluded: [
      { kind: "genie_agent", ref: "agent", reason: "no_metadata_access" },
      { kind: "dashboard", ref: "dash", reason: "no_metadata_access" },
      { kind: "domain", ref: "finance", reason: "no_visible_tagged_assets" },
    ] }
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scope })
    await show({ focusAppGrants: true })
    const block = q("g1e-access-app-read")!
    expect(document.activeElement).toBe(block)
    expect(block.textContent).not.toMatch(/Can run|SELECT|app's service principal can't read 3 assets/i)
    const [agent, dashboard, domain] = qa("g1e-scope-check-kind-group")
    expect(agent.textContent).toContain("the person checking the scope")
    expect(agent.textContent).toContain("owner")
    expect(agent.textContent).not.toMatch(/the app can't read|for the app|asking group|Can Manage/)
    expect(dashboard.textContent).toContain("Can View")
    expect(dashboard.textContent).toContain("app's service principal")
    expect(domain.textContent).toContain("admin")
    expect(domain.textContent).toContain("tags")
    expect(domain.textContent).not.toMatch(/the app can't read|missing grant/)
    expect(qa("g1e-scope-check-kind-item")).toHaveLength(3)
    expect(q("g1e-access-resolve-excluded-row")).toBeNull() // not repeated in the group table
    expect(q("g1e-access-count")?.textContent).toBe("0 of 1 asset")
  })

  it.each(["tags_unreadable", "no_visible_tagged_assets"] as const)("doesn't turn %s into a missing privilege", async (reason) => {
    const scope = withAppUnread([requestAccess("finance", null)])
    scope.resolution!.assets = [{ ...scope.resolution!.assets[1], status: "ok" }]
    scope.resolution!.excluded = [{ kind: "domain", ref: "finance", reason }]
    scope.readiness!.assets = 1
    scope.readiness!.no_metadata_access = 0
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scope })
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: {
      ...access([{ ...ORDERS, status: "readable", missing: [], grant_sql: [] }]), asking_group: { name: "Demo readers" },
    } })
    await show()
    expect(q("g1e-access-decision")?.textContent).toBe("Couldn’t check access")
    expect(q("g1e-access-readers")?.textContent).toBe("App: 1 of 1 definition")
    expect(q("g1e-access-count")?.textContent).toBe("1 of 1 asset")
    expect(q("g1e-access-next")?.textContent).toMatch(/tags/)
    expect(q("g1e-access-app-read")?.textContent).toContain("admin")
    expect(q("g1e-access-app-read")?.querySelector("[data-code]")).toBeNull()
    expect(q("g1e-access-read")?.textContent).not.toMatch(/needs grants|Generation blocked|Ready to plan/)
    expect(q("g1e-access-request")).toBeNull()
    expect((q("g1e-access-continue") as HTMLButtonElement).disabled).toBe(false)
  })

  it("W28 shows a confirmed generation blocker ahead of Thin, linking to the same app block with keyboard focus", async () => {
    const scope = withAppUnread([requestAccess("main.demo.orders", appGrant("demo", "orders"))])
    scope.resolution!.assets = scope.resolution!.assets.map((a) => ({ ...a, status: "no_metadata_access" }))
    scope.readiness!.no_metadata_access = scope.readiness!.assets
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scope })
    await show()
    const decision = q("g1e-access-decision")!
    expect(decision.textContent).toBe("Generation blocked: the app can't read the selected data")
    expect(decision.closest("details")).toBeNull()
    expect(decision.compareDocumentPosition(q("g1e-access-thin")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(q("g1e-access-readers")?.textContent).toBe("App: 0 of 2 definitions")
    expect(q("g1e-access-next")?.textContent).toContain("owner")
    expect(q("g1e-access-jump-app")?.getAttribute("aria-controls")).toBe(APP_GRANTS_ID)
    await click("g1e-access-jump-app")
    expect(document.activeElement).toBe(q("g1e-access-app-read"))
    expect(qa("g1e-access-app-read")).toHaveLength(1)
    expect((q("g1e-access-continue") as HTMLButtonElement).disabled).toBe(false)
    expect(handlers.onContinue).not.toHaveBeenCalled()
  })

  it("W28 never infers the blocker from a forecast of zero or invents an app grant", async () => {
    const scope = withAppUnread([])
    scope.readiness!.no_metadata_access = null as never
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scope })
    await show()
    expect(q("g1e-access-read")?.textContent).not.toMatch(/Generation blocked|Can’t plan yet|Ready to plan/)
    expect(q("g1e-access-thin")?.textContent).toContain("Thin means limited coverage")
    expect(q("g1e-access-jump-app")).toBeNull()
    expect(q("g1e-access-app-read")).toBeNull()
  })

  it("GR3 opened from the Plan step, the app's block is scrolled into view and focused once", async () => {
    const scrolled = vi.fn()
    Element.prototype.scrollIntoView = scrolled
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: withAppUnread([
      requestAccess("main.sales.orders", appGrant("sales", "orders")),
    ]) })
    await show({ focusAppGrants: true })
    expect(scrolled).toHaveBeenCalledOnce()
    expect(scrolled.mock.contexts[0]).toBe(q("g1e-access-app-read"))
    expect(document.activeElement).toBe(q("g1e-access-app-read"))
    expect(q("g1e-access-app-read")?.tabIndex).toBe(-1)
  })
})
