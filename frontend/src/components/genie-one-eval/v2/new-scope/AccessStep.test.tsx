// @vitest-environment jsdom
/**
 * UX-v2-11 Access, step 2 (mock `.harness/human/ux/mocks/access.html`): the states the mock shows, each one a test.
 * Synthetic owners and names only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { AssetAccess, Scope, ScopeAccess, ScopeCheck } from "@/types"
import { SCOPE_EXAMPLE, SCOPE_ID } from "../../fixtures-m3"
import { apiError, deferred } from "../../scope/test-dom"
import { findings, primaries, screenText } from "../quality-rules"
import { TermScope } from "../shell/Term"
import { grantWhatText, kindNoun, shortId } from "@/lib/genie-one-eval-scope-assets"

const api = vi.hoisted(() => ({
  getGenieOneEvalScope: vi.fn(),
  getGenieOneEvalScopeAccess: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { AccessStep } from "./AccessStep"
import {
  COULDNT_CHECK_TEXT, COPY_ONLY_TEXT, NO_ASKING_GROUP_TEXT, CONTINUE_GUIDE, QUICK_START_TEXT, RECHECK_FAILED_TEXT,
  NOT_CONFIRMED_TEXT, sentText,
  ACCESS_CHECKING_TEXT,
} from "./access-view"

const PERSON = "dana.lee@corp.example"
const grant = (table: string) => `GRANT SELECT ON TABLE \`main\`.\`demo\`.\`${table}\` TO \`eval-identity\`;`
const asset = (over: Partial<AssetAccess>): AssetAccess => ({
  kind: "table", ref: "main.demo.orders", owner: PERSON, owner_kind: "user", status: "readable",
  missing: [], grant_sql: [], app_read: null, ...over,
})
const ORDERS = asset({ status: "missing", missing: ["SELECT"], grant_sql: [grant("orders")] })
const MV_READABLE = asset({ kind: "metric_view", ref: "main.demo.mv_revenue" })
const MV_MARGIN = asset({ kind: "metric_view", ref: "main.demo.mv_margin", owner: null, owner_kind: null, status: "cant_tell", missing: ["SELECT"] })
const access = (assets: AssetAccess[], over: Partial<ScopeAccess> = {}): ScopeAccess => ({
  scope_id: SCOPE_ID, scope_version: 2, identity: "observed", checked_at: "2026-11-14T09:00:00Z", assets, ...over,
})
const checkedScope = (over: Partial<ScopeCheck> = {}): Scope => ({
  ...SCOPE_EXAMPLE,
  resolution: { ...SCOPE_EXAMPLE.resolution!, assets: SCOPE_EXAMPLE.resolution!.assets.map((a) => ({ ...a, status: "ok" })) },
  readiness: { ...SCOPE_EXAMPLE.readiness!, no_metadata_access: 0, scope_check: {
    verdict: "adequate", refusal: null, reasons: [],
    forecast: { questions: 30, held_out: 6, certified: 20, defined: 10, inferred: 0, strong: 1 },
    thresholds: { questions: 25, held_out: 5, strong_share: 0.6, label: "Proposed" },
    ...over,
  } },
})
const GROUP = { name: "Finance readers", group_id: "sample-readers" }
const checkedAccess = (rows = [MV_READABLE, asset({})]) => access(rows, { asking_group: GROUP })

let host: HTMLDivElement
let root: Root
const writeText = vi.fn()
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true })
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE_EXAMPLE })
  api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([MV_READABLE, ORDERS, MV_MARGIN]) })
  host = document.createElement("div")
  // jsdom can't follow a mailto: link; the test reads its href instead.
  host.addEventListener("click", (e) => { if ((e.target as HTMLElement).closest("a[href^='mailto:']")) e.preventDefault() })
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const handlers = { onForbidden: vi.fn(), onBack: vi.fn(), onContinue: vi.fn(), onOpenSetup: vi.fn(), onOpenChoose: vi.fn(), onBackToBenchmarks: vi.fn() }
async function show(over: { answersAs?: "asking_group" | "quick_start" } = {}) {
  await act(async () => root.render(
    <TermScope><AccessStep scopeId={SCOPE_ID} {...handlers} {...over} /></TermScope>,
  ))
  for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}
const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const qa = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid="${id}"]`)]
const click = async (id: string) => { await act(async () => q(id)!.click()) }

// Found by the scripted walk on dev: a large scope's grants read takes ~20 s, and the step showed a blank,
// unlabelled box, which a person (and the walk) reads as settled. A loading state says what it's doing, and is busy.
describe("wi_ux2_11 Access: while it checks", () => {
  it("wi_ux2_11 a read in flight says what it's checking and is marked busy", async () => {
    api.getGenieOneEvalScopeAccess.mockReturnValue(new Promise(() => {}))
    await show()
    const loading = q("g1e-access-loading")!
    expect(loading.getAttribute("aria-busy")).toBe("true")
    expect(loading.textContent).toBe(ACCESS_CHECKING_TEXT)
  })
})

describe("q24 Access: what it can't read is grouped and named (the human's walk, 2026-12-05)", () => {
  const DASHES = Array.from({ length: 27 }, (_, i) => `01f0d${String(i).padStart(2, "0")}aaaabbbbccccddddeeee`)
  beforeEach(() => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: { ...SCOPE_EXAMPLE, resolution: { ...SCOPE_EXAMPLE.resolution!,
      excluded: DASHES.map((ref) => ({ kind: "dashboard" as const, ref, reason: "no_metadata_access" as const })) } } })
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([MV_READABLE, ORDERS]) })
  })

  it("q24 27 unreadable dashboards are one row with their count, not 27 rows of 'a dashboard'", async () => {
    await show()
    const rows = qa("g1e-access-row").map((r) => r.textContent ?? "")
    expect(rows.filter((t) => /a dashboard/.test(t))).toHaveLength(0)
    const kinds = qa("g1e-access-kind-row")
    expect(kinds).toHaveLength(1)
    expect(kinds[0].textContent).toContain(`27 ${kindNoun("dashboard", 27)}`)
  })

  it("L3-49 the identity's read counts only what it was checked on; the 27 the resolve couldn't read are their own line", async () => {
    await show()
    expect(q("g1e-access-count")?.textContent).toBe("1 of 2 assets")
    expect(q("g1e-access-readers")?.textContent).toBe("App: 1 of 29 definitions")
    const unresolved = q("g1e-access-resolve-excluded")!
    expect(q("g1e-access-resolve-excluded-line")?.textContent).toBe("27 dashboards couldn't be read when the scope was resolved")
    // Scope 1.54: dashboard definitions are read as the app, unlike Genie Agent definitions.
    const how = unresolved.querySelector<HTMLElement>('[data-testid="g1e-access-kind-how"]')!
    expect(how.textContent).toContain(grantWhatText("dashboard"))
    expect(how.textContent).toContain("for the app's service principal")
    expect(unresolved.textContent).not.toContain("the person who resolves")
    expect(unresolved.querySelectorAll('[data-testid="g1e-access-kind-item"]')).toHaveLength(27)
    expect(qa("g1e-access-group").some((g) => g.querySelector('[data-kind="dashboard"]') != null)).toBe(false)
  })

  it("explains a single unreadable agent definition as a personal read, not a hand-off or a group grant", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: { ...SCOPE_EXAMPLE, resolution: { ...SCOPE_EXAMPLE.resolution!,
      excluded: [{ kind: "genie_agent", ref: "agent", reason: "no_metadata_access" }] } } })
    await show()
    const row = q("g1e-access-resolve-excluded-row")!
    expect(row.textContent).toContain("the person checking the scope")
    expect(row.textContent).toContain("owner")
    expect(row.textContent).not.toMatch(/service principal|asking group|Can Manage|Can run/)
    expect(q("g1e-access-count")?.textContent).toBe("1 of 2 assets")
  })

  it("q24 each dashboard is listed under its group by its short ID, with one grant action for the group", async () => {
    await show()
    const items = qa("g1e-access-kind-item")
    expect(items).toHaveLength(27)
    expect(items[0].textContent).toContain(shortId(DASHES[0]))
    expect(qa("g1e-access-kind-how")).toHaveLength(1)
    expect(q("g1e-access-kind-how")?.textContent).toContain(grantWhatText("dashboard"))
  })

  it("explains planning, the actual group run refusal and how to fix it above the owner's SQL", async () => {
    await show()
    const guide = q("g1e-access-or-continue")!
    for (const part of ["g1e-access-continue-now", "g1e-access-continue-shows", "g1e-access-continue-later"]) {
      expect(guide.querySelector(`[data-testid="${part}"]`)?.textContent?.length, part).toBeGreaterThan(10)
    }
    expect(guide.querySelector('[data-testid="g1e-access-continue-shows"]')?.textContent).toContain("can’t start a run")
    expect(guide.textContent).toContain("without changing access")
    expect(guide.textContent).not.toContain("Hidden from Genie One")
    expect(guide.closest("details")).toBeNull()
    expect(guide.compareDocumentPosition(q("g1e-access-sql")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
  })
})

describe("G3 Access: the planning decision and the separate reads", () => {
  beforeEach(() => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: checkedScope() })
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: checkedAccess() })
  })

  it("shows Ready only after both reads and a complete coverage check, with one way forward and one Back", async () => {
    await show()
    expect(q("g1e-access-decision")?.textContent).toBe("Ready to plan")
    expect(q("g1e-access-readers")?.textContent).toBe("App: 2 of 2 definitions")
    expect(q("g1e-access-count")?.textContent).toBe("2 of 2 assets")
    expect(q("g1e-access-breakdown")).toBeNull()
    expect(q("g1e-access-table")).toBeNull()
    expect(primaries(host)).toEqual(["Continue"])
    await click("g1e-wizard-back")
    expect(handlers.onBack).toHaveBeenCalledOnce()
    expect(handlers.onContinue).not.toHaveBeenCalled()
    await click("g1e-access-continue")
    expect(handlers.onContinue).toHaveBeenCalledOnce()
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledOnce()
  })

  it.each([
    ["an empty result", []],
    ["only some rows", [MV_READABLE]],
    ["a different asset at the same length", [MV_READABLE, asset({ ref: "main.demo.other" })]],
    ["a duplicate row", [MV_READABLE, MV_READABLE]],
    ["a failed grant lookup", [MV_READABLE, asset({ status: "cant_tell" })]],
    ["unconfirmed access", [MV_READABLE, asset({ status: "not_confirmed" })]],
  ] as const)("never shows Ready for %s; refresh recovers in place", async (_, rows) => {
    api.getGenieOneEvalScopeAccess.mockResolvedValueOnce({ built: true, data: checkedAccess([...rows]) })
    await show()
    expect(q("g1e-access-decision")?.textContent).toBe("Couldn’t check access")
    expect(q("g1e-access-read")?.textContent).not.toMatch(/0 of 0|Ready to plan|✓|needs grants/)
    expect((q("g1e-access-continue") as HTMLButtonElement).disabled).toBe(false)
    expect(qa("g1e-access-check-again")).toHaveLength(1)
    await click("g1e-access-check-again")
    expect(q("g1e-access-decision")?.textContent).toBe("Ready to plan")
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(2)
    expect(api.getGenieOneEvalScope).toHaveBeenCalledOnce()
    expect(handlers.onContinue).not.toHaveBeenCalled()
  })

  it.each([
    ["a null row", { assets: [MV_READABLE, null] }],
    ["a missing privilege array", { assets: [MV_READABLE, { ...ORDERS, missing: undefined }] }],
    ["a missing SQL array", { assets: [MV_READABLE, { ...ORDERS, grant_sql: undefined }] }],
    ["a malformed readable row", { assets: [MV_READABLE, { ...asset({}), grant_sql: null }] }],
    ["a positive data read with missing privileges", { assets: [MV_READABLE, { ...ORDERS, status: "readable" }] }],
    ["a data denial without a missing privilege", { assets: [MV_READABLE, { ...ORDERS, missing: [] }] }],
    ["a null grant statement", { assets: [MV_READABLE, { ...ORDERS, grant_statements: [null] }] }],
    ["a malformed combined list", { run_grants: [null] }],
    ["an unknown identity", { identity: "unexpected" }],
    ["a malformed group", { asking_group: { name: {} } }],
  ] as const)("wi_ux2_11 rejects %s and retries the group read without making up a denial", async (_, bad) => {
    api.getGenieOneEvalScopeAccess.mockResolvedValueOnce({ built: true, data: { ...checkedAccess(), ...bad } })
    await show()
    expect(q("g1e-access-decision")?.textContent).toBe("Couldn’t check access")
    expect(q("g1e-access-read")?.textContent).not.toMatch(/Ready to plan|needs grants|can’t start a run|0 of/)
    expect(q("g1e-access-count")).toBeNull()
    expect(q("g1e-access-request")).toBeNull()
    expect(q("g1e-access-sql")).toBeNull()
    expect(q("g1e-access-retry")?.closest("details")).toBeNull()
    await click("g1e-access-retry")
    expect(q("g1e-access-decision")?.textContent).toBe("Ready to plan")
    expect(api.getGenieOneEvalScope).toHaveBeenCalledOnce()
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(2)
  })

  it("wi_ux2_11 a null refresh replaces the last success; retry waits for its own read", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: checkedScope({ verdict: "thin" }) })
    await show()
    expect(q("g1e-access-decision")?.textContent).toBe("Ready to plan")
    api.getGenieOneEvalScopeAccess.mockResolvedValueOnce({ built: true, data: null })
    await click("g1e-access-check-again")
    expect(q("g1e-access-decision")?.textContent).toBe("Couldn’t check access")
    expect(q("g1e-access-count")).toBeNull()
    expect(q("g1e-access-thin")?.textContent).toContain("limited coverage")
    const pending = deferred<unknown>()
    api.getGenieOneEvalScopeAccess.mockReturnValueOnce(pending.promise)
    await click("g1e-access-retry")
    expect(q("g1e-access-loading")).not.toBeNull()
    expect(q("g1e-access-count")).toBeNull()
    await act(async () => pending.resolve({ built: true, data: checkedAccess() }))
    expect(q("g1e-access-count")?.textContent).toBe("2 of 2 assets")
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(3)
  })

  it("wi_ux2_11 keeps confirmed limited app coverage visible when the group check is unavailable", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE_EXAMPLE })
    api.getGenieOneEvalScopeAccess.mockResolvedValueOnce({ built: true, data: null })
    await show()
    expect(q("g1e-access-decision")?.textContent).toBe("Some data won’t be covered")
    expect(q("g1e-access-readers")?.textContent).toBe("App: 1 of 2 definitions")
    expect(q("g1e-access-error")?.textContent).toContain("Couldn’t check the group’s access")
    expect(q("g1e-access-retry")).not.toBeNull()
    expect(q("g1e-access-count")).toBeNull()
  })

  it("wi_ux2_11 a missing group grant blocks this group's run, not planning or data coverage", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValueOnce({ built: true, data: checkedAccess([MV_READABLE, ORDERS]) })
    await show()
    expect(q("g1e-access-decision")?.textContent).toBe("You can plan, but this group can’t run yet")
    expect(q("g1e-access-read")?.textContent).not.toContain("Some data won’t be covered")
    expect(q("g1e-access-breakdown")?.textContent).toBe("1 asset needs grants from 1 owner")
    expect(q("g1e-access-or-continue")?.textContent).toContain(CONTINUE_GUIDE.now)
    await click("g1e-access-continue")
    expect(handlers.onContinue).toHaveBeenCalledOnce()
  })

  it("wi_ux2_11 conflicting access rows do not prove a successful request or repeat an asset count", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValueOnce({ built: true, data: checkedAccess([MV_READABLE, ORDERS]) })
      .mockResolvedValueOnce({ built: true, data: checkedAccess([MV_READABLE, asset({}), ORDERS]) })
    await show()
    await click("g1e-access-request")
    await click("g1e-access-send-to")
    await click("g1e-access-continue")
    expect(handlers.onContinue).not.toHaveBeenCalled()
    expect(q("g1e-access-decision")?.textContent).toBe("Couldn’t check access")
    expect(q("g1e-access-count")?.textContent).not.toContain("3 assets")
    expect(q("g1e-access-incomplete")).not.toBeNull()
    expect(q("g1e-access-check-again")).not.toBeNull()
    expect(q("g1e-access-recheck-unknown")).not.toBeNull()
    expect(q("g1e-access-sql")).toBeNull()
    expect(q("g1e-access-request")).toBeNull()
  })

  it("does not infer a complete check from a missing group, even for positive rows", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([MV_READABLE, asset({})], { identity: "unknown" }) })
    await show()
    expect(q("g1e-access-decision")?.textContent).toBe("Couldn’t check access")
    expect(q("g1e-access-asking-group")?.textContent).toBe(NO_ASKING_GROUP_TEXT)
    expect(q("g1e-access-not-observed")?.textContent).toContain("identity")
  })

  it("separates user-read agent definitions and app snapshots from both the app's data and the group's count", async () => {
    const scope = checkedScope()
    scope.resolution!.assets.push({ ...scope.resolution!.assets[0], kind: "genie_agent", ref: "agent", read_as: "user" })
    scope.readiness!.assets = 3
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scope })
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: checkedAccess([MV_READABLE, asset({}),
      asset({ ref: "agent", kind: "genie_agent", status: "not_confirmed", app_read: "share_needed" })]) })
    await show()
    expect(q("g1e-access-readers")?.textContent).toBe("App: 2 of 2 definitions")
    expect(q("g1e-access-personal-read")?.textContent).toContain("1 definition")
    expect(q("g1e-access-count")?.textContent).toBe("2 of 2 assets")
    expect(q("g1e-access-decision")?.textContent).toBe("Couldn’t check access")
    expect(q("g1e-access-source-issues")?.textContent).toBe("1 Genie Agent check unconfirmed")
    expect(q("g1e-access-row")?.textContent).toContain("? Genie Agent")
    expect(q("g1e-access-why")?.textContent).toContain("Can Manage")
    expect(q("g1e-access-read")?.textContent).not.toMatch(/Can edit|evaluation role|can’t start a run/)
    expect(q("g1e-access-sql")).toBeNull()
    expect(q("g1e-access-request")).toBeNull()
  })

  it("keeps partial app access distinct from absent, blocked or unconfirmed access", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: { ...checkedScope(), resolution: SCOPE_EXAMPLE.resolution,
      readiness: { ...checkedScope().readiness!, no_metadata_access: 1 } } })
    await show()
    expect(q("g1e-access-decision")?.textContent).toBe("Some data won’t be covered")
    expect(q("g1e-access-readers")?.textContent).toBe("App: 1 of 2 definitions")
    expect(q("g1e-access-read")?.textContent).not.toMatch(/Generation blocked|Can’t plan yet|Couldn’t check access|Ready to plan/)
    expect(q("g1e-access-jump-app")).toBeNull()
    expect((q("g1e-access-continue") as HTMLButtonElement).disabled).toBe(false)
  })

  it("shows Thin as limited coverage, not a refusal or an access error", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: checkedScope({ verdict: "thin" }) })
    await show()
    expect(q("g1e-access-thin")?.textContent).toContain("Thin means limited coverage")
    expect(q("g1e-access-thin")?.closest("details")).toBeNull()
    expect(q("g1e-access-read")?.textContent).not.toMatch(/Generation blocked|Can’t plan yet|Couldn’t check access/)
    await click("g1e-access-continue")
    expect(handlers.onContinue).toHaveBeenCalledOnce()
  })

  it("shows the stored planning refusal and recovery even if the grant read fails", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: checkedScope({ verdict: "not_plannable", refusal: "semantics_missing" }) })
    api.getGenieOneEvalScopeAccess.mockRejectedValueOnce(new Error("unavailable"))
    await show()
    expect(q("g1e-access-decision")?.textContent).toBe("Can’t plan yet")
    expect(q("g1e-access-next")?.textContent).toContain("couldn't read definitions")
    expect(q("g1e-access-next")?.textContent).toContain("Re-check")
    expect(q("g1e-access-next")?.closest("details")).toBeNull()
    expect(q("g1e-access-retry")).not.toBeNull()
    expect(q("g1e-access-count")).toBeNull()
    expect(q("g1e-access-read")?.textContent).not.toMatch(/Generation blocked|Thin means/)
  })

  it("never treats an older scope with no forecast check as adequate", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: { ...checkedScope(),
      readiness: { ...SCOPE_EXAMPLE.readiness!, no_metadata_access: 0 } } })
    await show()
    expect(q("g1e-access-decision")?.textContent).toBe("Coverage not checked")
    expect(q("g1e-access-next")?.textContent).toContain("Re-check")
    expect((q("g1e-access-continue") as HTMLButtonElement).disabled).toBe(false)
  })

  it("never upgrades an unrecognized verdict to Ready", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: checkedScope({ verdict: "new_status" as never }) })
    await show()
    expect(q("g1e-access-decision")?.textContent).toBe("Coverage not checked")
    expect(q("g1e-access-next")?.textContent).toContain("Re-check")
    expect(q("g1e-access-thin")).toBeNull()
    expect((q("g1e-access-continue") as HTMLButtonElement).disabled).toBe(false)
  })
})

describe("wi_ux2_11 Access: the main state", () => {
  it("names who answers first, then gives the decision, app and group reads before any access action", async () => {
    await show()
    const heads = [...host.querySelectorAll("h2")].map((h) => h.textContent)
    expect(heads).toEqual(["Who Genie One answers as", "Can Genie One read the scope?"])
    expect(q("g1e-access-count")?.textContent).toBe("1 of 3 assets")
    // Main.demo.orders, listed no_metadata_access by the resolve, is labelled on its own.
    expect(q("g1e-access-breakdown")?.textContent).toBe("1 asset needs grants from 1 owner · 1 couldn't be checked · 1 the app can't read")
    const order = ["identity", "decision", "readers", "read-by", "table", "personas"].map((id) => q(`g1e-access-${id}`)!)
    for (let i = 1; i < order.length; i++) expect(order[i - 1].compareDocumentPosition(order[i]) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(q("g1e-access-grant-risk")?.textContent).toContain("every group member")
    expect(q("g1e-access-grant-risk")?.closest("details")).toBeNull()
    // The accent/edge yellow is illegible as small text on a white surface.
    expect(q("g1e-access")?.querySelectorAll(".text-warning, .text-danger")).toHaveLength(0)
    expect(q("g1e-access-grant-risk")?.classList.contains("text-warning-foreground")).toBe(true)
  })

  it("names the checked group without promising the next run uses it or the viewer's rights", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([ORDERS], { asking_group: { name: "g1e-finance-eval" } }) })
    await show()
    expect(q("g1e-access-asking-group")?.textContent).toBe("Checked group: g1e-finance-eval (last used or default).")
    expect(q("g1e-access-read-by")?.textContent).toBe("g1e-finance-eval can read:")
    const who = q("g1e-access-identity")!.textContent
    expect(who).toContain("The app calculates expected results")
    expect(who).toContain("group you choose")
    expect(who).toContain("member")
    expect(who).toContain("personal access")
    expect(who).toContain("You can’t run a benchmark as yourself.")
    expect(who).toContain("Write in Chat")
    expect(who).toContain("clears")
    expect(who).toContain("chats")
    expect(who).not.toMatch(/answers as the asking group g1e|service principal/)
  })

  it("says no asking group is named yet, when the access read names none", async () => {
    await show()
    expect(q("g1e-access-identity")?.textContent).toContain(NO_ASKING_GROUP_TEXT)
  })

  it("groups the rows under the owner, named once, with the owner's count and no owner column", async () => {
    await show()
    const owners = qa("g1e-access-owner-row")
    expect(owners).toHaveLength(1)
    expect(owners[0].textContent).toContain(PERSON)
    expect(owners[0].textContent).toContain("1 asset in demo")
    expect(host.textContent!.split(PERSON).length - 1).toBe(1)
    expect(qa("g1e-access-row").map((r) => [...r.querySelectorAll("td")].map((td) => td.textContent))).toEqual([
      ["✕ orders", "Table", "Can't read its rows · SELECT"],
    ])
    expect(q("g1e-access-owner")).toBeNull()
  })

  it("wi_ux2_11 stacks the full owner asset name above type and reason at narrow widths", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValueOnce({ built: true, data: access([
      { ...ORDERS, ref: "main.demo.store_sales_by_day", grant_sql: [grant("store_sales_by_day")] },
    ]) })
    await show()
    const table = q("g1e-access-table")!
    expect(table.className).toContain("max-sm:[&_tbody_tr]:grid-cols-1")
    expect(table.className).toContain("max-sm:[&_tbody_tr]:grid")
    expect(table.querySelector("thead")?.className).toContain("max-sm:sr-only")
    const cells = [...q("g1e-access-row")!.querySelectorAll("td")]
    expect(cells.map((cell) => cell.textContent)).toEqual(["✕ store_sales_by_day", "Table", "Can't read its rows · SELECT"])
    expect(cells[0].className).not.toMatch(/truncate|break-all/)
  })

  it("shows the owner's GRANT statements open (lane GR3), folded by Hide SQL into Show SQL (n)", async () => {
    await show()
    expect(q("g1e-access-owner-row")?.textContent).toContain("Hide SQL")
    expect(q("g1e-access-sql")?.textContent).toBe(grant("orders"))
    expect(q("g1e-access-sql")?.hasAttribute("data-code")).toBe(true)
    await click("g1e-access-copy")
    expect(writeText).toHaveBeenCalledWith(grant("orders"))
    await click("g1e-access-group-sql")
    expect(q("g1e-access-sql")).toBeNull()
    expect(q("g1e-access-owner-row")?.textContent).toContain("Show SQL (1)")
  })

  it("shows each confirmed privilege but never invents SQL when an owner needs to check the missing statements", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValueOnce({ built: true, data: checkedAccess([
      MV_READABLE, asset({ status: "missing", missing: ["SELECT", "USE_SCHEMA", "USE_CATALOG"] }),
    ]) })
    await show()
    expect(q("g1e-access-row")?.textContent).toContain("USE CATALOG, USE SCHEMA, SELECT")
    expect(q("g1e-access-sql-unavailable")?.textContent).toContain("Ask the owner")
    expect(q("g1e-access-grant-risk")?.textContent).toContain("every group member")
    expect(q("g1e-access-sql")).toBeNull()
    expect(q("g1e-access-request")).toBeNull()
    expect(q("g1e-access-copy")).toBeNull()
    expect(q("g1e-access-run-as-me")).toBeNull()
  })

  it("keeps confirmed text when the combined list is empty and opens an owner directly from Show all SQL", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValueOnce({ built: true, data: access([
      asset({ status: "missing", missing: ["SELECT"], grant_sql: [grant("orders")] }),
    ], { run_grants: [] }) })
    await show()
    await click("g1e-access-show-all-sql")
    expect(q("g1e-access-sql")?.textContent).toBe(grant("orders"))
    expect(q("g1e-access-run-as-me")).toBeNull()
    await click("g1e-access-group-sql")
    expect(q("g1e-access-group")?.contains(q("g1e-access-sql"))).toBe(true)
    expect(q("g1e-access-group-sql")?.getAttribute("aria-expanded")).toBe("true")
  })

  it("only says Copied after success, shows retryable failure and leaves the exact SQL available", async () => {
    let reject!: () => void
    writeText.mockReturnValueOnce(new Promise<void>((_, fail) => { reject = () => fail(new Error("denied")) }))
    await show()
    await click("g1e-access-copy")
    expect(q("g1e-access-copy")?.textContent).toBe("Copying…")
    await click("g1e-access-copy")
    expect(writeText).toHaveBeenCalledTimes(1)
    await act(async () => reject())
    expect(q("g1e-access-sql")?.textContent).toBe(grant("orders"))
    expect(q("g1e-access-group")?.textContent).toContain("Select the text")
    expect(q("g1e-access-copy")?.textContent).toBe("Copy")
    await click("g1e-access-copy")
    expect(q("g1e-access-copy")?.textContent).toBe("Copied")
    expect(q("g1e-access-group")?.textContent).not.toContain("Select the text")
  })

  it("shows at most 3 rows under an owner, then 'Show N more from <owner>'", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([
      ...[1, 2, 3, 4, 5].map((i) => asset({ ref: `main.demo.t${i}`, status: "missing", missing: ["SELECT"], grant_sql: [grant(`t${i}`)] })),
    ]) })
    await show()
    expect(qa("g1e-access-row")).toHaveLength(3)
    expect(q("g1e-access-more")?.textContent).toBe(`Show 2 more from ${PERSON}`)
    await click("g1e-access-more")
    expect(qa("g1e-access-row")).toHaveLength(5)
    expect(q("g1e-access-more")).toBeNull()
  })

  it("has one Request access, with the statement count, one draft per person and Show all SQL", async () => {
    await show()
    expect(qa("g1e-access-request")).toHaveLength(1)
    expect(q("g1e-access-grants-line")?.textContent).toBe("1 grant statement for 1 owner · one email draft per person")
    expect(q("g1e-access-send-to")).toBeNull()
    await click("g1e-access-request")
    const sends = qa("g1e-access-send-to")
    expect(sends.map((a) => a.textContent)).toEqual([`Draft email to ${PERSON} (1 statement)`])
    expect(sends[0].getAttribute("href")?.startsWith(`mailto:${encodeURIComponent(PERSON)}?subject=`)).toBe(true)
    expect(q("g1e-access-sent")).toBeNull()
    await click("g1e-access-show-all-sql")
    expect(q("g1e-access-sql")?.textContent).toBe(grant("orders"))
  })

  it("one mailto per person owner, each with only that owner's statements; the banner names the owners opened", async () => {
    const other = "priya.nair@corp.example"
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([
      asset({ ref: "main.demo.orders", status: "missing", missing: ["SELECT"], grant_sql: [grant("orders")] }),
      asset({ ref: "main.gold.fct", owner: other, status: "missing", missing: ["SELECT"], grant_sql: ["GRANT SELECT ON TABLE `main`.`gold`.`fct` TO `eval-identity`;"] }),
    ]) })
    await show()
    expect(q("g1e-access-grants-line")?.textContent).toBe("2 grant statements for 2 owners · one email draft per person")
    await click("g1e-access-request")
    const [first, second] = qa("g1e-access-send-to")
    expect(first.textContent).toBe(`Draft email to ${PERSON} (1 statement)`)
    expect(second.textContent).toBe(`Draft email to ${other} (1 statement)`)
    const body = (href: string | null) => decodeURIComponent(href ?? "")
    expect(body(first.getAttribute("href"))).toContain("`orders`")
    expect(body(first.getAttribute("href"))).not.toContain("`fct`")
    expect(body(second.getAttribute("href"))).toContain("`fct`")
    expect(body(second.getAttribute("href"))).not.toContain("`orders`")
    expect(q("g1e-access-sent")).toBeNull()
    await click("g1e-access-send-to")
    expect(q("g1e-access-sent")?.textContent).toBe(sentText([PERSON]))
    expect(q("g1e-access-sent")?.textContent).not.toContain(other)
    expect(q("g1e-access-sent")?.textContent).not.toMatch(/sent|granted/i)
  })

  it("a group owner gets no mailto, only its statements to copy", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([
      asset({ ref: "main.demo.a", owner: "finance-owners", owner_kind: "group", status: "missing", missing: ["SELECT"], grant_sql: [grant("a")] }),
    ]) })
    await show()
    expect(q("g1e-access-request")).toBeNull()
    expect(qa("g1e-access-send-to")).toHaveLength(0)
    expect(qa("g1e-access-send-copy").map((b) => b.textContent)).toEqual(["Copy for finance-owners (group) (1 statement)"])
    expect(q("g1e-access-send-copy")?.closest("tbody")).toBe(q("g1e-access-group"))
    expect(q("g1e-access-copy")).toBeNull()
    await click("g1e-access-send-copy")
    expect(writeText).toHaveBeenCalledWith(grant("a"))
    await click("g1e-access-group-sql")
    expect(q("g1e-access-sql")).toBeNull()
    expect(qa("g1e-access-send-copy")).toHaveLength(1)
    await click("g1e-access-show-all-sql")
    expect(qa("g1e-access-send-copy")).toHaveLength(0)
    expect(qa("g1e-access-copy")).toHaveLength(1)
  })

  it("keeps the 'Or continue' guidance and the one primary action at the bottom", async () => {
    await show()
    expect(q("g1e-access-or-continue")?.textContent).toContain(CONTINUE_GUIDE.now)
    expect(primaries(host)).toEqual(["Continue"])
    const last = host.querySelector('[data-testid="g1e-access"]')!.lastElementChild!
    expect(last.contains(q("g1e-access-continue"))).toBe(true)
    expect(findings(screenText(host))).toEqual([])
  })

  it("words 'Couldn't check' as Setup does, never as a missing grant", async () => {
    await show()
    expect(host.querySelectorAll('[data-term="couldnt_check"]')).toHaveLength(1)
    expect(q("g1e-access-couldnt")?.querySelectorAll('[data-term="couldnt_check"]')).toHaveLength(1)
    expect(q("g1e-access-couldnt-row")?.textContent).toContain("mv_margin")
    expect(q("g1e-access-couldnt-row")?.textContent).toContain(COULDNT_CHECK_TEXT)
    expect(q("g1e-access-couldnt")?.textContent).toContain("Access is unknown, not denied.")
    expect(q("g1e-access-couldnt")?.textContent).toContain("Check again")
  })
})

describe("wi_ux2_11 Access: check again", () => {
  it("discards the previous check on mismatch, even when Retry revalidates the same scope version", async () => {
    await show()
    api.getGenieOneEvalScopeAccess.mockResolvedValueOnce({ built: true, data: access([MV_MARGIN, MV_READABLE]) })
    await click("g1e-access-check-again")
    expect(q("g1e-access-count")?.textContent).toBe("1 of 2 assets")
    api.getGenieOneEvalScopeAccess.mockResolvedValueOnce({ built: true, data: access([MV_READABLE], { scope_version: 3 }) })
    await click("g1e-access-check-again")
    expect(q("g1e-access-count")).toBeNull()
    const next = deferred<unknown>()
    api.getGenieOneEvalScopeAccess.mockReturnValue(next.promise)
    await click("g1e-access-retry")
    expect(q("g1e-access-loading")).not.toBeNull()
    expect(q("g1e-access-count")).toBeNull()
    await act(async () => next.resolve({ built: true, data: access([MV_READABLE, asset({})]) }))
    expect(q("g1e-access-count")?.textContent).toBe("2 of 2 assets")
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(2)
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(4)
  })

  it("shows the pending check once, blocks a conflicting Continue and forwards a 403", async () => {
    await show()
    const reply = deferred<unknown>()
    api.getGenieOneEvalScopeAccess.mockReturnValue(reply.promise)
    const again = q("g1e-access-check-again") as HTMLButtonElement
    await act(async () => { again.click(); again.click() })
    expect(again.textContent).toBe("Checking…")
    expect(again.getAttribute("aria-busy")).toBe("true")
    expect((q("g1e-access-continue") as HTMLButtonElement).disabled).toBe(true)
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(2)
    await act(async () => reply.reject(apiError(403)))
    expect(handlers.onForbidden).toHaveBeenCalledOnce()
    expect(again.disabled).toBe(false)
  })

  it("reads access again on Check again and moves an asset out of the group once it's readable", async () => {
    await show()
    expect(qa("g1e-access-couldnt-row")).toHaveLength(1)
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([MV_READABLE, ORDERS, asset({ kind: "metric_view", ref: "main.demo.mv_margin" })]) })
    await click("g1e-access-check-again")
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(2)
    expect(q("g1e-access-count")?.textContent).toBe("2 of 3 assets")
    expect(q("g1e-access-couldnt")).toBeNull()
  })

  it("says so when the check again fails, and keeps the group", async () => {
    await show()
    api.getGenieOneEvalScopeAccess.mockRejectedValue(new Error("upstream"))
    await click("g1e-access-check-again")
    expect(q("g1e-access-check-again-failed")?.textContent).toBe(RECHECK_FAILED_TEXT)
    expect(qa("g1e-access-couldnt-row")).toHaveLength(1)
  })
})

describe("wi_ux2_11 Access: the other states", () => {
  it("accessreq: after the request is sent, Continue checks again and goes on once the grant is in", async () => {
    await show()
    await click("g1e-access-request")
    await click("g1e-access-send-to")
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([MV_READABLE, asset({ ref: "main.demo.orders" }), MV_MARGIN]) })
    await click("g1e-access-continue")
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(2)
    expect(handlers.onContinue).toHaveBeenCalledTimes(1)
  })

  it.each([
    ["a failed lookup", [MV_READABLE, asset({ status: "cant_tell" })], GROUP],
    ["unconfirmed access", [MV_READABLE, asset({ status: "not_confirmed" })], GROUP],
    ["the missing asset omitted", [MV_READABLE], GROUP],
    ["a different group", [MV_READABLE, asset({})], { name: "Other readers" }],
    ["a replacement group with the same name", [MV_READABLE, asset({})], { ...GROUP, group_id: "replacement" }],
  ] as const)("accessreq: a draft followed by %s is not proof; show the result before another Continue", async (_, rows, group) => {
    api.getGenieOneEvalScopeAccess.mockResolvedValueOnce({ built: true, data: checkedAccess([MV_READABLE, ORDERS]) })
      .mockResolvedValueOnce({ built: true, data: access([...rows], { asking_group: group }) })
    await show()
    await click("g1e-access-request")
    await click("g1e-access-send-to")
    await click("g1e-access-continue")
    expect(handlers.onContinue).not.toHaveBeenCalled()
    expect(q("g1e-access-recheck-unknown")?.textContent).toContain("couldn’t confirm")
    expect(q("g1e-access-recheck-unknown")?.closest("details")).toBeNull()
    expect(q("g1e-access-still")).toBeNull()
    expect(q("g1e-access-sent")).toBeNull()
    await click("g1e-access-continue")
    expect(handlers.onContinue).toHaveBeenCalledOnce()
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(2)
  })

  it("quick start: the old admin identity is historical; only the selected group can ask now", async () => {
    await show({ answersAs: "quick_start" })
    expect(q("g1e-access-quick")?.textContent).toContain("the app's own identity")
    expect(QUICK_START_TEXT.startsWith("Quick start")).toBe(true)
    expect(q("g1e-access-quick")?.textContent).toContain("Admins only")
    expect(q("g1e-access-quick")?.textContent).toContain("scores may look better")
    expect(q("g1e-access-quick")?.textContent).toContain("retired")
    expect(q("g1e-access-quick")?.textContent).not.toContain("Use it to try things out")
    expect(host.querySelectorAll('[data-term="quick_start"]')).toHaveLength(1)
    expect(qa("g1e-access-identity")).toHaveLength(1)
    expect(q("g1e-access-identity")?.textContent).toContain("group you choose")
    expect(q("g1e-access-identity")?.textContent).toContain("clears")
    expect(q("g1e-access-identity")?.textContent).not.toMatch(/the app's own identity|evaluation identity/)
  })

  it("everything readable: the count reads all, with no owner group, no Request access and nothing to copy", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([MV_READABLE, asset({})]) })
    await show()
    expect(q("g1e-access-count")?.textContent).toBe("2 of 2 assets")
    // The group reads both, and the one the app can't read is said, never folded into readable unsaid.
    expect(q("g1e-access-breakdown")?.textContent).toBe("1 the app can't read")
    expect(qa("g1e-access-owner-row")).toHaveLength(0)
    expect(q("g1e-access-request")).toBeNull()
    expect(q("g1e-access-copy-only")).toBeNull()
    expect(primaries(host)).toEqual(["Continue"])
  })

  it("couldn't check only: its own group, no Request access, and Continue stays open", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([MV_MARGIN, asset({ kind: "metric_view", ref: "main.demo.mv_revenue" })]) })
    await show()
    expect(q("g1e-access-breakdown")?.textContent).toBe("1 couldn't be checked")
    expect(qa("g1e-access-owner-row")).toHaveLength(0)
    expect(qa("g1e-access-couldnt-row")).toHaveLength(1)
    expect(q("g1e-access-request")).toBeNull()
    expect((q("g1e-access-continue") as HTMLButtonElement).disabled).toBe(false)
  })

  it("a group, a service principal or no known owner gets copy only, with the reason", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([
      asset({ ref: "main.demo.a", owner: "finance-owners", owner_kind: "group", status: "missing", missing: ["SELECT"], grant_sql: [grant("a")] }),
    ]) })
    await show()
    expect(q("g1e-access-request")).toBeNull()
    expect(q("g1e-access-copy-only")?.textContent).toBe(COPY_ONLY_TEXT)
    expect(q("g1e-access-owner-row")?.textContent).toContain("finance-owners (group)")
  })

  it("not confirmed yet: the identity line says so, the row is not confirmed, and nothing blocks", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([asset({ ref: "main.demo.orders", status: "not_confirmed", missing: ["SELECT"], grant_sql: [grant("orders")] })], { identity: "not_yet_observed" }) })
    await show()
    expect(qa("g1e-access-row").map((r) => r.textContent)).toEqual([expect.stringContaining(NOT_CONFIRMED_TEXT)])
    expect(q("g1e-access-count")?.textContent).toBe("Unknown")
    expect(q("g1e-access-breakdown")?.textContent).toBe("1 unconfirmed · 1 the app can't read")
    expect(q("g1e-access-sql")).toBeNull()
    expect(q("g1e-access-row")?.textContent).toContain("? orders")
    expect(q("g1e-access-request")).toBeNull()
    expect((q("g1e-access-continue") as HTMLButtonElement).disabled).toBe(false)
  })
})
