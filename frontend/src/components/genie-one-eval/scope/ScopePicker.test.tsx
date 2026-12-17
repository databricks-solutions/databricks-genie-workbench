// @vitest-environment jsdom
import { act } from "react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import {
  BACK_TO_SCOPES_TEXT,
  EMPTY_DEFINITION_TEXT,
  EMPTY_RESOLUTION_TEXT,
  NEWER_VERSION_TEXT,
  NOT_RESOLVED_TEXT,
  NO_METADATA_ACCESS_TEXT,
  NOT_FORECAST_TEXT,
  NO_PLAN_SAVED_TEXT,
  PICK_SOMETHING_TEXT,
  SCOPES_NOT_BUILT_TEXT,
  SCOPE_INPUT_KEYS,
  SCOPE_NOT_FOUND_TEXT,
  SCOPE_SERVER_KEYS,
  LOAD_LATEST_TEXT,
  STALE_TEXT,
  deprecatedToLeaveOut,
  excludedReasonText,
  excludesOf,
  isDeprecated,
} from "@/lib/genie-one-eval-scope"
import { UPSTREAM_TITLE } from "@/lib/genie-one-eval"
import type { CertificationStatus, InclusionVia, ResolvedAsset, Scope, ScopeAssetOption, ScopeResolveResponse } from "@/types"
import {
  READINESS_EXAMPLE,
  RESOLUTION_EXAMPLE,
  SCOPE_ASSET_OPTIONS,
  SCOPE_EXAMPLE,
  SCOPE_ID,
  SCOPE_SUMMARY_EXAMPLE,
  scope,
} from "../fixtures-m3"
import {
  ASSETS_LOAD_ERROR_TEXT, COUNTING_TEXT, DEPRECATED_EXCLUDED_TEXT, DEPRECATED_TEXT, EXCLUDING_LABEL, NAME_BLANK_TEXT, NO_ROUTES_TEXT,
  RENAME_LABEL, SCOPE_LOAD_ERROR_TEXT, SCOPE_RESOLVE_ERROR_TEXT, SCOPE_SAVE_ERROR_TEXT, kindCountText, leftOutDeprecatedText, scopeChangesText,
} from "./scope-copy"
import {
  THEMES, apiError, applyTheme, click, clickEl, deferred, expectDeadEnd, fastApi422, flush, get, isDisabled, q, qa, render, setUp, tearDown, text, type,
} from "./test-dom"
import { findings, primaries, screenText } from "../v2/quality-rules"

const api = vi.hoisted(() => ({
  listGenieOneEvalScopeAssets: vi.fn(),
  listGenieOneEvalScopes: vi.fn(),
  getGenieOneEvalScope: vi.fn(),
  createGenieOneEvalScope: vi.fn(),
  saveGenieOneEvalScope: vi.fn(),
  resolveGenieOneEvalScope: vi.fn(),
  getGenieOneEvalScopeAccess: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { ScopePicker } from "./ScopePicker"

/** A resolve reply stored as `version`, from the contract's example. */
function resolveReply(version: number, overrides: Partial<ScopeResolveResponse> = {}): ScopeResolveResponse {
  return {
    scope_id: SCOPE_ID,
    version,
    resolution: { ...RESOLUTION_EXAMPLE, scope_version: version },
    readiness: { ...READINESS_EXAMPLE, scope_version: version },
    ...overrides,
  }
}

/** The contract's scope at `version`, its stored resolution and readiness that version's. */
function scopeAt(version: number, overrides: Partial<Scope> = {}): Scope {
  return scope({
    version,
    definition: { ...SCOPE_EXAMPLE.definition, version },
    resolution: { ...RESOLUTION_EXAMPLE, scope_version: version },
    readiness: { ...READINESS_EXAMPLE, scope_version: version },
    // Every part of a scope is of its version, or the adoption rule refuses it whole.
    plan: SCOPE_EXAMPLE.plan == null ? null : { ...SCOPE_EXAMPLE.plan, scope_version: version },
    ...overrides,
  })
}

const UNRESOLVED = scope({ resolution: null, readiness: null, plan: null })

let props: {
  onForbidden: ReturnType<typeof vi.fn>; onOpenScope: ReturnType<typeof vi.fn>; onOpenPlan: ReturnType<typeof vi.fn>; onCreated: ReturnType<typeof vi.fn>
  onBackToBenchmarks: ReturnType<typeof vi.fn>
}

beforeEach(() => {
  vi.clearAllMocks()
  api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS })
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [SCOPE_SUMMARY_EXAMPLE] })
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE_EXAMPLE })
  api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: false, detail: "not built" })
  props = { onForbidden: vi.fn(), onOpenScope: vi.fn(), onOpenPlan: vi.fn(), onCreated: vi.fn(), onBackToBenchmarks: vi.fn() }
  setUp()
})
afterEach(async () => {
  await tearDown()
})

/** Opens the picker and lands on the flat List, the view these tests pick from (the tree opens first). */
async function open(scopeId: string | null = SCOPE_ID) {
  await render(<ScopePicker scopeId={scopeId} {...props} />)
  if (q("g1e-scope-assets-view-list") && !q("g1e-scope-assets-search")) await click("g1e-scope-assets-view-list")
}

function assetRow(ref: string): HTMLElement {
  const row = qa("g1e-scope-asset").find((el) => el.dataset.ref === ref)
  expect(row, ref).toBeDefined()
  return row!
}
const addAsset = (ref: string) => clickEl(get("g1e-scope-asset-add", assetRow(ref)))
const chipKeys = () => qa("g1e-scope-chip").map((c) => c.dataset.key)
const planOpen = () => !isDisabled("g1e-scope-plan")

/** The stale state: the copy, Load the latest, and Save, Resolve and Plan closed. A second press sends nothing. */
async function expectStale() {
  expect(text("g1e-scope-stale-text")).toBe(STALE_TEXT)
  expect(text("g1e-scope-load-latest")).toBe(LOAD_LATEST_TEXT)
  expect(isDisabled("g1e-scope-save")).toBe(true)
  const writes = () => api.createGenieOneEvalScope.mock.calls.length + api.saveGenieOneEvalScope.mock.calls.length + api.resolveGenieOneEvalScope.mock.calls.length
  const before = writes()
  await click("g1e-scope-save")
  if (q("g1e-scope-resolve")) await click("g1e-scope-resolve")
  expect(writes()).toBe(before)
  if (q("g1e-scope-plan")) expect(planOpen()).toBe(false)
}
/** A new scope named "Finance revenue" with the domain and the metric view picked. */
async function newScopeWithPicks() {
  await open(null)
  await type("g1e-scope-name", "Finance revenue")
  await addAsset("finance")
  await addAsset("main.demo.mv_revenue")
}

describe("G3 Choose data: selection, check and next action", () => {
  it("skips a long picker with the keyboard, without swallowing Escape in search or saving", async () => {
    await open(null)
    await addAsset("main.demo.orders")
    const search = get("g1e-scope-assets-search")
    const destination = get("g1e-scope-yours")
    const escape = () => document.activeElement!.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true, cancelable: true }))
    search.focus()
    expect(escape()).toBe(true)
    expect(document.activeElement === search).toBe(true)
    get("g1e-scope-asset-add", assetRow("main.demo.mv_revenue")).focus()
    expect(escape()).toBe(false)
    expect(document.activeElement === destination).toBe(true)
    search.focus()
    await click("g1e-scope-skip-picker")
    expect(document.activeElement === destination).toBe(true)
    expect(chipKeys()).toEqual(["table:main.demo.orders"])
    expect(api.createGenieOneEvalScope).not.toHaveBeenCalled()
  })

  it("guides a first pick without assuming a name or showing a count of resolved assets", async () => {
    await open(null)
    const save = get("g1e-scope-save")
    expect(text("g1e-scope-empty-help")).toContain("Search or browse")
    expect(text("g1e-scope-empty-help")).toContain("table")
    expect(text("g1e-scope-empty-help")).toContain("domain")
    expect(text("g1e-scope-empty-help")).not.toContain("business area")
    expect(save.getAttribute("aria-describedby")?.split(" ")).toContain(get("g1e-scope-empty-help").id)
    expect(text("g1e-scope-save-help")).toBe("Saves your selection and checks what’s available without generating questions or starting a run.")
    expect(save.getAttribute("aria-describedby")?.split(" ")).toContain(get("g1e-scope-save-help").id)
    expect(get("g1e-scope-name").getAttribute("placeholder")).toBe("Suggested when you select data")
    expect(q("g1e-your-scope")).toBeNull()
    expect(q("g1e-scope-saved")).toBeNull()
    expect(text("g1e-scope-yours")).not.toMatch(/\bPicked\b/)
  })

  it("counts selections by type, marks known overlap and shows the full path only on request", async () => {
    await open(null)
    await addAsset("main.demo.orders")
    await addAsset("main.demo")
    expect(text("g1e-scope-selection-count")).toBe("2 selected · 1 table, 1 schema")
    expect(text("g1e-scope-overlap")).toContain("orders")
    expect(text("g1e-scope-overlap")).toContain("counted once")
    expect(get("g1e-scope-overlap").closest("details")).toBeNull()
    expect(q("g1e-your-scope-assets")).toBeNull()
    const details = get("g1e-scope-selection-detail")
    expect(details.textContent).toBe("See selected data")
    expect(details.getAttribute("aria-expanded")).toBe("false")
    expect(text("g1e-scope-yours")).not.toContain("main.demo.orders")
    await click("g1e-scope-selection-detail")
    expect(details.getAttribute("aria-expanded")).toBe("true")
    expect(text("g1e-scope-yours")).toContain("main.demo.orders")
    await click("g1e-scope-chip-remove")
    expect(text("g1e-scope-selection-count")).toBe("1 selected · 1 schema")
    expect(q("g1e-scope-overlap")).toBeNull()
    expect(text("g1e-scope-yours")).not.toContain("main.demo.orders")
  })

  it("counts one type once even when a selected table is deprecated, and keeps its own warning", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: [
      { kind: "table", ref: "main.demo.orders", name: "orders" },
      { kind: "table", ref: "main.demo.old", name: "old", certification: { status: "deprecated" } },
    ] })
    await open(null)
    await addAsset("main.demo.orders")
    await addAsset("main.demo.old")
    expect(text("g1e-scope-selection-count")).toBe("2 selected · 2 tables")
    const [orders, old] = qa("g1e-scope-chip")
    expect(orders.textContent).not.toContain(DEPRECATED_TEXT)
    expect(old.textContent).toContain(DEPRECATED_TEXT)
    expect(old.closest("details")).toBeNull()
    expect(old.querySelector(".text-warning-foreground")?.textContent).toContain(DEPRECATED_TEXT)
    expect(get("g1e-scope-asset-deprecated").classList).toContain("text-warning-foreground")
  })

  it("keeps confirmed data and access warnings tied to the saved selection when edits are pending", async () => {
    await open()
    expect(text("g1e-scope-saved")).toBe("Saved and checked")
    expect(text("g1e-your-scope-overlap")).toBe("1 asset included more than once, counted once.")
    expect(get("g1e-your-scope-overlap").closest("details")).toBeNull()
    expect(get("g1e-scope-plan").compareDocumentPosition(get("g1e-your-scope")) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    await addAsset("main.demo.orders")
    expect(q("g1e-scope-saved")).toBeNull()
    expect(text("g1e-scope-unsaved-status")).toBe("Unsaved changes")
    expect(text("g1e-scope-previous-check")).toBe("Last check · Version 2")
    expect(text("g1e-your-scope-app-read-value")).toBe("1 of 2")
    expect(get("g1e-scope-save").getAttribute("aria-label")).toBe("Save as version 3")
    expect(api.saveGenieOneEvalScope).not.toHaveBeenCalled()
  })

  it("keeps the saved version, recovery and reason beside the action when only the check fails", async () => {
    api.createGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 1 } })
    api.resolveGenieOneEvalScope.mockRejectedValueOnce(fastApi422()).mockResolvedValueOnce({ built: true, data: resolveReply(1) })
    await newScopeWithPicks()
    await click("g1e-scope-save")
    expect(props.onCreated).not.toHaveBeenCalled() // the wizard's URL change remounts the picker, hiding the failure
    expect(text("g1e-scope-saved")).toBe("Saved · Check failed")
    expect(get("g1e-scope-yours").contains(get("g1e-scope-resolve-error"))).toBe(true)
    expect(get("g1e-scope-resolve-error").closest("details")).toBeNull()
    expect(planOpen()).toBe(false)
    const reason = document.getElementById(get("g1e-scope-plan").getAttribute("aria-describedby")!)
    expect(reason?.textContent).toContain(SCOPE_RESOLVE_ERROR_TEXT)
    expect(reason?.contains(get("g1e-scope-plan"))).toBe(false)
    await click("g1e-scope-resolve-retry")
    expect(text("g1e-scope-saved")).toBe("Saved and checked")
    expect(api.createGenieOneEvalScope).toHaveBeenCalledTimes(1)
    expect(api.saveGenieOneEvalScope).not.toHaveBeenCalled()
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledTimes(2)
    expect(props.onCreated).toHaveBeenCalledExactlyOnceWith(SCOPE_ID)
    expect(props.onOpenPlan).not.toHaveBeenCalled()
  })

  it("doesn’t remount over edits made before a retry of a new scope's saved version", async () => {
    api.createGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 1 } })
    api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 2 } })
    api.resolveGenieOneEvalScope.mockRejectedValueOnce(fastApi422())
      .mockResolvedValueOnce({ built: true, data: resolveReply(1) })
      .mockResolvedValueOnce({ built: true, data: resolveReply(2) })
    await newScopeWithPicks()
    await click("g1e-scope-save")
    await addAsset("main.demo.orders")
    await click("g1e-scope-resolve-retry")
    expect(props.onCreated).not.toHaveBeenCalled()
    expect(chipKeys()).toContain("table:main.demo.orders")
    expect(text("g1e-scope-unsaved-status")).toBe("Unsaved changes")
    expect(text("g1e-scope-previous-check")).toBe("Last check · Version 1")
    expect(api.createGenieOneEvalScope).toHaveBeenCalledTimes(1)
    expect(api.saveGenieOneEvalScope).not.toHaveBeenCalled()
    await click("g1e-scope-save")
    expect(api.saveGenieOneEvalScope).toHaveBeenCalledOnce()
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledTimes(3)
    expect(text("g1e-scope-header-version")).toBe("Version 2")
    expect(props.onCreated).toHaveBeenCalledExactlyOnceWith(SCOPE_ID)
  })

  it("never displays another scope's group or an optimistic access result for this version", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: {
      scope_id: "different", scope_version: 2, asking_group: { name: "Different group" }, identity: "observed", assets: [],
    } })
    await open()
    expect(text("g1e-your-scope-group-read-value")).toBe("Couldn’t check access")
    expect(text("g1e-scope-yours")).not.toContain("Different group")
    expect(q("g1e-your-scope-group-read")?.closest("details")).toBeNull()
  })

  it("wi_ux2_11 retries an invalid group read without saving or checking the scope again", async () => {
    const data = { scope_id: SCOPE_ID, scope_version: 2, asking_group: { name: "Sales readers" }, identity: "observed",
      checked_at: "", assets: RESOLUTION_EXAMPLE.assets.map(({ kind, ref }) => ({
        kind, ref, status: "readable", missing: [], grant_sql: [], owner: null, owner_kind: null, app_read: null,
      })) }
    api.getGenieOneEvalScopeAccess.mockResolvedValueOnce({ built: true, data: { ...data, assets: [null] } })
      .mockResolvedValueOnce({ built: true, data })
    await open()
    expect(text("g1e-your-scope-group-read-value")).toBe("Couldn’t check access")
    expect(text("g1e-scope-yours")).not.toContain("Sales readers")
    await click("g1e-scope-retry-access")
    expect(text("g1e-your-scope-group-read-value")).toBe("2 of 2 · 1 the app can't read")
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(2)
    expect(api.resolveGenieOneEvalScope).not.toHaveBeenCalled()
    expect(api.saveGenieOneEvalScope).not.toHaveBeenCalled()
  })
})

describe("A3 the picker says when it holds picks it hasn't saved (pre-walk review 2)", () => {
  it("A3 a new scope's first pick is unsaved; a save that lands is not", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS })
    api.createGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 1 } })
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(1) })
    const onUnsavedChange = vi.fn()
    await render(<ScopePicker scopeId={null} {...props} onUnsavedChange={onUnsavedChange} />)
    if (q("g1e-scope-assets-view-list") && !q("g1e-scope-assets-search")) await click("g1e-scope-assets-view-list")
    expect(onUnsavedChange.mock.calls.at(-1)?.[0] ?? false).toBe(false)
    await type("g1e-scope-name", "Finance revenue")
    expect(onUnsavedChange.mock.calls.at(-1)?.[0]).toBe(true)
    await addAsset("finance")
    expect(onUnsavedChange.mock.calls.at(-1)?.[0]).toBe(true)
    await click("g1e-scope-save")
    expect(onUnsavedChange.mock.calls.at(-1)?.[0]).toBe(false)
  })
})

describe("ScopePicker: no red text before any input (parity P1 6; round 2 re-review P1)", () => {
  it("wi_ux2_11 a new scope says nothing about its name until the name is edited", async () => {
    await open(null)
    expect(q("g1e-scope-id-problem")).toBeNull()
    expect(document.body.querySelector(".text-danger, .text-danger-foreground")).toBeNull()
    await type("g1e-scope-name", "Finance revenue")
    await type("g1e-scope-name", "")
    expect(q("g1e-scope-id-problem")?.textContent).toBe(NAME_BLANK_TEXT)
    expect(get("g1e-scope-id-problem").classList).toContain("text-danger-foreground")
  })
})

describe("ScopePicker: pick, save and resolve (W-05, AC-05)", () => {
  it("wi_m3g_16 each pick shows once, Save creates then resolves, and readiness is that version's", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: [...SCOPE_ASSET_OPTIONS, SCOPE_ASSET_OPTIONS[2]] })
    api.createGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 1 } })
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(1) })
    await open(null)
    await type("g1e-scope-name", "Finance revenue")
    // No Scope ID box: the ID comes from the name, and nothing is said about it before anything is typed.
    expect(q("g1e-scope-id")).toBeNull()
    expect(q("g1e-scope-id-problem")).toBeNull()
    await addAsset("finance")
    // The same metric view listed twice: the first Add picks it, the second is off.
    const mvRows = qa("g1e-scope-asset").filter((el) => el.dataset.ref === "main.demo.mv_revenue")
    expect(mvRows).toHaveLength(2)
    await clickEl(get("g1e-scope-asset-add", mvRows[0]))
    expect((get("g1e-scope-asset-add", mvRows[1]) as HTMLButtonElement).disabled).toBe(true)
    await clickEl(get("g1e-scope-asset-add", mvRows[1]))
    expect(chipKeys()).toEqual(["domain:finance", "metric_view:main.demo.mv_revenue"])

    const zone = vi.spyOn(Intl.DateTimeFormat.prototype, "resolvedOptions").mockReturnValue({ timeZone: "Asia/Kolkata" } as Intl.ResolvedDateTimeFormatOptions)
    await click("g1e-scope-save")
    zone.mockRestore()
    // api 1.18: generate refuses a scope with no time zone, so a new one carries the browser's.
    expect(api.createGenieOneEvalScope).toHaveBeenCalledWith({
      scope_id: "finance-revenue",
      definition: {
        name: "Finance revenue",
        // The stored name is the tag key's last segment, its case as written.
        domains: [{ domain_id: null, tag_key: "finance", name: "finance" }],
        assets: [{ kind: "metric_view", ref: "main.demo.mv_revenue" }],
        user_timezone: "Asia/Kolkata",
      },
    })
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledWith("finance-revenue", { resolvedAt: null, isCurrent: expect.any(Function) })
    // The resolve is stored on version 1 itself, so a new scope is version 1.
    expect(text("g1e-scope-header-version")).toBe("Version 1")
    expect(q("g1e-scope-readiness")).not.toBeNull()
    expect(text("g1e-scope-plan-status")).toBe(NO_PLAN_SAVED_TEXT)
    expect(props.onCreated).toHaveBeenCalledWith("finance-revenue")
    // The wizard replaces this picker with the saved route. Only the destination reads access.
    expect(api.getGenieOneEvalScopeAccess).not.toHaveBeenCalled()
    await click("g1e-scope-plan")
    expect(props.onOpenPlan).toHaveBeenCalledWith("finance-revenue")
  })

  it.each([[null, "the browser's"], ["Asia/Kolkata", "Asia/Kolkata"]] as const)(
    "lane Q26i (pre-walk review 2 A21) an existing scope with time zone %s saves %s", async (stored, sent) => {
      api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scopeAt(2, { definition: { ...SCOPE_EXAMPLE.definition, user_timezone: stored } }) })
      api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 3 } })
      api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(3) })
      await open()
      await addAsset("main.demo.orders")
      await click("g1e-scope-save")
      const body = (api.saveGenieOneEvalScope.mock.calls[0] as [string, { definition: Record<string, unknown> }])[1].definition
      expect(body.user_timezone).toBe(stored == null ? Intl.DateTimeFormat().resolvedOptions().timeZone : sent)
    })

  it("wi_m3g_16 an existing scope saves a new version with PUT and keeps its domain as stored", async () => {
    const storedDomain = { domain_id: "00000000-0000-4000-8000-000000000001", tag_key: "finance", name: "Finance" }
    // Configuration this screen doesn't edit, none of it the defaults, so a body that drops any of it is caught.
    const loaded = {
      ...SCOPE_EXAMPLE.definition, domains: [storedDomain], personas: ["analyst"], owners: ["finance-owners"], rubric_items: ["cites the source"],
      user_timezone: "UTC", asset_cap: 250, cost_cap: { asks: 17, model_calls: 19 },
    }
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scopeAt(2, { definition: loaded }) })
    api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 3 } })
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(3) })
    await open()
    expect(text("g1e-scope-header-name")).toBe("Finance revenue")
    expect(text("g1e-scope-header-id")).toBe(SCOPE_ID)
    expect(text("g1e-scope-header-version")).toBe("Version 2")
    expect(text("g1e-scope-plan-status")).toBe("Plan v1")
    expect(chipKeys()).toEqual(["domain:finance", "genie_agent:0123456789abcdef0123456789abcdef", "metric_view:main.demo.mv_revenue"])
    await clickEl(get("g1e-scope-chip-remove", qa("g1e-scope-chip")[1]))
    await addAsset("main.demo.orders")
    await click("g1e-scope-save")
    expect(api.createGenieOneEvalScope).not.toHaveBeenCalled()
    expect(api.saveGenieOneEvalScope).toHaveBeenCalledTimes(1)
    // The round trip, field by field: every input field as loaded, except this screen's two, and nothing server-owned.
    const body = (api.saveGenieOneEvalScope.mock.calls[0] as [string, { definition: Record<string, unknown> }])[1].definition
    const screen = { domains: [storedDomain], assets: [{ kind: "metric_view", ref: "main.demo.mv_revenue" }, { kind: "table", ref: "main.demo.orders" }] }
    for (const key of SCOPE_INPUT_KEYS) {
      expect(body[key], key).toEqual(key === "domains" || key === "assets" ? screen[key] : loaded[key])
    }
    for (const key of SCOPE_SERVER_KEYS) expect(body, key).not.toHaveProperty(key)
    expect(Object.keys(body).sort()).toEqual([...SCOPE_INPUT_KEYS].sort())
    expect(text("g1e-scope-header-version")).toBe("Version 3")
    // A new version has no plan until one is saved on it.
    expect(text("g1e-scope-plan-status")).toBe(NO_PLAN_SAVED_TEXT)
    expect(planOpen()).toBe(true)
  })

  it("wi_m3g_16 an asset list error keeps the picks", async () => {
    await newScopeWithPicks()
    api.listGenieOneEvalScopeAssets.mockRejectedValue(apiError(500, null, "boom detail"))
    await click("g1e-scope-assets-kind-table")
    expect(q("g1e-scope-assets-error")!.textContent).toContain(ASSETS_LOAD_ERROR_TEXT)
    expect(document.body.textContent).not.toContain("boom detail")
    expect(chipKeys()).toEqual(["domain:finance", "metric_view:main.demo.mv_revenue"])
    expect(isDisabled("g1e-scope-save")).toBe(false)
    // 403 and 502 keep them too.
    api.listGenieOneEvalScopeAssets.mockRejectedValue(apiError(403))
    await click("g1e-scope-assets-kind-view")
    expect(props.onForbidden).toHaveBeenCalled()
    api.listGenieOneEvalScopeAssets.mockRejectedValue(apiError(502))
    await click("g1e-scope-assets-kind-schema")
    expect(q("g1e-scope-assets-upstream")).not.toBeNull()
    expect(chipKeys()).toHaveLength(2)
  })
})

describe("ScopePicker: a new scope's name from its picks (AC-WI-UX2-11.18)", () => {
  // A domain's name is its tag key as written (the Domains API's name is a resource path).
  const DOMAINS: ScopeAssetOption[] = [
    { kind: "domain", ref: "Finance", name: "domains/0000-synthetic-1" },
    { kind: "domain", ref: "Sales", name: "domains/0000-synthetic-2" },
  ]

  it("AC-WI-UX2-11.18 with picks and no typed name, the name reads from the picks, and ✎ Name opens a rename field", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: DOMAINS })
    await open(null)
    await addAsset("Finance")
    await addAsset("Sales")
    expect(text("g1e-scope-header-name")).toBe("Finance + Sales")
    expect(q("g1e-scope-name")).toBeNull()
    expect(text("g1e-scope-rename")).toBe(RENAME_LABEL)
    await click("g1e-scope-rename")
    expect((get("g1e-scope-name") as HTMLInputElement).value).toBe("Finance + Sales")
  })

  it("AC-WI-UX2-11.18 the scope ID comes from the name the picks gave, and a typed name replaces it", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: DOMAINS })
    api.createGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: "finance-sales", version: 1 } })
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(1) })
    await open(null)
    await addAsset("Finance")
    await addAsset("Sales")
    await click("g1e-scope-save")
    expect(api.createGenieOneEvalScope).toHaveBeenCalledWith(expect.objectContaining({
      scope_id: "finance-sales",
      definition: expect.objectContaining({ name: "Finance + Sales" }),
    }))
  })

  const summary = (scope_id: string) => ({ ...SCOPE_SUMMARY_EXAMPLE, scope_id })

  it("walk W14: a name from the picks whose ID a listed scope has is made free (… 2, then … 3)", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: DOMAINS })
    api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [summary("finance"), summary("finance-2")] })
    api.createGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: "finance-3", version: 1 } })
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(1) })
    await open(null)
    await addAsset("Finance")
    expect(text("g1e-scope-header-name")).toBe("Finance 3")
    await click("g1e-scope-save")
    expect(api.createGenieOneEvalScope).toHaveBeenCalledWith(expect.objectContaining({ scope_id: "finance-3", definition: expect.objectContaining({ name: "Finance 3" }) }))
  })

  it("walk W14: a typed name that's taken names a free one, one press away; nothing blocks Save", async () => {
    api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [summary("finance-revenue")] })
    await newScopeWithPicks()
    expect(text("g1e-scope-name-taken")).toContain("A scope with this name already exists. “Finance revenue 2” is free.")
    expect(isDisabled("g1e-scope-save")).toBe(false)
    await click("g1e-scope-name-use-free")
    expect(q("g1e-scope-name-taken")).toBeNull()
    expect((get("g1e-scope-name") as HTMLInputElement).value).toBe("Finance revenue 2")
  })

  it("walk W14: a create refused as scope_exists (the list didn't know it) moves a picked name to a free one and writes nothing", async () => {
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: DOMAINS })
    api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [] })
    api.createGenieOneEvalScope.mockRejectedValueOnce(apiError(409, { detail: "exists", code: "scope_exists" }))
    await open(null)
    await addAsset("Finance")
    await click("g1e-scope-save")
    expect(text("g1e-scope-save-error-text")).toBe("A scope with this name already exists.")
    expect(text("g1e-scope-save-renamed")).toBe("The name is now “Finance 2”. Save again to use it.")
    expect(api.resolveGenieOneEvalScope).not.toHaveBeenCalled()
    api.createGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: "finance-2", version: 1 } })
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(1) })
    await click("g1e-scope-save")
    expect(api.createGenieOneEvalScope).toHaveBeenLastCalledWith(expect.objectContaining({ scope_id: "finance-2" }))
  })
})

describe("ScopePicker: the first view is the tree (AC-WI-UX2-11.15)", () => {
  it("AC-WI-UX2-11.15 a new scope opens on the checkbox tree, with the flat List one click away", async () => {
    await render(<ScopePicker scopeId={null} {...props} />)
    expect(q("g1e-scope-tree")).not.toBeNull()
    expect(q("g1e-scope-assets-search")).toBeNull()
    await click("g1e-scope-assets-view-list")
    expect(q("g1e-scope-assets-search")).not.toBeNull()
  })
})

describe("ScopePicker: save errors and gates (R-04)", () => {
  it("wi_m3g_16 Save is disabled with nothing picked", async () => {
    await open(null)
    await type("g1e-scope-name", "Finance revenue")
    expect(isDisabled("g1e-scope-save")).toBe(true)
    expect(get("g1e-scope-save").dataset.reason).toBe(PICK_SOMETHING_TEXT)
    // The tooltip reads it on hover.
    await act(async () => { get("g1e-scope-save").parentElement!.parentElement!.dispatchEvent(new MouseEvent("mouseover", { bubbles: true })) })
    expect(document.querySelector('[role="tooltip"]')?.textContent).toBe(PICK_SOMETHING_TEXT)
    await addAsset("main.demo.orders")
    expect(isDisabled("g1e-scope-save")).toBe(false)
    // A name whose ID would be a problem keeps it off too, and says so under the name.
    await type("g1e-scope-name", "assets")
    expect(q("g1e-scope-id")).toBeNull()
    expect(text("g1e-scope-id-problem")).toBe("assets is reserved")
    expect(isDisabled("g1e-scope-save")).toBe(true)
    await type("g1e-scope-name", "")
    expect(text("g1e-scope-id-problem")).toBe("Give the scope a name.")
    expect(isDisabled("g1e-scope-save")).toBe(true)
    await click("g1e-scope-save")
    expect(api.createGenieOneEvalScope).not.toHaveBeenCalled()
  })

  it("wi_m3g_16 Save sends once", async () => {
    const reply = deferred<unknown>()
    const resolution = deferred<unknown>()
    api.createGenieOneEvalScope.mockReturnValue(reply.promise)
    api.resolveGenieOneEvalScope.mockReturnValue(resolution.promise)
    await newScopeWithPicks()
    await click("g1e-scope-save")
    expect(isDisabled("g1e-scope-save")).toBe(true)
    expect(text("g1e-scope-save")).toBe("Saving scope…")
    expect(q("g1e-scope-saved")).toBeNull()
    await click("g1e-scope-save")
    await clickEl(get("g1e-scope-save"))
    expect(api.createGenieOneEvalScope).toHaveBeenCalledTimes(1)
    reply.resolve({ built: true, data: { scope_id: SCOPE_ID, version: 1 } })
    await flush()
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledTimes(1)
    expect(text("g1e-scope-save")).toBe("Checking data…")
    expect(text("g1e-scope-saved")).toBe("Saved")
    expect(planOpen()).toBe(false)
    resolution.resolve({ built: true, data: resolveReply(1) })
    await flush()
    expect(text("g1e-scope-saved")).toBe("Saved and checked")
    expect(isDisabled("g1e-scope-save")).toBe(false)
  })

  it("gives a next step on a slow save, then removes it without claiming success", async () => {
    const reply = deferred<unknown>()
    api.createGenieOneEvalScope.mockReturnValueOnce(reply.promise)
    await newScopeWithPicks()
    vi.useFakeTimers()
    try {
      await act(async () => get("g1e-scope-save").click())
      expect(q("g1e-pending-help")).toBeNull()
      await act(async () => { vi.advanceTimersByTime(10000) })
      expect(text("g1e-pending-help")).toContain("Keep this page open")
      expect(q("g1e-scope-saved")).toBeNull()
      await act(async () => { reply.reject(fastApi422()) })
      expect(q("g1e-pending-help")).toBeNull()
      expect(api.createGenieOneEvalScope).toHaveBeenCalledOnce()
    } finally {
      vi.useRealTimers()
    }
  })

  it("checks an uncertain create without repeating it, and keeps the selection when that read fails", async () => {
    await newScopeWithPicks()
    api.createGenieOneEvalScope.mockRejectedValueOnce(new TypeError("offline"))
    api.getGenieOneEvalScope.mockRejectedValueOnce(apiError(504)).mockResolvedValueOnce({ built: true, data: scopeAt(1) })
    await click("g1e-scope-save")
    expect(api.getGenieOneEvalScope).toHaveBeenCalledWith(SCOPE_ID)
    expect(chipKeys()).toHaveLength(2)
    expect(isDisabled("g1e-scope-save")).toBe(true)
    expect(q("g1e-scope-saved")).toBeNull()
    await click("g1e-scope-check-save")
    await expectStale()
    expect(api.createGenieOneEvalScope).toHaveBeenCalledOnce()
    expect(api.resolveGenieOneEvalScope).not.toHaveBeenCalled()
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(2)
  })

  it("offers another save only after reading the original scope version, not while the read is pending", async () => {
    await open()
    await clickEl(get("g1e-scope-chip-remove", qa("g1e-scope-chip")[1]))
    const latest = deferred<unknown>()
    api.saveGenieOneEvalScope.mockRejectedValueOnce(apiError(408))
    api.getGenieOneEvalScope.mockReturnValueOnce(latest.promise)
    await click("g1e-scope-save")
    expect(text("g1e-scope-save")).toBe("Checking save…")
    expect(isDisabled("g1e-scope-save")).toBe(true)
    await act(async () => latest.resolve({ built: true, data: SCOPE_EXAMPLE }))
    expect(isDisabled("g1e-scope-save")).toBe(false)
    expect(text("g1e-scope-save-error-text")).toContain("confirm")
    expect(api.saveGenieOneEvalScope).toHaveBeenCalledOnce()
    expect(api.resolveGenieOneEvalScope).not.toHaveBeenCalled()
  })

  it("wi_m3g_16 each save error shows its code's copy", async () => {
    await newScopeWithPicks()
    // The read after a lost 5xx confirmation finds no scope at the requested ID.
    api.getGenieOneEvalScope.mockRejectedValueOnce(apiError(404)).mockRejectedValueOnce(apiError(404))
    const cases: [unknown, string][] = [
      [apiError(409, { detail: "Scope finance-revenue already exists <b>x</b>", code: "scope_exists" }), "A scope with this name already exists."],
      [apiError(422, { detail: "d", code: "scope_empty", field: "definition.domains, definition.assets" }), PICK_SOMETHING_TEXT],
      [apiError(422, { detail: "d", code: "scope_id_reserved", field: "scope_id" }), "assets is reserved; choose another scope ID"],
      [fastApi422(), SCOPE_SAVE_ERROR_TEXT],
      [apiError(409, { detail: "secret", code: "made_up_code" }), SCOPE_SAVE_ERROR_TEXT],
      [apiError(500, null, "boom detail"), SCOPE_SAVE_ERROR_TEXT],
    ]
    for (const [error, copy] of cases) {
      api.createGenieOneEvalScope.mockRejectedValueOnce(error)
      await click("g1e-scope-save")
      expect(text("g1e-scope-save-error-text")).toBe(copy)
      expect(q("g1e-scope-open-existing") != null).toBe(copy === "A scope with this name already exists.")
      if (q("g1e-scope-open-existing")) {
        await click("g1e-scope-open-existing")
        expect(props.onOpenScope).toHaveBeenCalledWith("finance-revenue")
      }
      // The picks stay, and nothing resolves.
      expect(chipKeys()).toHaveLength(2)
      expect(api.resolveGenieOneEvalScope).not.toHaveBeenCalled()
    }
    expect(document.body.textContent).not.toMatch(/secret|boom detail|<b>x<\/b>/)

    api.createGenieOneEvalScope.mockResolvedValueOnce({ built: false, detail: "nb" })
    await click("g1e-scope-save")
    expect(text("g1e-scope-save-error-text")).toBe(SCOPES_NOT_BUILT_TEXT)

    api.createGenieOneEvalScope.mockRejectedValueOnce(apiError(502, null, "upstream detail"))
    await click("g1e-scope-save")
    expect(q("g1e-scope-save-upstream")!.textContent).toContain(UPSTREAM_TITLE)
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(2)
    expect(document.body.textContent).not.toContain("upstream detail")

    api.createGenieOneEvalScope.mockRejectedValueOnce(apiError(403))
    await click("g1e-scope-save")
    expect(props.onForbidden).toHaveBeenCalledOnce()
    expect(chipKeys()).toHaveLength(2)
    expect(api.resolveGenieOneEvalScope).not.toHaveBeenCalled()
  })

  it("wi_m3g_16 a save reply for another scope fails closed", async () => {
    api.createGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: "someone-else", version: 1 } })
    await newScopeWithPicks()
    await click("g1e-scope-save")
    await expectStale()
    expect(api.resolveGenieOneEvalScope).not.toHaveBeenCalled()
    expect(q("g1e-scope-header")).toBeNull()
    // Load the latest after a refused create opens that scope fresh, and writes nothing.
    await click("g1e-scope-load-latest")
    expect(props.onOpenScope).toHaveBeenCalledWith("finance-revenue")
    expect(api.createGenieOneEvalScope).toHaveBeenCalledTimes(1)
    await tearDown(); setUp()

    // A create answered at any version but exactly 1.
    api.createGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: "finance-revenue", version: 2 } })
    await newScopeWithPicks()
    await click("g1e-scope-save")
    await expectStale()
    expect(api.resolveGenieOneEvalScope).not.toHaveBeenCalled()
    await tearDown(); setUp()

    // PUT: anything but exactly the shown version + 1: no advance, or a skipped version.
    for (const version of [2, 4]) {
      api.saveGenieOneEvalScope.mockClear()
      api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version } })
      await open()
      await click("g1e-scope-save")
      await expectStale()
      expect(api.saveGenieOneEvalScope).toHaveBeenCalledTimes(1)
      expect(api.resolveGenieOneEvalScope).not.toHaveBeenCalled()
      expect(text("g1e-scope-header-version")).toBe("Version 2")
      await tearDown(); setUp()
    }
  })
})

describe("ScopePicker: resolve and readiness (R-05, AC-06, AC-07)", () => {
  it("wi_m3g_16 readiness shows each count and the forecast share", async () => {
    await open()
    const value = (id: string) => text(`g1e-your-scope-${id}-value`)
    // FC-1 (F-147 recheck): the example lists one asset no_metadata_access, so the Assets line counts it, as "The app can
    // read 1 of 2" does: one readable set.
    expect(value("assets")).toBe("2 · 1 the app can't read · 1 certified metric view · 1 table")
    expect(value("routes")).toBe("1 Genie Agent")
    expect(value("app-read")).toBe("1 of 2")
    expect(value("keys")).toBe("1 of 2")
    expect(value("forecast")).toBe(NOT_FORECAST_TEXT)
    expect(text("g1e-your-scope-undescribed")).toBe("1 table’s description couldn’t be checked")
    expect(value("pages")).toBe("Not counted")
    const certs = qa("g1e-scope-resolved-asset-cert").map((el) => el.textContent)
    expect(certs).toEqual(["Certified in Unity Catalog", "Certification unknown"])
    await tearDown(); setUp()

    api.getGenieOneEvalScope.mockResolvedValue({
      built: true,
      data: scopeAt(2, {
        readiness: { ...READINESS_EXAMPLE, pages: 3, forecast_governed_or_trusted_share: { value: null, label: "Proposed" } },
        resolution: { ...RESOLUTION_EXAMPLE, assets: [{ ...RESOLUTION_EXAMPLE.assets[0], certification: { status: "stamped" as never, source: null } }] },
      }),
    })
    await open()
    expect(text("g1e-your-scope-forecast-value")).toBe(NOT_FORECAST_TEXT)
    expect(text("g1e-your-scope-pages-value")).toBe("3")
    // A status outside the enum shows its code, never "Not certified".
    expect(text("g1e-scope-resolved-asset-cert")).toBe("stamped")
  })

  it("wi_m3g_16 unreadable and excluded assets are listed", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({
      built: true,
      data: scopeAt(2, {
        resolution: {
          ...RESOLUTION_EXAMPLE,
          excluded: [
            { kind: "domain", ref: "hr", reason: "tags_unreadable" },
            { kind: "genie_agent", ref: "fedcba9876543210fedcba9876543210", reason: "no_metadata_access" },
          ],
        },
      }),
    })
    await open()
    const rows = qa("g1e-scope-resolved-asset")
    expect(rows.map((r) => q("g1e-scope-resolved-asset-ref", r)!.textContent)).toEqual(["mv_revenue", "orders"])
    expect(q("g1e-scope-resolved-asset-no-access", rows[0])).toBeNull()
    expect(q("g1e-scope-resolved-asset-no-access", rows[1])!.textContent).toBe("No read access")  // The Access column's plain words
    // All three still count. The unlisted agent belongs to the resolver, not the app's metadata check.
    expect(text("g1e-your-scope-app-read-value")).toBe("1 of 2")
    expect(text("g1e-your-scope-assets-value")).toBe("3 · 1 the app can't read · 1 other unreadable · 1 certified metric view · 1 table")
    expect(get("g1e-your-scope-assets").closest("details")).toBeNull()
    // Excluded is one group per kind and reason, its assets named (or by kind and short ID), never the kind word alone.
    const excluded = qa("g1e-scope-excluded-group")
    expect(excluded.map((e) => q("g1e-scope-excluded-group-line", e)!.textContent)).toEqual([
      `1 domain · Governed tags couldn't be read`, `1 Genie Agent · ${NO_METADATA_ACCESS_TEXT}`])
    expect(excluded.map((e) => q("g1e-scope-excluded-item", e)!.textContent)).toEqual(["hr", "Genie Agent …76543210"])
  })

  it("wi_ux2_11 Access is the Access step's count for the identity picked, never only the resolver's (ux-spec Screen 2)", async () => {
    const asset = (ref: string, kind: ResolvedAsset["kind"], status: "readable" | "not_confirmed") =>
      ({ kind, ref, owner: null, owner_kind: null, status, missing: [], grant_sql: [], app_read: kind === "genie_agent" ? "ok" : null }) as const
    const access = (scopeVersion: number) => ({
      built: true,
      data: {
        scope_id: SCOPE_ID, scope_version: scopeVersion, identity: "observed", checked_at: "2026-11-16T10:00:00Z",
        assets: [asset("main.demo.mv_revenue", "metric_view", "readable"), asset("main.demo.orders", "table", "readable"),
                 asset("b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6", "genie_agent", "not_confirmed")],
      },
    })
    const resolution = { ...RESOLUTION_EXAMPLE, assets: RESOLUTION_EXAMPLE.assets.map((a) => ({ ...a, status: "ok" as const })) }
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scopeAt(2, { resolution, readiness: { ...READINESS_EXAMPLE, no_metadata_access: 0 } }) })
    api.getGenieOneEvalScopeAccess.mockResolvedValue(access(2))
    await open()
    expect(text("g1e-your-scope-group-read-value")).toBe("2 of 2 · incomplete check")
    expect(text("g1e-your-scope-source-issues")).toBe("1 Genie Agent check unconfirmed")
    expect(q("g1e-your-scope-source-issues")?.closest("details")).toBeNull()
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledWith(SCOPE_ID)

    // An access check of another version isn't this one's: the resolver's figure stands.
    await tearDown()
    setUp()
    api.getGenieOneEvalScopeAccess.mockResolvedValue(access(1))
    await open()
    expect(text("g1e-your-scope-app-read-value")).toBe(`${READINESS_EXAMPLE.assets} of ${READINESS_EXAMPLE.assets}`)
  })

  it("wi_m3g_16 scope_too_large uses the body's count and cap", async () => {
    api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 3 } })
    api.resolveGenieOneEvalScope.mockRejectedValue(apiError(422, { detail: "resolves to 731 assets, over 500 <i>x</i>", code: "scope_too_large", count: 731, cap: 450 }))
    await open()
    expect(q("g1e-scope-readiness")).not.toBeNull()
    expect(planOpen()).toBe(true)
    await click("g1e-scope-save")
    expect(text("g1e-scope-too-large")).toBe("731 assets: narrow it to 450 or fewer. Try a sub-domain.")
    // Nothing from the earlier resolution shows as current, and the plan step is closed.
    expect(q("g1e-scope-readiness")).toBeNull()
    expect(planOpen()).toBe(false)
    expect(document.body.textContent).not.toContain("<i>x</i>")
  })

  it("wi_m3g_16 an empty resolution closes the plan step", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({
      built: true,
      data: scopeAt(2, { resolution: { ...RESOLUTION_EXAMPLE, assets: [] }, readiness: { ...READINESS_EXAMPLE, assets: 0, no_metadata_access: 0 } }),
    })
    await open()
    expect(text("g1e-scope-resolution-empty")).toBe(EMPTY_RESOLUTION_TEXT)
    expect(text("g1e-your-scope-assets-value")).toBe("0 · 1 certified metric view · 0 tables")
    expect(planOpen()).toBe(false)
    await click("g1e-scope-plan")
    expect(props.onOpenPlan).not.toHaveBeenCalled()
  })

  it("wi_m3g_16 readiness is never an earlier version's", async () => {
    api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 3 } })
    // Stored as version 2: older than the version 3 just saved.
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(2) })
    await open()
    await click("g1e-scope-save")
    expect(q("g1e-scope-readiness")).toBeNull()
    expect(text("g1e-scope-header-version")).toBe("Version 3")
    // The stale state, with no retry: a resolve is never re-sent.
    expect(q("g1e-scope-resolve-retry")).toBeNull()
    await expectStale()
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledTimes(1)
    // Load the latest: a fresh open, validated as a first load, which reopens the actions. No write is sent.
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scopeAt(4) })
    await click("g1e-scope-load-latest")
    expect(q("g1e-scope-stale")).toBeNull()
    expect(text("g1e-scope-header-version")).toBe("Version 4")
    expect(q("g1e-scope-readiness")).not.toBeNull()
    expect(planOpen()).toBe(true)
    expect(api.saveGenieOneEvalScope).toHaveBeenCalledTimes(1)
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledTimes(1)
  })

  it("wi_m3g_16 a resolve reply for another version fails closed", async () => {
    const wrong: ScopeResolveResponse[] = [
      resolveReply(2, { scope_id: "someone-else" }),
      resolveReply(2, { resolution: { ...RESOLUTION_EXAMPLE, scope_version: 1 } }),
      resolveReply(2, { readiness: { ...READINESS_EXAMPLE, scope_version: 3 } }),
      resolveReply(2, { resolution: { ...RESOLUTION_EXAMPLE, scope_id: "someone-else" } }),
      resolveReply(2, { resolution: { ...RESOLUTION_EXAMPLE, error: { code: "scope_too_large", count: 9, cap: 1 } } }),
      // UNRESOLVED is version 2, so its resolve is stored on exactly 2: not 1 (an older one), not 3
      // (a version the resolve never writes).
      resolveReply(1),
      resolveReply(3),
    ]
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: UNRESOLVED })
    for (const reply of wrong) {
      api.resolveGenieOneEvalScope.mockClear()
      api.resolveGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: reply })
      await open()
      await click("g1e-scope-resolve")
      expect(q("g1e-scope-readiness")).toBeNull()
      expect(q("g1e-scope-resolved-asset")).toBeNull()
      await expectStale()
      expect(api.resolveGenieOneEvalScope).toHaveBeenCalledTimes(1)
      await tearDown(); setUp()
    }
  })

  it.each([
    ["warehouse_not_configured", "No SQL warehouse is set up for Genie One Eval in this deployment, so the scope can't be resolved. An admin sets one in the app's configuration."],
    ["user_token_missing", "The app couldn't read the scope as you: it isn't allowed to act on your behalf in this workspace. An admin turns on user authorization for the app."],
    // Lane M24j (api 1.153): a generate run reads the version's resolution, so the resolve waits for it.
    ["generate_running", "Generation is already queued or running for this scope. If nothing is running, try again in a moment."],
  ] as const)("lane Q26i (pre-walk review 2 A24) resolve's %s says why, with Try again", async (code, words) => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: UNRESOLVED })
    await open()
    api.resolveGenieOneEvalScope.mockRejectedValueOnce(apiError(409, { detail: "server words", code }))
    await click("g1e-scope-resolve")
    expect(q("g1e-scope-resolve-error")!.textContent).toContain(words)
    expect(q("g1e-scope-resolve-error")!.textContent).not.toContain("server words")
    expect(q("g1e-scope-resolve-retry")).not.toBeNull()
  })

  it("wi_m3g_16 a resolve error shows its state with Try again", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: UNRESOLVED })
    await open()
    api.resolveGenieOneEvalScope.mockRejectedValueOnce(fastApi422())
    await click("g1e-scope-resolve")
    expect(q("g1e-scope-resolve-error")!.textContent).toContain(SCOPE_RESOLVE_ERROR_TEXT)
    api.resolveGenieOneEvalScope.mockRejectedValueOnce(apiError(404))
    await click("g1e-scope-resolve-retry")
    expect(text("g1e-scope-resolve-not-found")).toBe(SCOPE_NOT_FOUND_TEXT)
    await tearDown(); setUp()

    await open()
    api.resolveGenieOneEvalScope.mockRejectedValueOnce(apiError(502, null, "upstream detail"))
    await click("g1e-scope-resolve")
    expect(q("g1e-scope-resolve-upstream")).not.toBeNull()
    expect(document.body.textContent).not.toContain("upstream detail")
    api.resolveGenieOneEvalScope.mockResolvedValueOnce({ built: false, detail: "nb" })
    await click("g1e-scope-resolve-upstream-retry")
    expect(text("g1e-scope-resolve-not-built")).toBe(SCOPES_NOT_BUILT_TEXT)
    await tearDown(); setUp()

    await open()
    api.resolveGenieOneEvalScope.mockRejectedValueOnce(apiError(403))
    await click("g1e-scope-resolve")
    expect(props.onForbidden).toHaveBeenCalledOnce()
    expect(planOpen()).toBe(false)
  })
})

describe("ScopePicker: opening a scope (R-06)", () => {
  it("wi_m3g_16 opening a scope shows each error state", async () => {
    api.getGenieOneEvalScope.mockReturnValueOnce(new Promise(() => {}))
    await open()
    expect(q("g1e-scope-picker")!.dataset.state).toBe("loading")
    await tearDown(); setUp()

    api.getGenieOneEvalScope.mockRejectedValueOnce(apiError(404))
    await open()
    expect(text("g1e-scope-picker-not-found-text")).toBe(SCOPE_NOT_FOUND_TEXT)
    await click("g1e-scope-picker-not-found-back")
    expect(props.onBackToBenchmarks).toHaveBeenCalledOnce()
    await tearDown(); setUp()

    api.getGenieOneEvalScope.mockRejectedValueOnce(apiError(403))
    await open()
    expect(props.onForbidden).toHaveBeenCalledOnce()
    expect(q("g1e-scope-picker")!.dataset.state).toBe("forbidden")
    await tearDown(); setUp()

    api.getGenieOneEvalScope.mockResolvedValueOnce({ built: false, detail: "nb" })
    await open()
    expect(text("g1e-scope-picker-not-built-text")).toBe(SCOPES_NOT_BUILT_TEXT)
    await click("g1e-scope-picker-not-built-back")
    expect(props.onBackToBenchmarks).toHaveBeenCalledTimes(2)
    await tearDown(); setUp()

    api.getGenieOneEvalScope.mockRejectedValueOnce(apiError(502, null, "upstream detail"))
    await open()
    expect(q("g1e-scope-picker-upstream")!.textContent).toContain(UPSTREAM_TITLE)
    expect(document.body.textContent).not.toContain("upstream detail")
    await tearDown(); setUp()

    api.getGenieOneEvalScope.mockRejectedValueOnce(apiError(500, null, "boom detail"))
    await open()
    expect(q("g1e-scope-picker-error")!.textContent).toContain(SCOPE_LOAD_ERROR_TEXT)
    expect(document.body.textContent).not.toContain("boom detail")
    await click("g1e-scope-picker-retry")
    expect(text("g1e-scope-header-name")).toBe("Finance revenue")
  })

  it("wi_m3g_16 an unresolved scope offers Resolve", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: UNRESOLVED })
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(2) })
    await open()
    expect(chipKeys()).toHaveLength(3)
    expect(q("g1e-scope-unresolved")!.textContent).toContain(NOT_RESOLVED_TEXT)
    expect(text("g1e-scope-plan-status")).toBe(NO_PLAN_SAVED_TEXT)
    expect(planOpen()).toBe(false)
    await click("g1e-scope-resolve")
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledWith(SCOPE_ID, { resolvedAt: null, isCurrent: expect.any(Function) })
    const watching = api.resolveGenieOneEvalScope.mock.calls[0][1].isCurrent
    expect(watching()).toBe(true)
    expect(q("g1e-scope-readiness")).not.toBeNull()
    expect(text("g1e-scope-header-version")).toBe("Version 2") // Resolved in place
    expect(planOpen()).toBe(true)
    await tearDown()
    setUp()
    expect(watching()).toBe(false)
  })

  it("wi_m3g_16 an empty definition can't be saved", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({
      built: true,
      data: scope({ definition: { ...SCOPE_EXAMPLE.definition, domains: [], assets: [] }, resolution: null, readiness: null, plan: null }),
    })
    await open()
    expect(text("g1e-scope-definition-empty")).toBe(EMPTY_DEFINITION_TEXT)
    expect(chipKeys()).toHaveLength(0)
    expect(isDisabled("g1e-scope-save")).toBe(true)
    await click("g1e-scope-save")
    expect(api.saveGenieOneEvalScope).not.toHaveBeenCalled()
  })

  it("wi_m3g_16 a newer version is offered, never merged", async () => {
    api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [{ ...SCOPE_SUMMARY_EXAMPLE, version: 3 }] })
    await open()
    expect(q("g1e-scope-newer")!.textContent).toContain(NEWER_VERSION_TEXT)
    expect(get("g1e-scope-newer").closest("details")).toBeNull()
    expect(q("g1e-scope-saved")).toBeNull()
    expect(get("g1e-scope-save").getAttribute("aria-describedby")?.split(" ")).toContain(get("g1e-scope-newer").id)
    expect(text("g1e-scope-header-version")).toBe("Version 2")
    // Edits stay off.
    expect(qa("g1e-scope-asset-add").every((b) => (b as HTMLButtonElement).disabled)).toBe(true)
    expect(qa("g1e-scope-chip-remove").every((b) => (b as HTMLButtonElement).disabled)).toBe(true)
    expect(isDisabled("g1e-scope-save")).toBe(true)
    expect(planOpen()).toBe(false)

    // Open latest reads version 3 as it is: its own picks, not version 2's.
    const latest = scopeAt(3, { definition: { ...SCOPE_EXAMPLE.definition, version: 3, domains: [], assets: [{ kind: "table", ref: "main.demo.orders" }] } })
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: latest })
    await click("g1e-scope-open-latest")
    expect(q("g1e-scope-newer")).toBeNull()
    expect(text("g1e-scope-header-version")).toBe("Version 3")
    expect(chipKeys()).toEqual(["table:main.demo.orders"])
    expect(isDisabled("g1e-scope-save")).toBe(false)
  })

  it("wi_ux2_11 a stored pick is named in words: a table by its name, two of one name by schema, a Genie Agent by words; never its ID or path", async () => {
    const definition = { ...SCOPE_EXAMPLE.definition, version: 2, domains: [], assets: [
      { kind: "table", ref: "main.finance.orders" },
      { kind: "table", ref: "main.sales.orders" },
      { kind: "genie_agent", ref: "0123456789abcdef0123456789abcdef" },
    ] } as Scope["definition"]
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scopeAt(2, { definition }) })
    await open()
    expect(qa("g1e-scope-chip-label").map((el) => el.textContent)).toEqual(["orders (finance)", "orders (sales)", "a Genie Agent"])
    expect(qa("g1e-scope-chip-remove").map((el) => el.getAttribute("aria-label"))).toEqual(["Remove orders (finance)", "Remove orders (sales)", "Remove a Genie Agent"])
    expect(document.body.textContent).not.toMatch(/0123456789abcdef|main\.(finance|sales)\./)
  })

  it("wi_m3g_16 a scope reply for another scope fails closed", async () => {
    const wrong: Scope[] = [
      scope({ scope_id: "someone-else", definition: { ...SCOPE_EXAMPLE.definition, name: "LEAKED NAME" } }),
      scope({ definition: { ...SCOPE_EXAMPLE.definition, scope_id: "someone-else", name: "LEAKED NAME" } }),
      scope({ version: 1.5 as number, definition: { ...SCOPE_EXAMPLE.definition, name: "LEAKED NAME" } }),
    ]
    for (const body of wrong) {
      api.getGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: body })
      await open()
      expect(q("g1e-scope-picker-error")).not.toBeNull()
      expect(document.body.textContent).not.toContain("LEAKED NAME")
      expect(q("g1e-scope-chip")).toBeNull()
      await tearDown(); setUp()
    }
    // A stored readiness of another version refuses the whole scope: an error card, no Plan.
    api.getGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: scopeAt(2, { readiness: { ...READINESS_EXAMPLE, scope_version: 1 } }) })
    await open()
    expect(q("g1e-scope-picker-error")).not.toBeNull()
    expect(q("g1e-scope-readiness")).toBeNull()
    expect(q("g1e-scope-plan")).toBeNull()
    expect(q("g1e-scope-save")).toBeNull()
  })

  it("wi_m3g_16 upstream names and refs render as text and wrap", async () => {
    const long = "<script>x</script>" + "n".repeat(300)
    api.getGenieOneEvalScope.mockResolvedValue({
      built: true,
      data: scopeAt(2, { definition: { ...SCOPE_EXAMPLE.definition, name: long, assets: [{ kind: "table", ref: long }] } }),
    })
    await open()
    for (const id of ["g1e-scope-header-name", "g1e-scope-chip-label"]) {
      const el = qa(id).find((e) => e.textContent === long)
      expect(el, id).toBeDefined()
      expect(el!.className.split(" ")).toEqual(expect.arrayContaining(["min-w-0", "wrap-anywhere"]))
    }
    expect(document.querySelector("script")).toBeNull()
  })
})

// F-092-6:er's probes (scratch/er/f092-r2-{picker,resolve}-recovery-*-e08168bf.log),
// as named regressions. A server another writer advances: each save stores the next version, and a resolve stores
// its resolution on the latest version.
describe("wi_m3g_16 P1-6 recovery after a version refusal: one stale state, Load the latest, no write re-sent", () => {
  /** The server: `version` is the latest stored; another writer bumps it between the user's open and their write. */
  function serverAt(start: number, resolvedAtStart: boolean) {
    const state = { version: start, resolved: resolvedAtStart }
    api.getGenieOneEvalScope.mockImplementation(async () => ({
      built: true, data: state.resolved ? scopeAt(state.version) : scopeAt(state.version, { resolution: null, readiness: null, plan: null }),
    }))
    api.listGenieOneEvalScopes.mockImplementation(async () => ({ built: true, data: [{ ...SCOPE_SUMMARY_EXAMPLE, version: state.version, resolved: state.resolved }] }))
    api.saveGenieOneEvalScope.mockImplementation(async () => { state.version += 1; state.resolved = false; return { built: true, data: { scope_id: SCOPE_ID, version: state.version } } })
    api.resolveGenieOneEvalScope.mockImplementation(async () => { state.resolved = true; return { built: true, data: resolveReply(state.version) } })
    return state
  }
  const writes = () => api.saveGenieOneEvalScope.mock.calls.length + api.resolveGenieOneEvalScope.mock.calls.length + api.createGenieOneEvalScope.mock.calls.length

  it("wi_m3g_16 regression (the reviewer's picker probe): a save refused after another writer, then Load the latest opens the latest, with no PUT in between", async () => {
    const server = serverAt(2, true)
    await open()
    expect(text("g1e-scope-header-version")).toBe("Version 2")
    server.version = 3 // another writer
    await click("g1e-scope-save")
    expect(api.saveGenieOneEvalScope).toHaveBeenCalledTimes(1)
    await expectStale()
    const atRefusal = writes()
    // The probe pressed Save again and made version 5: now nothing is sent.
    await click("g1e-scope-save")
    expect(writes()).toBe(atRefusal)
    await click("g1e-scope-load-latest")
    expect(writes()).toBe(atRefusal)
    // The latest (version 4, from the refused save) opens, validated as a first load, and Save is open again.
    expect(q("g1e-scope-stale")).toBeNull()
    expect(text("g1e-scope-header-version")).toBe("Version 4")
    expect(isDisabled("g1e-scope-save")).toBe(false)
  })

  it("wi_m3g_16 regression (the reviewer's resolve probe): a resolve refused after another writer is never re-sent, and Load the latest opens the latest", async () => {
    const server = serverAt(2, false)
    await open()
    expect(q("g1e-scope-unresolved")).not.toBeNull()
    server.version = 3 // another writer
    await click("g1e-scope-resolve")
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledTimes(1)
    await expectStale()
    // The probe pressed Try again and made version 5: there is no Try again now, and nothing is sent.
    expect(q("g1e-scope-resolve-retry")).toBeNull()
    const atRefusal = writes()
    await click("g1e-scope-load-latest")
    expect(writes()).toBe(atRefusal)
    // The refused resolve stored its resolution on the other writer's version 3, adding none.
    expect(text("g1e-scope-header-version")).toBe("Version 3")
    expect(q("g1e-scope-readiness")).not.toBeNull()
    expect(planOpen()).toBe(true)
  })

  it("wi_m3g_16 a reload that doesn't validate stays stale, with Load the latest still the only way out", async () => {
    const server = serverAt(2, true)
    await open()
    server.version = 3
    await click("g1e-scope-save")
    await expectStale()
    // The reload reads a scope whose identities disagree: refused, so still stale.
    api.getGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: scopeAt(4, { readiness: { ...READINESS_EXAMPLE, scope_version: 1 } }) })
    await click("g1e-scope-load-latest")
    expect(text("g1e-scope-stale-text")).toBe(STALE_TEXT)
    expect(q("g1e-scope-picker-error")).toBeNull()
    expect(q("g1e-scope-save")).toBeNull()
    expect(api.saveGenieOneEvalScope).toHaveBeenCalledTimes(1)
    // A reload that validates leaves.
    await click("g1e-scope-load-latest")
    expect(q("g1e-scope-stale")).toBeNull()
    expect(text("g1e-scope-header-version")).toBe("Version 4")
  })

  it("wi_m3g_16 unsaved picks are kept, never sent, and re-applied only by choice", async () => {
    const server = serverAt(2, true)
    await open()
    await clickEl(get("g1e-scope-chip-remove", qa("g1e-scope-chip")[1]))
    const edited = chipKeys()
    server.version = 3
    await click("g1e-scope-save")
    await expectStale()
    expect(qa("g1e-scope-unsaved-item")).toHaveLength(edited.length)
    await click("g1e-scope-load-latest")
    // The latest shows its own picks; the user's are listed, not applied, not sent.
    expect(chipKeys()).not.toEqual(edited)
    expect(qa("g1e-scope-carried-item")).toHaveLength(edited.length)
    expect(api.saveGenieOneEvalScope).toHaveBeenCalledTimes(1)
    await click("g1e-scope-reapply")
    expect(chipKeys()).toEqual(edited)
    expect(q("g1e-scope-carried")).toBeNull()
    expect(api.saveGenieOneEvalScope).toHaveBeenCalledTimes(1)
  })

  it("wi_m3g_16 Open latest after a failed save keeps a rename alone until discarded, without claiming it was saved", async () => {
    const list = deferred<unknown>()
    const dirty = vi.fn()
    api.listGenieOneEvalScopes.mockReturnValueOnce(list.promise)
    api.saveGenieOneEvalScope.mockRejectedValueOnce(apiError(422))
    await render(<ScopePicker scopeId={SCOPE_ID} {...props} onUnsavedChange={dirty} />)
    await click("g1e-scope-rename")
    await type("g1e-scope-rename-name", "My rename")
    await click("g1e-scope-save")
    expect(q("g1e-scope-save-error")).not.toBeNull()
    await act(async () => list.resolve({ built: true, data: [{ ...SCOPE_SUMMARY_EXAMPLE, version: 3 }] }))
    api.getGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: scopeAt(3, {
      definition: { ...SCOPE_EXAMPLE.definition, version: 3, name: "Other edit" },
    }) })
    await click("g1e-scope-open-latest")
    expect(text("g1e-scope-header-name")).toBe("Other edit")
    expect(text("g1e-scope-carried")).toContain("My rename")
    expect(q("g1e-scope-saved")).toBeNull()
    expect(dirty).toHaveBeenLastCalledWith(true)
    expect(isDisabled("g1e-scope-save")).toBe(true)
    await click("g1e-scope-discard")
    expect(text("g1e-scope-header-name")).toBe("Other edit")
    expect(q("g1e-scope-carried")).toBeNull()
    expect(dirty).toHaveBeenLastCalledWith(false)
    expect(writes()).toBe(1)
  })

  it("wi_m3g_16 keeps a lost-confirmation rename through a failed reload and reapplies only that field", async () => {
    await open()
    await click("g1e-scope-rename")
    await type("g1e-scope-rename-name", "My rename")
    const latest = scopeAt(3, { definition: { ...SCOPE_EXAMPLE.definition, version: 3,
      domains: [], assets: [{ kind: "table", ref: "main.demo.orders" }], user_timezone: "UTC" } })
    api.saveGenieOneEvalScope.mockRejectedValueOnce(apiError(504))
    api.getGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: latest })
      .mockResolvedValueOnce({ built: true, data: scopeAt(3, { scope_id: "other" }) })
      .mockResolvedValue({ built: true, data: latest })
    await click("g1e-scope-save")
    await expectStale()
    expect(text("g1e-scope-unsaved")).toContain("My rename")
    await click("g1e-scope-load-latest")
    expect(text("g1e-scope-unsaved")).toContain("My rename")
    expect(q("g1e-scope-reapply")).toBeNull()
    await click("g1e-scope-load-latest")
    expect(text("g1e-scope-carried")).toContain("My rename")
    expect(text("g1e-scope-carried")).not.toMatch(/nothing has been sent/i)
    await click("g1e-scope-reapply")
    expect(chipKeys()).toEqual(["table:main.demo.orders"])
    expect(text("g1e-scope-changes")).toBe("Changes: renamed")
    expect(writes()).toBe(1)
    api.saveGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: { scope_id: SCOPE_ID, version: 4 } })
    api.resolveGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: resolveReply(4) })
    await click("g1e-scope-save")
    expect(api.saveGenieOneEvalScope).toHaveBeenLastCalledWith(SCOPE_ID, { definition: expect.objectContaining({
      name: "My rename", assets: latest.definition.assets, user_timezone: "UTC",
    }) })
  })

  it("wi_m3g_16 won't let a late newer-version notice bypass a pending or failed confirmation check", async () => {
    const list = deferred<unknown>()
    const read = deferred<unknown>()
    api.listGenieOneEvalScopes.mockReturnValueOnce(list.promise)
    await open()
    await click("g1e-scope-rename")
    await type("g1e-scope-rename-name", "My rename")
    api.saveGenieOneEvalScope.mockRejectedValueOnce(apiError(504))
    api.getGenieOneEvalScope.mockReturnValueOnce(read.promise)
    await click("g1e-scope-save")
    await act(async () => list.resolve({ built: true, data: [{ ...SCOPE_SUMMARY_EXAMPLE, version: 3 }] }))
    expect.soft(document.querySelector('[data-testid="g1e-scope-open-latest"]:enabled')).toBeNull()
    await act(async () => read.reject(apiError(502)))
    expect(q("g1e-scope-check-save")).not.toBeNull()
    expect(document.querySelector('[data-testid="g1e-scope-open-latest"]:enabled')).toBeNull()
    expect(writes()).toBe(1)
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(2)
  })

  it("wi_m3g_16 a create with lost confirmation keeps its draft even if the ID now exists", async () => {
    await newScopeWithPicks()
    api.createGenieOneEvalScope.mockRejectedValueOnce(apiError(504))
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scopeAt(2, {
      definition: { ...SCOPE_EXAMPLE.definition, name: "Other scope", domains: [], assets: [{ kind: "table", ref: "main.demo.orders" }] },
    }) })
    await click("g1e-scope-save")
    await expectStale()
    await click("g1e-scope-load-latest")
    expect(text("g1e-scope-header-name")).toBe("Other scope")
    expect(text("g1e-scope-carried")).toContain("Finance revenue")
    expect(chipKeys()).toEqual(["table:main.demo.orders"])
    expect(props.onCreated).not.toHaveBeenCalled()
    expect(props.onOpenScope).not.toHaveBeenCalled()
    expect(writes()).toBe(1)
  })

  it("wi_m3g_16 reopens a confirmed create in place after a failed check and stale edit", async () => {
    api.createGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: { scope_id: SCOPE_ID, version: 1 } })
    api.resolveGenieOneEvalScope.mockRejectedValueOnce(fastApi422())
    await newScopeWithPicks()
    await click("g1e-scope-save")
    await click("g1e-scope-rename")
    await type("g1e-scope-rename-name", "New name")
    api.saveGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: { scope_id: SCOPE_ID, version: 3 } })
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scopeAt(3) })
    await click("g1e-scope-save")
    await click("g1e-scope-load-latest")
    expect(props.onCreated).not.toHaveBeenCalled()
    expect(props.onOpenScope).not.toHaveBeenCalled()
    expect(text("g1e-scope-header-version")).toBe("Version 3")
    expect(text("g1e-scope-carried")).toContain("New name")
    await click("g1e-scope-reapply")
    expect(text("g1e-scope-changes")).toBe("Changes: renamed")
    expect(writes()).toBe(3)
  })
})

describe("wi_ux2_11 Choose: the tree and Your scope side by side (AC-WI-UX2-11.2, 11.4, 11.5)", () => {
  it("wi_ux2_11 the tree's pane and Your scope are two panes; no imported-set hint under the picker (W4)", async () => {
    await open()
    const panes = get("g1e-scope-panes")
    expect(panes.children).toHaveLength(2)
    expect(q("g1e-scope-assets", panes.children[0] as HTMLElement)).not.toBeNull()
    expect(q("g1e-scope-imported-hint")).toBeNull()
    expect(document.body.textContent).not.toContain("span domains")
    const yours = get("g1e-scope-yours")
    expect(yours.contains(get("g1e-scope-chip"))).toBe(true)
    expect(yours.contains(get("g1e-your-scope"))).toBe(true)
    expect(yours.contains(get("g1e-scope-plan"))).toBe(true)
    // Your scope stays in view while the asset panel scrolls, in two columns.
    expect(yours.className).toContain("lg:sticky")
  })

  it("wi_ux2_11 while the tree loads and while the scope resolves, both say Counting…, never 0", async () => {
    const assets = deferred<unknown>()
    api.listGenieOneEvalScopeAssets.mockReturnValue(assets.promise)
    const resolved = deferred<unknown>()
    api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 3 } })
    api.resolveGenieOneEvalScope.mockReturnValue(resolved.promise)
    await open()
    expect(text("g1e-scope-assets-counting")).toBe(COUNTING_TEXT)
    await click("g1e-scope-save")
    expect(get("g1e-your-scope").dataset.state).toBe("counting")
    for (const id of ["assets", "readable", "keys"]) expect(text(`g1e-your-scope-${id}-value`)).toBe(COUNTING_TEXT)
    expect(document.body.textContent).not.toMatch(/\b0 of\b/)
    await act(async () => { resolved.resolve({ built: true, data: resolveReply(3) }); await flush() })
    expect(get("g1e-your-scope").dataset.state).toBe("ready")
    await act(async () => { assets.resolve({ built: true, data: SCOPE_ASSET_OPTIONS }); await flush() })
    expect(q("g1e-scope-assets-counting")).toBeNull()
  })

  it("wi_ux2_11 (D1, the human, 2026-12-01) a Genie Agent is never picked: the routes row names none, and nothing by ID is shown", async () => {
    // An agent is found from the scope's tables (the reverse reach), never ticked into the scope. The picker has
    // no way to add one, so a save of table picks reads no routes; the agent found from a table is shown by its name.
    api.createGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 1 } })
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(1) })
    await newScopeWithPicks()
    await click("g1e-scope-save")
    expect(text("g1e-your-scope-routes-value")).toBe(NO_ROUTES_TEXT)
    expect(get("g1e-scope-yours").textContent).not.toMatch(/[0-9a-f]{32}/)
  })

  it("wi_ux2_11 a stored agent pick, which has no name, is counted as a route, not shown by its ID", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({
      built: true,
      data: scopeAt(2, { definition: { ...SCOPE_EXAMPLE.definition, version: 2, assets: [{ kind: "genie_agent", ref: "0123456789abcdef0123456789abcdef" }] } }),
    })
    await open()
    expect(text("g1e-your-scope-routes-value")).toBe("1 Genie Agent")
    expect(get("g1e-scope-yours").textContent).not.toMatch(/[0-9a-f]{32}/)
  })

  it("wi_ux2_11 over the cap: the count and cap beside a closed Continue", async () => {
    api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 3 } })
    api.resolveGenieOneEvalScope.mockRejectedValue(apiError(422, { detail: "over", code: "scope_too_large", count: 731, cap: 450 }))
    await open()
    await click("g1e-scope-save")
    const why = get("g1e-scope-too-large")
    expect(why.textContent).toBe("731 assets: narrow it to 450 or fewer. Try a sub-domain.")
    expect(why.parentElement!.contains(get("g1e-scope-plan"))).toBe(true)
    expect(planOpen()).toBe(false)
  })

  it("wi_ux2_11 ✎ Name renames a saved scope: Save sends the new name and keeps the rest", async () => {
    api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 3 } })
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(3) })
    await open()
    expect(text("g1e-scope-header-name")).toBe("Finance revenue")
    // A resolved saved scope opens with Plan available; renaming makes Save the one to do next.
    expect(planOpen()).toBe(true)
    expect(text("g1e-scope-rename")).toBe(RENAME_LABEL)

    await click("g1e-scope-rename")
    expect((get("g1e-scope-rename-name") as HTMLInputElement).value).toBe("Finance revenue")
    await type("g1e-scope-rename-name", "Finance and Sales")
    expect(get("g1e-scope-save").getAttribute("data-reason")).toBeNull()
    await click("g1e-scope-save")

    expect(api.saveGenieOneEvalScope).toHaveBeenCalledTimes(1)
    const body = (api.saveGenieOneEvalScope.mock.calls[0] as [string, { definition: Record<string, unknown> }])[1].definition
    expect(body.name).toBe("Finance and Sales")
    // The picks are untouched by a rename.
    expect(body.assets).toEqual(SCOPE_EXAMPLE.definition.assets)
    // Back to the read view, now on the new name and the new version.
    expect(q("g1e-scope-rename-name")).toBeNull()
    expect(text("g1e-scope-header-name")).toBe("Finance and Sales")
    expect(text("g1e-scope-header-version")).toBe("Version 3")
  })

  it("wi_ux2_11 Cancel rename restores the loaded name and sends nothing", async () => {
    await open()
    await click("g1e-scope-rename")
    await type("g1e-scope-rename-name", "Throwaway")
    await click("g1e-scope-rename-cancel")
    expect(q("g1e-scope-rename-name")).toBeNull()
    expect(text("g1e-scope-header-name")).toBe("Finance revenue")
    expect(api.saveGenieOneEvalScope).not.toHaveBeenCalled()
  })

  it("wi_ux2_11 a blank name closes Save with a reason", async () => {
    await open()
    await click("g1e-scope-rename")
    await type("g1e-scope-rename-name", "   ")
    expect(text("g1e-scope-name-blank")).toBe(NAME_BLANK_TEXT)
    expect(get("g1e-scope-save").getAttribute("data-reason")).toBe(NAME_BLANK_TEXT)
    expect(isDisabled("g1e-scope-save")).toBe(true)
    await click("g1e-scope-save")
    expect(api.saveGenieOneEvalScope).not.toHaveBeenCalled()
  })
})

describe("wi_ux2_11 the inform-only cap hint (AC-WI-UX2-11.5)", () => {
  const openWithCap = (cap: number) => {
    api.getGenieOneEvalScope.mockResolvedValue({
      built: true,
      data: scopeAt(2, { definition: { ...SCOPE_EXAMPLE.definition, version: 2, domains: [], assets: [], asset_cap: cap } }),
    })
    return open()
  }

  it("wi_ux2_11 picking over the cap shows the estimate without blocking Save or forcing the too-large block", async () => {
    await openWithCap(5)
    await addAsset("main.demo")  // a schema with child_count 12, over the cap of 5
    const hint = text("g1e-scope-cap-hint")
    expect(hint).toContain("About 12 assets")
    expect(hint).toContain("cap of 5")
    // Inform-only: Save stays open (there's a pick to save) and the hard too-large block isn't shown — only resolve sets that.
    expect(isDisabled("g1e-scope-save")).toBe(false)
    expect(q("g1e-scope-too-large")).toBeNull()
  })

  it("wi_ux2_11 an estimate within the cap shows no hint", async () => {
    await openWithCap(500)
    await addAsset("main.demo")  // 12 assets, well under 500
    expect(q("g1e-scope-cap-hint")).toBeNull()
  })

  it("wi_ux2_11 no hint until something is picked", async () => {
    await openWithCap(5)
    expect(q("g1e-scope-cap-hint")).toBeNull()
  })
})

describe("wi_ux2_11 editing an existing scope: the Changes line and the version Save makes (AC-WI-UX2-11.11)", () => {
  it("wi_ux2_11 an edit shows what it changes and saves as the version the scope ends at", async () => {
    api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 3 } })
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(3) })
    await open()
    expect(q("g1e-scope-changes")).toBeNull()
    expect(text("g1e-scope-save")).toBe("Save and check data")
    await clickEl(get("g1e-scope-chip-remove", qa("g1e-scope-chip")[1]))
    await addAsset("main.demo.orders")
    expect(text("g1e-scope-changes")).toBe("Changes: +1 table, −1 Genie Agent")
    // The save is version 3 and its resolve is stored on it, so the scope ends at 3.
    expect(text("g1e-scope-save")).toBe("Save as version 3")
    await click("g1e-scope-save")
    expect(text("g1e-scope-header-version")).toBe("Version 3")
    // Saved: the version shown is the new base, so nothing is a change any more.
    expect(q("g1e-scope-changes")).toBeNull()
  })

  it("wi_ux2_11 a rename alone is a change; undoing a pick is not", async () => {
    await open()
    await click("g1e-scope-rename")
    await type("g1e-scope-rename-name", "Finance and Sales")
    expect(text("g1e-scope-changes")).toBe("Changes: renamed")
    await click("g1e-scope-rename-cancel")
    expect(q("g1e-scope-changes")).toBeNull()
    await clickEl(get("g1e-scope-chip-remove", qa("g1e-scope-chip")[2]))
    expect(text("g1e-scope-changes")).toBe("Changes: −1 metric view")
    await addAsset("main.demo.mv_revenue")
    expect(q("g1e-scope-changes")).toBeNull()
  })

  it("wi_ux2_11 a new scope has no Changes line and saves as before", async () => {
    await newScopeWithPicks()
    expect(q("g1e-scope-changes")).toBeNull()
    expect(text("g1e-scope-save")).toBe("Save and check data")
  })

  it("wi_ux2_11 changes count by kind, added before removed, each kind in the order met", () => {
    const p = (kind: string, ref: string) => ({ key: `${kind}:${ref}`, kind })
    const before = [p("table", "a"), p("table", "b"), p("schema", "s"), p("domain", "d")]
    const after = [p("table", "a"), p("table", "c"), p("table", "e"), p("metric_view", "m"), p("domain", "d")]
    expect(scopeChangesText(before, after, true)).toBe("Changes: +2 tables, +1 metric view, −1 table, −1 schema · renamed")
    expect(scopeChangesText(before, before, false)).toBeNull()
    expect(kindCountText("genie_agent", 2)).toBe("2 Genie Agents")
    expect(kindCountText("catalog", 1)).toBe("1 catalog")
    expect(kindCountText("someday_kind", 3)).toBe("3 someday_kind")
  })
})

describe("wi_ux2_11 exclusions: unchecking inside a picked catalog or schema, deprecated left out by default (AC-WI-UX2-11.3)", () => {
  const DEPRECATED = { status: "deprecated", source: "system.certification_status" } as const
  const MAIN: ScopeAssetOption = { kind: "catalog", ref: "main", name: "main", child_count: 3 }
  const DEMO: ScopeAssetOption = { kind: "schema", ref: "main.demo", name: "demo", child_count: 3 }
  const DATA: ScopeAssetOption[] = [
    { kind: "metric_view", ref: "main.demo.mv_revenue", name: "mv_revenue", use_30d: 140 },
    { kind: "table", ref: "main.demo.orders", name: "orders", use_30d: 1 },
    { kind: "table", ref: "main.demo.invoices_v1", name: "invoices_v1", certification: DEPRECATED },
  ]

  beforeEach(() => {
    api.listGenieOneEvalScopeAssets.mockImplementation((query: { kind?: string; under?: string } = {}) => {
      if (query.kind === "catalog") return Promise.resolve({ built: true, data: [MAIN] })
      if (query.under === "main") return Promise.resolve({ built: true, data: [DEMO] })
      if (query.under === "main.demo") return Promise.resolve({ built: true, data: DATA })
      return Promise.resolve({ built: true, data: SCOPE_ASSET_OPTIONS })
    })
  })

  const nodeAt = (ref: string): HTMLElement => {
    const el = qa("g1e-scope-tree-node").find((n) => n.dataset.ref === ref)
    expect(el, ref).toBeDefined()
    return el!
  }
  const box = (ref: string) => get("g1e-scope-tree-node-checkbox", nodeAt(ref)) as HTMLInputElement
  const toggle = (ref: string) => clickEl(box(ref))
  const nameOf = (ref: string) => get("g1e-scope-tree-node-name", nodeAt(ref))
  const deprecatedOf = (ref: string) => q("g1e-scope-tree-node-deprecated", nodeAt(ref))?.textContent ?? null
  const excludingItems = () => qa("g1e-scope-excluding-item").map((el) => el.textContent)
  async function expandDemo() {
    await click("g1e-scope-assets-view-tree")
    await clickEl(get("g1e-scope-tree-node-expand", nodeAt("main")))
    await clickEl(get("g1e-scope-tree-node-expand", nodeAt("main.demo")))
  }
  /** The definition the one create (`{scope_id, definition}`) or save (`id, {definition}`) sent. */
  const sentDefinition = (mock: ReturnType<typeof vi.fn>) => {
    expect(mock).toHaveBeenCalledTimes(1)
    const args = mock.mock.calls[0] as { definition: Record<string, unknown> }[]
    return args[args.length - 1].definition
  }

  it("wi_ux2_11 inside a picked catalog: a deprecated table is struck and left out, unchecking leaves one out, checking puts it back", async () => {
    api.createGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 1 } })
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(1) })
    await open(null)
    await type("g1e-scope-name", "Finance revenue")
    await expandDemo()
    // Nothing picked yet: a deprecated asset is marked, still pickable on its own, and nothing is left out.
    expect(deprecatedOf("main.demo.invoices_v1")).toBe(DEPRECATED_TEXT)
    expect(box("main.demo.invoices_v1").checked).toBe(false)
    expect(q("g1e-scope-excluding")).toBeNull()

    await toggle("main")
    // In with the catalog: the schema is checked and fixed; data assets are checked; the deprecated one is out.
    expect(box("main.demo").checked).toBe(true)
    expect(box("main.demo").disabled).toBe(true)
    expect(box("main.demo.orders").checked).toBe(true)
    expect(box("main.demo.invoices_v1").checked).toBe(false)
    expect(deprecatedOf("main.demo.invoices_v1")).toBe(DEPRECATED_EXCLUDED_TEXT)
    expect(nameOf("main.demo.invoices_v1").className).toContain("line-through")
    expect(text("g1e-scope-excluding")).toBe(`${EXCLUDING_LABEL} invoices_v1`)

    await toggle("main.demo.orders")
    expect(box("main.demo.orders").checked).toBe(false)
    expect(nameOf("main.demo.orders").className).toContain("line-through")
    expect(deprecatedOf("main.demo.orders")).toBeNull()
    expect(excludingItems()).toEqual(["orders", "invoices_v1"])

    // Checking the deprecated one again keeps it, still marked, no longer struck.
    await toggle("main.demo.invoices_v1")
    expect(box("main.demo.invoices_v1").checked).toBe(true)
    expect(deprecatedOf("main.demo.invoices_v1")).toBe(DEPRECATED_TEXT)
    expect(nameOf("main.demo.invoices_v1").className).not.toContain("line-through")
    expect(excludingItems()).toEqual(["orders"])

    await click("g1e-scope-save")
    expect(sentDefinition(api.createGenieOneEvalScope).excludes).toEqual([{ kind: "table", ref: "main.demo.orders" }])
    expect(sentDefinition(api.createGenieOneEvalScope).assets).toEqual([{ kind: "catalog", ref: "main" }])
  })

  it("W1 unchecking a picked tree node removes it, as the Picked panel's × does, and Save closes with nothing left", async () => {
    await open(null)
    await type("g1e-scope-name", "Finance revenue")
    await click("g1e-scope-assets-view-tree")
    await toggle("main")
    expect(chipKeys()).toEqual(["catalog:main"])
    expect(box("main").checked).toBe(true)
    expect(box("main").disabled).toBe(false)
    expect(box("main").getAttribute("aria-label")).toBe("Remove Catalog main")
    await toggle("main")
    expect(chipKeys()).toEqual([])
    expect(box("main").checked).toBe(false)
    expect(isDisabled("g1e-scope-save")).toBe(true)
  })

  it("wi_ux2_11 picking the catalog after expanding it still leaves the deprecated table out; removing the catalog drops its exclusions", async () => {
    api.createGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 1 } })
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(1) })
    await open(null)
    await type("g1e-scope-name", "Finance revenue")
    await expandDemo()
    await toggle("main.demo")
    expect(excludingItems()).toEqual(["invoices_v1"])
    await toggle("main.demo.orders")
    expect(excludingItems()).toEqual(["orders", "invoices_v1"])

    await clickEl(get("g1e-scope-chip-remove", qa("g1e-scope-chip").find((c) => c.dataset.key === "schema:main.demo")!))
    expect(q("g1e-scope-excluding")).toBeNull()
    expect(deprecatedOf("main.demo.invoices_v1")).toBe(DEPRECATED_TEXT)
    // Picked again, what was left out under it comes back with it.
    await toggle("main.demo")
    expect(excludingItems()).toEqual(["orders", "invoices_v1"])

    await clickEl(get("g1e-scope-chip-remove", qa("g1e-scope-chip").find((c) => c.dataset.key === "schema:main.demo")!))
    await toggle("main.demo.mv_revenue")
    expect(chipKeys()).toEqual(["metric_view:main.demo.mv_revenue"])
    await click("g1e-scope-save")
    // Nothing left out: a new scope's definition carries no excludes at all.
    expect(Object.hasOwn(sentDefinition(api.createGenieOneEvalScope), "excludes")).toBe(false)
  })

  /** A saved scope with the `main` catalog picked and `orders` stored as left out. */
  const openWithMain = (excludes: unknown = [{ kind: "table", ref: "main.demo.orders" }]) => {
    const definition = { ...SCOPE_EXAMPLE.definition, version: 2, assets: [{ kind: "catalog", ref: "main" }], excludes } as Scope["definition"]
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scopeAt(2, { definition }) })
    api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 3 } })
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(3) })
    return open()
  }

  it("wi_ux2_11 an opened scope keeps its stored exclusions: shown by name, unchecked in the tree, and nothing is a change", async () => {
    await openWithMain()
    expect(excludingItems()).toEqual(["orders"])
    expect(text("g1e-scope-excluding")).toBe(`${EXCLUDING_LABEL} orders`)
    await expandDemo()
    expect(box("main.demo.orders").checked).toBe(false)
    // Under a catalog the version already holds, a deprecated table keeps what was saved: it's in, and marked.
    expect(box("main.demo.invoices_v1").checked).toBe(true)
    expect(deprecatedOf("main.demo.invoices_v1")).toBe(DEPRECATED_TEXT)
    expect(q("g1e-scope-changes")).toBeNull()
    expect(text("g1e-scope-save")).toBe("Save and check data")
  })

  it("wi_ux2_11 editing exclusions is a change: putting one back is +, leaving a deprecated one out is −, and Save sends them", async () => {
    await openWithMain()
    await expandDemo()
    await toggle("main.demo.orders")
    expect(text("g1e-scope-changes")).toBe("Changes: +1 table")
    expect(q("g1e-scope-excluding")).toBeNull()
    await toggle("main.demo.invoices_v1")
    expect(text("g1e-scope-changes")).toBe("Changes: +1 table, −1 deprecated table")
    expect(text("g1e-scope-save")).toBe("Save as version 3") // The save, resolved in place
    expect(get("g1e-scope-save").className).toContain("gradient")

    await click("g1e-scope-save")
    expect(sentDefinition(api.saveGenieOneEvalScope).excludes).toEqual([{ kind: "table", ref: "main.demo.invoices_v1" }])
    // Saved: the new base, so nothing is a change and what's left out stays.
    expect(q("g1e-scope-changes")).toBeNull()
    expect(excludingItems()).toEqual(["invoices_v1"])
    expect(box("main.demo.invoices_v1").checked).toBe(false)
  })

  it.each([false, true])("wi_ux2_11 re-applies inclusions and exclusions under an unchanged catalog (rename: %s)", async (rename) => {
    await openWithMain()
    await expandDemo()
    await toggle("main.demo.orders")
    await toggle("main.demo.invoices_v1")
    if (rename) {
      await click("g1e-scope-rename")
      await type("g1e-scope-rename-name", "My choices")
    }
    api.saveGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: { scope_id: SCOPE_ID, version: 4 } })
    await click("g1e-scope-save")
    await expectStale()
    const extra = { kind: "metric_view", ref: "main.demo.mv_revenue" } as const
    const latest = scopeAt(4, { definition: { ...SCOPE_EXAMPLE.definition, name: "Updated", version: 4,
      assets: [{ kind: "catalog", ref: "main" }], excludes: [{ kind: "table", ref: "main.demo.orders" }, extra] } })
    api.getGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: latest })
    await click("g1e-scope-load-latest")
    expect(excludingItems()).toEqual(["orders", "mv_revenue"])
    expect(text("g1e-scope-carried")).toContain("orders")
    expect(text("g1e-scope-carried")).toContain("invoices_v1")
    if (rename) expect(text("g1e-scope-carried")).toContain("My choices")
    await click("g1e-scope-reapply")
    expect(excludingItems()).toEqual(["mv_revenue", "invoices_v1"])
    expect(text("g1e-scope-changes")).toBe(`Changes: +1 table, −1 deprecated table${rename ? " · renamed" : ""}`)
    expect(text("g1e-scope-save")).toBe("Save as version 5")
    expect(api.saveGenieOneEvalScope).toHaveBeenCalledOnce()
    expect(api.resolveGenieOneEvalScope).not.toHaveBeenCalled()
    api.saveGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: { scope_id: SCOPE_ID, version: 5 } })
    api.resolveGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: resolveReply(5) })
    await click("g1e-scope-save")
    expect(api.saveGenieOneEvalScope).toHaveBeenLastCalledWith(SCOPE_ID, { definition: expect.objectContaining({
      name: rename ? "My choices" : "Updated", excludes: [extra, { kind: "table", ref: "main.demo.invoices_v1" }],
    }) })
  })

  it("wi_ux2_11 undoing an exclusion before a rename doesn't overwrite a later editor’s exclusion", async () => {
    await openWithMain([])
    await expandDemo()
    await toggle("main.demo.orders")
    await toggle("main.demo.orders")
    await click("g1e-scope-rename")
    await type("g1e-scope-rename-name", "Just the name")
    expect(text("g1e-scope-changes")).toBe("Changes: renamed")
    api.saveGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: { scope_id: SCOPE_ID, version: 4 } })
    await click("g1e-scope-save")
    api.getGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: scopeAt(4, { definition: {
      ...SCOPE_EXAMPLE.definition, version: 4, assets: [{ kind: "catalog", ref: "main" }],
      excludes: [{ kind: "table", ref: "main.demo.orders" }],
    } }) })
    await click("g1e-scope-load-latest")
    await click("g1e-scope-reapply")
    expect(excludingItems()).toEqual(["orders"])
    expect(text("g1e-scope-changes")).toBe("Changes: renamed")
    expect(api.saveGenieOneEvalScope).toHaveBeenCalledOnce()
  })

  it("wi_ux2_11 a scope saved before exclusions re-saves without them; a stored entry of another kind is ignored", async () => {
    const definition = { ...SCOPE_EXAMPLE.definition } as Record<string, unknown>
    delete definition.excludes
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scopeAt(2, { definition: { ...definition, version: 2 } as Scope["definition"] }) })
    api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 3 } })
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(3) })
    await open()
    expect(q("g1e-scope-excluding")).toBeNull()
    await click("g1e-scope-rename")
    await type("g1e-scope-rename-name", "Finance and Sales")
    await click("g1e-scope-save")
    expect(Object.hasOwn(sentDefinition(api.saveGenieOneEvalScope), "excludes")).toBe(false)

    expect(excludesOf({ excludes: [{ kind: "schema", ref: "main.demo" }, { kind: "table", ref: "" }, null, { kind: "view", ref: "main.demo.v" }] }))
      .toEqual([{ kind: "view", ref: "main.demo.v" }])
    expect(excludesOf(null)).toEqual([])
  })

  /** A resolved asset reached `via` each [kind, ref]; deprecated unless said otherwise. */
  const resolvedAt = (ref: string, via: [InclusionVia, string][], status: CertificationStatus = "deprecated"): ResolvedAsset => ({
    ...RESOLUTION_EXAMPLE.assets[0], ref, kind: "table",
    included_because: via.map(([v, r]) => ({ via: v, ref: r })),
    certification: { status, source: status === "deprecated" ? "system.certification_status" : null },
  })
  const resolvedWith = (version: number, assets: ResolvedAsset[]) =>
    resolveReply(version, { resolution: { ...RESOLUTION_EXAMPLE, scope_version: version, assets } })
  const sentDefinitions = (mock: ReturnType<typeof vi.fn>) =>
    mock.mock.calls.map((args) => (args[args.length - 1] as { definition: Record<string, unknown> }).definition)

  it("wi_ux2_11 keeps a newly picked catalog’s exclusions and explicit deprecated put-back through Open latest", async () => {
    const list = deferred<unknown>()
    api.listGenieOneEvalScopes.mockReturnValueOnce(list.promise)
    await open()
    await expandDemo()
    await toggle("main")
    await toggle("main.demo.orders")
    await toggle("main.demo.invoices_v1")
    expect(excludingItems()).toEqual(["orders"])
    await act(async () => list.resolve({ built: true, data: [{ ...SCOPE_SUMMARY_EXAMPLE, version: 3 }] }))
    api.getGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: scopeAt(3) })
    await click("g1e-scope-open-latest")
    expect(chipKeys()).not.toContain("catalog:main")
    expect(text("g1e-scope-carried")).toContain("orders")
    expect(text("g1e-scope-carried")).toContain("Put back: invoices_v1")
    await click("g1e-scope-reapply")
    expect(chipKeys()).toContain("catalog:main")
    expect(excludingItems()).toEqual(["orders"])
    expect(api.saveGenieOneEvalScope).not.toHaveBeenCalled()
    api.saveGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: { scope_id: SCOPE_ID, version: 4 } })
    api.resolveGenieOneEvalScope.mockResolvedValueOnce({ built: true,
      data: resolvedWith(4, [resolvedAt("main.demo.invoices_v1", [["catalog", "main"]])]) })
    await click("g1e-scope-save")
    expect(sentDefinition(api.saveGenieOneEvalScope).excludes).toEqual([{ kind: "table", ref: "main.demo.orders" }])
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledOnce()
  })

  it("wi_ux2_11 item 26: after resolving, deprecated assets the tree never showed under a newly picked catalog are left out once, with Put back", async () => {
    api.createGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 1 } })
    // Each resolve is stored on the version it resolves: create 1, resolve 1, the
    // leave-out save 2, resolve 2, the Put back save 3, resolve 3.
    api.saveGenieOneEvalScope
      .mockResolvedValueOnce({ built: true, data: { scope_id: SCOPE_ID, version: 2 } })
      .mockResolvedValueOnce({ built: true, data: { scope_id: SCOPE_ID, version: 3 } })
    api.resolveGenieOneEvalScope
      .mockResolvedValueOnce({ built: true, data: resolvedWith(1, [
        resolvedAt("main.demo.orders", [["catalog", "main"]], "none"),
        resolvedAt("main.demo.invoices_v1", [["catalog", "main"]]),
        resolvedAt("main.sales.ledger_old", [["catalog", "main"]]),
        resolvedAt("main.sales.shared_old", [["catalog", "main"], ["domain", "finance"]]),
      ]) })
      .mockResolvedValueOnce({ built: true, data: resolvedWith(2, [resolvedAt("main.demo.invoices_v1", [["catalog", "main"]])]) })
      .mockResolvedValueOnce({ built: true, data: resolvedWith(3, [resolvedAt("main.sales.ledger_old", [["catalog", "main"]])]) })
    await open(null)
    await type("g1e-scope-name", "Finance revenue")
    await expandDemo()
    await toggle("main")
    // Checked again in the tree: kept in after resolving too.
    await toggle("main.demo.invoices_v1")
    await click("g1e-scope-save")

    // Only the never-shown one reached through the new catalog alone; one also reached by a domain stays in.
    expect(sentDefinition(api.createGenieOneEvalScope)).not.toHaveProperty("excludes")
    expect(sentDefinitions(api.saveGenieOneEvalScope)).toHaveLength(1)
    expect(sentDefinitions(api.saveGenieOneEvalScope)[0].excludes).toEqual([{ kind: "table", ref: "main.sales.ledger_old" }])
    expect(api.saveGenieOneEvalScope).toHaveBeenCalledWith(SCOPE_ID, expect.anything())
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledTimes(2)
    expect(text("g1e-scope-left-deprecated-text")).toBe("Left out 1 deprecated asset")
    expect(text("g1e-scope-excluding")).toBe(`${EXCLUDING_LABEL} ledger_old`)
    expect(q("g1e-scope-changes")).toBeNull()
    expect(q("g1e-scope-stale")).toBeNull()

    // Put back is an edit, saved as the next version; the catalog is stored now, so nothing is left out again.
    await click("g1e-scope-put-back")
    expect(q("g1e-scope-left-deprecated")).toBeNull()
    expect(q("g1e-scope-excluding")).toBeNull()
    expect(text("g1e-scope-changes")).toBe("Changes: +1 deprecated table")
    expect(text("g1e-scope-save")).toBe("Save as version 3")
    await click("g1e-scope-save")
    expect(sentDefinitions(api.saveGenieOneEvalScope)).toHaveLength(2)
    expect(sentDefinitions(api.saveGenieOneEvalScope)[1].excludes).toEqual([])
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledTimes(3)
    expect(q("g1e-scope-left-deprecated")).toBeNull()
  })

  it("wi_ux2_11 item 26: never under a stored catalog, and no second resolve when nothing is deprecated", async () => {
    await openWithMain()
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolvedWith(3, [resolvedAt("main.sales.ledger_old", [["catalog", "main"]])]) })
    await click("g1e-scope-rename")
    await type("g1e-scope-rename-name", "Finance and Sales")
    await click("g1e-scope-save")
    expect(api.saveGenieOneEvalScope).toHaveBeenCalledTimes(1)
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledTimes(1)
    expect(q("g1e-scope-left-deprecated")).toBeNull()

    expect(deprecatedToLeaveOut(resolvedWith(2, [resolvedAt("main.a", [["catalog", "main"]], "certified")]).resolution, new Set(["catalog:main"]), new Set())).toEqual([])
    const found = deprecatedToLeaveOut(resolvedWith(2, [
      resolvedAt("main.demo.a", [["schema", "main.demo"], ["catalog", "main"]]),
      resolvedAt("main.demo.b", [["explicit", "main.demo.b"], ["catalog", "main"]]),
      resolvedAt("main.demo.c", [["genie_agent", "ab".repeat(16)]]),
      resolvedAt("main.demo.d", [["catalog", "main"]]),
      resolvedAt("other.x.e", [["catalog", "other"]]),
    ]).resolution, new Set(["catalog:main", "schema:main.demo"]), new Set(["table:main.demo.d"]))
    expect(found).toEqual([{ exclude: { kind: "table", ref: "main.demo.a" }, holders: ["schema:main.demo", "catalog:main"] }])
  })

  it("wi_ux2_11 the words: kinds counted as deprecated, and the resolution's reason for a left-out asset", () => {
    expect(leftOutDeprecatedText(2)).toBe("Left out 2 deprecated assets")
    expect(kindCountText("table", 2, true)).toBe("2 deprecated tables")
    expect(scopeChangesText([], [], false, { left: [{ kind: "table", deprecated: true }, { kind: "view", deprecated: false }], back: [] }))
      .toBe("Changes: −1 deprecated table, −1 view")
    expect(excludedReasonText("excluded_by_user")).toBe("Excluded when choosing")
    expect(excludedReasonText("no_visible_tagged_assets")).toBe("No asset the app can see carries this tag")
    expect(excludedReasonText("tags_unreadable")).toBe("Governed tags couldn't be read")
    expect(isDeprecated({ certification: DEPRECATED })).toBe(true)
    expect(isDeprecated({ certification: null })).toBe(false)
    expect(isDeprecated({ certification: { status: "certified", source: "certified_tag" } })).toBe(false)
  })
})

interface GateState {
  name: string
  scopeId?: string | null
  arrange?: () => void
  /** What a user does once the step shows, to reach the state. */
  reach?: () => Promise<void>
  /** Proof the state rendered: an element's test ID. */
  shows: string
  primaries: string[]
  /** Why a state shows other than exactly one primary, or a dead end without its own next action. */
  why?: string
  deadEnd?: { state: string; reason: string; action: string }
}

/** New scope's Choose step, each state above; the other steps are NewScopeWizard's legs. */
const CHOOSE_STATES: GateState[] = [
  { name: "a new scope, nothing picked", scopeId: null, shows: "g1e-scope-name", primaries: ["Save and check data"] },
  { name: "a new scope with picks", reach: newScopeWithPicks, scopeId: null, shows: "g1e-scope-chip", primaries: ["Save and check data"] },
  { name: "a saved scope, unchanged", shows: "g1e-scope-readiness", primaries: ["Plan"] },
  { name: "a saved scope, edited", reach: () => addAsset("main.demo.orders"), shows: "g1e-scope-changes", primaries: ["Save as version 3"] },
  { name: "the tree loading", arrange: () => api.listGenieOneEvalScopeAssets.mockReturnValue(new Promise(() => {})), shows: "g1e-scope-assets-counting", primaries: ["Plan"] },
  { name: "opening a scope", arrange: () => api.getGenieOneEvalScope.mockReturnValue(new Promise(() => {})), shows: "g1e-scope-picker", primaries: [], why: "nothing while loading" },
  {
    name: "opening a scope fails", arrange: () => api.getGenieOneEvalScope.mockRejectedValue(apiError(500, null, "boom detail")), shows: "g1e-scope-picker-error",
    primaries: [], why: "Try again isn't filled, as on the run and home screens", deadEnd: { state: "g1e-scope-picker-error", reason: SCOPE_LOAD_ERROR_TEXT, action: "Try again" },
  },
  {
    name: "opening a scope that isn't there", arrange: () => api.getGenieOneEvalScope.mockRejectedValue(apiError(404)), shows: "g1e-scope-picker-not-found",
    primaries: [], why: "a dead end: its way back to the scopes list is a link, not a filled primary",
    deadEnd: { state: "g1e-scope-picker-not-found", reason: SCOPE_NOT_FOUND_TEXT, action: BACK_TO_SCOPES_TEXT },
  },
  {
    name: "this build has no scopes", arrange: () => api.getGenieOneEvalScope.mockResolvedValue({ built: false, detail: "nb" }), shows: "g1e-scope-picker-not-built",
    primaries: [], why: "a 501, a dead end: its way back to the scopes list is a link, not a filled primary",
    deadEnd: { state: "g1e-scope-picker-not-built", reason: SCOPES_NOT_BUILT_TEXT, action: BACK_TO_SCOPES_TEXT },
  },
  {
    name: "an unresolved scope", arrange: () => api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: UNRESOLVED }), shows: "g1e-scope-unresolved", primaries: ["Save and check data"],
  },
  {
    name: "a resolve that fails",
    arrange: () => { api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: UNRESOLVED }); api.resolveGenieOneEvalScope.mockRejectedValue(fastApi422()) },
    reach: () => click("g1e-scope-resolve"), shows: "g1e-scope-resolve-error", primaries: ["Save and check data"],
  },
  {
    name: "over the asset cap",
    arrange: () => {
      api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 3 } })
      api.resolveGenieOneEvalScope.mockRejectedValue(apiError(422, { detail: "over", code: "scope_too_large", count: 731, cap: 450 }))
    },
    reach: () => click("g1e-scope-save"), shows: "g1e-scope-too-large", primaries: ["Save and check data"],
  },
  {
    name: "an empty resolution",
    arrange: () => api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scopeAt(2, { resolution: { ...RESOLUTION_EXAMPLE, assets: [] }, readiness: { ...READINESS_EXAMPLE, assets: 0, no_metadata_access: 0 } }) }),
    shows: "g1e-scope-resolution-empty", primaries: ["Save and check data"],
  },
  {
    name: "an empty definition",
    arrange: () => api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scope({ definition: { ...SCOPE_EXAMPLE.definition, domains: [], assets: [] }, resolution: null, readiness: null, plan: null }) }),
    shows: "g1e-scope-definition-empty", primaries: ["Save and check data"],
  },
  {
    name: "a newer version offered", arrange: () => api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [{ ...SCOPE_SUMMARY_EXAMPLE, version: 3 }] }),
    shows: "g1e-scope-newer", primaries: ["Save and check data"],
    deadEnd: { state: "g1e-scope-newer", reason: NEWER_VERSION_TEXT, action: "Open latest" },
  },
  {
    name: "a stale version",
    arrange: () => {
      api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 3 } })
      api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(2) })
    },
    reach: () => click("g1e-scope-save"), shows: "g1e-scope-stale", primaries: ["Save and check data"],
    deadEnd: { state: "g1e-scope-stale", reason: STALE_TEXT, action: LOAD_LATEST_TEXT },
  },
  {
    name: "a save that fails", scopeId: null,
    arrange: () => api.createGenieOneEvalScope.mockRejectedValue(apiError(409, { detail: "exists", code: "scope_exists" })),
    reach: async () => { await newScopeWithPicks(); await click("g1e-scope-save") }, shows: "g1e-scope-save-error", primaries: ["Save and check data"],
  },
  {
    name: "the asset list fails", arrange: () => api.listGenieOneEvalScopeAssets.mockRejectedValue(apiError(500, null, "boom detail")),
    shows: "g1e-scope-assets-error", primaries: ["Plan"],
  },
]

describe.each(THEMES)("wi_ux2_11 Choose through the quality gate's offline legs (AC-WI-UX2-11.12), %s", (theme) => {
  beforeEach(() => applyTheme(theme))
  afterEach(() => applyTheme("light"))
  for (const s of CHOOSE_STATES) {
    const primary = s.why ? `not yet one primary (${s.why})` : "one primary"
    it(`wi_ux2_11 wi_ux2_10 ${theme}, ${s.name}: no raw text or old answer-key word; ${primary}${s.deadEnd ? "; the reason and one next action" : ""}`, async () => {
      s.arrange?.()
      await open(s.scopeId === undefined ? SCOPE_ID : s.scopeId)
      await s.reach?.()
      expect(q(s.shows), s.shows).not.toBeNull()
      expect(document.documentElement.classList.contains("dark")).toBe(theme === "dark")
      expect(findings(screenText(document.body))).toEqual([])
      expect(primaries(document.body)).toEqual(s.primaries)
      if (!s.why) expect(s.primaries).toHaveLength(1)
      if (s.deadEnd) expectDeadEnd(q(s.deadEnd.state), s.deadEnd.reason, s.deadEnd.action)
    })
  }
})

describe("ScopePicker: D6 notices on save (api 1.84a)", () => {
  /** An existing scope whose stored Genie Agent is removed on save; the reply carries the notices the backend sent (or none). */
  async function saveRemovingTheAgent(notices?: string[]) {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scopeAt(2, { definition: SCOPE_EXAMPLE.definition }) })
    api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 3, ...(notices === undefined ? {} : { notices }) } })
    api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolveReply(3) })
    await open()
    await clickEl(get("g1e-scope-chip-remove", qa("g1e-scope-chip")[1]))
    await click("g1e-scope-save")
  }

  it("D6: a save that removes a stored agent shows the notice with the agent's name", async () => {
    await saveRemovingTheAgent(["Sales Agent is now found from the tables it reads"])
    expect(qa("g1e-scope-save-notice").map((el) => el.textContent)).toEqual(["Sales Agent is now found from the tables it reads"])
  })

  it("D6: each removed entry has its own notice line in a status region", async () => {
    await saveRemovingTheAgent([
      "Sales Agent is now found from the tables it reads",
      "Ops Dashboard reads no table in this scope, so it leaves the scope",
    ])
    expect(qa("g1e-scope-save-notice")).toHaveLength(2)
    expect(q("g1e-scope-save-notices")?.getAttribute("role")).toBe("status")
  })

  it("D6: a save reply with no notices field shows nothing", async () => {
    await saveRemovingTheAgent()
    expect(q("g1e-scope-save-notices")).toBeNull()
  })

  it("D6: a save reply with an empty notices list shows nothing", async () => {
    await saveRemovingTheAgent([])
    expect(q("g1e-scope-save-notices")).toBeNull()
  })
})
