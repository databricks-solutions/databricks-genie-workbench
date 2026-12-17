// @vitest-environment jsdom
/**
 * W11 (a sandbox): one fact, one reader. Setup's Trace table field and What to grant both read the
 * trace table setting (GET /settings/trace-table), and both say what runs read: the setting's `reads`, the filtered
 * view when the setting names a table. What to grant then says whose SELECT is on what: the app's on the view, the admin's
 * on the source table under it. Synthetic names only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { GenieOneEvalConfig, TraceTableSetting } from "@/types"

const api = vi.hoisted(() => ({
  getGenieOneEvalTraceTable: vi.fn(),
  saveGenieOneEvalTraceTable: vi.fn(),
  runGenieOneEvalTraceTableGrants: vi.fn(),
  getGenieOneEvalDefaultAskingGroup: vi.fn(),
  listGenieOneEvalScopes: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { TraceTableField } from "./TraceTableField"
import { WhatToGrant } from "./WhatToGrant"
import { traceReadsText } from "./trace-table-copy"
import { SCOPE_CATALOG_NOTE } from "./what-to-grant-copy"

const TABLE = "syn_cat.syn.trace_spans"
const VIEW = "syn_cat.genie_one_eval.g1e_genie_one_trace"
const OVER_TABLE: TraceTableSetting = {
  trace_table: TABLE, reads: VIEW, source: "app", set_by: "admin@corp.example", set_at: "2026-12-10T10:00:00Z",
  statements: [], check: null,
}
const AS_GIVEN: TraceTableSetting = { ...OVER_TABLE, trace_table: VIEW, reads: VIEW }
const CONFIG = { configured: true, can_start: true, group_configured: true, grants: [], act_as: [] } as unknown as GenieOneEvalConfig

let host: HTMLDivElement
let root: Root
const text = (id: string) => host.querySelector<HTMLElement>(`[data-testid='${id}']`)?.textContent ?? ""
const flush = () => act(async () => { for (let i = 0; i < 4; i++) await Promise.resolve() })

async function mountBoth(setting: TraceTableSetting) {
  api.getGenieOneEvalTraceTable.mockResolvedValue(setting)
  await act(async () => {
    root.render(<><TraceTableField admin /><WhatToGrant config={CONFIG} admin /></>)
  })
  await flush()
}

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
  Object.values(api).forEach((f) => f.mockReset())
  api.getGenieOneEvalDefaultAskingGroup.mockResolvedValue({ group_name: null, source: "none", set_by: null, set_at: null, act_as: null, steps: [] })
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [] })
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

describe("W12: the scope-catalog lines say which catalogs they're for", () => {
  const browse = "GRANT BROWSE ON CATALOG `<scope-catalog>` TO `syn-app-sp`;"
  const withPlaceholder = {
    ...CONFIG,
    grants: [{ id: "app_sp.scope_catalog.browse", identity: "app_sp", privilege: "BROWSE", object: "<scope-catalog>",
      required: false, needed_for: ["finding expected and defining assets"], status: "unknown", source: "probe",
      grant_sql: browse, reason: null, recorded_at: null, recorded_run_id: null, stage_label: null, observed_at: null }],
  } as unknown as GenieOneEvalConfig

  it("names every catalog a scope reads, one run of the line per catalog", async () => {
    api.getGenieOneEvalTraceTable.mockResolvedValue({ ...OVER_TABLE, reads: null, trace_table: null })
    await act(async () => { root.render(<WhatToGrant config={withPlaceholder} admin />) })
    await flush()
    expect(text("g1e-what-grant-sql")).toContain(browse)
    expect(text("g1e-what-grant-scope-catalog-note")).toBe(SCOPE_CATALOG_NOTE)
    expect(SCOPE_CATALOG_NOTE).toContain("every catalog a scope reads")
  })

  it("no note when no line names the placeholder", async () => {
    api.getGenieOneEvalTraceTable.mockResolvedValue(OVER_TABLE)
    await act(async () => { root.render(<WhatToGrant config={{ ...CONFIG, grants: [{ ...withPlaceholder.grants[0], grant_sql: "GRANT USE CATALOG ON CATALOG `syn_cat` TO `syn-app-sp`" }] } as GenieOneEvalConfig} admin />) })
    await flush()
    expect(host.querySelector("[data-testid='g1e-what-grant-scope-catalog-note']")).toBeNull()
  })
})

describe("W11: what runs read, one reader on one page", () => {
  it("a table read through its filtered view: both say runs read the view, over the source table", async () => {
    await mountBoth(OVER_TABLE)
    const reads = traceReadsText(OVER_TABLE)
    expect(reads).toBe(`Runs read ${VIEW}, a filtered view over ${TABLE}.`)
    expect(text("g1e-trace-table-reads")).toBe(reads)
    const grant = text("g1e-what-grant-trace")
    expect(grant).toContain(reads)
    expect(grant).not.toContain("Set to")
  })

  it("What to grant names whose SELECT is on what: the app's on the view, the admin's on the source table", async () => {
    await mountBoth(OVER_TABLE)
    const grant = text("g1e-what-grant-trace")
    expect(grant).toContain(`The app needs SELECT on the view only`)
    expect(grant).toContain(`the admin who creates the view needs SELECT on ${TABLE}, the source table under it`)
  })

  it("a view read as given: both say runs read it, and the app's SELECT is on it", async () => {
    await mountBoth(AS_GIVEN)
    expect(text("g1e-trace-table-reads")).toBe(`Runs read ${VIEW}.`)
    const grant = text("g1e-what-grant-trace")
    expect(grant).toContain(`Runs read ${VIEW}.`)
    expect(grant).toContain("The app needs SELECT on it")
    expect(grant).not.toContain("source table")
  })
})
