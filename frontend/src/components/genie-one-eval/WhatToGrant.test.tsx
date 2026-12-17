// @vitest-environment jsdom
/**
 * SU-1 (c): Setup's one "What to grant" section. It gathers the app service principal's grant
 * rows (their grant_sql, from GET /config), the trace table's statements when it is set (or what turning it on needs when
 * it is off), the default asking group's role steps as words, and a link per scope to its Access step. Copy-all copies the
 * SQL lines only. Synthetic names only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { DefaultAskingGroupSetting, GenieOneEvalConfig, GrantStatus, TraceTableSetting } from "@/types"

const api = vi.hoisted(() => ({
  getGenieOneEvalTraceTable: vi.fn(),
  getGenieOneEvalDefaultAskingGroup: vi.fn(),
  listGenieOneEvalScopes: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { WhatToGrant } from "./WhatToGrant"
import { TRACE_TURN_ON_TEXT } from "./trace-table-copy"

const GRANT_CATALOG = "GRANT USE CATALOG ON CATALOG `syn_cat` TO `syn-app-sp`"
const GRANT_SCHEMA = "GRANT USE SCHEMA ON SCHEMA `syn_cat`.`genie_one_eval` TO `syn-app-sp`"
const LAKEBASE_WORDS = "Lakebase isn't connected. Only Chat drafts need it; runs don't."
const VIEW = "CREATE OR REPLACE VIEW `syn_cat`.`genie_one_eval`.`g1e_genie_one_trace` AS SELECT 1"

const row = (over: Partial<GrantStatus>): GrantStatus => ({
  id: "x", identity: "app_sp", privilege: "USE CATALOG", object: "syn_cat", required: true, needed_for: ["Runs"],
  status: "missing", source: "probe", grant_sql: "", reason: null, recorded_at: null, recorded_run_id: null,
  stage_label: null, observed_at: null, ...over,
} as GrantStatus)

const CONFIG = {
  configured: true, can_start: false, caller_is_admin: true, group_configured: true,
  grants: [
    row({ id: "app_sp.catalog.use", grant_sql: GRANT_CATALOG }),
    row({ id: "app_sp.schema.use", privilege: "USE SCHEMA", grant_sql: GRANT_SCHEMA }),
    row({ id: "app_sp.lakebase.pool", privilege: "connected", required: false, grant_sql: LAKEBASE_WORDS }),
    row({ id: "asking_group.code_read", identity: "asking_group", privilege: "CAN READ", object: "the job's code folder",
      grant_sql: "Give the group users CAN READ on the job's code folder, the folder of its notebooks." }),
  ],
  act_as: [],
} as unknown as GenieOneEvalConfig

const OFF: TraceTableSetting = { trace_table: null, reads: null, source: "none", set_by: null, set_at: null, statements: [], check: null }
const SET: TraceTableSetting = {
  trace_table: "syn_cat.syn.trace", reads: "syn_cat.genie_one_eval.g1e_genie_one_trace", source: "app", set_by: "admin@corp.example",
  set_at: "2026-12-10T10:00:00Z", check: null,
  statements: [{ id: "aaaaaaaaaaaaaaaa", kind: "create_view", sql: VIEW }, { id: "bbbbbbbbbbbbbbbb", kind: "use_catalog", sql: "GRANT USE CATALOG ON CATALOG `syn_cat` TO `syn-app-sp`" }],
}
const DEFAULT: DefaultAskingGroupSetting = { group_name: "Synthetic Analysts", source: "app", set_by: "admin@corp.example", set_at: null, act_as: null, steps: [] }

let host: HTMLDivElement
let root: Root
const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid='${id}']`)
const qa = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid='${id}']`)]
const flush = () => act(async () => { for (let i = 0; i < 4; i++) await Promise.resolve() })
const writeText = vi.fn()

async function mount(config: GenieOneEvalConfig, admin = true) {
  await act(async () => { root.render(<WhatToGrant config={{ ...config, caller_is_admin: admin }} admin={admin} />) })
  await flush()
}

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
  Object.values(api).forEach((f) => f.mockReset())
  writeText.mockReset()
  Object.defineProperty(globalThis.navigator, "clipboard", { value: { writeText }, configurable: true })
  api.getGenieOneEvalDefaultAskingGroup.mockResolvedValue(DEFAULT)
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [{ scope_id: "syn-scope", name: "Synthetic scope" }] })
  api.getGenieOneEvalTraceTable.mockResolvedValue(OFF)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

describe("SU-1 (c): What to grant gathers the existing generators, one section", () => {
  it("copy-all copies the SQL lines only: the app's GRANTs from GET /config, and the trace statements when set", async () => {
    api.getGenieOneEvalTraceTable.mockResolvedValue(SET)
    await mount(CONFIG)
    expect(q("g1e-what-grant")).not.toBeNull()
    await act(async () => { q("g1e-what-grant-copy-sql")!.click() })
    expect(writeText).toHaveBeenCalledTimes(1)
    const copied: string = writeText.mock.calls[0][0]
    // Each text once: the app's USE CATALOG and the view's own USE CATALOG are the same statement.
    expect(copied.split("\n")).toEqual([GRANT_CATALOG, GRANT_SCHEMA, VIEW])
    expect(copied).not.toContain("Lakebase")
    expect(copied).not.toContain("CAN READ")
  })

  it("a row whose grant_sql is words is shown as words, and never copied", async () => {
    await mount(CONFIG)
    expect(q("g1e-what-grant")!.textContent).toContain(LAKEBASE_WORDS)
    await act(async () => { q("g1e-what-grant-copy-sql")!.click() })
    expect(writeText.mock.calls[0][0]).toBe(`${GRANT_CATALOG}\n${GRANT_SCHEMA}`)
  })

  it("when the trace table is off, a line says what turning it on needs, from the trace copy, and no SQL is shown for it", async () => {
    await mount(CONFIG)
    expect(q("g1e-what-grant-trace")!.textContent).toContain(TRACE_TURN_ON_TEXT)
    expect(q("g1e-what-grant")!.textContent).not.toContain("g1e_genie_one_trace")
  })

  it("the default asking group's role steps are words: Act as, and the workspace and SQL access", async () => {
    await mount(CONFIG)
    const steps = q("g1e-what-grant-default")!.textContent ?? ""
    expect(steps).toContain("Synthetic Analysts")
    expect(steps).toContain("Act as")
    expect(steps).toContain("Workspace access")
    expect(steps).toContain("Databricks SQL access")
    expect(steps).not.toMatch(/\b(GRANT|CREATE|SELECT)\b/)
  })

  it("each scope links to its Access step; the link is the scope's own route, not a second copy of its block", async () => {
    await mount(CONFIG)
    const links = qa("g1e-what-grant-scope-link") as HTMLAnchorElement[]
    expect(links).toHaveLength(1)
    expect(links[0].textContent).toContain("Synthetic scope")
    expect(links[0].getAttribute("href")).toContain("syn-scope")
    expect(links[0].getAttribute("href")).toContain("access")
  })

  it("a non-admin sees the words and the links, and no SQL or copy", async () => {
    api.getGenieOneEvalTraceTable.mockResolvedValue(SET)
    await mount(CONFIG, false)
    expect(q("g1e-what-grant-copy-sql")).toBeNull()
    expect(q("g1e-what-grant")!.textContent).not.toContain("GRANT USE")
    expect(q("g1e-what-grant")!.textContent).toContain(LAKEBASE_WORDS)
  })
})
