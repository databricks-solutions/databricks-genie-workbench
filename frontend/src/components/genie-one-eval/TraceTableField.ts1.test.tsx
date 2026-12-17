// @vitest-environment jsdom
/**
 * The human's TS-1 (api 1.194): Setup's Trace table field. It reads the setting, an admin saves or clears it
 * (only the new value is sent), a table's view statements show with Run these grants as me (only IDs are sent), and
 * a save or a run re-checks Setup. Synthetic names only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { TraceTableSetting } from "@/types"

const api = vi.hoisted(() => ({
  getGenieOneEvalTraceTable: vi.fn(),
  saveGenieOneEvalTraceTable: vi.fn(),
  runGenieOneEvalTraceTableGrants: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { TraceTableField } from "./TraceTableField"
import { TRACE_OFF_TEXT } from "./trace-table-copy"

const TABLE = "main.demo.trace_spans"
const VIEW = "main.genie_one_eval.g1e_genie_one_trace"
const OFF: TraceTableSetting = {
  trace_table: null, reads: null, source: "none", set_by: null, set_at: null, statements: [], check: null,
}
const SET: TraceTableSetting = {
  trace_table: TABLE, reads: VIEW, source: "app", set_by: "admin@corp.example", set_at: "2026-12-09T10:00:00Z",
  statements: [
    { id: "aaaaaaaaaaaaaaaa", kind: "create_view", sql: `CREATE OR REPLACE VIEW ${VIEW} AS SELECT 1` },
    { id: "bbbbbbbbbbbbbbbb", kind: "select_view", sql: `GRANT SELECT ON VIEW ${VIEW} TO \`app-sp\`` },
  ],
  check: null,
}

let root: Root
let host: HTMLDivElement
const byId = (id: string) => host.querySelector(`[data-testid="${id}"]`)
const flush = () => act(async () => { await Promise.resolve(); await Promise.resolve() })

async function mount(admin: boolean, onChanged = vi.fn()) {
  await act(async () => { root.render(<TraceTableField admin={admin} onChanged={onChanged} />) })
  await flush()
  return onChanged
}

function type(value: string) {
  const input = byId("g1e-trace-table-input") as HTMLInputElement
  const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!
  act(() => { setter.call(input, value); input.dispatchEvent(new Event("input", { bubbles: true })) })
}

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
  Object.values(api).forEach((f) => f.mockReset())
})

afterEach(() => {
  act(() => root.unmount())
  host.remove()
})

describe("TS-1: the trace table field", () => {
  it("says off and offers no field to someone who isn't an admin", async () => {
    api.getGenieOneEvalTraceTable.mockResolvedValue(OFF)
    await mount(false)
    expect(byId("g1e-trace-table-reads")?.textContent).toBe(TRACE_OFF_TEXT)
    expect(byId("g1e-trace-table-input")).toBeNull()
  })

  it("saves the new value, shows its statements and re-checks Setup", async () => {
    api.getGenieOneEvalTraceTable.mockResolvedValue(OFF)
    api.saveGenieOneEvalTraceTable.mockResolvedValue(SET)
    const onChanged = await mount(true)
    type(` ${TABLE} `)
    await act(async () => { (byId("g1e-trace-table-save") as HTMLButtonElement).click() })
    await flush()
    expect(api.saveGenieOneEvalTraceTable).toHaveBeenCalledWith(TABLE)
    expect(onChanged).toHaveBeenCalledTimes(1)
    expect(byId("g1e-trace-table-reads")?.textContent).toContain(VIEW)
    expect(byId("g1e-trace-table-sql")?.textContent).toContain("CREATE OR REPLACE VIEW")
  })

  it("turns it off with a null, never an empty name", async () => {
    api.getGenieOneEvalTraceTable.mockResolvedValue({ ...SET, statements: [] })
    api.saveGenieOneEvalTraceTable.mockResolvedValue(OFF)
    await mount(true)
    await act(async () => { (byId("g1e-trace-table-clear") as HTMLButtonElement).click() })
    await flush()
    expect(api.saveGenieOneEvalTraceTable).toHaveBeenCalledWith(null)
    expect(byId("g1e-trace-table-reads")?.textContent).toBe(TRACE_OFF_TEXT)
  })

  it("runs the statements as me by ID only and shows each result", async () => {
    api.getGenieOneEvalTraceTable.mockResolvedValue(SET)
    api.runGenieOneEvalTraceTableGrants.mockResolvedValue({
      run_id: "r1", run_at: "2026-12-09T10:01:00Z", logged: true, setting: { ...SET, statements: [] },
      results: [
        { statement_id: "aaaaaaaaaaaaaaaa", status: "done", reason: "Created the view.", ask_owner: null },
        { statement_id: "bbbbbbbbbbbbbbbb", status: "done", reason: "Granted.", ask_owner: null },
      ],
    })
    const onChanged = await mount(true)
    await act(async () => { (byId("g1e-trace-table-run") as HTMLButtonElement).click() })
    await flush()
    expect(api.runGenieOneEvalTraceTableGrants).toHaveBeenCalledWith(["aaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbb"])
    expect(byId("g1e-trace-result-aaaaaaaaaaaaaaaa")?.getAttribute("data-status")).toBe("done")
    expect(byId("g1e-trace-table-statements")).toBeNull()
    expect(onChanged).toHaveBeenCalledTimes(1)
  })

  it("shows a refused save's words", async () => {
    api.getGenieOneEvalTraceTable.mockResolvedValue(OFF)
    api.saveGenieOneEvalTraceTable.mockRejectedValue(new Error("Name the trace table as catalog.schema.name."))
    await mount(true)
    type("not a name")
    await act(async () => { (byId("g1e-trace-table-save") as HTMLButtonElement).click() })
    await flush()
    expect(byId("g1e-trace-table-error")?.textContent).toContain("catalog.schema.name")
  })
})
