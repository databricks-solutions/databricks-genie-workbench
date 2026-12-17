// @vitest-environment jsdom
// Setup and access's "Answer traces can be saved" row. No GRANT fixes it
// (the app's egress to the workspace's storage host), so a missing row says why in words and shows its instruction as
// text: no SQL to run, nothing in Request access. Synthetic data only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import { TRACE_STORE_GRANT, requestAccessSql } from "@/lib/genie-one-eval-setup"
import { SetupChecklist } from "./SetupChecklist"
import { CONFIG_EXAMPLE, config } from "./fixtures"
import type { GrantStatus } from "@/types"

const INSTRUCTION = "No grant: a workspace admin allows the app's outbound network access to that host."
const ROW = (over: Partial<GrantStatus> = {}): GrantStatus => ({
  id: TRACE_STORE_GRANT, identity: "app_sp", object: "MLflow trace storage", privilege: "write and read a trace",
  status: "missing", required: false, grant_sql: INSTRUCTION, needed_for: ["answer traces can be saved"],
  source: "config", reason: "trace_store_unreachable", ...over,
})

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

const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)

describe("lane B27 W1 c: Answer traces can be saved", () => {
  it("a missing row reads its name, why in words and the instruction as text, with no SQL", async () => {
    const cfg = { ...config({ grants: [...CONFIG_EXAMPLE.grants, ROW()] }), caller_is_admin: true }
    await act(async () => root.render(<SetupChecklist config={cfg} loading={false} error={null} onRecheck={() => {}} />))
    expect(q(`g1e-setup-lets-${TRACE_STORE_GRANT}`)?.textContent).toBe("Answer traces can be saved")
    const why = q(`g1e-setup-no-grant-${TRACE_STORE_GRANT}`)!
    expect(why.textContent).toContain("can't reach the workspace's trace storage")
    expect(why.textContent).toContain(INSTRUCTION)
    expect(q(`g1e-setup-show-sql-${TRACE_STORE_GRANT}`)).toBeNull()
    expect(q(`g1e-setup-grant-${TRACE_STORE_GRANT}`)?.textContent).not.toContain("these are not evaluable")
    expect(requestAccessSql(cfg)).not.toContain(INSTRUCTION)
  })

  it("an ok row says nothing more", async () => {
    const cfg = config({ grants: [...CONFIG_EXAMPLE.grants, ROW({ status: "ok", reason: null })] })
    await act(async () => root.render(<SetupChecklist config={cfg} loading={false} error={null} onRecheck={() => {}} />))
    expect(q(`g1e-setup-no-grant-${TRACE_STORE_GRANT}`)).toBeNull()
  })
})
