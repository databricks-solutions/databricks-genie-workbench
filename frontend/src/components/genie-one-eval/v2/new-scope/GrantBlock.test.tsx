// @vitest-environment jsdom
/**
 * L2b (api 1.199) and SH-1 (api 1.201): the one run block the Access step and a start refusal both show. A Genie Agent
 * share is a manual step: its lines sit in the block, and "Run these grants as me" never lists, sends or confirms them.
 * The run POSTs the SQL lines' run IDs only. A refusal shows the whole run_grants list in the same block, with the run
 * action only when the refusal names its scope. Synthetic names only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { GrantRunResult, MissingGrantsError, RunGrant } from "@/types"

const api = vi.hoisted(() => ({ runGenieOneEvalScopeGrants: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { combinedBlockLines, runItemsOf, shareStepLines } from "./access-view"
import { GrantBlock, StartRefusalBlock, type RunItem } from "./GrantBlock"

const SCOPE = "persona-walk" // synthetic scope ID
const GROUP = "finance-askers" // synthetic asking group
const AGENT = "a".repeat(32) // synthetic Genie space ID
const APP_ID = "00000000-0000-4000-8000-000000000a01" // synthetic application ID
const SQL: RunGrant = {
  id: "1111111111111111", kind: "sql", asset: "main.demo.mv_revenue", grantee: GROUP,
  sql: "GRANT SELECT ON TABLE `main`.`demo`.`mv_revenue` TO `finance-askers`;",
}
const SHARE: RunGrant = {
  id: "3333333333333333", kind: "genie_agent_share", asset: AGENT, grantee: APP_ID, agent_id: AGENT,
  agent_name: "Walk agent", grantee_name: "genie-workbench-sp", permission: "CAN_MANAGE",
}
const SHARE_LINES = shareStepLines(SHARE)
const ITEMS: RunItem[] = runItemsOf([SQL])
const RUN_RESULT: GrantRunResult = {
  scope_id: SCOPE, scope_version: 1, run_id: "run-1", run_at: "2026-12-10T09:00:00Z", logged: true,
  results: [{ statement_id: SQL.id, status: "done", reason: "Done." }],
  access: { scope_id: SCOPE, scope_version: 1, identity: "unknown", checked_at: "2026-12-10T09:00:00Z", assets: [] },
}

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  Object.defineProperty(navigator, "clipboard", { value: { writeText: vi.fn() }, configurable: true })
  api.runGenieOneEvalScopeGrants.mockResolvedValue({ built: true, data: RUN_RESULT })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const qa = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid="${id}"]`)]
const click = async (id: string) => { await act(async () => q(id)!.click()) }
const settle = async () => { for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) }) }

describe("SH-1: the one block shows a share as its manual steps, and runs only the SQL", () => {
  it("shows the SQL and the share's manual steps in one block; the run action counts the SQL only", async () => {
    await act(async () => root.render(<GrantBlock lines={combinedBlockLines([SQL, SHARE])} items={ITEMS} afterwards={[]} runAs={{ scopeId: SCOPE, onDone: vi.fn() }} />))
    expect(q("g1e-access-sql")?.textContent).toBe([SQL.sql, ...SHARE_LINES].join("\n"))
    expect(q("g1e-access-run-as-me")?.textContent).toBe("Run 1 grant as me")
  })

  it("the confirmation lists the SQL line only, and runs nothing before the confirm", async () => {
    await act(async () => root.render(<GrantBlock lines={[]} items={ITEMS} afterwards={[]} runAs={{ scopeId: SCOPE, onDone: vi.fn() }} />))
    await click("g1e-access-run-as-me")
    const items = qa("g1e-access-run-item")
    expect(items).toHaveLength(1)
    expect(items[0].textContent).toContain("Let finance-askers read main.demo.mv_revenue.")
    expect(q("g1e-access-run-confirm")?.textContent).not.toContain("Share")
    expect(api.runGenieOneEvalScopeGrants).not.toHaveBeenCalled()
  })

  it("runs the SQL run IDs only, and hands the result and the SQL items back", async () => {
    const onDone = vi.fn()
    await act(async () => root.render(<GrantBlock lines={[]} items={ITEMS} afterwards={[]} runAs={{ scopeId: SCOPE, onDone }} />))
    await click("g1e-access-run-as-me")
    await click("g1e-access-run-go")
    await settle()
    expect(api.runGenieOneEvalScopeGrants).toHaveBeenCalledWith(SCOPE, [SQL.id])
    expect(onDone).toHaveBeenCalledWith(RUN_RESULT, ITEMS)
  })
})

describe("L2b (step 2) and SH-1: the start refusal shows the whole run_grants block", () => {
  const refusal = (over: Partial<MissingGrantsError>): MissingGrantsError => ({
    detail: `The asking group ${GROUP} can't read main.demo.mv_revenue.`, missing_grants: [],
    code: "asking_group_cannot_read", unreadable: [], run_grants: [SQL, SHARE], scope_id: SCOPE, ...over,
  })
  const BLOCK = [SQL.sql, ...SHARE_LINES].join("\n")

  it("renders each line of run_grants in the same block, with the run action for the named scope", async () => {
    await act(async () => root.render(<StartRefusalBlock error={{ body: refusal({}) }} />))
    expect(q("g1e-refusal-grants")).not.toBeNull()
    expect(q("g1e-access-sql")?.textContent).toBe(BLOCK)
    expect(q("g1e-access-run-as-me")?.textContent).toBe("Run 1 grant as me")
  })

  it("after a run, the refusal's results show the SQL line's result only", async () => {
    await act(async () => root.render(<StartRefusalBlock error={{ body: refusal({}) }} />))
    await click("g1e-access-run-as-me")
    await click("g1e-access-run-go")
    await settle()
    const results = qa("g1e-access-run-result")
    expect(results).toHaveLength(1)
    expect(results[0].textContent).toContain("Done.")
    expect(api.runGenieOneEvalScopeGrants).toHaveBeenCalledWith(SCOPE, [SQL.id])
  })

  it("shows the lines without a run action when the refusal names no scope", async () => {
    await act(async () => root.render(<StartRefusalBlock error={{ body: refusal({ scope_id: null }) }} />))
    expect(q("g1e-access-sql")?.textContent).toBe(BLOCK)
    expect(q("g1e-access-run-as-me")).toBeNull()
  })

  it("a refusal whose only line is a share shows the manual steps and no run action", async () => {
    await act(async () => root.render(<StartRefusalBlock error={{ body: refusal({ run_grants: [SHARE] }) }} />))
    expect(q("g1e-access-sql")?.textContent).toBe(SHARE_LINES.join("\n"))
    expect(q("g1e-access-run-as-me")).toBeNull()
  })

  it("renders nothing for another refusal, or a refusal with no run list", async () => {
    await act(async () => root.render(<StartRefusalBlock error={{ body: refusal({ code: "run_going" }) }} />))
    expect(host.innerHTML).toBe("")
    await act(async () => root.render(<StartRefusalBlock error={{ body: refusal({ run_grants: [] }) }} />))
    expect(host.innerHTML).toBe("")
  })
})
