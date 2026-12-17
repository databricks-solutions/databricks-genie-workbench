// @vitest-environment jsdom
/**
 * "Run these grants as me" on the Access step. The button is shown only when the ship guard
 * (GET /config's run_grants_as_me) is on; a confirmation says each statement in words and SQL, and who will be able to do
 * what afterwards; nothing runs before the confirm; the per-statement results come back in words; the rows turn ready
 * only from the access read the run returns. Synthetic owners and names only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { AssetAccess, GrantRunResult, GrantStatement, ScopeAccess } from "@/types"
import { SCOPE_EXAMPLE, SCOPE_ID } from "../../fixtures-m3"
import { TermScope } from "../shell/Term"
import { afterwardsLines, statementWordsOf } from "./access-view"

const api = vi.hoisted(() => ({
  getGenieOneEvalScope: vi.fn(),
  getGenieOneEvalScopeAccess: vi.fn(),
  runGenieOneEvalScopeGrants: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { AccessStep } from "./AccessStep"

const PERSON = "dana.lee@corp.example" // synthetic owner address
const GROUP = "g1e-finance-eval" // synthetic asking group
const SELECT_ORDERS: GrantStatement = {
  id: "aaaaaaaaaaaaaaaa", asset_ref: "main.demo.orders", privilege: "SELECT", securable_type: "TABLE",
  securable: "main.demo.orders", grantee: GROUP, sql: "GRANT SELECT ON TABLE `main`.`demo`.`orders` TO `g1e-finance-eval`;",
}
const USE_SCHEMA: GrantStatement = {
  id: "bbbbbbbbbbbbbbbb", asset_ref: "main.demo.orders", privilege: "USE_SCHEMA", securable_type: "SCHEMA",
  securable: "main.demo", grantee: GROUP, sql: "GRANT USE SCHEMA ON SCHEMA `main`.`demo` TO `g1e-finance-eval`;",
}
const asset = (over: Partial<AssetAccess>): AssetAccess => ({
  kind: "table", ref: "main.demo.orders", owner: PERSON, owner_kind: "user", status: "readable",
  missing: [], grant_sql: [], app_read: null, ...over,
})
const ORDERS = asset({
  status: "missing", missing: ["USE_SCHEMA", "SELECT"], grant_sql: [USE_SCHEMA.sql, SELECT_ORDERS.sql],
  grant_statements: [USE_SCHEMA, SELECT_ORDERS],
})
const ORDERS_READABLE = asset({})
const access = (assets: AssetAccess[], over: Partial<ScopeAccess> = {}): ScopeAccess => ({
  scope_id: SCOPE_ID, scope_version: 2, identity: "observed", asking_group: { name: GROUP },
  checked_at: "2026-12-07T09:00:00Z", assets, ...over,
})
const run = (results: GrantRunResult["results"], assets: AssetAccess[], logged = true): GrantRunResult => ({
  scope_id: SCOPE_ID, scope_version: 2, run_id: "run-1", run_at: "2026-12-07T09:01:00Z", logged, results,
  access: access(assets),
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
async function show(runAsMe: boolean) {
  await act(async () => root.render(
    <TermScope><AccessStep scopeId={SCOPE_ID} {...handlers} runAsMe={runAsMe} /></TermScope>,
  ))
  for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}
const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const qa = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid="${id}"]`)]
const click = async (id: string) => { await act(async () => q(id)!.click()) }
const text = () => host.textContent ?? ""
/** Opens the one SQL block that holds the run button: the step's "Show all SQL". */
async function openAllSql() {
  await click("g1e-access-show-all-sql")
}

describe("ADR-119: the ship guard", () => {
  it.each(["persona", "share"] as const)("shows %s guidance without any base SQL or new run action", async (kind) => {
    const persona = { kind: "sql" as const, id: "dddddddddddddddd", asset: SELECT_ORDERS.securable,
      grantee: "Sales readers", sql: SELECT_ORDERS.sql.replace(GROUP, "Sales readers") }
    const share = { kind: "genie_agent_share" as const, id: "eeeeeeeeeeeeeeee", asset: "agent",
      agent_name: "Demo", grantee: "app", permission: "CAN_MANAGE" as const }
    api.getGenieOneEvalScopeAccess.mockResolvedValueOnce({ built: true, data: access([ORDERS_READABLE], {
      run_grants: [kind === "persona" ? persona : share],
    }) })
    await show(true)
    const detail = q("g1e-access-optional-steps") as HTMLDetailsElement
    expect(detail).not.toBeNull()
    expect(detail.open).toBe(kind === "persona")
    expect(detail.querySelector("summary")?.textContent).toContain(kind === "persona" ? "1 persona grant" : "1 manual share")
    expect(text()).not.toMatch(/0 grant statements|can’t start a run/)
    expect(q("g1e-access-request")).toBeNull()
    expect(q("g1e-access-grant-risk") != null).toBe(kind === "persona")
    await act(async () => detail.querySelector("summary")!.click())
    expect(detail.open).toBe(kind !== "persona")
    if (kind === "persona") await act(async () => detail.querySelector("summary")!.click())
    expect(detail.open).toBe(true)
    const block = q("g1e-access-sql")!.textContent!
    expect(block).toContain(kind === "persona" ? persona.sql : "Manual step, not run by the app: Share Demo")
    expect(block).not.toContain(SELECT_ORDERS.sql)
    expect(q("g1e-access-run-as-me")).toBeNull()
    expect(api.runGenieOneEvalScopeGrants).not.toHaveBeenCalled()
  })

  it.each(["not_confirmed", "cant_tell"] as const)("keeps %s out of granted, copied and runnable statements even with the guard on", async (status) => {
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([{ ...ORDERS, status }]) })
    await show(true)
    expect(q("g1e-access-count")?.textContent).toBe("Unknown")
    expect(q("g1e-access-continue")).not.toBeNull()
    expect(q("g1e-access-grants")).toBeNull()
    expect(q("g1e-access-sql-unavailable")).toBeNull()
    expect(q("g1e-access-privileges")).toBeNull()
    expect(q("g1e-access-sql")).toBeNull()
    expect(q("g1e-access-copy")).toBeNull()
    expect(q("g1e-access-run-as-me")).toBeNull()
    expect(api.runGenieOneEvalScopeGrants).not.toHaveBeenCalled()
  })

  it("Show all SQL never brings back unverified grants, even alongside a shared confirmed grant, a persona and a manual share", async () => {
    const pending = { ...SELECT_ORDERS, id: "cccccccccccccccc", asset_ref: "main.demo.pending",
      securable: "main.demo.pending", sql: SELECT_ORDERS.sql.replace("orders", "pending") }
    const persona = { ...SELECT_ORDERS, id: "dddddddddddddddd", grantee: "Sales readers",
      sql: SELECT_ORDERS.sql.replace(GROUP, "Sales readers") }
    const unknown = asset({ status: "cant_tell", ref: pending.asset_ref, missing: ["USE_SCHEMA", "SELECT"],
      grant_statements: [USE_SCHEMA, pending], grant_sql: [USE_SCHEMA.sql, pending.sql] })
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: access([unknown, ORDERS], {
      run_grants: [
        ...[USE_SCHEMA, pending, SELECT_ORDERS, persona].map((s) => ({
          kind: "sql" as const, id: s.id, asset: s.securable, grantee: s.grantee, sql: s.sql,
        })),
        { kind: "genie_agent_share", id: "eeeeeeeeeeeeeeee", asset: "agent", agent_name: "Demo", grantee: "app", permission: "CAN_MANAGE" },
      ],
    }) })
    await show(true)
    expect(q("g1e-access-privileges")?.textContent).toContain("USE SCHEMA, SELECT")
    expect(q("g1e-access-owner-row")?.textContent).toContain(`Owner: ${PERSON}`)
    const extra = q("g1e-access-optional-steps") as HTMLDetailsElement
    expect(extra.open).toBe(true)
    expect(extra.textContent).toContain(persona.sql)
    expect(q("g1e-access-grants-line")?.textContent).toContain("Checked group: 2 grant statements for 1 owner")
    expect(extra.querySelector('[data-testid="g1e-access-run-as-me"]')).toBeNull()
    expect(qa("g1e-access-sql").map((el) => el.textContent!.split("\n")[0])).toEqual([USE_SCHEMA.sql, persona.sql])
    expect(text()).not.toContain(pending.sql)
    await openAllSql()
    expect(q("g1e-access-grants-line")?.textContent).toContain("1 persona grant")
    expect(q("g1e-access-grants-line")?.textContent).toContain("1 manual share")
    expect(qa("g1e-access-sql")).toHaveLength(1)
    const block = q("g1e-access-sql")!.textContent!
    expect(block.split("\n").slice(0, 3)).toEqual([USE_SCHEMA.sql, SELECT_ORDERS.sql, persona.sql])
    expect(block).toContain("Manual step")
    expect(block).not.toContain(pending.sql)
    await click("g1e-access-copy")
    expect(writeText).toHaveBeenCalledExactlyOnceWith(block)
    await click("g1e-access-run-as-me")
    expect(qa("g1e-access-run-item").map((row) => row.querySelector("pre")?.textContent))
      .toEqual([USE_SCHEMA.sql, SELECT_ORDERS.sql, persona.sql])
    expect(q("g1e-access-run-confirm")?.textContent).not.toContain("pending")
    expect(api.runGenieOneEvalScopeGrants).not.toHaveBeenCalled()
  })

  it("shows no run action when the guard is off", async () => {
    await show(false)
    await openAllSql()
    expect(q("g1e-access-copy")).not.toBeNull()
    expect(q("g1e-access-run-as-me")).toBeNull()
  })

  it("shows the run action beside Copy when the guard is on", async () => {
    await show(true)
    await openAllSql()
    expect(q("g1e-access-run-as-me")?.textContent).toBe("Run 2 grants as me")
    expect(q("g1e-access-run-as-me")?.parentElement?.contains(q("g1e-access-copy"))).toBe(true)
    const risk = q("g1e-access-grant-risk")!
    expect(risk.textContent).toContain("every group member")
    expect(risk.closest("details")).toBeNull()
    expect(risk.compareDocumentPosition(q("g1e-access-run-as-me")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(api.runGenieOneEvalScopeGrants).not.toHaveBeenCalled()
  })
})

describe("ADR-119: the confirmation comes first", () => {
  it("lists each statement in words and SQL, and who will be able to do what, and runs nothing yet", async () => {
    await show(true)
    await openAllSql()
    await click("g1e-access-run-as-me")
    const items = qa("g1e-access-run-item")
    expect(items).toHaveLength(2)
    expect(items[0].textContent).toContain(`Let ${GROUP} use schema main.demo.`)
    expect(items[0].textContent).toContain(USE_SCHEMA.sql)
    expect(items[1].textContent).toContain(`Let ${GROUP} read main.demo.orders.`)
    expect(items[1].textContent).toContain(SELECT_ORDERS.sql)
    const after = qa("g1e-access-run-afterwards").map((p) => p.textContent)
    expect(after).toEqual([`After these run, ${GROUP} will be able to use schema main.demo, read main.demo.orders. Nothing else changes, and no access is taken away.`])
    expect(api.runGenieOneEvalScopeGrants).not.toHaveBeenCalled()
  })

  it("cancel closes the confirmation and runs nothing", async () => {
    await show(true)
    await openAllSql()
    await click("g1e-access-run-as-me")
    await click("g1e-access-run-cancel")
    expect(q("g1e-access-run-confirm")).toBeNull()
    expect(api.runGenieOneEvalScopeGrants).not.toHaveBeenCalled()
  })
})

describe("ADR-119: the run, its results, and the re-read", () => {
  it("sends statement IDs only, shows each result in words, and turns the row ready only from the read it returns", async () => {
    await show(true)
    await openAllSql()
    await click("g1e-access-run-as-me")
    api.runGenieOneEvalScopeGrants.mockResolvedValue({
      built: true,
      data: run([
        { statement_id: USE_SCHEMA.id, status: "done", reason: "Done.", ask_owner: null },
        { statement_id: SELECT_ORDERS.id, status: "done", reason: "Done.", ask_owner: null },
      ], [ORDERS_READABLE]),
    })
    await click("g1e-access-run-go")
    expect(api.runGenieOneEvalScopeGrants).toHaveBeenCalledWith(SCOPE_ID, [USE_SCHEMA.id, SELECT_ORDERS.id])
    expect(q("g1e-access-run-summary")?.textContent).toContain("2 done, 0 refused, 0 failed")
    expect(qa("g1e-access-run-result").map((r) => r.dataset.status)).toEqual(["done", "done"])
    expect(text()).toContain("Done.")
    // The re-read says the asset is readable: its row is gone from the table.
    expect(qa("g1e-access-row")).toHaveLength(0)
    expect(q("g1e-access-run-unlogged")).toBeNull()
  })

  it("a refused statement is reported with the owner to ask, and the other still shows its own result", async () => {
    await show(true)
    await openAllSql()
    await click("g1e-access-run-as-me")
    api.runGenieOneEvalScopeGrants.mockResolvedValue({
      built: true,
      data: run([
        { statement_id: USE_SCHEMA.id, status: "done", reason: "Done.", ask_owner: null },
        { statement_id: SELECT_ORDERS.id, status: "refused", reason: `You can't grant this, so it didn't run. Ask ${PERSON} to run it.`, ask_owner: PERSON },
      ], [ORDERS]),
    })
    await click("g1e-access-run-go")
    const results = qa("g1e-access-run-result")
    expect(results.map((r) => r.dataset.status)).toEqual(["done", "refused"])
    expect(results[1].textContent).toContain("Refused.")
    expect(results[1].textContent).toContain(`Ask ${PERSON} to run it.`)
    expect(q("g1e-access-run-summary")?.textContent).toContain("1 done, 1 refused, 0 failed")
    // The row is not ready: the read still shows the SELECT missing.
    expect(qa("g1e-access-row")).toHaveLength(1)
  })

  it("a run that couldn't be logged still shows its results, and says so", async () => {
    await show(true)
    await openAllSql()
    await click("g1e-access-run-as-me")
    api.runGenieOneEvalScopeGrants.mockResolvedValue({
      built: true,
      data: run([{ statement_id: USE_SCHEMA.id, status: "failed", reason: "The warehouse didn't run it, so nothing was granted by it.", ask_owner: null }],
        [ORDERS], false),
    })
    await click("g1e-access-run-go")
    expect(q("g1e-access-run-unlogged")?.textContent).toContain("These results still stand.")
    expect(qa("g1e-access-run-result")[0].dataset.status).toBe("failed")
    expect(q("g1e-access-run-results")?.textContent).toContain("Failed.")
  })

  it("a statement the scope no longer has is refused as a whole, in words, and nothing is shown as done", async () => {
    await show(true)
    await openAllSql()
    await click("g1e-access-run-as-me")
    api.runGenieOneEvalScopeGrants.mockRejectedValue(Object.assign(new Error("422"), {
      status: 422, body: { detail: "That statement isn't one Genie One generated for this scope.", code: "statement_not_generated" },
    }))
    await click("g1e-access-run-go")
    expect(q("g1e-access-run-failed")?.textContent).toContain("The access changed since you read it")
    expect(q("g1e-access-run-failed")?.getAttribute("role")).toBe("alert")
    expect(qa("g1e-access-run-result")).toHaveLength(0)
  })

  it("the words for the run's other failures are never the server's message", async () => {
    await show(true)
    await openAllSql()
    await click("g1e-access-run-as-me")
    api.runGenieOneEvalScopeGrants.mockRejectedValue(Object.assign(new Error("boom"), { status: 502, body: { detail: "principal leaked@corp" } }))
    await click("g1e-access-run-go")
    expect(q("g1e-access-run-failed")?.textContent).toBe("Couldn't run these grants, so nothing ran. Try again.")
    expect(text()).not.toContain("leaked@corp")
  })
})

describe("ADR-119: the words", () => {
  it("names each statement and the group's afterwards in plain words", () => {
    expect(statementWordsOf(SELECT_ORDERS)).toBe(`Let ${GROUP} read main.demo.orders`)
    expect(statementWordsOf(USE_SCHEMA)).toBe(`Let ${GROUP} use schema main.demo`)
    expect(afterwardsLines([SELECT_ORDERS])).toEqual([
      `After these run, ${GROUP} will be able to read main.demo.orders. Nothing else changes, and no access is taken away.`,
    ])
  })
})
