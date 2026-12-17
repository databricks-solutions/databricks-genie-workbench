// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { costReasonOf } from "@/lib/genie-one-eval"
import type { GrantStatus, RunCost } from "@/types"
import { CONFIG_EXAMPLE, SCORECARD_EXAMPLE, runDetail, scorecard } from "../../fixtures"

const api = vi.hoisted(() => ({
  getGenieOneEvalRunScorecard: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunCost as RunCostCard } from "./RunCost"
import { RunSummary } from "./RunSummary"

/** A finished run with a headline, as the Summary needs it. */
const SUMMARY_DETAIL = runDetail({ asks_failed: 0 }, {
  status: "succeeded",
  headline: { right: 3, evaluable: 4, total: 5, value: 0.75, reason: null, not_evaluable: 1, not_evaluable_by_reason: { not_graded: 1 }, partial: false, consistent: null, consistency_evaluable: 0 },
})
async function renderSummary(grants: GrantStatus[] = [], onOpenGrant = vi.fn()) {
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: false, detail: "Not built yet" })
  await act(async () => root.render(
    <RunSummary detail={SUMMARY_DETAIL} onForbidden={vi.fn()} onOpenQuestions={vi.fn()} onOpenTab={vi.fn()} grants={grants} onOpenGrant={onOpenGrant} />,
  ))
  await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}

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

const COST = SCORECARD_EXAMPLE.cost as RunCost
/** api 1.14's GET /config row for system billing, missing. */
const BILLING_GRANT: GrantStatus = {
  id: "app_sp.system_billing.select", identity: "app_sp", object: "system.billing.usage, system.billing.list_prices",
  privilege: "USE SCHEMA, SELECT", status: "missing", required: false,
  grant_sql: "GRANT SELECT ON TABLE system.billing.usage TO `<app-sp-application-id>`;", needed_for: ["run cost (M2)"],
}
const costOf = (overrides: Partial<RunCost>): RunCost => ({ ...COST, ...overrides })
async function render(cost: RunCost | null) {
  await act(async () => root.render(<RunCostCard cost={cost} />))
}
const text = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)?.textContent ?? null
/** No digit 0 standing alone as an amount: "0", "0.00", "$0.00", "0 DBUs". */
const ZERO_AMOUNT = /(^|[^\d.])\$?0(\.0+)?(?![\d.])/

describe("wi_m2_12 run cost (ux-spec Run cost (M2), api 1.14, AC-WI-M2-12.3)", () => {
  it("wi_m2_12 run cost labels the amount Job compute and Genie One, never Total", async () => {
    await render(costOf({ actual_status: "joined", actual_reason: null, dbus: 12.5, list_cost_usd: 3.1 }))
    expect(text("g1e-overview-cost-actual-label")).toBe("Job compute and Genie One")
    expect(text("g1e-overview-cost-actual-value")).toBe("12.50 DBUs · $3.10 at list price")
    expect(text("g1e-overview-cost-actual-detail")).toBeNull()
    expect(host.textContent).not.toMatch(/total/i)
  })

  it("wi_m2_12 run cost joined with no list price shows the DBUs alone", async () => {
    await render(costOf({ actual_status: "joined", actual_reason: null, dbus: 4, list_cost_usd: null }))
    expect(text("g1e-overview-cost-actual-value")).toBe("4.00 DBUs")
  })

  it("wi_m2_12 run cost not evaluable shows its status and the part actual_reason names, and no amount", async () => {
    await render(costOf({ actual_status: "not_evaluable", actual_reason: "genie:genie_usage_shared", dbus: null, list_cost_usd: null }))
    expect(text("g1e-overview-cost-actual-value")).toBe("Not evaluable")
    expect(text("g1e-overview-cost-actual-detail")).toBe("Genie One: shared with another run in the same hour")
    expect(text("g1e-overview-cost-actual")).not.toMatch(ZERO_AMOUNT)
    expect(host.textContent).not.toMatch(/total|DBU|\$/i)
  })

  it("wi_m2_12 run cost pending names the part, and says it was read once at publish (W11)", async () => {
    await render(costOf({ actual_status: "pending", actual_reason: "job_compute:billing_not_landed", dbus: null, list_cost_usd: null }))
    expect(text("g1e-overview-cost-actual-value")).toBe("Pending")
    expect(text("g1e-overview-cost-actual-detail")).toBe("Job compute: not joined at publish, never re-read")
    expect(text("g1e-overview-cost-actual")).not.toMatch(ZERO_AMOUNT)
  })

  it("wi_m2_12 run cost with both parts open names each in its words, never the stored codes (report/cost.py joins them)", async () => {
    await render(costOf({ actual_status: "pending", actual_reason: "job_compute:billing_not_landed, genie:billing_not_landed", dbus: null, list_cost_usd: null }))
    expect(text("g1e-overview-cost-actual-detail")).toBe("Job compute: not joined at publish, never re-read; Genie One: not joined at publish, never re-read")
    await render(costOf({ actual_status: "not_evaluable", actual_reason: "job_compute:no_access:app_sp.system_billing.select, genie:genie_usage_shared", dbus: null, list_cost_usd: null }))
    expect(text("g1e-overview-cost-actual-detail")).toBe("Job compute: no_access:app_sp.system_billing.select; Genie One: shared with another run in the same hour")
    await act(async () => root.render(<RunCostCard cost={costOf({ actual_status: "not_evaluable", actual_reason: "job_compute:no_access:app_sp.system_billing.select, genie:genie_usage_shared", dbus: null, list_cost_usd: null })} grants={[BILLING_GRANT]} onOpenGrant={vi.fn()} />))
    expect(text("g1e-overview-cost-actual-detail")).toBe("Job compute: no access to system.billing.usage, system.billing.list_prices; Genie One: shared with another run in the same hour")
    expect(host.querySelectorAll("[data-testid='g1e-overview-cost-grant']")).toHaveLength(1)
  })

  it("wi_m2_12 run cost never shows a 0 for an unknown, even when the body sends dbus 0 with a pending status", async () => {
    for (const actual_status of ["pending", "not_evaluable"] as const) {
      await render(costOf({ actual_status, actual_reason: "genie:genie_identity_shared", dbus: 0, list_cost_usd: 0 }))
      expect(text("g1e-overview-cost-actual")).not.toMatch(ZERO_AMOUNT)
      expect(text("g1e-overview-cost-actual-value")).toBe(actual_status === "pending" ? "Pending" : "Not evaluable")
      expect(text("g1e-overview-cost-actual-detail")).toBe("Genie One: the run asked as the app, so its usage can't be told apart from the app's own")
    }
  })

  it("wi_m2_12 run cost joined with no dbus reads No amount recorded, never 0", async () => {
    await render(costOf({ actual_status: "joined", actual_reason: null, dbus: null, list_cost_usd: null }))
    expect(text("g1e-overview-cost-actual-value")).toBe("No amount recorded")
    expect(text("g1e-overview-cost-actual")).not.toMatch(ZERO_AMOUNT)
  })

  it("wi_m2_12 run cost a missing reason reads No reason recorded", async () => {
    for (const actual_reason of [null, "", "  "]) {
      await render(costOf({ actual_status: "not_evaluable", actual_reason, dbus: null, list_cost_usd: null }))
      expect(text("g1e-overview-cost-actual-detail")).toBe("No reason recorded")
    }
  })

  // ux-spec "Run cost reasons" (architect 3c92153f), word for word, under each component.
  it.each([
    ["billing_not_landed", "not joined at publish, never re-read"],
    ["genie_usage_shared", "shared with another run in the same hour"],
    ["genie_identity_shared", "the run asked as the app, so its usage can't be told apart from the app's own"],
    ["no_job_run_id", "the run has no job run"],
    ["billing_read_failed", "billing couldn't be read"],
    ["list_price_missing", "no list price"],
    ["not_attributable", "can't be tied to one run"],
  ].flatMap(([code, phrase]) => [
    [`job_compute:${code}`, `Job compute: ${phrase}`],
    [`genie:${code}`, `Genie One: ${phrase}`],
  ]))("wi_m2_12 run cost each reason code reads its ux-spec phrase: %s", async (actual_reason, expected) => {
    await render(costOf({ actual_status: "not_evaluable", actual_reason, dbus: null, list_cost_usd: null }))
    expect(text("g1e-overview-cost-actual-detail")).toBe(expected)
  })

  it("wi_m2_12 run cost no_access names the grant's object from GET /config and links to its checklist row", async () => {
    const onOpenGrant = vi.fn()
    const cost = costOf({ actual_status: "not_evaluable", actual_reason: "genie:no_access:app_sp.system_billing.select", dbus: null, list_cost_usd: null })
    await act(async () => root.render(<RunCostCard cost={cost} grants={[...CONFIG_EXAMPLE.grants, BILLING_GRANT]} onOpenGrant={onOpenGrant} />))
    expect(text("g1e-overview-cost-actual-detail")).toBe("Genie One: no access to system.billing.usage, system.billing.list_prices")
    const link = host.querySelector("[data-testid='g1e-overview-cost-grant']") as HTMLButtonElement
    expect(link.querySelector("code")?.textContent).toBe("system.billing.usage, system.billing.list_prices")
    expect(link.textContent).toBe("no access to system.billing.usage, system.billing.list_prices")
    await act(async () => link.click())
    expect(onOpenGrant).toHaveBeenCalledExactlyOnceWith("app_sp.system_billing.select")
  })

  it("wi_m2_12 run cost no_access with no grant row shows the ID as stored, with no link", async () => {
    const cost = costOf({ actual_status: "not_evaluable", actual_reason: "genie:no_access:app_sp.system_billing.select", dbus: null, list_cost_usd: null })
    await act(async () => root.render(<RunCostCard cost={cost} grants={CONFIG_EXAMPLE.grants} onOpenGrant={vi.fn()} />))
    expect(text("g1e-overview-cost-actual-detail")).toBe("Genie One: no_access:app_sp.system_billing.select")
    expect(host.querySelector("[data-testid='g1e-overview-cost-grant']")).toBeNull()
  })

  it("wi_m2_12 run cost the cost's no_access link opens its grant (RunCost kept for revival; NIGHT-1 took it off the Summary)", async () => {
    const onOpenGrant = vi.fn()
    const cost = costOf({ actual_status: "not_evaluable", actual_reason: "job_compute:no_access:app_sp.system_billing.select", dbus: null, list_cost_usd: null })
    await act(async () => root.render(<RunCostCard cost={cost} grants={[BILLING_GRANT]} onOpenGrant={onOpenGrant} />))
    expect(text("g1e-overview-cost-actual-detail")).toBe("Job compute: no access to system.billing.usage, system.billing.list_prices")
    await act(async () => (host.querySelector("[data-testid='g1e-overview-cost-grant']") as HTMLButtonElement).click())
    expect(onOpenGrant).toHaveBeenCalledExactlyOnceWith("app_sp.system_billing.select")
  })

  it("wi_m2_12 run cost an unknown reason shows its code, and free text shows as sent", async () => {
    await render(costOf({ actual_status: "not_evaluable", actual_reason: "storage:quota_unknown" }))
    expect(text("g1e-overview-cost-actual-detail")).toBe("storage: quota_unknown")
    // The api 1.6 example's reason, free text.
    await render(COST)
    expect(text("g1e-overview-cost-actual-detail")).toBe("system.billing.usage rows haven't landed yet")
  })

  it.each([
    ["genie:constructor", "Genie One: constructor"],
    ["genie:__proto__", "Genie One: __proto__"],
    ["genie:toString", "Genie One: toString"],
    ["genie:hasOwnProperty", "Genie One: hasOwnProperty"],
    ["constructor:billing_not_landed", "constructor: not joined at publish, never re-read"],
    ["__proto__:genie_usage_shared", "__proto__: shared with another run in the same hour"],
    ["constructor:__proto__", "constructor: __proto__"],
  ])("wi_m2_12 run cost an inherited property name is a code, never a label: %s", async (actual_reason, expected) => {
    // The words first, so a `__proto__` object fails here rather than crashing React's render.
    const part = costReasonOf(actual_reason)
    expect(`${part?.component}: ${part?.text}`).toBe(expected)
    await render(costOf({ actual_status: "not_evaluable", actual_reason, dbus: null, list_cost_usd: null }))
    expect(text("g1e-overview-cost-actual-detail")).toBe(expected)
  })

  it("wi_m2_12 run cost the value column may shrink and wraps unbroken text (layout in browser-check-run-cost.md)", async () => {
    await render(costOf({ actual_status: "not_evaluable", actual_reason: `genie:${"x".repeat(400)}` }))
    const row = host.querySelector("[data-testid='g1e-overview-cost-actual']") as HTMLElement
    const cell = host.querySelector("[data-testid='g1e-overview-cost-actual-cell']") as HTMLElement
    expect(row.className).toContain("grid-cols-[12rem_minmax(0,1fr)]")
    expect(cell.className.split(" ")).toEqual(expect.arrayContaining(["min-w-0", "wrap-anywhere"]))
  })

  it("wi_m2_12 run cost shows the warehouse and grader counts, each not evaluable", async () => {
    await render(costOf({ warehouse_statements: 51, grader_calls: { ai: 12, code: 5 } }))
    expect(text("g1e-overview-cost-warehouse-label")).toBe("Warehouse compute")
    expect(text("g1e-overview-cost-warehouse-value")).toBe("51 statements")
    expect(text("g1e-overview-cost-warehouse-detail")).toBe("Not evaluable: can't be tied to one run")
    expect(text("g1e-overview-cost-graders-label")).toBe("Graders")
    expect(text("g1e-overview-cost-graders-value")).toBe("17 grader calls")
    expect(text("g1e-overview-cost-graders-detail")).toBe("Not evaluable: can't be tied to one run")
  })

  it("wi_m2_12 run cost counts of 1 are singular", async () => {
    await render(costOf({ warehouse_statements: 1, grader_calls: { ai: 1 } }))
    expect(text("g1e-overview-cost-warehouse-value")).toBe("1 statement")
    expect(text("g1e-overview-cost-graders-value")).toBe("1 grader call")
  })

  it("wi_m2_12 run cost null cost says none was recorded, with no count or amount", async () => {
    await render(null)
    expect(text("g1e-overview-cost-none")).toBe("No cost was recorded for this run.")
    expect(text("g1e-overview-cost")).not.toMatch(/\d/)
  })

  it("NIGHT-1 the run's Summary shows no This run card and no cost (the human, 2026-12-09; the API keeps it)", async () => {
    api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: true, data: scorecard() })
    await renderSummary()
    expect(host.querySelector("[data-testid='g1e-this-run']")).toBeNull()
    expect(host.querySelector("[data-testid='g1e-overview-cost']")).toBeNull()
    expect(host.querySelector("[data-testid='g1e-not-measured']")).toBeNull()
  })
})
