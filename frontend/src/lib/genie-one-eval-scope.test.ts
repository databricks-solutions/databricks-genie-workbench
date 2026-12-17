import { describe, expect, it, vi } from "vitest"
import { loadContract } from "../../test-support/g1e-contract"
import { NOT_COUNTED, known, unknown } from "./g1e-known"
import { ApiError } from "@/lib/api"
import { assetLabelsOf, excludedReasonText, nameFromPicks } from "./genie-one-eval-scope"
import {
  BRIEF_INVALID_TEXT,
  BRIEF_PLAN_TEXT,
  GENERATE_RUNNING_TEXT,
  ROUTE_ERROR_CODES,
  SCOPE_INPUT_KEYS,
  SCOPE_SERVER_KEYS,
  SEMANTICS_MISSING_TEXT,
  USER_TIMEZONE_MISSING_TEXT,
  WEAK_KEYS_BANNER_TEXT,
  adoptBriefPlan,
  adoptEstimate,
  adoptLoadedPlan,
  adoptResolve,
  adoptSavedPlan,
  adoptScope,
  adoptVersionRef,
  browserTimeZone,
  canGenerate,
  capEstimateOf,
  certificationText,
  countText,
  estimatedCostText,
  forecastShareText,
  isBriefTooLong,
  isGenerateStarted,
  isPickable,
  foundFromText,
  isScopeSummaryRow,
  keyStrengthText,
  modelCallTotal,
  overCapText,
  pickKey,
  questionShapeText,
  routeErrorOf,
  routeTypeText,
  scopeAssetRefOf,
  scopeCapHintText,
  scopeDomainOf,
  scopeErrorText,
  scopeIdFrom,
  scopeIdProblem,
  scopeInputFrom,
  showWeakKeysBanner,
} from "@/lib/genie-one-eval-scope"
import type { GenerateGate, ScopeRoute } from "@/lib/genie-one-eval-scope"
import { COST_ESTIMATE_EXAMPLE, PLAN_EXAMPLE, RESOLVE_EXAMPLE, SCOPE_EXAMPLE, costEstimate, plan } from "@/components/genie-one-eval/fixtures-m3"
import type { ScopeErrorResponse } from "@/types"

const SCOPE = "finance-revenue"
// The example plan targets 4 + 3 questions. The separate API example costs a different plan.
const planEstimate = costEstimate({ questions: 7, repeats: 2, personas: 1, asks: 28, model_calls: { ...costEstimate().model_calls, rubric: 0 } })
const error = (overrides: Partial<ScopeErrorResponse>): ScopeErrorResponse => ({
  detail: "<b>raw detail</b>", code: "scope_empty", field: null, count: null, cap: null, asset: null, cell_id: null,
  asks: null, model_calls: null, cost_cap: null, ...overrides,
})

describe("wi_m3g_16 picking (AC-05, Q-01)", () => {
  it("wi_m3g_16 a picked domain sends domain_id null and its ref as tag_key, never the ref as domain_id", () => {
    expect(scopeDomainOf({ ref: "Finance", name: "Finance" })).toEqual({ domain_id: null, tag_key: "Finance", name: "Finance" })
  })

  it("lane Q26 a picked domain stores the name a person reads: its tag key's last segment, never a resource path", () => {
    expect(scopeDomainOf({ ref: "Example Airline Commercial/Loyalty", name: "Loyalty" }))
      .toEqual({ domain_id: null, tag_key: "Example Airline Commercial/Loyalty", name: "Loyalty" })
    expect(scopeDomainOf({ ref: "Example Airline Commercial", name: "domains/0000-synthetic" }).name).toBe("Example Airline Commercial")
    expect(scopeDomainOf({ ref: "/", name: "domains/0000-synthetic", subtitle: "Revenue and loyalty" }).name).toBe("Revenue and loyalty")
  })

  it("wi_m3g_16 an asset option becomes its ref; a domain, an unknown kind or an empty ref can't", () => {
    expect(scopeAssetRefOf({ kind: "metric_view", ref: "main.demo.mv_revenue" })).toEqual({ kind: "metric_view", ref: "main.demo.mv_revenue" })
    expect(scopeAssetRefOf({ kind: "domain", ref: "finance" })).toBeNull()
    expect(scopeAssetRefOf({ kind: "notebook" as never, ref: "x" })).toBeNull()
    expect(scopeAssetRefOf({ kind: "table", ref: "" })).toBeNull()
    expect(isPickable({ kind: "domain", ref: "finance" })).toBe(true)
    expect(isPickable({ kind: "notebook" as never, ref: "x" })).toBe(false)
  })

  it("wi_m3g_16 a Genie Agent or dashboard is never pickable under either lens (D1, scope 1.33)", () => {
    // A Genie Agent or dashboard is found from the scope's tables, never picked
    expect(isPickable({ kind: "genie_agent", ref: "agent-1" })).toBe(false)
    expect(isPickable({ kind: "dashboard", ref: "dash-1" })).toBe(false)
    // a stored definition that names one still reads as its ref (it loads, shows and saves; never refused on read)
    expect(scopeAssetRefOf({ kind: "genie_agent", ref: "agent-1" })).toEqual({ kind: "genie_agent", ref: "agent-1" })
    expect(scopeAssetRefOf({ kind: "dashboard", ref: "dash-1" })).toEqual({ kind: "dashboard", ref: "dash-1" })
    // the securables and domains stay pickable
    expect(isPickable({ kind: "table", ref: "main.a.b" })).toBe(true)
    expect(isPickable({ kind: "domain", ref: "finance" })).toBe(true)
  })

  it("wi_m3g_16 a Genie Agent or dashboard found from a table reads Found from that table, in plain words (D1)", () => {
    expect(foundFromText({ included_because: [{ via: "found_from_table", ref: "main.fin.sales" }] })).toBe("Found from main.fin.sales")
    expect(foundFromText({ included_because: [{ via: "domain", ref: "finance" }] })).toBeNull()
    expect(foundFromText({ included_because: [{ via: "explicit", ref: "agent-1" }, { via: "found_from_table", ref: "main.fin.sales" }] })).toBe("Found from main.fin.sales")
    expect(foundFromText({ included_because: [] })).toBeNull()
  })

  it("wi_m3g_16 one pick key per kind and ref", () => {
    expect(pickKey({ kind: "table", ref: "main.a.b" })).toBe(pickKey({ kind: "table", ref: "main.a.b" }))
    expect(pickKey({ kind: "table", ref: "main.a.b" })).not.toBe(pickKey({ kind: "view", ref: "main.a.b" }))
  })

  it.each([
    ["", "Use a name with a letter or digit"],
    ["Finance", "Use lower-case"],
    ["-finance", "Use lower-case"],
    ["finance__v1a2b3c4d", "can't end like a version"],
    ["finance--b3", "can't end like a version"],
    ["assets", "assets is reserved"],
  ])("wi_m3g_16 scope ID %j is refused", (id, why) => {
    expect(scopeIdProblem(id)).toContain(why)
  })

  it("wi_m3g_16 a scope ID from a name is a valid slug", () => {
    expect(scopeIdFrom("Finance revenue (Q3)!")).toBe("finance-revenue-q3")
    expect(scopeIdProblem(scopeIdFrom("Finance revenue (Q3)!"))).toBeNull()
  })
})

describe("wi_m3g_16 readiness copy (AC-06)", () => {
  it("wi_m3g_16 the forecast share is a percentage labelled Proposed, and null is Not forecast yet", () => {
    expect(forecastShareText({ value: 0.6, label: "Proposed" })).toBe("60% (Proposed)")
    expect(forecastShareText({ value: 0, label: "Proposed" })).toBe("0% (Proposed)")
    expect(forecastShareText({ value: null, label: "Proposed" })).toBe("Not forecast yet")
    expect(forecastShareText(null)).toBe("Not forecast yet")
  })

  it("wi_m3g_16 a count shows 0 only when it is a number", () => {
    expect(countText(0)).toBe("0")
    expect(countText(null)).toBe("Not counted")
    expect(countText(undefined)).toBe("Not counted")
    expect(countText(-1 as number)).toBe("Not counted")
  })

  it("W6 an asset's certified status reads Certified in Unity Catalog, the badge (decision 2), never the answer level", () => {
    expect(certificationText("certified")).toBe("Certified in Unity Catalog")
    expect(certificationText("none")).toBe("Not certified")
    expect(certificationText("deprecated")).toBe("Deprecated")
  })

  it("wi_m3g_16 certification unknown is never Not certified", () => {
    expect(certificationText("unknown")).toBe("Certification unknown")
    expect(certificationText("none")).toBe("Not certified")
  })

  it.each(["constructor", "__proto__", "toString", "hasOwnProperty"])("wi_m3g_16 an inherited name %s is a code in every label, never a label", (code) => {
    for (const label of [certificationText, keyStrengthText, questionShapeText, routeTypeText]) expect(label(code)).toBe(code)
  })

  it("wi_m3g_16 the weak-keys banner needs readiness with no certified metric views and no curated SQL", () => {
    expect(showWeakKeysBanner({ certified_metric_views: 0, curated_sql: 0 })).toBe(true)
    expect(showWeakKeysBanner({ certified_metric_views: 1, curated_sql: 0 })).toBe(false)
    expect(showWeakKeysBanner({ certified_metric_views: 0, curated_sql: 4 })).toBe(false)
    expect(showWeakKeysBanner(null)).toBe(false)
    expect(WEAK_KEYS_BANNER_TEXT).toContain("Some calculations or sources may need confirmation")
    expect(WEAK_KEYS_BANNER_TEXT).not.toMatch(/only be checked|AI's own reading|keys?\b/i)
  })
})

describe("wi_m3g_16 api 1.17's planner codes (architect's copy)", () => {
  it("wi_m3g_16 brief_invalid reads architect's copy, never the detail", () => {
    expect(scopeErrorText(error({ code: "brief_invalid" }), "fallback")).toBe("Couldn't turn that brief into a plan. Reword it, or edit the default plan.")
    expect(BRIEF_INVALID_TEXT).toBe("Couldn't turn that brief into a plan. Reword it, or edit the default plan.")
  })

  it("wi_m3g_16 semantics_missing names its asset before architect's copy, and still reads without one", () => {
    expect(scopeErrorText(error({ code: "semantics_missing", asset: "main.demo.mv_revenue" }), "fallback"))
      .toBe("mv_revenue: Couldn't read this asset's measures and dimensions. Resolve the scope again.")  // never the ref
    expect(scopeErrorText(error({ code: "semantics_missing" }), "fallback")).toBe(SEMANTICS_MISSING_TEXT)
  })

  it("wi_m3g_16 cell_id_invalid names its cell, and without one is the fallback", () => {
    expect(scopeErrorText(error({ code: "cell_id_invalid", cell_id: "c-0123456789abcdef" }), "fallback"))
      .toBe("Cell c-0123456789abcdef has a stale or repeated ID, so the plan wasn't saved.")
    expect(scopeErrorText(error({ code: "cell_id_invalid" }), "fallback")).toBe("fallback")
  })

  it("wi_m3g_16 generate_running says a generation is already queued or running", () => {
    expect(scopeErrorText(error({ code: "generate_running" }), "fallback")).toBe(GENERATE_RUNNING_TEXT)
    expect(GENERATE_RUNNING_TEXT).toBe(
      "Generation is already queued or running for this scope. If nothing is running, try again in a moment.",
    )
  })

  it("wi_m3g_16 user_timezone_missing says the scope needs a time zone before generating", () => {
    expect(scopeErrorText(error({ code: "user_timezone_missing", field: "definition.user_timezone" }), "fallback")).toBe(USER_TIMEZONE_MISSING_TEXT)
    expect(USER_TIMEZONE_MISSING_TEXT).toBe(
      // The refusal says where to set one.
      "This scope has no time zone to pin its relative dates, so it can't generate. Set one in the scope's Settings, or save the scope again from a browser that reports one.",
    )
  })

  it("wi_m3g_16 a new scope's time zone is the browser's, or null when it reports none", () => {
    const options = vi.spyOn(Intl.DateTimeFormat.prototype, "resolvedOptions")
    try {
      options.mockReturnValue({ timeZone: "Europe/London" } as Intl.ResolvedDateTimeFormatOptions)
      expect(browserTimeZone()).toBe("Europe/London")
      options.mockReturnValue({ timeZone: "" } as Intl.ResolvedDateTimeFormatOptions)
      expect(browserTimeZone()).toBeNull()
      options.mockImplementation(() => { throw new RangeError("x") })
      expect(browserTimeZone()).toBeNull()
    } finally {
      options.mockRestore()
    }
  })

  it("wi_m3g_16 generate_not_configured's copy holds for every cause 1.17 gives it, the round-trip endpoint included", () => {
    // No job, a job without the generate parameters, or a round-trip endpoint unset or of the phraser's family:
    // each is the deployment's setup, so the one line stays true and names no cause it can't see.
    expect(scopeErrorText(error({ code: "generate_not_configured" }), "fallback")).toBe("Benchmark generation isn't set up in this deployment")
  })
})

// The contract file itself: every code ScopeErrorResponse lists has its own copy,
// so a code the contract adds can't fall through to the generic line unseen.
const contractCodes = loadContract<{ components: { schemas: { ScopeErrorResponse: { properties: { code: { enum: string[] } } } } } }>(
  "api/openapi.yaml",
)?.components.schemas.ScopeErrorResponse.properties.code.enum

describe.skipIf(contractCodes == null)("wi_m3g_16 every contract error code has its own copy (api 1.17)", () => {
  const FALLBACK = "FALLBACK"
  const everyField = { field: "definition.domains", count: 731, cap: 500, asset: "main.demo.t", cell_id: "c-0123456789abcdef", asks: 2400, model_calls: 3100, cost_cap: { asks: 2000, model_calls: 5000 } }

  it.each(contractCodes ?? [])("wi_m3g_16 %s has copy of its own, never the fallback or the detail", (code) => {
    const copy = scopeErrorText(error({ code: code as ScopeErrorResponse["code"], ...everyField }), FALLBACK)
    expect(copy).not.toBe(FALLBACK)
    expect(copy).not.toContain("raw detail")
  })
})

describe("wi_m3g_16 error copy from the code only (AC-07, AC-13)", () => {
  it("wi_m3g_16 scope_too_large uses the body's count and cap", () => {
    expect(scopeErrorText(error({ code: "scope_too_large", count: 731, cap: 500 }), "fallback")).toBe("731 assets: narrow it to 500 or fewer. Try a sub-domain.")
    expect(scopeErrorText(error({ code: "scope_too_large", count: 731, cap: 250 }), "fallback")).toBe("731 assets: narrow it to 250 or fewer. Try a sub-domain.")
  })

  it("wi_m3g_16 a code missing its field, or no code at all, is the fallback, never the raw detail", () => {
    expect(scopeErrorText(error({ code: "scope_too_large" }), "Couldn't resolve the scope.")).toBe("Couldn't resolve the scope.")
    expect(scopeErrorText(error({ code: "asset_outside_scope" }), "fallback")).toBe("fallback")
    expect(scopeErrorText(null, "Couldn't save the scope.")).toBe("Couldn't save the scope.")
    expect(scopeErrorText(error({ code: "scope_on_fire" as never }), "fallback")).toBe("fallback")
  })

  it("wi_m3g_16 each plan error names its asset or cell", () => {
    expect(scopeErrorText(error({ code: "asset_outside_scope", asset: "main.demo.other" }), "f")).toBe("main.demo.other isn't in this scope.")
    expect(scopeErrorText(error({ code: "filtered_dimension_grouped", cell_id: "c-0123456789abcdef" }), "f")).toContain("c-0123456789abcdef")
    expect(scopeErrorText(error({ code: "scope_not_resolved" }), "f")).toBe("Resolve the scope before planning")
  })

  it("wi_m3g_16 over_cost_cap names each limit that is set, from the 409's fields", () => {
    const cap = { asks: 2000, model_calls: 5000 }
    expect(scopeErrorText(error({ code: "over_cost_cap", asks: 2400, model_calls: 3100, cost_cap: cap }), "f"))
      .toBe("This plan is over the scope's cost cap: 2400 asks of 2000, 3100 model calls of 5000")
    expect(overCapText(2400, 3100, { asks: 2000, model_calls: null })).toBe("This plan is over the scope's cost cap: 2400 asks of 2000")
    expect(overCapText(null, null, null)).toBe("This plan is over the scope's cost cap.")
  })
})

describe("wi_m3g_16 an estimate never shows an unknown as 0 (AC-11)", () => {
  it("wi_m3g_16 an unpriced estimate is No price yet (Proposed)", () => {
    expect(estimatedCostText({ amount: null, unit: null, label: "Proposed" })).toBe("No price yet (Proposed)")
    expect(estimatedCostText({ amount: 12.5, unit: "USD", label: "Proposed" })).toBe("12.5 USD (Proposed)")
  })

  it("wi_m3g_16 the model call total is unknown when a kind is missing or isn't a count", () => {
    expect(modelCallTotal(COST_ESTIMATE_EXAMPLE)).toEqual(known(244))
    const missing = { ...COST_ESTIMATE_EXAMPLE.model_calls } as Record<string, unknown>
    delete missing.rubric
    expect(modelCallTotal({ model_calls: missing as never })).toEqual(unknown(NOT_COUNTED))
    // api 1.47: the repair bound is one of the kinds, so an estimate without it never totals short
    const noRepair = { ...COST_ESTIMATE_EXAMPLE.model_calls } as Record<string, unknown>
    delete noRepair.repair
    expect(modelCallTotal({ model_calls: noRepair as never })).toEqual(unknown(NOT_COUNTED))
    expect(modelCallTotal({ model_calls: { ...COST_ESTIMATE_EXAMPLE.model_calls, phrasing: "30" as never } })).toEqual(unknown(NOT_COUNTED))
    expect(modelCallTotal({ model_calls: null as never })).toEqual(unknown(NOT_COUNTED))
  })
})

describe("wi_m3g_16 a reply renders only when it is for what was asked (AC-13)", () => {
  it("wi_m3g_16 a malformed scope row can't be opened", () => {
    expect(isScopeSummaryRow({ scope_id: SCOPE, version: 3, plan_version: 2 })).toBe(true)
    expect(isScopeSummaryRow({ scope_id: "", version: 3, plan_version: null })).toBe(false)
    expect(isScopeSummaryRow({ scope_id: SCOPE, version: "3", plan_version: null })).toBe(false)
    expect(isScopeSummaryRow({ scope_id: SCOPE, version: 3, plan_version: "2" })).toBe(false)
  })

  it("wi_m3g_16 a 202 with no run id isn't shown as started", () => {
    expect(isGenerateStarted({ generate_run_id: "5d1c", job_run_id: 1 })).toBe(true)
    expect(isGenerateStarted({ generate_run_id: "", job_run_id: 1 })).toBe(false)
    expect(isGenerateStarted({ job_run_id: 1 } as never)).toBe(false)
    expect(BRIEF_PLAN_TEXT).toBe("Unsaved plan from your brief")
  })
})

// ----- Review r1's proposed check: every response boundary, with each identity and each field sent mutated on its own. -----

/** A deep copy of `base` with the value at `path` replaced. */
function mutate<T>(base: T, path: (string | number)[], value: unknown): T {
  const copy = structuredClone(base) as Record<string | number, unknown>
  let node = copy
  for (const key of path.slice(0, -1)) node = node[key] as Record<string | number, unknown>
  node[path[path.length - 1]] = value
  return copy as T
}

/** A value of the same kind as `value` that differs from it. */
function changed(value: unknown): unknown {
  if (typeof value === "string") return `${value}~`
  if (typeof value === "number") return value + 1
  if (typeof value === "boolean") return !value
  if (value === null) return "~"
  if (Array.isArray(value)) return value.length > 0 ? [] : ["~"]
  return { ...(value as object), "~": 1 }
}

describe("wi_m3g_16 the adoption rule at every boundary (review r1 P1-2, P1-3)", () => {
  it("wi_m3g_16 a create is adopted only at exactly version 1, a save only at exactly the shown version + 1", () => {
    expect(adoptVersionRef({ scope_id: SCOPE, version: 1 }, SCOPE, 1)).toBe(true)
    expect(adoptVersionRef({ scope_id: SCOPE, version: 3 }, SCOPE, 3)).toBe(true)
    for (const ref of [{ scope_id: "other", version: 3 }, { scope_id: SCOPE, version: 2 }, { scope_id: SCOPE, version: 4 }, { scope_id: SCOPE, version: "3" }, null]) {
      expect(adoptVersionRef(ref as never, SCOPE, 3)).toBe(false)
    }
  })

  const scopeCases: [string, (string | number)[], unknown][] = [
    ["scope_id", ["scope_id"], "other"],
    ["version", ["version"], 3],
    ["definition.scope_id", ["definition", "scope_id"], "other"],
    ["definition.version", ["definition", "version"], 1],
    ["resolution.scope_id", ["resolution", "scope_id"], "other"],
    ["resolution.scope_version", ["resolution", "scope_version"], 1],
    ["resolution.error", ["resolution", "error"], { code: "scope_too_large", count: 9, cap: 1 }],
    ["readiness.scope_id", ["readiness", "scope_id"], "other"],
    ["readiness.scope_version", ["readiness", "scope_version"], 1],
    ["readiness without a resolution", ["resolution"], null],
    ["plan.scope_id", ["plan", "scope_id"], "other"],
    ["plan.scope_version", ["plan", "scope_version"], 1],
    ["plan.plan_version null on a saved plan", ["plan", "plan_version"], null],
  ]
  it("wi_m3g_16 a scope is adopted whole", () => {
    expect(adoptScope(SCOPE_EXAMPLE, SCOPE)).toBe(true)
    expect(adoptScope(SCOPE_EXAMPLE, SCOPE, SCOPE_EXAMPLE.version)).toBe(true)
    expect(adoptScope(SCOPE_EXAMPLE, SCOPE, SCOPE_EXAMPLE.version + 1)).toBe(false)
  })
  it.each(scopeCases)("wi_m3g_16 a scope with another %s is refused", (_label, path, value) => {
    expect(adoptScope(mutate(SCOPE_EXAMPLE, path, value), SCOPE)).toBe(false)
  })

  // RESOLVE_EXAMPLE is stored as version 2: the resolve of version 1.
  it.each<[string, (string | number)[], unknown]>([
    ["scope_id", ["scope_id"], "other"],
    ["version (skipped one)", ["version"], 3],
    ["version (no advance)", ["version"], 1],
    ["resolution.scope_id", ["resolution", "scope_id"], "other"],
    ["resolution.scope_version", ["resolution", "scope_version"], 1],
    ["resolution.error", ["resolution", "error"], { code: "scope_too_large", count: 9, cap: 1 }],
    ["readiness.scope_id", ["readiness", "scope_id"], "other"],
    ["readiness.scope_version", ["readiness", "scope_version"], 1],
    ["no readiness", ["readiness"], null],
  ])("wi_m3g_16 a resolve with another %s is refused", (_label, path, value) => {
    expect(adoptResolve(RESOLVE_EXAMPLE, SCOPE, 2)).toBe(true)
    expect(adoptResolve(mutate(RESOLVE_EXAMPLE, path, value), SCOPE, 2)).toBe(false)
  })

  it.each<[string, (string | number)[], unknown]>([
    ["scope_id", ["scope_id"], "other"],
    ["scope_version", ["scope_version"], 3],
    ["plan_version", ["plan_version"], 2],
    ["plan_version null", ["plan_version"], null],
    ["cells that aren't a list", ["cells"], null],
  ])("wi_m3g_16 a loaded plan with another %s is refused", (_label, path, value) => {
    expect(adoptLoadedPlan(PLAN_EXAMPLE, SCOPE, 2, 1)).toBe(true)
    expect(adoptLoadedPlan(mutate(PLAN_EXAMPLE, path, value), SCOPE, 2, 1)).toBe(false)
  })
  it("wi_m3g_16 with no plan saved on the version, only its unsaved default plan is adopted", () => {
    expect(adoptLoadedPlan(plan({ plan_version: null, source: "default" }), SCOPE, 2, null)).toBe(true)
    expect(adoptLoadedPlan(plan({ plan_version: null, source: "brief" }), SCOPE, 2, null)).toBe(false)
    expect(adoptLoadedPlan(plan({ plan_version: 1 }), SCOPE, 2, null)).toBe(false)
  })

  const briefReply = plan({ plan_version: null, source: "brief", brief: "Revenue by region" })
  it.each<[string, (string | number)[], unknown]>([
    ["scope_id", ["scope_id"], "other"],
    ["scope_version (the reviewer's probe)", ["scope_version"], 999],
    ["plan_version", ["plan_version"], 1],
    ["source", ["source"], "edited"],
    ["brief", ["brief"], "Another brief"],
    ["brief null", ["brief"], null],
  ])("wi_m3g_16 a brief plan with another %s is refused", (_label, path, value) => {
    expect(adoptBriefPlan(briefReply, SCOPE, 2, "Revenue by region")).toBe(true)
    expect(adoptBriefPlan(mutate(briefReply, path, value), SCOPE, 2, "Revenue by region")).toBe(false)
  })

  // A save of the edited plan: stored on scope version 2 itself with plan 2 (lane M24j follow-up: no version written).
  const sentCells = [{ ...PLAN_EXAMPLE.cells[0], target_count: 7 }, PLAN_EXAMPLE.cells[1]]
  const request = { source: "edited" as const, brief: null, cells: sentCells, rubric_items: [] }
  const expectedSave = { scopeId: SCOPE, scopeVersion: 2, planVersion: 2, request }
  const savedReply = plan({ scope_version: 2, plan_version: 2, source: "edited", brief: null, cells: sentCells, rubric_items: [] })
  it("wi_m3g_16 a saved plan is adopted when it is exactly the plan sent, at exactly the next versions, in any cell order", () => {
    expect(adoptSavedPlan(savedReply, expectedSave)).toBe(true)
    expect(adoptSavedPlan({ ...savedReply, cells: [...sentCells].reverse() }, expectedSave)).toBe(true)
  })
  it.each<[string, (string | number)[], unknown]>([
    ["scope_id", ["scope_id"], "other"],
    ["scope_version (an older one)", ["scope_version"], 1],
    ["scope_version (one a plan save never writes)", ["scope_version"], 3],
    ["needs_recheck (a just-saved plan is checked)", ["needs_recheck"], true],
    ["plan_version (no advance)", ["plan_version"], 1],
    ["plan_version (skipped one)", ["plan_version"], 3],
    ["source", ["source"], "default"],
    ["brief", ["brief"], "a brief"],
    ["rubric_items", ["rubric_items"], ["quality"]],
    ...Object.entries(sentCells[0]).map(([field, value]): [string, (string | number)[], unknown] => [`cell field ${field}`, ["cells", 0, field], changed(value)]),
    ["one cell dropped", ["cells"], [sentCells[0]]],
    ["a cell added", ["cells"], [...sentCells, { ...sentCells[0], cell_id: "c-ffffffffffffffff" }]],
    ["a cell twice in place of another", ["cells"], [sentCells[0], sentCells[0]]],
  ])("wi_m3g_16 a saved plan with another %s is refused", (_label, path, value) => {
    expect(adoptSavedPlan(mutate(savedReply, path, value), expectedSave)).toBe(false)
  })

  it.each<[string, (string | number)[], unknown]>([
    ["scope_id", ["scope_id"], "other"],
    ["scope_version (the reviewer's probe)", ["scope_version"], 999],
    ["plan_version", ["plan_version"], 2],
    ["non-boolean over_cap", ["over_cap"], "false"],
    ["negative questions", ["questions"], -1],
    ["missing call kind", ["model_calls"], { planning: 0 }],
  ])("wi_m3g_16 an estimate with another %s is refused", (_label, path, value) => {
    expect(adoptEstimate(planEstimate, PLAN_EXAMPLE)).toBe(true)
    expect(adoptEstimate(mutate(planEstimate, path, value), PLAN_EXAMPLE)).toBe(false)
  })
})

describe("wi_m3g_16 saving a scope keeps its whole definition (review r1 P1-1)", () => {
  const loaded = mutate(mutate(SCOPE_EXAMPLE.definition, ["personas"], ["analyst"]), ["cost_cap"], { asks: 17, model_calls: 19 })
  const screen = { domains: [], assets: [{ kind: "table" as const, ref: "main.demo.t" }] }

  it("wi_m3g_16 every input field round-trips from the loaded definition except this screen's, and nothing server-owned is sent", () => {
    const body = scopeInputFrom(loaded, screen) as Record<string, unknown>
    for (const key of SCOPE_INPUT_KEYS) {
      if (key === "domains" || key === "assets") expect(body[key]).toEqual(screen[key])
      else expect(body[key], key).toEqual(loaded[key])
    }
    for (const key of SCOPE_SERVER_KEYS) expect(body, key).not.toHaveProperty(key)
    expect(Object.keys(body).sort()).toEqual([...SCOPE_INPUT_KEYS].sort())
  })
})

const contract = loadContract<{
  paths: Record<string, Record<string, { operationId?: string; responses?: Record<string, unknown> }>>
  components: { schemas: Record<string, { properties?: Record<string, { enum?: string[] }> }> }
}>("api/openapi.yaml")

describe.skipIf(contract == null)("wi_m3g_16 the lists match the contract file (review r1 P1-1, P1-5)", () => {
  const schemas = contract?.components.schemas ?? {}
  it("wi_m3g_16 SCOPE_INPUT_KEYS is ScopeDefinitionInput, and with SCOPE_SERVER_KEYS makes ScopeDefinition", () => {
    expect([...SCOPE_INPUT_KEYS].sort()).toEqual(Object.keys(schemas.ScopeDefinitionInput.properties ?? {}).sort())
    expect([...SCOPE_INPUT_KEYS, ...SCOPE_SERVER_KEYS].sort()).toEqual(Object.keys(schemas.ScopeDefinition.properties ?? {}).sort())
  })

  const codes = schemas.ScopeErrorResponse?.properties?.code?.enum ?? []
  const operations = Object.values(contract?.paths ?? {}).flatMap((methods) => Object.values(methods))
  it.each(Object.keys(ROUTE_ERROR_CODES) as ScopeRoute[])("wi_m3g_16 %s's allow-list is exactly the codes its 409 and 422 document", (route) => {
    const op = operations.find((o) => o?.operationId === route)
    expect(op, route).toBeDefined()
    for (const status of ["409", "422"] as const) {
      const text = JSON.stringify(op?.responses?.[status] ?? "")
      const documented = codes.filter((code) => new RegExp(`\\b${code}\\b`).test(text)).sort()
      expect([...(ROUTE_ERROR_CODES[route][Number(status) as 409 | 422] ?? [])].sort(), `${route} ${status}`).toEqual(documented)
    }
  })
})

describe("wi_m3g_16 error copy from an allow-list (review r1 P1-5)", () => {
  const apiError = (status: number, body: unknown) => new ApiError("x", status, null, body)
  it("wi_m3g_16 a code reads only on a route and status that document it", () => {
    expect(routeErrorOf(apiError(422, { detail: "x", code: "asset_outside_scope", asset: "a" }), "planFromBrief")?.code).toBe("asset_outside_scope")
    expect(routeErrorOf(apiError(422, { detail: "x", code: "filtered_dimension_grouped", cell_id: "c" }), "planFromBrief")).toBeNull()
    expect(routeErrorOf(apiError(409, { detail: "x", code: "asset_outside_scope", asset: "a" }), "planFromBrief")).toBeNull()
    expect(routeErrorOf(apiError(409, { detail: "x", code: "over_cost_cap" }), "saveScopePlan")).toBeNull()
    expect(routeErrorOf(apiError(422, { detail: "x", code: "not_a_code" }), "planFromBrief")).toBeNull()
  })

  it("wi_m3g_16 api 1.17's planner codes read only where 1.17 documents them", () => {
    // brief_invalid: the brief's 422 only.
    expect(routeErrorOf(apiError(422, { detail: "x", code: "brief_invalid" }), "planFromBrief")?.code).toBe("brief_invalid")
    expect(routeErrorOf(apiError(409, { detail: "x", code: "brief_invalid" }), "planFromBrief")).toBeNull()
    expect(routeErrorOf(apiError(422, { detail: "x", code: "brief_invalid" }), "saveScopePlan")).toBeNull()
    // semantics_missing: the plan read's, the brief's, and (api 1.55) the save's, estimate's and generate's 409.
    expect(routeErrorOf(apiError(409, { detail: "x", code: "semantics_missing", asset: "a" }), "getScopePlan")?.asset).toBe("a")
    expect(routeErrorOf(apiError(409, { detail: "x", code: "semantics_missing", asset: "a" }), "planFromBrief")?.code).toBe("semantics_missing")
    for (const route of ["saveScopePlan", "getScopeEstimate", "startGenerate"] as const) {
      expect(routeErrorOf(apiError(409, { detail: "x", code: "semantics_missing", asset: "a" }), route)?.code).toBe("semantics_missing")
    }
    expect(routeErrorOf(apiError(409, { detail: "x", code: "scope_not_resolved" }), "getScopeEstimate")).toBeNull()
    expect(routeErrorOf(apiError(422, { detail: "x", code: "semantics_missing" }), "planFromBrief")).toBeNull()
    // brief_call_failed: a 502 with no code. Even with one in its body, a 502 is never read as a code.
    expect(routeErrorOf(apiError(502, { detail: "x", code: "brief_invalid" }), "planFromBrief")).toBeNull()
    expect(routeErrorOf(apiError(502, { detail: "x", code: "brief_call_failed" }), "planFromBrief")).toBeNull()
    // cell_id_invalid: a plan save's 422 only.
    expect(routeErrorOf(apiError(422, { detail: "x", code: "cell_id_invalid", cell_id: "c" }), "saveScopePlan")?.cell_id).toBe("c")
    expect(routeErrorOf(apiError(422, { detail: "x", code: "cell_id_invalid", cell_id: "c" }), "planFromBrief")).toBeNull()
    expect(routeErrorOf(apiError(409, { detail: "x", code: "cell_id_invalid", cell_id: "c" }), "saveScopePlan")).toBeNull()
    // generate_running: generate's 409, and (api 1.153, follow-up) a plan save's and a resolve's.
    expect(routeErrorOf(apiError(409, { detail: "x", code: "generate_running" }), "startGenerate")?.code).toBe("generate_running")
    expect(routeErrorOf(apiError(422, { detail: "x", code: "generate_running" }), "startGenerate")).toBeNull()
    expect(routeErrorOf(apiError(409, { detail: "x", code: "generate_running" }), "saveScopePlan")?.code).toBe("generate_running")
    expect(routeErrorOf(apiError(409, { detail: "x", code: "generate_running" }), "getScopePlan")).toBeNull()
    // plan_needs_recheck: generate's 409 only.
    expect(routeErrorOf(apiError(409, { detail: "x", code: "plan_needs_recheck" }), "startGenerate")?.code).toBe("plan_needs_recheck")
    expect(routeErrorOf(apiError(409, { detail: "x", code: "plan_needs_recheck" }), "saveScopePlan")).toBeNull()
    // api 1.18 user_timezone_missing: generate's 422 only.
    const noZone = { detail: "x", code: "user_timezone_missing", field: "definition.user_timezone" }
    expect(routeErrorOf(apiError(422, noZone), "startGenerate")?.field).toBe("definition.user_timezone")
    expect(routeErrorOf(apiError(409, noZone), "startGenerate")).toBeNull()
    expect(routeErrorOf(apiError(422, noZone), "saveScope")).toBeNull()
  })

  it.each<[string, unknown, boolean]>([
    ["FastAPI's string_too_long on body.brief", { detail: [{ type: "string_too_long", loc: ["body", "brief"], msg: "x" }] }, true],
    ["another field's", { detail: [{ type: "string_too_long", loc: ["body", "name"], msg: "x" }] }, false],
    ["another type on brief", { detail: [{ type: "missing", loc: ["body", "brief"], msg: "x" }] }, false],
    ["a detail with no type", { detail: [{ msg: "x" }] }, false],
    ["a coded 422", { detail: "x", code: "not_a_code" }, false],
    ["a string detail", { detail: "brief too long" }, false],
  ])("wi_m3g_16 the brief is too long only on verified evidence: %s", (_label, body, expected) => {
    expect(isBriefTooLong(apiError(422, body))).toBe(expected)
    expect(isBriefTooLong(apiError(400, body))).toBe(false)
  })
})

describe("wi_m3g_16 the Generate gate (AC-11, AC-WI-M3G-16.3)", () => {
  const saved = PLAN_EXAMPLE
  const open = { plan: saved, estimate: planEstimate, dirty: false, busy: false, refusedOverCap: false, started: false, rejected: false }

  it("wi_m3g_16 Generate is enabled for the shown saved plan's own estimate under the cap", () => {
    expect(canGenerate(open)).toBe(true)
  })

  it.each<[string, Partial<GenerateGate>]>([
    ["no saved plan", { plan: { ...saved, plan_version: null } }],
    ["a refused reply on screen", { rejected: true }],
    ["an estimate for another scope version (the reviewer's probe)", { estimate: { ...planEstimate, scope_version: 999 } }],
    ["no estimate", { estimate: null }],
    ["unsaved edits", { dirty: true }],
    ["a request in flight", { busy: true }],
    ["an over-cap refusal for this version", { refusedOverCap: true }],
    ["a generate already accepted for this version", { started: true }],
    ["over the cap", { estimate: { ...planEstimate, over_cap: true } }],
    ["an estimate for another plan version", { estimate: { ...planEstimate, plan_version: 2 } }],
    ["an estimate for another scope", { estimate: { ...planEstimate, scope_id: "other" } }],
    ["a non-boolean over_cap", { estimate: { ...planEstimate, over_cap: "false" as never } }],
    ["a zero-question plan", { plan: { ...saved, cells: [] }, estimate: { ...planEstimate, questions: 0, asks: 0 } }],
    ["an estimate missing a call kind", { estimate: { ...planEstimate, model_calls: { planning: 0 } as never } }],
    ["an unsafe model call total", { estimate: { ...planEstimate, model_calls: { ...planEstimate.model_calls, quality: Number.MAX_SAFE_INTEGER } } }],
    ["matching but invalid versions", { plan: { ...saved, plan_version: 0 }, estimate: { ...planEstimate, plan_version: 0 } }],
    ["matching but blank scope IDs", { plan: { ...saved, scope_id: " " }, estimate: { ...planEstimate, scope_id: " " } }],
    ["matching IDs but different targets", { estimate: { ...planEstimate, questions: 30, asks: 120 } }],
    ["more asks than the personas explain", { estimate: { ...planEstimate, asks: 42 } }],
    ["asks missing the base", { estimate: { ...planEstimate, asks: 14 } }],
    ["no repeats", { estimate: { ...planEstimate, repeats: 0, asks: 0 } }],
    ["fractional repeats", { estimate: { ...planEstimate, repeats: 1.5, asks: 21 } }],
    ["negative personas", { estimate: { ...planEstimate, personas: -1, asks: 0 } }],
    ["fractional personas", { estimate: { ...planEstimate, personas: 0.5, asks: 21 } }],
    ["missing personas", { estimate: { ...planEstimate, personas: undefined as never } }],
    ["an unsafe ask count", { estimate: { ...planEstimate, repeats: Number.MAX_SAFE_INTEGER, asks: 14 * Number.MAX_SAFE_INTEGER } }],
    ["invalid targets that still add up", { plan: { ...saved, cells: saved.cells.map((c, i) => ({ ...c, target_count: i ? -1 : 8 })) } }],
  ])("wi_m3g_16 Generate stays off with %s", (_label, overrides) => {
    expect(canGenerate({ ...open, ...overrides })).toBe(false)
  })

  it.each([[1, 0, 7], [2, 1, 28], [3, 2, 63]])("wi_m3g_16 accepts %i repeats and %i personas with the base", (repeats, personas, asks) => {
    expect(canGenerate({ ...open, estimate: { ...planEstimate, repeats, personas, asks } })).toBe(true)
  })

  it.each([[1, 0, 7], [2, 1, 28], [3, 2, 63]])("wi_m3g_16 each saved criterion is checked on every one of the %i×(1+%i) asks per question", (repeats, personas, asks) => {
    for (const rubric_items of [[], ["Period"], ["Period", "Net of refunds"]]) {
      const plan = { ...saved, rubric_items }
      for (const rubric of [0, 1, 7, 28, 60, 126, asks, asks * 2, asks * 2 + 1]) {
        const estimate = { ...planEstimate, repeats, personas, asks, model_calls: { ...planEstimate.model_calls, rubric } }
        const expected = rubric === asks * rubric_items.length
        expect(adoptEstimate(estimate, plan)).toBe(expected)
        expect(canGenerate({ ...open, plan, estimate })).toBe(expected)
      }
    }
  })
})

describe("wi_ux2_11 the pre-resolve cap estimate (AC-WI-UX2-11.5)", () => {
  it("wi_ux2_11 counts a catalog or schema by its child_count and a data asset as one", () => {
    expect(capEstimateOf([
      { kind: "catalog", childCount: 40 },
      { kind: "schema", childCount: 12 },
      { kind: "table" },
      { kind: "view" },
      { kind: "metric_view" },
    ])).toBe(40 + 12 + 3)
  })

  it("wi_ux2_11 leaves out domains, agents and dashboards, whose resolved count is unknown", () => {
    expect(capEstimateOf([
      { kind: "domain", childCount: 999 },
      { kind: "genie_agent" },
      { kind: "dashboard" },
    ])).toBe(0)
  })

  it("wi_ux2_11 a catalog or schema with no child_count adds nothing (it under-counts, never guesses)", () => {
    expect(capEstimateOf([
      { kind: "catalog", childCount: null },
      { kind: "schema" },
      { kind: "schema", childCount: -1 },
      { kind: "table" },
    ])).toBe(1)
  })

  it("wi_ux2_11 the hint reads as an estimate and names the real check, never a block", () => {
    const hint = scopeCapHintText(512, 500)
    expect(hint).toContain("About 512 assets")
    expect(hint).toContain("cap of 500")
    expect(hint).toContain("Resolving checks the real count")
  })
})

describe("AC-WI-UX2-11.18: a new scope's name from its picks", () => {
  it("AC-WI-UX2-11.18 the picks' names join with + (the prototype's Finance + Sales), blank names left out", () => {
    expect(nameFromPicks(["Finance", "Sales"])).toBe("Finance + Sales")
    expect(nameFromPicks(["Finance"])).toBe("Finance")
    expect(nameFromPicks([" ", "Sales", ""])).toBe("Sales")
    expect(nameFromPicks([])).toBe("")
  })
})

describe("the names of picked assets, in words (New scope; the display rule)", () => {
  it("a table, view or metric view is its name, and two of one name in different schemas say which schema in words", () => {
    const labels = assetLabelsOf([
      { key: "table:main.finance.orders", ref: "main.finance.orders", kind: "table" },
      { key: "table:main.sales.orders", ref: "main.sales.orders", kind: "table" },
      { key: "metric_view:main.demo.mv_revenue", ref: "main.demo.mv_revenue", kind: "metric_view" },
    ])
    expect([...labels.values()]).toEqual(["orders (finance)", "orders (sales)", "mv_revenue"])
  })

  it("a name shared by two schemas of one catalog only is told apart by the schema; the same schema name in two catalogs adds the catalog", () => {
    const labels = assetLabelsOf([
      { key: "table:main.finance.orders", ref: "main.finance.orders", kind: "table" },
      { key: "table:dev.finance.orders", ref: "dev.finance.orders", kind: "table" },
      { key: "view:main.sales.orders", ref: "main.sales.orders", kind: "view" },
    ])
    expect([...labels.values()]).toEqual(["orders (finance in main)", "orders (finance in dev)", "orders (sales)"])
  })

  it("a name picked once keeps its plain name, and a schema or catalog is named by its title", () => {
    const labels = assetLabelsOf([
      { key: "table:main.demo.orders", ref: "main.demo.orders", kind: "table" },
      { key: "schema:main.demo", ref: "main.demo", kind: "schema", title: "demo" },
    ])
    expect([...labels.values()]).toEqual(["orders", "demo"])
  })

  it("a Genie Agent is its title when the title reads clean, else a Genie Agent; never its ID", () => {
    const id = "0123456789abcdef0123456789abcdef"
    const labels = assetLabelsOf([
      { key: `genie_agent:${id}`, ref: id, kind: "genie_agent", title: "Finance agent" },
      { key: `genie_agent:${id}2`, ref: `${id}2`, kind: "genie_agent", title: "<b>Sales</b>" },
      { key: `genie_agent:${id}3`, ref: `${id}3`, kind: "genie_agent", title: null },
    ])
    expect([...labels.values()]).toEqual(["Finance agent", "a Genie Agent", "a Genie Agent"])
    for (const label of labels.values()) expect(label).not.toMatch(/[0-9a-f]{16,}|\w+\.\w+\.\w+/)
  })

  it("an empty list names nothing", () => {
    expect(assetLabelsOf([]).size).toBe(0)
  })
})

describe("wi_s7 D3: a named system table is reported in plain words (scope.yaml 1.30, api 1.81)", () => {
  it("wi_s7 the system_table reason reads as a system-managed table, left out", () => {
    expect(excludedReasonText("system_table")).toBe("A system-managed table, left out")
  })
})
