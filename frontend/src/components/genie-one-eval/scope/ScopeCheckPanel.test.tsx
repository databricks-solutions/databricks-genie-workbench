// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, expectTypeOf, it } from "vitest"
import type { GenerateGate } from "@/lib/genie-one-eval-scope"
import type { Readiness, ScopeCheck } from "@/types"
import { READINESS_EXAMPLE, RESOLUTION_EXAMPLE } from "../fixtures-m3"
import { ReadinessSummary } from "./ReadinessSummary"
import { ScopeCheckPanel } from "./ScopeCheckPanel"
import { AppReadGrants } from "./AssetGroups"
import { appReadRowsOf } from "@/lib/genie-one-eval-scope-assets"
import { CHECK_OUTDATED_TEXT, SCOPE_CHECK_ON_PLAN_TEXT, UNKNOWN_NUMBER_TEXT, actionGroupParts, checkIsFromEarlierPlan, questionsMoveText } from "./scope-copy"
import { q, qa, render, setUp, tearDown, text } from "./test-dom"

const THRESHOLDS = { questions: 25, held_out: 5, strong_share: 0.6, label: "Proposed" } as const
const FORECAST = { questions: 5, held_out: 1, certified: 0, defined: 0, inferred: 1, strong: 0 }
const GRANT = "GRANT BROWSE ON CATALOG `main` TO `<app-sp-application-id>`;"

const check = (overrides: Partial<ScopeCheck> = {}): ScopeCheck => ({
  verdict: "adequate", refusal: null, forecast: FORECAST, reasons: [], thresholds: THRESHOLDS, ...overrides,
})

const THIN = check({
  verdict: "thin",
  reasons: [
    { code: "few_questions", number: 5, actions: [{ action: "widen_scope", owner_role: "question_set_author", asset_ref: null, grant: null, questions: null, raises_to: null }] },
    { code: "low_strong_share", number: 0.4, actions: [{ action: "certify_metric_view", owner_role: "curator", asset_ref: "main.demo.mv_revenue", grant: null, questions: null, raises_to: null }] },
    { code: "assets_unread", number: 1, actions: [{ action: "request_access", owner_role: "source_owner", asset_ref: "main.demo.hidden", grant: GRANT, questions: null, raises_to: null }] },
  ],
})

/** 1.24: the Plan's example, one action per table, the questions it raises and the level it reaches. */
const TABLES = ["main.demo.fct_orders", "main.demo.fct_shipments", "main.demo.dim_region", "main.demo.fct_tickets"]
const DEFINE = check({
  verdict: "thin",
  reasons: [{ code: "low_strong_share", number: 0.3, actions: TABLES.map((ref, i) => ({
    action: "add_measure_definition", owner_role: "metric_view_author", asset_ref: ref, grant: null,
    questions: [5, 1, 1, 0][i], raises_to: "defined",
  })) }],
})

beforeEach(() => setUp())
afterEach(async () => {
  await tearDown()
})

describe("ScopeCheckPanel (WI-M3G-25, ADR-056, ADR-058)", () => {
  it.each([
    ["adequate", "Ready"],
    ["thin", "Thin"],
    ["not_plannable", "Can't plan"],
  ] as const)("wi_m3g_25 shows %s as %s", async (verdict, label) => {
    await render(<ScopeCheckPanel resolution={null} check={check({ verdict })} />)
    expect(text("g1e-scope-check-verdict")).toBe(label)
  })

  it("D4 (AC-WI-UX2-25.7, 25.10): Thin reads its sentence and figures, with no Thin warns line and no reason rows", async () => {
    await render(<ScopeCheckPanel resolution={null} check={THIN} />)
    expect(text("g1e-scope-check-sentence")).toBe("Thin means limited coverage. It doesn’t block generation.")
    expect(text("g1e-scope-check-figures")).toContain("Questions 5, recommended 25")
    expect(text("g1e-scope-check")).toContain("Before any plan edits")
    expect(q("g1e-scope-check-thin-note")).toBeNull()
    expect(qa("g1e-scope-check-reason")).toHaveLength(0)
  })

  it("W5 tier 2 (D4): actions are grouped by code, each group with its asset count and its questions' effect", async () => {
    await render(<ScopeCheckPanel resolution={null} check={DEFINE} />)
    // The line's "Defined" carries its ⓘ; the glyph and its hidden explanation are not read here.
    const groups = qa("g1e-scope-check-group-line").map((el) => el.cloneNode(true) as HTMLElement).map((el) => {
      el.querySelectorAll('[data-term-explanation], [data-testid="g1e-term-icon"]').forEach((n) => n.remove())
      return el.textContent
    })
    expect(groups).toEqual(["Define measures on 4 tables. 7 questions move from Inferred to Defined"])
    expect(qa("g1e-scope-check-group")[0].dataset.action).toBe("add_measure_definition")
  })

  it("D4 (AC-WI-UX2-25.11): a group folds its tables, and the way to do it is stated once for the group", async () => {
    const tables = { ...RESOLUTION_EXAMPLE, assets: TABLES.map((ref) => ({ ...RESOLUTION_EXAMPLE.assets[0], ref, kind: "table" as const })) }
    await render(<ScopeCheckPanel resolution={tables} check={DEFINE} />)
    const rows = qa("g1e-scope-check-action").map((el) => el.textContent ?? "")
    expect(rows).toHaveLength(4)
    expect(rows[0]).toContain("fct_orders")
    expect(rows[3]).toContain("fct_tickets")
    expect(rows.every((r) => !r.includes("main.demo."))).toBe(true)  // names, never paths
    expect(qa("g1e-scope-check-how")).toHaveLength(1)  // once for the group, not per row
    expect(text("g1e-scope-check-how")).toContain("a metric view on the table, or the measure in a Genie Agent")
  })

  it("D4 (AC-WI-UX2-25.11): at most two groups show, the rest fold under one more line", async () => {
    const four = check({
      verdict: "thin",
      reasons: [
        { code: "few_questions", number: 3, actions: [{ action: "widen_scope", owner_role: "question_set_author", asset_ref: null, grant: null, questions: null, raises_to: null }] },
        { code: "low_strong_share", number: 0.2, actions: [
          { action: "add_measure_definition", owner_role: "metric_view_author", asset_ref: "main.demo.fct_orders", grant: null, questions: 2, raises_to: "defined" },
          { action: "certify_metric_view", owner_role: "curator", asset_ref: "main.demo.mv_revenue", grant: null, questions: 3, raises_to: "certified" },
        ] },
        { code: "assets_unread", number: 1, actions: [{ action: "request_access", owner_role: "source_owner", asset_ref: "main.demo.hidden", grant: GRANT, questions: null, raises_to: null }] },
        { code: "kinds_not_built", number: 1, actions: [{ action: "add_comment", owner_role: "curator", asset_ref: "main.demo.x", grant: null, questions: null, raises_to: null }] },
      ],
    })
    await render(<ScopeCheckPanel resolution={null} check={four} />)
    expect(qa("g1e-scope-check-group")).toHaveLength(2)  // At most two
    expect(q("g1e-scope-check-more")?.textContent).toContain("3 more actions")  // five codes: certify, measure, grant, widen, comment
  })

  it("wi_m3g_25 a reason with no actions (kinds_not_built) keeps its sentence and the folded asset detail", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={check({
      verdict: "thin",
      reasons: [{ code: "kinds_not_built", number: 1, actions: [] }],
    })} />)
    expect(text("g1e-scope-check-verdict")).toBe("Thin")
    expect(text("g1e-scope-check-sentence")).toBe("Thin means limited coverage. It doesn’t block generation.")
    expect(q("g1e-scope-check-groups")).toBeNull()
    expect(q("g1e-scope-assets-detail")).not.toBeNull()
    expect(qa("g1e-scope-resolved-asset").length).toBeGreaterThan(0)
  })

  it("wi_ux2_20 a scope check reads Ready, Thin or Can't plan, with its actions in the level words", async () => {
    const shown: string[] = []
    for (const verdict of ["adequate", "thin", "not_plannable"] as const) {
      await render(<ScopeCheckPanel resolution={null} check={verdict === "thin" ? THIN : check({ verdict })} />)
      shown.push(text("g1e-scope-check-verdict"))
    }
    expect(shown).toEqual(["Ready", "Thin", "Can't plan"])
    await render(<ScopeCheckPanel resolution={null} check={THIN} />)
    expect(qa("g1e-scope-check-action").length).toBeGreaterThan(0)
    expect(q("g1e-scope-check")?.textContent ?? "").not.toMatch(/\b(governed|trusted|corroborated)\b/i)
  })

  it("wi_m3g_25 Generate's gate never reads the verdict, so thin can't close it", () => {
    expectTypeOf<GenerateGate>().not.toHaveProperty("readiness")
    expectTypeOf<GenerateGate>().not.toHaveProperty("scope_check")
  })

  it("wi_m3g_25 can't plan names the refusal and lists no groups", async () => {
    await render(<ScopeCheckPanel resolution={null} check={check({ verdict: "not_plannable", refusal: "semantics_missing" })} />)
    expect(text("g1e-scope-check-refusal")).toBe("The app couldn't read definitions for the selected data.")
    expect(q("g1e-scope-check-groups")).toBeNull()
    expect(q("g1e-scope-check-thin-note")).toBeNull()
  })

  it("wi_m3g_25 an unknown number reads unknown, never 0 (D4 figures)", async () => {
    await render(<ScopeCheckPanel resolution={null} check={check({
      verdict: "thin",
      forecast: { ...FORECAST, questions: null, held_out: null, strong: null, inferred_questions: null },
      reasons: [{ code: "forecast_unknown", number: null, actions: [] }],
    })} />)
    expect(text("g1e-scope-check-figures")).toContain(`Questions ${UNKNOWN_NUMBER_TEXT}, recommended 25`)
    expect(text("g1e-scope-check-figures")).not.toContain("Questions 0")
  })

  it("W5 tier 3: every asset is folded, with Certified in Unity Catalog as its column", async () => {
    await render(<ScopeCheckPanel resolution={RESOLUTION_EXAMPLE} check={THIN} />)
    const detail = q("g1e-scope-assets-detail")
    expect(detail?.tagName).toBe("DETAILS")
    expect(detail?.hasAttribute("open")).toBe(false)
    expect(qa("g1e-scope-resolved-asset")).toHaveLength(RESOLUTION_EXAMPLE.assets.length)
    expect(qa("g1e-scope-resolved-asset-cert").map((el) => el.textContent)).toContain("Certified in Unity Catalog")
    expect(q("g1e-scope-assets-detail-head")?.textContent).toContain("Certified in Unity Catalog")
  })

  it("wi_m3g_25 the readiness summary shows the check, and nothing for a row resolved before it", async () => {
    const readiness: Readiness = { ...READINESS_EXAMPLE, scope_check: THIN }
    await render(<ReadinessSummary resolution={RESOLUTION_EXAMPLE} readiness={readiness} />)
    expect(text("g1e-scope-check-verdict")).toBe("Thin")
    expect(qa("g1e-scope-resolved-asset")).toHaveLength(RESOLUTION_EXAMPLE.assets.length)  // one list
    await render(<ReadinessSummary resolution={RESOLUTION_EXAMPLE} readiness={{ ...READINESS_EXAMPLE, scope_check: null }} />)
    expect(q("g1e-scope-check")).toBeNull()
    expect(q("g1e-scope-check-line")).toBeNull()
    expect(qa("g1e-scope-resolved-asset")).toHaveLength(RESOLUTION_EXAMPLE.assets.length)  // the same list, alone
  })

  it("walk W20: Choose's readiness summary draws the check in one line, never the full panel (Plan draws it once)", async () => {
    await render(<ReadinessSummary resolution={RESOLUTION_EXAMPLE} readiness={{ ...READINESS_EXAMPLE, scope_check: THIN }} />)
    expect(q("g1e-scope-check")).toBeNull()
    expect(q("g1e-scope-check-figures")).toBeNull()
    expect(q("g1e-scope-check-groups")).toBeNull()
    expect(q("g1e-scope-check-line")).not.toBeNull()
    expect(text("g1e-scope-check-line-text")).toBe(`Questions ${FORECAST.questions}, recommended 25. ${SCOPE_CHECK_ON_PLAN_TEXT}`)
    // A refusal keeps its words and next step on Choose, where the picks are changed.
    await render(<ReadinessSummary resolution={RESOLUTION_EXAMPLE} readiness={{ ...READINESS_EXAMPLE, scope_check: check({ verdict: "not_plannable", refusal: "scope_empty", reasons: [] }) }} />)
    expect(text("g1e-scope-check-line-text")).toBe("The scope resolved to no assets. Pick a domain or an asset on Choose, then Re-check.")
  })

  it("wi_m3g_26 an unreadable Genie Agent or dashboard is named by its kind and short ID, never its kind alone (lane Q24, the human's walk)", async () => {
    const AGENT = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"
    const DASH = "01f0dashboardaaaabbbbccccdddd"
    const resolution = {
      ...RESOLUTION_EXAMPLE,
      assets: [...RESOLUTION_EXAMPLE.assets, { ...RESOLUTION_EXAMPLE.assets[0], ref: AGENT, kind: "genie_agent" as const }],
      excluded: [{ kind: "dashboard" as const, ref: DASH, reason: "no_metadata_access" as const },
                 { kind: "catalog" as const, ref: "locked", reason: "no_metadata_access" as const }],
    }
    const unread = check({
      verdict: "thin",
      reasons: [{ code: "assets_unread", number: 3, actions: [
        { action: "request_access", owner_role: "source_owner", asset_ref: AGENT, grant: null, questions: null, raises_to: null },
        { action: "request_access", owner_role: "source_owner", asset_ref: DASH, grant: null, questions: null, raises_to: null },
        { action: "request_access", owner_role: "source_owner", asset_ref: "locked", grant: GRANT, questions: null, raises_to: null },
      ] }],
    })
    // Walk W20: the full check is the Plan step's panel; Choose's summary is one line.
    await render(<ScopeCheckPanel resolution={resolution} check={unread} />)
    expect(qa("g1e-scope-check-group-line").map((el) => el.textContent)).toEqual(["Grant read access on 3 assets → we can check them and plan their questions"])
    expect(text("g1e-scope-check-how")).toContain("who needs access")
    expect(text("g1e-scope-check-how")).not.toContain("grants the app's service principal")
    expect(qa("g1e-scope-resolved-asset-ref").map((el) => el.textContent)).toContain("a Genie Agent")
    expect(q("g1e-scope-check")?.textContent).not.toContain(AGENT)  // the full ID is never shown
    expect(q("g1e-scope-check")?.textContent).not.toContain(DASH)
    // Lane Q24, moved by GR3 to the Access step's block: one group per kind, each asset by its kind and short ID (no
    // name read here), never the kind word alone.
    await render(<AppReadGrants rows={appReadRowsOf(unread, resolution)} />)
    const items = qa("g1e-scope-check-kind-item").map((el) => el.textContent ?? "")
    expect(items).toEqual([`Genie Agent …${AGENT.slice(-8)}`, `Dashboard …${DASH.slice(-8)}`, "locked"])  // a catalog by its own name
    await render(<ReadinessSummary resolution={resolution} readiness={{ ...READINESS_EXAMPLE, scope_check: unread }} />)
    expect(q("g1e-scope-readiness")?.textContent).not.toContain(AGENT)
    expect(q("g1e-scope-readiness")?.textContent).not.toContain(DASH)
  })
})

// Lane M24b (a CS-1 option A): a weak table lists every action that
// raises it, one row per code, so an owner's curated SQL shows beside its measure definition, in its own words; the
// cap of two groups holds.
describe("ScopeCheckPanel: add_curated_sql (wi_m3g_25, F-150)", () => {
  const CURATED = check({
    verdict: "thin", forecast: { ...FORECAST, strong: 0 },
    reasons: [{ code: "no_strong_keys", number: 0, actions: [
      { action: "add_measure_definition", owner_role: "metric_view_author", asset_ref: "main.demo.fct_orders", grant: null, questions: 4, raises_to: "defined", strong_share_after: 0.8 },
      { action: "add_curated_sql", owner_role: "agent_author", asset_ref: "main.demo.fct_orders", grant: null, questions: 4, raises_to: "defined", strong_share_after: 0.8 },
      { action: "certify_metric_view", owner_role: "curator", asset_ref: "main.demo.mv_revenue", grant: null, questions: 1, raises_to: "certified", strong_share_after: 0.2 },
    ] }],
  })
  const plain = (el: HTMLElement) => {
    const c = el.cloneNode(true) as HTMLElement
    c.querySelectorAll('[data-term-explanation], [data-testid="g1e-term-icon"]').forEach((n) => n.remove())
    return c.textContent ?? ""
  }

  it("wi_m3g_25 shows curated SQL as its own group: what it changes, why, how and who", async () => {
    await render(<ScopeCheckPanel resolution={null} check={CURATED} />)
    const group = qa("g1e-scope-check-group").find((g) => g.dataset.action === "add_curated_sql")!
    expect(group).toBeDefined()
    expect(plain(group.querySelector<HTMLElement>('[data-testid="g1e-scope-check-group-line"]')!))
      .toBe("Add curated SQL on 1 asset. 4 questions move from Inferred to Defined: Certified or Defined ground truth 0% → 80%")
    expect(group.querySelector('[data-testid="g1e-scope-check-why"]')?.textContent).toContain("an owner's query")
    expect(group.querySelector('[data-testid="g1e-scope-check-how"]')?.textContent)
      .toContain("a Genie Agent's benchmark SQL or a dashboard dataset")
    expect(group.querySelector('[data-testid="g1e-scope-check-who"]')?.textContent).toBe("Who: the Genie Agent's author.")
  })

  it("wi_m3g_25 walk W23: a check from an earlier planner than the shown plan's says so, in words, with the way to update it", async () => {
    // scope 1.58: the check names the planner its default plan came from; absent on a check stored before it.
    expect(checkIsFromEarlierPlan(check({ planner_version: 8 }), 9)).toBe(true)
    expect(checkIsFromEarlierPlan(check(), 9)).toBe(true)
    expect(checkIsFromEarlierPlan(check({ planner_version: 9 }), 9)).toBe(false)
    expect(checkIsFromEarlierPlan(check({ planner_version: 9 }), 8)).toBe(false)  // an older saved plan: its own note says so
    expect(checkIsFromEarlierPlan(check({ planner_version: 9 }), null)).toBe(false)
    expect(checkIsFromEarlierPlan(check(), undefined)).toBe(false)  // a plan stored before 1.46: nothing to compare

    await render(<ScopeCheckPanel resolution={null} check={check({ planner_version: 8 })} planPlannerVersion={9} />)
    expect(text("g1e-scope-check-outdated")).toBe("This check is from an earlier plan. Re-check to update it.")
    expect(CHECK_OUTDATED_TEXT).toBe("This check is from an earlier plan. Re-check to update it.")
    await render(<ScopeCheckPanel resolution={null} check={check({ planner_version: 9 })} planPlannerVersion={9} />)
    expect(q("g1e-scope-check-outdated")).toBeNull()
    await render(<ScopeCheckPanel resolution={null} check={check()} />)
    expect(q("g1e-scope-check-outdated")).toBeNull()
  })

  it("walk W25: the move agrees with its count: 1 question moves, 2 questions move", () => {
    expect(questionsMoveText(1, "Inferred", "Defined")).toBe("1 question moves from Inferred to Defined")
    expect(questionsMoveText(2, "Inferred", "Defined")).toBe("2 questions move from Inferred to Defined")
    expect(questionsMoveText(0, "Defined", "Certified")).toBe("0 questions move from Defined to Certified")
    const one = actionGroupParts("add_measure_definition", 1, 1, "defined", { before: 0, after: null })
    expect(one.detail).toBe("1 question moves from Inferred to Defined")
    const many = actionGroupParts("certify_metric_view", 2, 3, "certified", { before: 0, after: null })
    expect(many.detail).toBe("3 questions move from Defined to Certified")
  })

  it("wi_m3g_25 the two groups that change most show, and the third folds", async () => {
    await render(<ScopeCheckPanel resolution={null} check={CURATED} />)
    expect(qa("g1e-scope-check-group").map((g) => g.dataset.action)).toEqual(["add_measure_definition", "add_curated_sql"])
    expect(q("g1e-scope-check-more")?.textContent).toContain("1 more action")
  })
})
