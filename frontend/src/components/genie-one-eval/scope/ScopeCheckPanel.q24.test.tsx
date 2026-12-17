// @vitest-environment jsdom
// 27 dashboards the app can't read were
// 27 rows of "a dashboard" with "—" in every column, and Excluded the same. Behaviour only; synthetic IDs and names.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { ScopeCheck } from "@/types"

const api = vi.hoisted(() => ({ listGenieOneEvalScopeAssets: vi.fn(), getSettings: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { READINESS_EXAMPLE, RESOLUTION_EXAMPLE } from "../fixtures-m3"
import { resetWorkspaceHostForTests } from "@/hooks/useWorkspaceHost"
import { cantReadText, excludedGroupText, kindNoun, shortId } from "@/lib/genie-one-eval-scope-assets"
import { excludedReasonText } from "@/lib/genie-one-eval-scope"
import { ReadinessSummary } from "./ReadinessSummary"
import { ScopeCheckPanel } from "./ScopeCheckPanel"
import { AppReadGrants } from "./AssetGroups"
import { appReadRowsOf } from "@/lib/genie-one-eval-scope-assets"
import { resetAssetNamesForTests } from "./useAssetNames"
import { CERTIFIED_COLUMN_TEXT, QUESTIONS_COLUMN_TEXT } from "./scope-copy"
import { q, qa, render, setUp, tearDown } from "./test-dom"

const HOST = "workspace.example.test"
const DASHES = Array.from({ length: 27 }, (_, i) => `01f0d${String(i).padStart(2, "0")}aaaabbbbccccddddeeeeffff`)
const GRANT = "GRANT BROWSE ON CATALOG `main` TO `<app-sp-application-id>`;"
const THRESHOLDS = { questions: 25, held_out: 5, strong_share: 0.6, label: "Proposed" } as const
const FORECAST = { questions: 5, held_out: 1, certified: 0, defined: 0, inferred: 1, strong: 0 }
const access = (ref: string, grant: string | null = null) =>
  ({ action: "request_access", owner_role: "source_owner", asset_ref: ref, grant, questions: null, raises_to: null })
const unread = (actions: ReturnType<typeof access>[]): ScopeCheck => ({
  verdict: "thin", refusal: null, forecast: FORECAST, thresholds: THRESHOLDS,
  reasons: [{ code: "assets_unread", number: actions.length, actions }],
})
const RESOLUTION = {
  ...RESOLUTION_EXAMPLE,
  excluded: [...DASHES.map((ref) => ({ kind: "dashboard" as const, ref, reason: "no_metadata_access" as const })),
             { kind: "catalog" as const, ref: "locked", reason: "no_metadata_access" as const }],
}

beforeEach(() => {
  setUp()
  vi.clearAllMocks()
  resetAssetNamesForTests()
  resetWorkspaceHostForTests()
  api.getSettings.mockResolvedValue({ databricks_host: `https://${HOST}` })
  api.listGenieOneEvalScopeAssets.mockImplementation(async ({ kind }: { kind?: string }) => ({
    built: true, data: kind === "dashboard" ? [{ kind: "dashboard", ref: DASHES[0], name: "Revenue overview" }] : [],
  }))
})
afterEach(async () => {
  await tearDown()
})

/** What the app can't read is grouped where its grants are, the Access step's block (AppReadGrants). */
const renderAppRead = (check: ScopeCheck) => render(<AppReadGrants rows={appReadRowsOf(check, RESOLUTION)} />)

describe("q24 the app's grant block names and groups what it can't read", () => {
  it("q24 27 unreadable dashboards are one line with their count, never 27 rows of the kind word", async () => {
    await renderAppRead(unread(DASHES.map((r) => access(r))))
    const group = document.body
    const kinds = qa("g1e-scope-check-kind-group", group)
    expect(kinds).toHaveLength(1)
    expect(q("g1e-scope-check-kind-line", kinds[0])?.textContent).toBe(cantReadText("dashboard", 27))
    expect(qa("g1e-scope-check-action", group)).toHaveLength(0)  // no per-row table of "—"
  })

  it("q24 the expander lists each by its name where a read has it, else its kind and short ID, each linked", async () => {
    await renderAppRead(unread(DASHES.map((r) => access(r))))
    const items = qa("g1e-scope-check-kind-item")
    expect(items).toHaveLength(27)
    expect(items[0].textContent).toContain("Revenue overview")
    expect(items[1].textContent).toContain(shortId(DASHES[1]))
    expect(items[1].textContent).not.toBe("a dashboard")
    expect(items.every((i) => !/^an? dashboard$/i.test(i.textContent ?? ""))).toBe(true)
    expect(items[1].querySelector("a")?.getAttribute("href")).toBe(`https://${HOST}/dashboardsv3/${DASHES[1]}`)
  })

  it("q24 one grant action per kind: who, what (Can View), and one step list, not per row", async () => {
    await renderAppRead(unread(DASHES.map((r) => access(r))))
    const kind = qa("g1e-scope-check-kind-group")[0]
    expect(qa("g1e-scope-check-kind-how", kind)).toHaveLength(1)
    expect(q("g1e-scope-check-kind-how", kind)?.textContent).toMatch(/owner/)
    expect(q("g1e-scope-check-kind-how", kind)?.textContent).toContain("Can View")
    expect(qa("g1e-scope-check-kind-step", kind).length).toBeGreaterThan(1)
  })

  it("q24 a data asset's grants are one copyable statement for its group, each GRANT once", async () => {
    await renderAppRead(unread([access("main.demo.a", GRANT), access("main.demo.b", GRANT), access(DASHES[0])]))
    const groups = qa("g1e-scope-check-kind-group")
    expect(groups.map((g) => q("g1e-scope-check-kind-line", g)?.textContent)).toEqual([cantReadText("table", 2), cantReadText("dashboard", 1)])
    const sql = qa("g1e-scope-check-kind-grant", groups[0])
    expect(sql).toHaveLength(1)
    expect(sql[0].textContent?.split(GRANT).length).toBe(2)  // once
  })

  it("q24 Certified and Questions show only when some row carries them", async () => {
    const define = (ref: string, questions: number | null) =>
      ({ action: "add_measure_definition", owner_role: "metric_view_author", asset_ref: ref, grant: null, questions, raises_to: "defined" })
    const plain: ScopeCheck = { ...unread([]), reasons: [{ code: "low_strong_share", number: 0.3, actions: [define("main.demo.x", null), define("main.demo.y", null)] }] }
    await render(<ScopeCheckPanel resolution={RESOLUTION} check={plain} />)
    const heads = qa("g1e-scope-check-table-head").map((h) => h.textContent)
    expect(heads).not.toContain(CERTIFIED_COLUMN_TEXT)
    expect(heads).not.toContain(QUESTIONS_COLUMN_TEXT)
    await tearDown()
    setUp()
    const counted: ScopeCheck = { ...plain, reasons: [{ ...plain.reasons[0], actions: [define("main.demo.x", 4), define("main.demo.y", null)] }] }
    await render(<ScopeCheckPanel resolution={RESOLUTION} check={counted} />)
    expect(qa("g1e-scope-check-table-head").map((h) => h.textContent)).toContain(QUESTIONS_COLUMN_TEXT)
  })

  it("q24 Excluded is grouped by kind and reason with counts, each group's assets under an expander", async () => {
    await render(<ReadinessSummary resolution={RESOLUTION} readiness={{ ...READINESS_EXAMPLE, scope_check: null }} />)
    const groups = qa("g1e-scope-excluded-group")
    expect(groups.map((g) => q("g1e-scope-excluded-group-line", g)?.textContent)).toEqual([
      `${excludedGroupText("dashboard", 27)} · ${excludedReasonText("no_metadata_access")}`,
      `${excludedGroupText("catalog", 1)} · ${excludedReasonText("no_metadata_access")}`,
    ])
    expect(qa("g1e-scope-excluded-item", groups[0])).toHaveLength(27)
    expect(qa("g1e-scope-excluded-item", groups[1])[0].textContent).toContain("locked")
    expect(kindNoun("dashboard", 27)).toBe("dashboards")
  })
})
