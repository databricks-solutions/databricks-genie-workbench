// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import { NOT_FORECAST_TEXT } from "@/lib/genie-one-eval-scope"
import type { Readiness, Resolution, ScopeCheck } from "@/types"
import { READINESS_EXAMPLE, RESOLUTION_EXAMPLE } from "../fixtures-m3"
import { ResolvedAssets } from "./ResolvedAssets"
import { ScopeCheckPanel } from "./ScopeCheckPanel"
import { YourScope } from "./YourScope"
import { q, qa, render, setUp, tearDown, text } from "./test-dom"

const CHECK: ScopeCheck = {
  verdict: "thin", refusal: null,
  forecast: { questions: 30, held_out: 6, certified: 0.43, defined: 0, inferred: 0.57, strong: 0.43 },
  reasons: [{ code: "low_strong_share", number: 0.43, actions: [] }],
  thresholds: { questions: 25, held_out: 5, strong_share: 0.6, label: "Proposed" },
}
// The readiness share is weighted differently (by question count, over every cell): it must not show beside the check's.
const READINESS: Readiness = { ...READINESS_EXAMPLE, forecast_governed_or_trusted_share: { value: 0.6, label: "Proposed" }, scope_check: CHECK }

beforeEach(() => setUp())
afterEach(async () => {
  await tearDown()
})

describe("wi_ux2_11 Your scope's forecast is the scope check's (the human, 2026-11-13, 13:05, order 2)", () => {
  it("wi_ux2_11 one forecast: Your scope and the scope check give the same share", async () => {
    await render(
      <>
        <YourScope figures={{ kind: "ready", resolution: RESOLUTION_EXAMPLE, readiness: READINESS }} routes={[]} />
        <ScopeCheckPanel check={CHECK} resolution={RESOLUTION_EXAMPLE} />
      </>,
    )
    expect(text("g1e-your-scope-forecast-value")).toBe("About 43% Certified or Defined ground truth (forecast)")
    // The check's figure: its ⓘ sits between the label and the share, so the share is read on its own.
    expect(text("g1e-scope-check-figures")).toContain("43%, recommended 60%")
    expect(qa("g1e-your-scope-forecast-value").some((el) => el.textContent?.includes("60%"))).toBe(false)
  })

  it("wi_ux2_11 given the Access step's count, Access reads it, with ⚠ while any asset isn't confirmed", async () => {
    await render(<YourScope figures={{ kind: "ready", resolution: RESOLUTION_EXAMPLE, readiness: READINESS }} routes={[]} access={{ readable: 8, total: 9 }} />)
    expect(text("g1e-your-scope-group-read-value")).toBe("8 of 9")
    expect(text("g1e-your-scope-app-read-value")).toBe("1 of 2")
    expect(q("g1e-your-scope-group-read-value")?.className).toContain("text-warning")
  })

  it("wi_ux2_11 a version resolved before the scope check reads Not forecast yet, never the readiness share", async () => {
    await render(<YourScope figures={{ kind: "ready", resolution: RESOLUTION_EXAMPLE, readiness: { ...READINESS, scope_check: null } }} routes={[]} />)
    expect(text("g1e-your-scope-forecast-value")).toBe(NOT_FORECAST_TEXT)
  })
})

describe("G3 Your scope: coverage and access stay in view", () => {
  it("folds only secondary details, never the two reads or a missing or unknown description", async () => {
    const resolution = { ...RESOLUTION_EXAMPLE, assets: [
      ...RESOLUTION_EXAMPLE.assets, { ...RESOLUTION_EXAMPLE.assets[1], ref: "main.demo.extra", has_comment: false },
    ] }
    await render(<YourScope figures={{ kind: "ready", resolution, readiness: READINESS }} routes={["Sales"]} />)
    const details = q("g1e-your-scope-details") as HTMLDetailsElement
    expect(details.open).toBe(false)
    for (const id of ["routes", "forecast", "pages", "keys"]) {
      expect(details.contains(q(`g1e-your-scope-${id}`)), id).toBe(true)
    }
    expect(text("g1e-your-scope-keys")).toContain("Ground truth")
    expect(text("g1e-your-scope")).not.toMatch(/answer keys?/i)
    for (const id of ["assets", "app-read", "group-read", "undescribed"]) {
      expect(q(`g1e-your-scope-${id}`)!.closest("details"), id).toBeNull()
    }
    expect(text("g1e-your-scope-undescribed")).toBe("1 table has no description · 1 table’s description couldn’t be checked")
  })

  it("does not assign a person's agent read to the app or an inconclusive probe to a missing grant", async () => {
    const resolution: Resolution = { ...RESOLUTION_EXAMPLE, assets: [
      ...RESOLUTION_EXAMPLE.assets, { ...RESOLUTION_EXAMPLE.assets[0], ref: "agent", kind: "genie_agent", read_as: "user" },
    ] }
    await render(<YourScope figures={{ kind: "ready", resolution, readiness: READINESS }} routes={[]}
      access={{ readable: 0, total: 2, notConfirmed: 1, couldnt: 1 }} />)
    expect(text("g1e-your-scope-app-read-value")).toBe("1 of 2")
    expect(text("g1e-your-scope-personal-read")).toContain("1 definition")
    expect(text("g1e-your-scope-group-read-value")).toBe("Unknown · 2 unconfirmed")
    expect(q("g1e-your-scope-group-read-value")?.className).toContain("text-warning")
    expect(text("g1e-your-scope-assets-value")).toContain("3 · 1 the app can't read")
  })

  it("counts unreadable dashboards, catalogs and schemas against the app, separately from unavailable agent definitions", async () => {
    const resolution: Resolution = { ...RESOLUTION_EXAMPLE, excluded: [
      { kind: "dashboard", ref: "dash", reason: "no_metadata_access" },
      { kind: "schema", ref: "main.other", reason: "no_metadata_access" },
      { kind: "catalog", ref: "sample", reason: "no_metadata_access" },
      { kind: "genie_agent", ref: "agent", reason: "no_metadata_access" },
      { kind: "domain", ref: "demo", reason: "tags_unreadable" },
    ] }
    await render(<YourScope figures={{ kind: "ready", resolution, readiness: READINESS }} routes={[]} />)
    expect(text("g1e-your-scope-app-read-value")).toBe("1 of 5")
    expect(text("g1e-your-scope-assets-value")).toMatch(/^6 · 4 the app can't read · 1 other unreadable/)
    expect(text("g1e-your-scope-group-read-value")).toBe("Not checked yet")
    expect(q("g1e-your-scope-blocked")).toBeNull()
  })

  it("reports routes found from data without treating them as picks, and keeps included deprecated assets visible after reload", async () => {
    const found = { ...RESOLUTION_EXAMPLE.assets[0], included_because: [{ via: "found_from_table" as const, ref: "main.demo.orders" }] }
    const resolution: Resolution = { ...RESOLUTION_EXAMPLE, assets: [
      { ...RESOLUTION_EXAMPLE.assets[1], status: "ok", certification: { status: "deprecated", source: null } },
      { ...found, ref: "agent", kind: "genie_agent", read_as: "user" },
      { ...found, ref: "dash", kind: "dashboard", read_as: "app_sp" },
    ] }
    await render(<YourScope figures={{ kind: "ready", resolution, readiness: READINESS }} routes={[]} />)
    expect(text("g1e-your-scope-routes-value")).toBe("Found from data: 1 Genie Agent, 1 dashboard")
    expect(text("g1e-your-scope-deprecated")).toBe("1 deprecated asset included.")
    expect(q("g1e-your-scope-deprecated")!.closest("details")).toBeNull()
    expect(q("g1e-your-scope-deprecated")!.classList).toContain("text-warning-foreground")
  })

  it("shows inclusion reasons on demand, distinguishing a discovered agent from a direct pick and naming its reader", async () => {
    const resolution: Resolution = { ...RESOLUTION_EXAMPLE, assets: [
      RESOLUTION_EXAMPLE.assets[0],
      { ...RESOLUTION_EXAMPLE.assets[0], ref: "agent", kind: "genie_agent", read_as: "user",
        included_because: [{ via: "found_from_table", ref: "main.demo.orders" }] },
    ] }
    await render(<ResolvedAssets resolution={resolution} />)
    expect((q("g1e-scope-assets-detail") as HTMLDetailsElement).open).toBe(false)
    expect(text("g1e-scope-resolved-asset-reasons")).toBe("Selected directly · Domain: finance")
    expect(text("g1e-scope-resolved-asset-found-from")).toBe("Found from main.demo.orders")
    expect(qa("g1e-scope-resolved-asset")[1].textContent).not.toContain("Selected directly")
    expect(qa("g1e-scope-resolved-asset-access").map((e) => e.textContent)).toEqual(["App: Yes", "Personal access: Yes"])
    expect(text("g1e-scope-assets-detail-head")).not.toContain("The app can read it")
  })

  it("shows the confirmed generation blocker before Thin, never for partial access or an absent count", async () => {
    const resolution = { ...RESOLUTION_EXAMPLE, assets: RESOLUTION_EXAMPLE.assets.map((a) => ({ ...a, status: "no_metadata_access" as const })) }
    await render(<YourScope figures={{ kind: "ready", resolution, readiness: { ...READINESS, no_metadata_access: 2 } }} routes={[]} />)
    expect(text("g1e-your-scope-blocked")).toContain("Generation blocked: the app can't read the selected data")
    expect(q("g1e-your-scope-blocked")!.closest("details")).toBeNull()
    expect(q("g1e-your-scope-blocked")!.classList).toContain("text-danger-foreground")
    expect(q("g1e-your-scope")!.querySelector(".text-warning, .text-danger")).toBeNull()
    expect(text("g1e-your-scope")).not.toMatch(/can't plan|you can generate now/i)
    for (const no_metadata_access of [1, null as never]) {
      await render(<YourScope figures={{ kind: "ready", resolution, readiness: { ...READINESS, no_metadata_access } }} routes={[]} />)
      expect(q("g1e-your-scope-blocked")).toBeNull()
    }
  })
})

describe("AC-WI-UX2-11.21 and 11.22 (F-147 N7, N8): Your scope's labels and undescribed tables", () => {
  const label = (id: string) => q(`g1e-your-scope-${id}`)?.querySelector("dt")?.textContent

  it("AC-WI-UX2-11.21 the app's read and the asking group's read are two figures, each saying whose it is, and the Pages figure Genie One Pages in this scope", async () => {
    await render(<YourScope figures={{ kind: "ready", resolution: RESOLUTION_EXAMPLE, readiness: READINESS }} routes={[]} access={{ readable: 8, total: 9 }} askingGroup="Finance Analysts" />)
    expect(label("app-read")).toBe("The app can read")
    expect(label("group-read")).toBe("Finance Analysts can read")
    expect(label("pages")).toBe("Genie One Pages in this scope")
  })

  it("lane TIDY (P2-18) the asking group's figure is FX-5's, the group's read, with what the app can't read labelled beside it", async () => {
    await render(<YourScope figures={{ kind: "ready", resolution: RESOLUTION_EXAMPLE, readiness: READINESS }} routes={[]}
      access={{ readable: 2, total: 2, appUnread: 1 }} askingGroup="Finance Analysts" />)
    expect(label("group-read")).toBe("Finance Analysts can read")
    expect(text("g1e-your-scope-group-read-value")).toBe("2 of 2 · 1 the app can't read")
    expect(document.body.textContent).not.toContain("Genie One can read")  // spec 11.21's single label, before FX-5
    await render(<YourScope figures={{ kind: "ready", resolution: RESOLUTION_EXAMPLE, readiness: READINESS }} routes={[]}
      access={{ readable: 2, total: 2, appUnread: 0 }} askingGroup="Finance Analysts" />)
    expect(text("g1e-your-scope-group-read-value")).toBe("2 of 2")
  })

  it("W7 with no asking group checked, the asking group's read says Not checked yet, never 0 of N in warning", async () => {
    await render(<YourScope figures={{ kind: "ready", resolution: RESOLUTION_EXAMPLE, readiness: READINESS }} routes={[]} />)
    expect(text("g1e-your-scope-group-read-value")).toBe("Not checked yet")
    expect(q("g1e-your-scope-group-read-value")?.className ?? "").not.toContain("text-warning")
    expect(label("group-read")).toBe("Asking group can read")
  })

  it("AC-WI-UX2-11.22 tables with no description read N tables have no description, in the warning colour", async () => {
    const resolution = {
      ...RESOLUTION_EXAMPLE,
      assets: Array.from({ length: 6 }, (_, i) => ({ ...RESOLUTION_EXAMPLE.assets[1], ref: `main.demo.t${i}`, has_comment: false, status: "ok" })),
    }
    await render(<YourScope figures={{ kind: "ready", resolution, readiness: READINESS }} routes={[]} />)
    const line = q("g1e-your-scope-undescribed")
    expect(line?.textContent).toBe("6 tables have no description")
    expect(line?.className).toContain("text-warning")
    expect(document.body.textContent).not.toContain("Tables with no description")
  })
})

// A workspace with no domains gets the summary's line, in the frame's words.
describe("wi_m3g_22 Your scope says a workspace with no domains", () => {
  it("wi_m3g_22 with no domains set up, the summary says Genie One answers without domain context", async () => {
    await render(<YourScope figures={{ kind: "ready", resolution: RESOLUTION_EXAMPLE, readiness: READINESS }} routes={[]} noDomains />)
    expect(text("g1e-your-scope-no-domains")).toBe("No domains: Genie One answers without domain context")
  })

  it("wi_m3g_22 with domains, the summary has no domains line", async () => {
    await render(<YourScope figures={{ kind: "ready", resolution: RESOLUTION_EXAMPLE, readiness: READINESS }} routes={[]} />)
    expect(q("g1e-your-scope-no-domains")).toBeNull()
  })
})

// the summary's "can read" and Every asset's Yes rows are one readable set, the resolution's rows.
describe("F-147 W7 the summary's N of M is the Every asset list's Yes rows", () => {
  const asset = (ref: string, status: "ok" | "no_metadata_access") => ({ ...RESOLUTION_EXAMPLE.assets[1], ref, status })
  // Three readable, two the app can't read. The readiness counter is stale (it says all five are unread): the summary
  // follows the rows, the list's own set, so both say three.
  const MIXED: Resolution = {
    ...RESOLUTION_EXAMPLE,
    assets: [asset("main.demo.a", "ok"), asset("main.demo.b", "ok"), asset("main.demo.c", "ok"),
      asset("main.demo.d", "no_metadata_access"), asset("main.demo.e", "no_metadata_access")],
    excluded: [],
  }

  it("F-147 the app's count is N of M with N the Yes rows, whatever the readiness counter says", async () => {
    await render(
      <>
        <YourScope figures={{ kind: "ready", resolution: MIXED, readiness: { ...READINESS, assets: 5, no_metadata_access: 5 } }} routes={[]} />
        <ResolvedAssets resolution={MIXED} />
      </>,
    )
    expect(text("g1e-your-scope-app-read-value")).toBe("3 of 5")
    expect(q("g1e-your-scope-app-read-value")?.className).toContain("text-warning")
    expect(qa("g1e-scope-resolved-asset-access").filter((el) => el.textContent === "Yes")).toHaveLength(3)
    expect(qa("g1e-scope-resolved-asset-no-access")).toHaveLength(2)
  })

  it("wi_ux2_11 F-147 the Assets line's can't-read count, the app's N of M and the per-asset labels are one readable set", async () => {
    // FC-1 recheck: the Assets line counted only the resolve's excluded rows, so an asset it
    // listed as no_metadata_access was in "The app can read" (3 of 6) but not in "N the app can't read". One count,
    // readableCountsOf, gives all three.
    const mixed: Resolution = { ...MIXED, excluded: [{ ref: "main.demo.f", kind: "table", reason: "no_metadata_access" }] }
    await render(
      <>
        <YourScope figures={{ kind: "ready", resolution: mixed, readiness: READINESS }} routes={[]} />
        <ResolvedAssets resolution={mixed} />
      </>,
    )
    expect(text("g1e-your-scope-app-read-value")).toBe("3 of 6")
    expect(text("g1e-your-scope-assets-value")).toMatch(/^6 · 3 the app can't read · /)
    const yes = qa("g1e-scope-resolved-asset-access").filter((el) => el.textContent === "Yes").length
    const listedNo = qa("g1e-scope-resolved-asset-no-access").length
    expect([yes, listedNo + mixed.excluded.length]).toEqual([3, 3])  // the labels: 3 readable, 3 the app can't read
  })

  it("F-147 a scope the app reads in full says N of N, with no warning colour", async () => {
    const all: Resolution = { ...MIXED, assets: MIXED.assets.map((a) => ({ ...a, status: "ok" as const })) }
    await render(<YourScope figures={{ kind: "ready", resolution: all, readiness: { ...READINESS, no_metadata_access: 0 } }} routes={[]} />)
    expect(text("g1e-your-scope-app-read-value")).toBe("5 of 5")
    expect(q("g1e-your-scope-app-read-value")?.className).not.toContain("text-warning")
  })
})
