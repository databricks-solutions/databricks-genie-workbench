// @vitest-environment jsdom
/**
 * The ladder. The estate's rungs follow MAP_BANDS' order, each asset sits on its layer's
 * rung under its domain, an untouched asset is "Not tested", a certified one is badged, and the zoom steps and the
 * wrong turn's words come from the run's own data. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { Diagnosis, OntologyGraph, OntologyGraphNode } from "@/types"
import { MAP_BANDS } from "./map-layers"
import { EstateLadder } from "./EstateLadder"
import { ESTATE_NOT_TESTED, ESTATE_CERTIFIED, LADDER_NO_DOMAIN } from "./ladder-copy"
import { ZOOM_STEPS, estateRungsOf, wrongTurnWords } from "./ladder-model"

const domain = (key: string, label: string, parent: string | null = null): OntologyGraphNode => ({
  id: `domain:${key}`, label, kind: parent ? "sub_domain" : "domain", domain_id: `domain:${key}`,
  parent_id: parent ? `domain:${parent}` : null, parent_name: null, x: 0, y: 0, size: 1,
})
const asset = (name: string, kind: string, domainKey: string | null, size: number, meta: Record<string, string> | null = null): OntologyGraphNode => ({
  id: `table:cat.${name}`, label: `cat.${name}`, kind,
  domain_id: domainKey ? `domain:${domainKey}` : null, parent_id: domainKey ? `domain:${domainKey}` : null,
  parent_name: null, x: 0, y: 0, size, meta,
})
const graph = (domains: OntologyGraphNode[], assets: OntologyGraphNode[]): OntologyGraph => ({
  domains: { nodes: domains, edges: [], truncated: false }, assets: { nodes: assets, edges: [], truncated: false },
  layout: "tree", node_count: domains.length + assets.length, edge_count: 0, state: "fresh", as_of: null, root: null,
})

const FINANCE = domain("finance", "Finance")
const REVENUE = domain("finance_revenue", "Revenue", "finance")
const SALES = domain("sales", "Sales")

describe("HW-3 the estate's rungs", () => {
  it("has one rung per layer of MAP_BANDS, in CM-1's order, empty ones included", () => {
    const rungs = estateRungsOf(graph([], []))
    expect(rungs.map((r) => r.label)).toEqual(MAP_BANDS.map((b) => b.label))
    expect(rungs.every((r) => r.clusters.length === 0)).toBe(true)
  })

  it("puts a table on the Tables rung under its domain, and an asset in no domain in the ungrouped cluster", () => {
    const rungs = estateRungsOf(graph([FINANCE], [asset("fct", "table", "finance", 2), asset("loose", "table", null, 0)]))
    const tables = rungs.find((r) => r.label === "Tables and views")!
    expect(tables.assets).toBe(2)
    expect(tables.tested).toBe(1)
    const named = tables.clusters.find((c) => c.name === "Finance")!
    expect(named.chips.map((c) => c.label)).toEqual(["fct"])
    expect(tables.clusters.find((c) => c.key == null)!.chips[0].tested).toBe(false)
  })

  it("puts a sub-domain under its parent domain's cluster on the Sub-domains rung", () => {
    const rungs = estateRungsOf(graph([FINANCE, REVENUE], []))
    const subs = rungs.find((r) => r.label === "Sub-domains")!
    expect(subs.clusters.map((c) => c.name)).toEqual(["Finance"])
    expect(subs.clusters[0].chips.map((c) => c.label)).toEqual(["Revenue"])
  })

  it("reads a certified metric view's mark from its node's meta, never a guess", () => {
    const rungs = estateRungsOf(graph([SALES], [asset("mv", "metric_view", "sales", 1, { certified: "true" })]))
    const mv = rungs.find((r) => r.label === "Metric views")!.clusters[0].chips[0]
    expect(mv.certified).toBe(true)
    expect(mv.deprecated).toBe(false)
  })
})

describe("HW-3 the wrong turn in the run's own words", () => {
  const diagnosis = (step: number, category_label: string): Pick<Diagnosis, "step" | "category_label"> => ({ step, category_label })
  it("reads the step's label and the category's label, as diagnosis.yaml's format does", () => {
    expect(wrongTurnWords(diagnosis(2, "Cited a less certified source than the expected one")))
      .toBe("Finding the sources · Cited a less certified source than the expected one")
  })
  it("is null with no diagnosis", () => {
    expect(wrongTurnWords(null)).toBeNull()
    expect(wrongTurnWords(undefined)).toBeNull()
  })
})

describe("HW-3 the estate ladder draws the rungs", () => {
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
  const $$ = (sel: string) => [...host.querySelectorAll<HTMLElement>(sel)]

  it("marks an untested asset 'Not tested' and a certified one with its badge, and names the ungrouped cluster", async () => {
    const g = graph([FINANCE], [asset("fct", "table", "finance", 2), asset("old", "table", "finance", 0, { deprecated: "true" }),
      asset("mv", "metric_view", null, 1, { certified: "true" })])
    await act(async () => root.render(<EstateLadder graph={g} label="Estate map" />))
    const old = host.querySelector("[data-node-id='table:cat.old']")!
    expect(old.getAttribute("data-tested")).toBe("false")
    expect(old.textContent).toContain(ESTATE_NOT_TESTED)
    const mv = host.querySelector("[data-node-id='table:cat.mv']")!
    expect(mv.getAttribute("data-certified")).toBe("true")
    expect(mv.textContent).toContain(ESTATE_CERTIFIED)
    expect($$("[data-testid='g1e-estate-cluster']").some((c) => c.textContent?.includes(LADDER_NO_DOMAIN))).toBe(true)
  })

  it("zooms in and out through the steps, and the zoom reads as a percentage", async () => {
    await act(async () => root.render(<EstateLadder graph={graph([], [])} label="Estate map" />))
    const zoom = () => host.querySelector("[data-testid='g1e-estate-map']")!.getAttribute("data-zoom")
    expect(zoom()).toBe("1")
    await act(async () => host.querySelector<HTMLButtonElement>("[data-testid='g1e-estate-zoom-in']")!.click())
    expect(zoom()).toBe(String(ZOOM_STEPS[2]))
    await act(async () => host.querySelector<HTMLButtonElement>("[data-testid='g1e-estate-zoom-out']")!.click())
    await act(async () => host.querySelector<HTMLButtonElement>("[data-testid='g1e-estate-zoom-out']")!.click())
    expect(zoom()).toBe(String(ZOOM_STEPS[0]))
    expect(host.querySelector<HTMLButtonElement>("[data-testid='g1e-estate-zoom-out']")!.disabled).toBe(true)
  })
})
