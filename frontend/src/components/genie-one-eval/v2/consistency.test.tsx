// @vitest-environment jsdom
import { readFileSync } from "node:fs"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import { act } from "react"
import { createRoot } from "react-dom/client"
import { beforeAll, describe, expect, it } from "vitest"
import { INVARIANTS, auditTerms, failingInvariants } from "./consistency"
import type { InvariantContext, InvariantName, TermAudit } from "./consistency"
import { buildFixtureV2, FIXTURE_V2, RAW_V2, runIdOf } from "./fixtures-v2"
import type { FixtureV2, RawV2 } from "./fixtures-v2"
import { GLOSSARY } from "@/lib/genie-one-eval-glossary"
import { CATEGORY } from "@/lib/genie-one-eval-v2"
import { Shell } from "./shell/Shell"
import { TermText } from "./shell/Term"

/** A screen that names every glossary term once: the cap's case. */
const EVERY_TERM_ROUTE = "(every glossary term)"

const RUN_ROUTES = new Set(["#/run/summary"])

async function auditScreen(route: string, lines: readonly string[]): Promise<TermAudit> {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  const host = document.createElement("div")
  document.body.appendChild(host)
  const root = createRoot(host)
  await act(async () => root.render(
    <Shell crumbs={[{ label: "Genie One Eval" }]} routeKey={route} evalIdentity={RUN_ROUTES.has(route) ? "eval_sp" : undefined}>
      {lines.map((line, i) => <p key={i}><TermText>{line}</TermText></p>)}
    </Shell>,
  ))
  const audit = auditTerms(route, host, GLOSSARY)
  await act(async () => root.unmount())
  host.remove()
  return audit
}

async function contextOf(f: FixtureV2): Promise<InvariantContext> {
  const screens: [string, readonly string[]][] = [...Object.entries(f.screens), [EVERY_TERM_ROUTE, GLOSSARY.map((e) => e.names[0])]]
  const audits: TermAudit[] = []
  for (const [route, lines] of screens) audits.push(await auditScreen(route, lines))
  return { audits, glossary: GLOSSARY }
}

let ctx: InvariantContext
beforeAll(async () => {
  ctx = await contextOf(FIXTURE_V2)
})

const PROTOTYPE_NAMES = [
  "keyMix60", "scoredSplit50", "heldSplit10", "notEvaluable4", "evaluable46", "headline26of37", "certified20of28", "defined6of9",
  "inferred7of9Apart", "wrong13is11plus2", "right33AllEvaluable", "whatChanged5plus7plus25", "verifiedFixIsTheNewlyRight",
  "routeFlowColumns60", "domainColumn", "bandsDomainToRoute", "bandsRouteToOutcome", "routeColumn", "outcomeColumn", "bandsConserve",
  "fixPipelineCumulative", "retestButtonOnlyWhenAwaiting", "runsRowsRound", "runsArrowsVsBaseline", "repeats41of46", "forecastVsActual",
  "questionChips13_7_5", "chipsSum", "heldOut10AllEvaluable7Right", "fixCardStates", "asks120", "homeCard", "chartIsTableRows",
  "chartOrder", "step5OnePrimary", "infoIconsMax20PerRoute", "infoIconFirstUseOnly", "glossaryTermsExist", "glossaryTermsUsed",
]

describe("wi_ux2_02 the fixture holds every prototype invariant", () => {
  it("wi_ux2_02 there are the prototype's 39 invariants, by name", () => {
    expect(Object.keys(INVARIANTS)).toEqual(PROTOTYPE_NAMES)
    expect(PROTOTYPE_NAMES).toHaveLength(39)
  })

  for (const name of Object.keys(INVARIANTS) as InvariantName[]) {
    it(`wi_ux2_02 ${name}`, () => {
      expect(INVARIANTS[name](FIXTURE_V2, ctx)).toBe(true)
    })
  }

  it("wi_ux2_02 the fixture holds no workspace value: no UUID, long number, host or email written out", () => {
    const src = readFileSync(join(dirname(fileURLToPath(import.meta.url)), "fixtures-v2.ts"), "utf8")
    expect(src).not.toMatch(/[0-9a-f]{8}-[0-9a-f]{4}-|[0-9]{10,}|\.cloud\.databricks|azuredatabricks|@[a-z0-9-]+\.(com|net)/)
  })

  it("wi_ux2_02 the term audit flags an ⓘ before its term's first use or after a later one", () => {
    const root = document.createElement("div")
    root.innerHTML = '<p><span data-term="baseline"></span> Baseline</p><p>Held out</p><p>Held out <span data-term="held_out"></span></p>'
    expect(auditTerms("t", root, GLOSSARY)).toEqual({
      route: "t", icons: 2, terms: ["baseline", "held_out"], problems: ["baseline: ⓘ after use 0", "held_out: ⓘ after use 2"],
    })
    root.innerHTML = '<p>Baseline <span data-term="baseline"></span></p><h1>Held out</h1><p>Held out <span data-term="held_out"></span></p>'
    expect(auditTerms("t", root, GLOSSARY).problems).toEqual([])
  })

  it("wi_ux2_02 the term audit counts a control's text, as the prototype's: an ⓘ right after a button is its first use", () => {
    const root = document.createElement("div")
    root.innerHTML = '<p><button>Open in Genie One</button><span data-term="open_in_genie_one"></span></p>'
    expect(auditTerms("t", root, GLOSSARY).problems).toEqual([])
    root.innerHTML = '<p><a href="#">Held out</a></p><p>Held out <span data-term="held_out"></span></p>'
    expect(auditTerms("t", root, GLOSSARY).problems).toEqual(["held_out: ⓘ after use 2"])
    root.innerHTML = '<p><button>Change the baseline</button></p><p>Baseline <span data-term="baseline"></span></p>'
    expect(auditTerms("t", root, GLOSSARY).problems, "a control counts only the terms a control can name").toEqual([])
  })

  it("wi_ux2_02 runsRowsRound needs the current run on top, and a score on every scored row", () => {
    const moved = buildFixtureV2()
    moved.runsRows.reverse()
    expect(failingInvariants(moved, ctx)).toContain("runsRowsRound")
    const raw = structuredClone(RAW_V2)
    delete raw.runs[2].evaluable
    expect(failingInvariants(buildFixtureV2(raw), ctx)).toContain("runsRowsRound")
  })

  it("wi_ux2_02 fixes waiting are each finished run's own proposed fixes; a run that didn't finish has none to count", () => {
    expect(FIXTURE_V2.current.fixes_waiting).toEqual({ curator: 1, agent_author: 1 })
    RAW_V2.runs.forEach((raw, i) => {
      const run = FIXTURE_V2.runs[i]
      expect(run.run_id).toBe(runIdOf(raw.n))
      if (raw.status === "failed") expect(run.fixes_waiting, raw.when).toBeNull()
      else if (!raw.current) expect(run.fixes_waiting, raw.when).toEqual({})
    })
  })

  it("wi_ux2_02 the IDs are the API's shapes: UUID runs, 64-hex recommendations", () => {
    expect(FIXTURE_V2.current.run_id).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/)
    for (const r of FIXTURE_V2.recommendations) expect(r.recommendation_id).toMatch(/^[0-9a-f]{64}$/)
    expect(new Set(FIXTURE_V2.runs.map((r) => r.run_id)).size).toBe(FIXTURE_V2.runs.length)
  })

  it("wi_ux2_02 recommendations carry the contract's values: enum owner roles, actions and categories, and the evidence shape", () => {
    const roles = new Set(["curator", "metric_view_author", "domain_curator", "source_owner", "platform_admin", "agent_author", "question_set_author", "admin"])
    const actions = new Set(["extend_comment", "add_comment", "create_page", "update_page", "consolidate_pages", "assign_domain", "create_subdomain", "grant_access", "confirm_intent", "seed_benchmark", "fix_reference"])
    for (const r of FIXTURE_V2.recommendations) {
      expect(roles.has(r.owner_role), r.owner_role).toBe(true)
      expect(actions.has(r.action), r.action).toBe(true)
      expect(Object.hasOwn(CATEGORY, r.category), r.category).toBe(true)
      expect(r.target_ref).toMatch(/^(table|column|metric_view|page|agent|domain|question):.+$/)
      expect(Object.keys(r.evidence).sort()).toEqual(["category", "items", "question_ids", "schema_version", "step"])
      expect(r.evidence.category).toBe(r.category)
      expect(r.evidence.step).toBe(CATEGORY[r.category].step)
      expect(r.owner_ref.length).toBeGreaterThan(0)
    }
  })
})

/**
 * Where the prototype's numbers aren't what api 1.21 returns for the same rows.
 * The screens choose a side for each; until then these pin the difference so
 * no screen reads the wrong one silently.
 */
describe("wi_ux2_02 the prototype and the 1.21 contract differ here", () => {
  it("wi_ux2_02 the headline: the prototype's Certified or Defined 26 of 37, where 1.21's rule over the run's rows gives 40 of 56", () => {
    const h = FIXTURE_V2.current.headline!
    expect([h.right, h.evaluable, h.total]).toEqual([26, 37, 41])
    expect(FIXTURE_V2.current.questions_total).toBe(60)
    expect(h.consistency_evaluable).toBeGreaterThan(h.evaluable)
    const verdicts = FIXTURE_V2.questions.map((q) => q.checks.find((c) => c.check_id === "rows_match")!.outcome)
    const evaluable = verdicts.filter((o) => o === "pass" || o === "fail").length
    const right = verdicts.filter((o) => o === "pass").length
    const total = Math.max(FIXTURE_V2.current.questions_total ?? 0, evaluable)
    expect({ right, evaluable, total, not_evaluable: total - evaluable }).toEqual({ right: 40, evaluable: 56, total: 60, not_evaluable: 4 })
  })

  it("wi_ux2_02 the runs table's arrow is the difference of shown percentages, where 1.21's delta_pts is exact", () => {
    expect(FIXTURE_V2.runsRows[0].vs).toBe("▼ 6")
    expect(FIXTURE_V2.current.vs_baseline?.delta_pts).toBe(-5.4)
  })

  it("wi_ux2_02 Home's fixes line counts an applied fix awaiting a retest, where 1.21's fixes_waiting counts proposed ones", () => {
    const line = RAW_V2.homeFixesLine.split(" · ").reduce((n, part) => n + Number(part.split(" ").pop()), 0)
    const waiting = Object.values(FIXTURE_V2.current.fixes_waiting ?? {}).reduce((a, b) => a + b, 0)
    expect([line, waiting]).toEqual([3, 2])
  })
})

interface Break {
  raw?: (r: RawV2) => void
  built?: (f: FixtureV2) => void
  ctx?: (c: InvariantContext) => void
}

/** One change per invariant that it, at least, must catch. */
const BREAKS: Record<InvariantName, Break> = {
  keyMix60: { raw: (r) => { r.definedIds.push(1) } },
  scoredSplit50: { raw: (r) => { r.definedIds.push(1) } },
  heldSplit10: { raw: (r) => { r.definedIds.push(10) } },
  notEvaluable4: { raw: (r) => { r.notEvaluable[1] = "fct_other" } },
  evaluable46: { raw: (r) => { r.notEvaluable[1] = "fct_other" } },
  headline26of37: { raw: (r) => { r.wrongIds.push(1) } },
  certified20of28: { raw: (r) => { r.wrongIds.push(1) } },
  defined6of9: { raw: (r) => { r.wrongIds.push(5) } },
  inferred7of9Apart: { raw: (r) => { r.wrongIds.push(11) } },
  wrong13is11plus2: { raw: (r) => { r.wrongIds.push(1) } },
  right33AllEvaluable: { raw: (r) => { r.wrongIds.push(1) } },
  whatChanged5plus7plus25: { raw: (r) => { r.improvedIds.pop() } },
  verifiedFixIsTheNewlyRight: { raw: (r) => { r.verifiedRegressed = 1 } },
  routeFlowColumns60: { built: (f) => { f.flow.dom.Finance += 1 } },
  domainColumn: { raw: (r) => { r.salesIds.push(1) } },
  bandsDomainToRoute: { raw: (r) => { r.offRouteIds.push(1) } },
  bandsRouteToOutcome: { raw: (r) => { r.offRouteIds.push(1) } },
  routeColumn: { raw: (r) => { r.offRouteIds.push(1) } },
  outcomeColumn: { raw: (r) => { r.wrongIds.push(1) } },
  bandsConserve: { built: (f) => { f.flow.d2r["Finance|on"] += 1 } },
  fixPipelineCumulative: { raw: (r) => { r.fixes[1].state = "applied" } },
  retestButtonOnlyWhenAwaiting: { built: (f) => { f.retestLabels.default = null } },
  runsRowsRound: { raw: (r) => { r.runs[0].right = 25 } },
  runsArrowsVsBaseline: { raw: (r) => { r.runs[3].right = 28 } },
  repeats41of46: { raw: (r) => { r.variedIds.push(1) } },
  forecastVsActual: { raw: (r) => { r.forecastGt = "About 70% Certified or Defined keys (forecast)" } },
  questionChips13_7_5: { raw: (r) => { r.regressedIds.pop() } },
  chipsSum: { built: (f) => { f.chips.all = 59 } },
  heldOut10AllEvaluable7Right: { raw: (r) => { r.heldWrongIds.push(10) } },
  fixCardStates: { raw: (r) => { r.wrongWhy[6] = "Sort order differs" } },
  asks120: { raw: (r) => { r.repeats = 3 } },
  homeCard: { raw: (r) => { r.scopes[0].acc = 71 } },
  chartIsTableRows: { raw: (r) => { r.runs[4].plot = true } },
  chartOrder: { built: (f) => { f.trend.reverse() } },
  step5OnePrimary: { raw: (r) => { r.step5Actions[0].primary = true } },
  infoIconsMax20PerRoute: { ctx: (c) => { c.audits = [...c.audits, { route: "#/extra", icons: 21, terms: [], problems: [] }] } },
  infoIconFirstUseOnly: { ctx: (c) => { c.audits = [...c.audits, { route: "#/extra", icons: 1, terms: ["baseline"], problems: ["baseline: ⓘ after use 2"] }] } },
  glossaryTermsExist: { ctx: (c) => { c.glossary = c.glossary.filter((e) => e.key !== "persona") } },
  glossaryTermsUsed: { raw: (r) => { r.termUses.persona.text = "Further roles (optional)" } },
}

describe("wi_ux2_02 a fixture change that breaks an invariant fails it by name", () => {
  for (const name of Object.keys(INVARIANTS) as InvariantName[]) {
    it(`wi_ux2_02 breaking ${name} fails ${name}`, async () => {
      const b = BREAKS[name]
      const raw = structuredClone(RAW_V2)
      b.raw?.(raw)
      const f = buildFixtureV2(raw)
      b.built?.(f)
      const c = b.raw ? await contextOf(f) : { ...ctx }
      b.ctx?.(c)
      expect(failingInvariants(f, c)).toContain(name)
    })
  }

  it("wi_ux2_02 the unchanged fixture breaks none", () => {
    expect(failingInvariants(FIXTURE_V2, ctx)).toEqual([])
  })
})
