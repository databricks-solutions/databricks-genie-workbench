/**
 * The prototype's 39 consistency invariants (`window.__consistency()`), over
 * the built fixture. Until an screen lands they assert on the
 * fixture's data; the term ones assert on screen text rendered through the
 * Shell and audited in document order.
 */
import { fixCounts, pctOf } from "@/lib/genie-one-eval-v2"
import type { GlossaryEntry } from "@/lib/genie-one-eval-glossary"
import { CONTROL_TERMS, termTokens } from "@/lib/genie-one-eval-glossary"
import { runIdOf } from "./fixtures-v2"
import type { FixtureV2 } from "./fixtures-v2"

/** One rendered screen's ⓘ: how many, which terms, and any not on its term's first use. */
export interface TermAudit {
  route: string
  icons: number
  terms: string[]
  problems: string[]
}

export interface InvariantContext {
  audits: readonly TermAudit[]
  glossary: readonly GlossaryEntry[]
}

export type Invariant = (f: FixtureV2, ctx: InvariantContext) => boolean

/** Text that isn't screen prose: headings, the breadcrumb, form fields, code, and the explanations themselves. */
const AUDIT_SKIP = "h1,nav,svg,code,pre,label,option,select,textarea,input,[role=tooltip],.sr-only"

/**
 * Walk `root` in document order: every ⓘ must sit on the first use of its term,
 * as the prototype's `termAudit`. A button's or link's text counts only the
 * terms a control can name (`CONTROL_TERMS`).
 */
export function auditTerms(route: string, root: HTMLElement, glossary: readonly GlossaryEntry[]): TermAudit {
  const uses = new Map<string, number>()
  const audit: TermAudit = { route, icons: 0, terms: [], problems: [] }
  const count = (text: string, entries: readonly GlossaryEntry[]) => {
    for (const t of termTokens(text, entries)) uses.set(t.key, (uses.get(t.key) ?? 0) + 1)
  }
  const doc = root.ownerDocument
  const walker = doc.createTreeWalker(root, NodeFilter.SHOW_ELEMENT | NodeFilter.SHOW_TEXT, {
    acceptNode(node) {
      if (node.nodeType === Node.TEXT_NODE) {
        count(node.nodeValue ?? "", glossary)
        return NodeFilter.FILTER_ACCEPT
      }
      const el = node as Element
      if (el.matches("[data-term]")) {
        const key = el.getAttribute("data-term") ?? ""
        audit.icons += 1
        audit.terms.push(key)
        const seen = uses.get(key) ?? 0
        if (seen !== 1) audit.problems.push(`${key}: ⓘ after use ${seen}`)
        return NodeFilter.FILTER_REJECT
      }
      if (el.matches("button,a")) {
        count((el.textContent ?? "").replace(/\s+/g, " ").trim(), CONTROL_TERMS)
        return NodeFilter.FILTER_REJECT
      }
      return el.matches(AUDIT_SKIP) ? NodeFilter.FILTER_REJECT : NodeFilter.FILTER_SKIP
    },
  })
  while (walker.nextNode() != null) { /* acceptNode counts in document order */ }
  return audit
}

const sum = (o: Record<string, number>) => Object.values(o).reduce((a, b) => a + b, 0)

/** Every band out of a left column and into a right one adds up to that column's count. */
function conserves(pairs: Record<string, number>, left: Record<string, number>, right: Record<string, number>): boolean {
  const out: Record<string, number> = {}
  const into: Record<string, number> = {}
  for (const [k, n] of Object.entries(pairs)) {
    const [a, b] = k.split("|")
    out[a] = (out[a] ?? 0) + n
    into[b] = (into[b] ?? 0) + n
  }
  return Object.keys(left).every((k) => out[k] === left[k]) && Object.keys(right).every((k) => into[k] === right[k])
}

const arrowOf = (d: number) => (d < 0 ? `▼ ${-d}` : d > 0 ? `▲ ${d}` : "–")

/** The runs table's rows with a score, as shown or not, with the raw run behind each. */
function scoredRows(f: FixtureV2) {
  return f.runsRows.flatMap((row) => {
    const raw = f.raw.runs.find((r) => runIdOf(r.n) === row.run_id)
    return raw != null && (row.accuracy != null || raw.right != null) ? [{ row, raw }] : []
  })
}

export const GLOSSARY_TERMS_USED = ["persona", "owner_role", "benchmark", "fiscal_calendar"] as const

export const INVARIANTS = {
  keyMix60: (f) => {
    const k = f.counts.keyTotals
    return k.certified === 34 && k.defined === 12 && k.inferred === 14 && k.certified + k.defined + k.inferred === 60
      && f.counts.total === 60 && f.questions.length === 60
  },
  scoredSplit50: (f) => {
    const s = f.counts.scoredKeys
    return f.counts.scored === 50 && s.certified === 30 && s.defined === 10 && s.inferred === 10
  },
  heldSplit10: (f) => {
    const h = f.counts.heldKeys
    return f.counts.held === 10 && h.certified === 4 && h.defined === 2 && h.inferred === 4
  },
  notEvaluable4: (f) => {
    const n = f.counts.notEvalKeys
    const h = f.current.headline
    return f.counts.notEval === 4 && n.certified === 2 && n.defined === 1 && n.inferred === 1
      && h?.not_evaluable === 4 && h.not_evaluable_by_reason.reference_no_access === 4
  },
  evaluable46: (f) => {
    const c = f.counts
    return c.evaluable === 46 && c.certifiedEval === 28 && c.definedEval === 9 && c.crEval === 9 && c.right + c.wrong === 46
  },
  headline26of37: (f) => {
    const h = f.current.headline
    return f.counts.gtRight === 26 && f.counts.gtEval === 37 && f.counts.headline === 70
      && h?.right === 26 && h.evaluable === 37 && pctOf(h.right, h.evaluable) === 70
  },
  certified20of28: (f) => f.counts.certifiedRight === 20 && f.counts.certifiedEval === 28 && f.text.gov === "71% (20 of 28)",
  defined6of9: (f) => f.counts.definedRight === 6 && f.counts.definedEval === 9 && f.text.tru === "67% (6 of 9)",
  inferred7of9Apart: (f) => f.counts.crRight === 7 && f.counts.crEval === 9 && f.text.cor === "78% (7 of 9)"
    && f.current.headline?.evaluable === f.counts.gtEval,
  wrong13is11plus2: (f) => {
    const misses = f.causes.reduce((a, c) => a + c.n, 0)
    return f.counts.wrong === 13 && f.counts.gtWrong === 11 && f.counts.crWrong === 2 && misses === 13
      && f.text.wrong === "13 wrong (11 Certified or Defined, 2 Inferred)"
  },
  right33AllEvaluable: (f) => {
    const held = new Set(f.facts.filter((r) => r.held_out).map((r) => r.question_id))
    return f.counts.right === 33 && f.questions.filter((q) => !held.has(q.question_id) && q.outcome === "pass").length === 33
  },
  whatChanged5plus7plus25: (f) => {
    const c = f.counts
    const v = f.current.vs_baseline
    return c.improved === 5 && c.regressed === 7 && c.unchanged === 25 && c.improved + c.regressed + c.unchanged === c.gtEval
      && c.baseRight === 28 && c.baseRight - c.regressed + c.improved === c.gtRight && c.basePct === 76 && c.delta === -6
      && v?.comparable === true && v.improved === 5 && v.regressed === 7 && v.unchanged === 25 && v.evaluable_in_both === 37 && v.delta_pts === -5.4
      && f.changes.improved_ids?.length === 5 && f.changes.regressed_ids?.length === 7 && f.changes.unchanged_ids?.length === 25
  },
  verifiedFixIsTheNewlyRight: (f) => {
    const v = f.recommendations[2]?.verification
    return v?.result === "verified" && v.improved === f.counts.improved && v.regressed === 0
  },
  routeFlowColumns60: (f) => sum(f.flow.dom) === 60 && sum(f.flow.route) === 60 && sum(f.flow.out) === 60,
  domainColumn: (f) => f.flow.dom.Finance === 30 && f.flow.dom.Sales === 16 && f.flow.dom.na === 4 && f.flow.dom.held === 10,
  bandsDomainToRoute: (f) => f.flow.d2r["Finance|on"] === 22 && f.flow.d2r["Finance|off"] === 8
    && f.flow.d2r["Sales|on"] === 12 && f.flow.d2r["Sales|off"] === 4,
  bandsRouteToOutcome: (f) => f.flow.r2o["on|right"] === 30 && f.flow.r2o["on|wrong"] === 4
    && f.flow.r2o["off|right"] === 3 && f.flow.r2o["off|wrong"] === 9,
  routeColumn: (f) => f.flow.route.on === 34 && f.flow.route.off === 12 && f.flow.route.na === 4 && f.flow.route.held === 10,
  outcomeColumn: (f) => f.flow.out.right === 33 && f.flow.out.wrong === 13 && f.flow.out.na === 4 && f.flow.out.held === 10,
  bandsConserve: (f) => conserves(f.flow.d2r, f.flow.dom, f.flow.route) && conserves(f.flow.r2o, f.flow.route, f.flow.out),
  fixPipelineCumulative: (f) => {
    const fc = fixCounts(f.fixStates.default)
    return fc.proposed === 4 && f.recommendations.length === 4 && fc.applied === 2 && fc.verified === 1 && fc.awaiting === 1
      && fc.noEffect === 0 && fc.regressed === 0 && fc.proposed >= fc.applied && fc.applied >= fc.verified
  },
  retestButtonOnlyWhenAwaiting: (f) => Object.entries(f.fixStates).every(([variant, states]) => {
    const n = states.filter((s) => s === "applied" || s === "not_enough_evidence").length
    return f.retestLabels[variant as keyof typeof f.retestLabels] === (n > 0 ? `Retest applied fixes (${n})` : null)
  }),
  runsRowsRound: (f) => {
    const rows = scoredRows(f)
    const cur = rows[0]?.raw.current === true ? rows[0] : null
    const base = rows.find((x) => x.raw.baseline)
    return rows.length > 0
      && rows.every(({ row, raw }) => raw.right != null && raw.evaluable != null
        && row.pct === pctOf(raw.right, raw.evaluable) && row.accuracy === `${row.pct}% (${raw.right} of ${raw.evaluable})`)
      && rows.filter((x) => x.raw.version === "v3").every((x) => x.raw.evaluable === 37)
      && cur?.row.accuracy === "70% (26 of 37)" && (cur.row.vs ?? "").startsWith("▼ 6") && base?.row.accuracy === "76% (28 of 37)"
  },
  runsArrowsVsBaseline: (f) => {
    const v3 = scoredRows(f).filter((x) => x.raw.version === "v3")
    const basePct = v3.find((x) => x.raw.baseline)?.row.pct
    return basePct != null && v3.every(({ row }) => row.pct != null && row.vs === arrowOf(row.pct - basePct))
      && v3.map((x) => x.row.vs).join(" / ") === "▼ 6 / – / ▼ 3 / – / ▼ 3"
  },
  repeats41of46: (f) => f.counts.consistent === 41 && f.counts.evaluable === 46 && f.text.repeats.startsWith("89% (41 of 46")
    && f.current.headline?.consistent === 41 && f.current.headline.consistency_evaluable === 46,
  forecastVsActual: (f) => f.raw.forecastGt.startsWith("About 75%") && f.counts.gtKeys === 46
    && pctOf(f.counts.gtKeys, f.counts.total) === 77 && f.text.gtShare.startsWith("46 of 60 (77%)"),
  questionChips13_7_5: (f) => f.chips.wrong === 13 && f.chips.regressed === 7 && f.chips.improved === 5,
  chipsSum: (f) => f.chips.all === 60 && f.chips.wrong === f.counts.wrong && f.chips.na === f.counts.notEval && f.chips.held === 10
    && f.chips.regressed === f.counts.regressed && f.chips.improved === f.counts.improved,
  heldOut10AllEvaluable7Right: (f) => {
    const held = new Set(f.facts.filter((r) => r.held_out).map((r) => r.question_id))
    const results = f.questions.filter((q) => held.has(q.question_id))
    return f.counts.held === 10 && f.counts.heldEval === 10 && f.counts.heldRight === 7
      && results.length === 10 && results.filter((q) => q.outcome === "pass").length === 7
      && results.filter((q) => q.outcome === "fail").length === 3
  },
  fixCardStates: (f) => {
    const s = f.fixStates.default
    return s[0] === "applied" && s[1] === "proposed" && s[2] === "verified" && s[3] === "proposed"
      && f.recommendations.every((r, i) => r.fix_state === s[i])
      && (f.recommendations[0]?.evidence.question_ids as string[]).filter((id) => f.changes.regressed_ids?.includes(id)).length === 3
  },
  asks120: (f) => f.counts.asks === 120,
  homeCard: (f) => {
    const [fin, ops, care] = f.raw.scopes
    return fin.acc === f.counts.headline && fin.right === f.counts.gtRight && fin.denom === f.counts.gtEval
      && fin.notEval === f.counts.notEval && fin.delta === f.counts.delta
      && ops.right === 36 && ops.denom === 43 && pctOf(36, 43) === 84 && ops.acc === 84
      && care.right === 21 && care.denom === 23 && pctOf(21, 23) === 91 && care.acc === 91
  },
  chartIsTableRows: (f) => {
    const plotted = f.raw.runs.filter((r) => r.plot)
    const base = f.raw.runs.find((r) => r.baseline)
    return plotted.every((r) => r.version === "v3" && r.principal === base?.principal && r.status !== "failed" && r.right != null)
      && f.trend.length === plotted.length
  },
  chartOrder: (f) => f.trend.map((t) => t.label).join("|")
    === f.raw.runs.filter((r) => r.plot).slice().reverse().map((r) => r.when.replace(" ★", "")).join("|"),
  step5OnePrimary: (f) => {
    const primary = f.raw.step5Actions.filter((a) => a.primary)
    return primary.length === 1 && primary[0].label === "Run benchmark"
  },
  infoIconsMax20PerRoute: (_f, ctx) => ctx.audits.length > 0 && ctx.audits.every((a) => a.icons <= 20),
  infoIconFirstUseOnly: (_f, ctx) => ctx.audits.length > 0 && ctx.audits.every((a) => a.problems.length === 0),
  glossaryTermsExist: (_f, ctx) => GLOSSARY_TERMS_USED.every((k) => ctx.glossary.some((e) => e.key === k)),
  glossaryTermsUsed: (f, ctx) => GLOSSARY_TERMS_USED.every((k) => {
    const use = f.raw.termUses[k]
    return ctx.audits.find((a) => a.route === use.route)?.terms.includes(k) === true
  }),
} satisfies Record<string, Invariant>

export type InvariantName = keyof typeof INVARIANTS

/** The names of the invariants `f` breaks. */
export function failingInvariants(f: FixtureV2, ctx: InvariantContext): InvariantName[] {
  return (Object.keys(INVARIANTS) as InvariantName[]).filter((name) => !INVARIANTS[name](f, ctx))
}
