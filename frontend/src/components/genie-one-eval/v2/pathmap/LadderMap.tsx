/**
 * The Path map's Map view as a vertical ladder, top down. Genie One and the question sit at
 * the top; each layer of MAP_BANDS is a rung in CM-1's order (domains, sub-domains, pages, Genie Agents and dashboards,
 * metric views, tables and views, skills and MCP servers); the answer closes the ladder. Two rails frame the stack: the
 * observed route (What happened) descends them in step order, numbered, and the golden route (What should have
 * happened) is a dotted rail beside it. A rung the route didn't touch is a thin, quiet rung with its name, so the ladder
 * reads the same with or without domains. The first divergence is marked on its rung and named in the run's own words.
 *
 * Whole run (shaded): each node is shaded by the questions that touched it, in the same rungs, and no rail is drawn
 * (there is no one path). The model is flow-model's (the one FlowModel PathFlow also draws for Compare); this only draws it.
 *
 * The one hierarchical renderer of a question's path. The run's Path map, the question
 * workspace's "This question's path" (QuestionPathMap) and the run panel's Map (PathMiniMap) all draw through it. Each
 * chip says what it sits in, top down (its domain, sub-domain and any asset parent); a domain's chip, the steps it holds;
 * an asset in no domain sits under "Not in a domain" on the Domains rung.
 */
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { GRADE_MARK, WRONG_ORDER_WORD } from "./compare-copy"
import { FLOW_HAPPENED, FLOW_SHOULD, SHAPE, divergenceOf } from "./flow-model"
import type { FlowModel, FlowNode } from "./flow-model"
import {
  LADDER_ANSWER, LADDER_DIVERGENCE, LADDER_DOMAIN_UNPLACED, LADDER_GENIE, LADDER_NOT_ON_ROUTE, LADDER_WITHIN, LADDER_WRONG_TURN_LEAD,
} from "./ladder-copy"
import { LadderTip } from "./LadderTip"
import { MAP_BANDS } from "./map-layers"
import { MAP_LABEL } from "./pathmap-copy"

/** Whole run's shade by the share of the run's most-touched node: four steps, the accent at Tailwind's own opacities. */
const SHADE_CLASS = ["opacity-10", "opacity-20", "opacity-30", "opacity-40"] as const

export interface LadderMapProps {
  model: FlowModel
  /** The question, named on the top rung. */
  question: string
  /** The picked node's key, drawn pressed. */
  picked?: string | null
  /** A node's press, by its key. Without it the nodes are read-only. */
  onPick?: (key: string) => void
  /** The test IDs' prefix, as PathFlow's: each node carries data-node-id, data-step and the other attributes it had. */
  testPrefix?: string
  label?: string
  /** The wrong turn in the run's own words (ladder-model's wrongTurnWords); null when the run recorded none. */
  wrongTurn?: string | null
}

/** The ladder's rungs, top to bottom: the question (column 0), each layer band (1 to the band count), the answer. */
const BANDS = MAP_BANDS.length

export function LadderMap({ model, question, picked = null, onPick, testPrefix = "g1e-pathmap-flow", label = MAP_LABEL, wrongTurn = null }: LadderMapProps) {
  const all = [...model.observed, ...model.expected]
  const diverge = divergenceOf(all)
  const maxTouched = Math.max(1, ...all.map((n) => n.touched))
  // The rails run the ladder's full height when there's a path to draw: the observed one once a step is reached, the
  // golden one once the expected route has a source of its own. Whole run draws none (there is no one path).
  const observedRail = !model.shaded && model.observed.some((n) => n.step != null)
  const goldenRail = !model.shaded && model.expected.some((n) => !n.ghost)

  const sideOf = (n: FlowNode) => (n.key.endsWith("|o") ? "observed" : "expected")

  const chip = (n: FlowNode, bandLabel: string) => {
    const pressed = picked === n.key
    const words = [n.word, n.wrongOrder ? WRONG_ORDER_WORD : null, n.step != null ? `step ${n.step}` : null].filter(Boolean).join(", ")
    const shape = SHAPE[n.grade]
    const shade = model.shaded && n.touched > 0
      ? SHADE_CLASS[Math.min(SHADE_CLASS.length - 1, Math.floor((n.touched / maxTouched) * SHADE_CLASS.length))]
      : null
    const testId = `${testPrefix}-${sideOf(n)}`
    const body = (
      <>
        {shade && <span aria-hidden="true" className={cn("pointer-events-none absolute inset-0 bg-[var(--color-accent)]", RADIUS.control, shade)} />}
        {n.step != null && (
          <span aria-hidden="true" data-testid="g1e-ladder-step"
            className={cn("relative flex size-5 shrink-0 items-center justify-center bg-[var(--color-accent)] font-semibold text-white tabular-nums", RADIUS.round, TYPE.small)}>
            {n.step}
          </span>
        )}
        {n.step == null && <span aria-hidden="true" className={cn("relative shrink-0", TYPE.code)}>{GRADE_MARK[n.grade]}</span>}
        <span className="relative min-w-0">
          <span className="block truncate font-medium text-primary">{n.label}</span>
          {/* Lane QP1: what it sits in, top down, as the graph says (its domain, sub-domain and any asset parent). */}
          {n.within && <span className="block truncate text-secondary" data-testid="g1e-ladder-within" title={n.within}>{LADDER_WITHIN}{n.within}</span>}
          <span className="block text-muted">{words}</span>
        </span>
      </>
    )
    const className = cn("relative flex w-full min-w-0 items-start gap-2 overflow-hidden border border-default bg-surface px-2 py-1.5 text-left motion-safe:transition-shadow motion-safe:duration-300",
      TYPE.small, shape.cls, pressed && "bg-elevated", n.quiet && "opacity-50", n.newest && "ring-2 ring-[var(--color-accent)]", RADIUS.control)
    const shared = {
      "data-flow-id": n.key, "data-testid": testId, "data-grade": n.grade, "data-column": n.column, "data-column-label": bandLabel,
      "data-node-id": n.id ?? undefined, "data-step": n.step ?? undefined, "data-path": n.step != null ? "true" : undefined,
      "data-expected": sideOf(n) === "expected" && !n.ghost ? "true" : undefined, "data-ghost": n.ghost ? "true" : undefined,
      "data-hidden": n.hidden ? "true" : undefined, "data-deprecated": n.deprecated ? "true" : undefined,
      "data-certified": n.certified ? "true" : undefined, "data-quiet": n.quiet ? "true" : undefined, "data-newest": n.newest ? "true" : undefined,
      "data-touched": model.shaded ? n.touched : undefined, "data-context": n.context ? "true" : undefined,
      "data-no-domain": n.noDomain ? "true" : undefined,
      "aria-label": `${bandLabel}: ${n.label}${n.within ? `, ${LADDER_WITHIN.toLowerCase()}${n.within}` : ""}. ${words}.`, style: shape.style,
    }
    // Every node takes keyboard focus, and its tooltip (its full name and words) shows on focus as
    // on hover, through LadderTip, the one rule the estate ladder follows too; a read-only node is a focusable
    // image, a pickable one a button.
    const chipEl = onPick == null
      ? <div {...shared} role="img" tabIndex={0} className={className}>{body}</div>
      : <button type="button" aria-pressed={pressed} onClick={() => onPick(n.key)} {...shared} className={className}>{body}</button>
    return <LadderTip key={n.key} name={n.label} words={words}>{chipEl}</LadderTip>
  }

  return (
    <div className="w-full" data-testid="g1e-ladder" data-layout="ladder" role="group" aria-label={label}>
      <div className={cn("flex items-center gap-3 text-secondary", TYPE.small)} data-testid="g1e-ladder-genie">
        <span className={cn("shrink-0 bg-[var(--text-primary)] px-3 py-1 font-medium text-[var(--bg-surface)]", RADIUS.round)}>{LADDER_GENIE}</span>
        <p className="min-w-0 truncate text-primary" title={question}>{question}</p>
      </div>
      <div className="mt-2 grid grid-cols-2 gap-3 pl-10 pr-10 text-secondary">
        <p className={cn("font-medium text-primary", TYPE.small)} data-testid="g1e-ladder-col-observed">{FLOW_HAPPENED}</p>
        <p className={cn("font-medium text-secondary", TYPE.small)} data-testid="g1e-ladder-col-expected">{FLOW_SHOULD}</p>
      </div>
      <ol className="mt-2 list-none" aria-label={label}>
        {MAP_BANDS.map((band, i) => {
          const c = i + 1
          const observed = model.observed.filter((n) => n.column === c)
          const expected = model.expected.filter((n) => n.column === c)
          const quiet = observed.length === 0 && expected.length === 0
          const diverged = diverge === c
          const unplaced = (c === 1 || c === 2) && !model.placed
          return (
            <li key={band.label} data-testid="g1e-ladder-rung" data-column={c} data-column-label={band.label}
              data-empty={quiet ? "true" : undefined} data-diverges={diverged ? "true" : undefined}
              className={cn("relative border-t border-default", diverged && "ring-1 ring-[var(--danger-foreground)]", quiet ? "py-1.5" : "py-3")}>
              {/* The rails: the observed route in accent, step by step; the golden route dotted, beside it. */}
              {observedRail && <span aria-hidden="true" data-testid="g1e-ladder-rail-observed"
                className="absolute bottom-0 left-[1.0625rem] top-0 w-0.5 bg-[var(--color-accent)]" />}
              {goldenRail && <span aria-hidden="true" data-testid="g1e-ladder-rail-golden"
                className="absolute bottom-0 right-[1.0625rem] top-0 border-r-2 border-dotted" style={{ borderColor: "var(--info-foreground)" }} />}
              <div className="relative pl-10 pr-10">
                <div className={cn("flex flex-wrap items-baseline gap-x-3", TYPE.small)}>
                  <p className={cn("font-medium", quiet ? "text-muted" : "text-primary")}>{band.label}</p>
                  {quiet && <p className="text-muted">{unplaced ? LADDER_DOMAIN_UNPLACED : LADDER_NOT_ON_ROUTE}</p>}
                  {diverged && (
                    <p className="font-medium text-danger-foreground" data-testid="g1e-ladder-diverges">
                      {LADDER_DIVERGENCE}{wrongTurn ? <span className="font-normal text-primary"> · {LADDER_WRONG_TURN_LEAD}{wrongTurn}</span> : null}
                    </p>
                  )}
                </div>
                {!quiet && (
                  <div className="mt-2 grid grid-cols-2 items-start gap-3">
                    <div className="flex min-w-0 flex-col gap-1.5" data-testid="g1e-ladder-observed-cell">
                      {observed.map((n) => chip(n, band.label))}
                    </div>
                    <div className="flex min-w-0 flex-col gap-1.5" data-testid="g1e-ladder-expected-cell">
                      {expected.map((n) => chip(n, band.label))}
                    </div>
                  </div>
                )}
                {quiet && <span className="sr-only">{band.label}: {LADDER_NOT_ON_ROUTE}</span>}
              </div>
            </li>
          )
        })}
      </ol>
      <div className={cn("relative mt-0 border-t border-default py-2 pl-10 pr-10", TYPE.small)} data-testid="g1e-ladder-answer" data-column={BANDS + 1}>
        <p className="font-medium text-primary">{LADDER_ANSWER}</p>
      </div>
    </div>
  )
}
