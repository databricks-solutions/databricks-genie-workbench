/**
 * HW-1 the path as a flow through the layers, one visual for Compare and the run's Path
 * map tab. Two rows aligned column for column: "What happened" (the observed path, its edges numbered by step) and "What
 * should have happened" (the expected route). The columns are the question, CM-1's layer bands in order, and the answer;
 * every column is always drawn, and one the path didn't touch is a thin, quiet column with its name, so the route reads
 * the same with or without domains. The first divergence is marked in both rows at one column. Whole run (shaded): each
 * node is shaded by the questions that touched it, in the same columns, and no edges are drawn. The model is flow-model's;
 * this only draws it.
 */
import { useLayoutEffect, useRef, useState } from "react"
import type { Ref } from "react"
import { cn } from "@/lib/utils"
import { RADIUS, SVG_TEXT, TYPE } from "../shell/visual-tokens"
import { COMPARE_BAND_EMPTY, COMPARE_LABEL, COMPARE_NONE_EXPECTED, COMPARE_NONE_USED, COMPARE_NOT_PLACED, GRADE_MARK, WRONG_ORDER_WORD } from "./compare-copy"
import { MAP_BANDS } from "./map-layers"
import { FLOW_ANSWER, FLOW_DIVERGES, FLOW_HAPPENED, FLOW_NARROW_BELOW, FLOW_NO_DOMAIN, FLOW_QUESTION, FLOW_SHOULD, SHAPE, divergenceOf } from "./flow-model"
import type { FlowModel, FlowNode } from "./flow-model"

/** The columns, left to right: the question, each layer band in CM-1's order, the answer. */
const COLUMNS: readonly { label: string }[] = [
  { label: FLOW_QUESTION },
  ...MAP_BANDS.map((b) => ({ label: b.label })),
  { label: FLOW_ANSWER },
]
const LAST = COLUMNS.length - 1
/** The first column of an asset (the domain and sub-domain columns come before it). */
const FIRST_ASSET_COLUMN = 3
const ROW_LABEL_WIDTH = 116
const ACTIVE_WIDTH = 132
const QUIET_WIDTH = 52
const GAP = 8
/** Whole run's shade, by the share of the run's most-touched node: the accent at four steps, Tailwind's own opacities. */
const SHADE_CLASS = ["opacity-10", "opacity-20", "opacity-30", "opacity-40"] as const

type Box = { x: number; y: number; w: number; h: number }
type Geo = { boxes: Record<string, Box>; width: number; height: number }

export interface PathFlowProps {
  model: FlowModel
  /** The picked node's key, drawn pressed. */
  picked: string | null
  pickedRef?: Ref<HTMLButtonElement>
  /** A node's press, by its key. Without it the nodes are read-only: labelled, not buttons. */
  onPick?: (key: string) => void
  /** The test IDs' prefix: `${prefix}-observed` and `${prefix}-expected` on each node. */
  testPrefix?: string
  /** The label the flow's group reads as. */
  label?: string
}

export function PathFlow({ model, picked, pickedRef, onPick, testPrefix = "g1e-compare", label = COMPARE_LABEL }: PathFlowProps) {
  const inner = useRef<HTMLDivElement>(null)
  const outer = useRef<HTMLDivElement>(null)
  const [geo, setGeo] = useState<Geo>({ boxes: {}, width: 0, height: 0 })
  // The layout follows the container's own width (not the viewport): a panel at 560 px reads top to bottom.
  // Unmeasured keeps the left-to-right flow.
  const [containerWidth, setContainerWidth] = useState(0)
  useLayoutEffect(() => {
    const el = outer.current
    if (el == null) return
    const read = () => setContainerWidth(el.clientWidth)
    read()
    const observer = typeof ResizeObserver !== "undefined" ? new ResizeObserver(read) : null
    observer?.observe(el)
    return () => observer?.disconnect()
  }, [])
  const narrow = containerWidth > 0 && containerWidth < FLOW_NARROW_BELOW
  const all = [...model.observed, ...model.expected]
  const diverge = divergenceOf(all)
  const occupied = (c: number) => all.some((n) => n.column === c)
  const active = COLUMNS.map((_, c) => c !== 0 && c !== LAST && occupied(c))
  const maxTouched = Math.max(1, ...all.map((n) => n.touched))
  // One path's edges: the observed steps in order, and the expected route through the asset columns in layer order.
  const steps = model.observed.filter((n) => n.step != null).sort((a, b) => a.step! - b.step!)
  const observedEdges = model.shaded ? [] : steps.slice(1).map((b, i) => [steps[i], b] as const)
  const route = model.expected.filter((n) => n.column >= FIRST_ASSET_COLUMN && !n.ghost).sort((a, b) => a.column - b.column)
  const expectedEdges = model.shaded ? [] : route.slice(1).map((b, i) => [route[i], b] as const)

  useLayoutEffect(() => {
    const el = inner.current
    if (el == null) return
    const measure = () => {
      const base = el.getBoundingClientRect()
      const boxes: Record<string, Box> = {}
      el.querySelectorAll<HTMLElement>("[data-flow-id]").forEach((n) => {
        const r = n.getBoundingClientRect()
        boxes[n.dataset.flowId ?? ""] = { x: r.left - base.left, y: r.top - base.top, w: r.width, h: r.height }
      })
      setGeo({ boxes, width: el.scrollWidth, height: el.scrollHeight })
    }
    measure()
    const observer = typeof ResizeObserver !== "undefined" ? new ResizeObserver(measure) : null
    observer?.observe(el)
    return () => observer?.disconnect()
  }, [model, picked, narrow])

  const template = [`${ROW_LABEL_WIDTH}px`, ...COLUMNS.map((_, c) => (active[c] ? `minmax(${ACTIVE_WIDTH}px, 1fr)` : `minmax(${QUIET_WIDTH}px, 0.4fr)`))].join(" ")
  const minWidth = ROW_LABEL_WIDTH + COLUMNS.reduce((sum, _, c) => sum + (active[c] ? ACTIVE_WIDTH : QUIET_WIDTH), 0) + GAP * COLUMNS.length

  /** An edge from one node to the next: a gentle curve across columns, a straight run within one (stacked nodes). */
  const edge = (a: string, b: string) => {
    const p = geo.boxes[a]
    const q = geo.boxes[b]
    if (p == null || q == null) return null
    if (Math.abs(q.x - p.x) < 2) {
      const x = p.x + p.w / 2
      return { d: `M ${x} ${p.y + p.h} L ${q.x + q.w / 2} ${q.y}`, mid: [x, (p.y + p.h + q.y) / 2] as const }
    }
    const forward = q.x > p.x
    const x1 = forward ? p.x + p.w : p.x
    const x2 = forward ? q.x : q.x + q.w
    const y1 = p.y + p.h / 2
    const y2 = q.y + q.h / 2
    const mid = (x1 + x2) / 2
    return { d: `M ${x1} ${y1} C ${mid} ${y1}, ${mid} ${y2}, ${x2} ${y2}`, mid: [mid, (y1 + y2) / 2] as const }
  }

  const sideOf = (n: FlowNode) => (n.key.endsWith("|o") ? "observed" : "expected")
  const nodeButton = (n: FlowNode) => {
    const pressed = picked === n.key
    const words = [n.word, n.wrongOrder ? WRONG_ORDER_WORD : null, n.step != null ? `step ${n.step}` : null].filter(Boolean).join(", ")
    const shape = SHAPE[n.grade]
    const band = COLUMNS[n.column]?.label ?? ""
    const shade = model.shaded && n.touched > 0 ? SHADE_CLASS[Math.min(SHADE_CLASS.length - 1, Math.floor((n.touched / maxTouched) * SHADE_CLASS.length))] : null
    const testId = `${testPrefix}-${sideOf(n) === "observed" ? "observed" : "expected"}`
    const body = (
      <>
        {shade && <span aria-hidden="true" className={cn("pointer-events-none absolute inset-0 bg-[var(--color-accent)]", RADIUS.control, shade)} />}
        <span aria-hidden="true" className={cn("relative shrink-0", TYPE.code)}>{GRADE_MARK[n.grade]}</span>
        <span className="relative min-w-0">
          <span className="block truncate font-medium text-primary" title={n.label}>{n.label}</span>
          <span className="block text-muted">{words}</span>
        </span>
      </>
    )
    const className = cn("relative flex w-full min-w-0 items-start gap-2 overflow-hidden border border-default px-2 py-1.5 text-left", TYPE.small, shape.cls,
      pressed ? "scroll-my-2 bg-elevated" : "bg-surface", diverge === n.column && "ring-1 ring-[var(--danger-foreground)]", RADIUS.control,
      n.quiet && "opacity-50", n.newest && "ring-2 ring-[var(--color-accent)]")
    const shared = {
      "data-flow-id": n.key, "data-testid": testId, "data-grade": n.grade, "data-column": n.column, "data-column-label": band,
      "data-node-id": n.id ?? undefined, "data-step": n.step ?? undefined, "data-path": n.step != null ? "true" : undefined,
      "data-expected": sideOf(n) === "expected" && !n.ghost ? "true" : undefined, "data-ghost": n.ghost ? "true" : undefined,
      "data-hidden": n.hidden ? "true" : undefined, "data-deprecated": n.deprecated ? "true" : undefined,
      "data-certified": n.certified ? "true" : undefined, "data-quiet": n.quiet ? "true" : undefined, "data-newest": n.newest ? "true" : undefined,
      "data-touched": model.shaded ? n.touched : undefined, "aria-label": `${band}: ${n.label}. ${words}.`, style: shape.style,
    }
    if (onPick == null) return <div key={n.key} {...shared} role="img" className={className}>{body}</div>
    return (
      <button key={n.key} ref={pressed ? pickedRef : undefined} type="button" aria-pressed={pressed} onClick={() => onPick(n.key)} {...shared} className={className}>{body}</button>
    )
  }

  const rowCells = (side: "observed" | "expected") => COLUMNS.map((col, c) => {
    if (c === 0 || c === LAST) return <div key={c} aria-hidden="true" />
    if (!active[c]) return <div key={c} data-column={c} data-column-label={col.label} className="flex items-start justify-center pt-1 text-muted" aria-hidden="true">·</div>
    const nodes = (side === "observed" ? model.observed : model.expected).filter((n) => n.column === c)
    return (
      <div key={c} data-column={c} data-column-label={col.label} className="flex min-w-0 flex-col gap-1.5">
        {nodes.length === 0 && <p className={cn("text-muted italic", TYPE.small)}>{side === "observed" ? COMPARE_NONE_USED : COMPARE_NONE_EXPECTED}</p>}
        {nodes.map(nodeButton)}
      </div>
    )
  })

  if (narrow) {
    // Below the threshold the layers run top to bottom, one row per band in CM-1's order, with the two sides aligned.
    return (
      <div ref={outer} className="w-full" data-testid="g1e-flow" data-layout="narrow" role="group" aria-label={label}>
        <div className="grid grid-cols-2 gap-3 pb-1">
          <p className={cn("font-medium text-primary", TYPE.small)}>{FLOW_HAPPENED}</p>
          <p className={cn("font-medium text-primary", TYPE.small)}>{FLOW_SHOULD}</p>
        </div>
        <div className="space-y-3">
          {COLUMNS.slice(1, LAST).map((col, i) => {
            const c = i + 1
            const observed = model.observed.filter((n) => n.column === c)
            const expected = model.expected.filter((n) => n.column === c)
            const quiet = observed.length === 0 && expected.length === 0
            const diverged = diverge === c
            // The domain and sub-domain rows say why they're empty: the map isn't built, or no domain holds the question.
            const unplaced = (c === 1 || c === 2) && !model.placed
            const note = unplaced ? COMPARE_NOT_PLACED : c === 1 && model.placed && quiet ? FLOW_NO_DOMAIN : COMPARE_BAND_EMPTY
            if (quiet) {
              return (
                <div key={c} data-testid="g1e-flow-row" data-column={c} data-column-label={col.label} data-quiet="true"
                  className={cn("flex flex-wrap items-baseline justify-between gap-x-3 border-t border-default pt-1 text-muted", TYPE.small)}>
                  <p className="font-medium">{col.label}</p>
                  <p data-testid={unplaced ? "g1e-compare-not-placed" : "g1e-compare-band-empty"}>{note}</p>
                </div>
              )
            }
            return (
              <div key={c} data-testid="g1e-flow-row" data-column={c} data-column-label={col.label} data-diverges={diverged || undefined}
                className="space-y-1.5 border-t border-default pt-2">
                <p className={cn("flex flex-wrap items-center gap-2 font-medium text-secondary", TYPE.small)}>
                  {col.label}
                  {diverged && <span className="font-medium text-danger-foreground" data-testid="g1e-flow-diverges">{FLOW_DIVERGES}</span>}
                </p>
                <div className="grid grid-cols-2 items-start gap-3">
                  <div className="flex min-w-0 flex-col gap-1.5">
                    {observed.length === 0 && <p className={cn("text-muted italic", TYPE.small)}>{COMPARE_NONE_USED}</p>}
                    {observed.map(nodeButton)}
                  </div>
                  <div className="flex min-w-0 flex-col gap-1.5">
                    {expected.length === 0 && <p className={cn("text-muted italic", TYPE.small)}>{COMPARE_NONE_EXPECTED}</p>}
                    {expected.map(nodeButton)}
                  </div>
                </div>
              </div>
            )
          })}
        </div>
      </div>
    )
  }

  return (
    <div ref={outer} className="relative w-full overflow-x-auto" data-testid="g1e-flow" data-layout="wide">
      <div ref={inner} className="relative" style={{ minWidth }}>
        <div className="grid items-start" style={{ gridTemplateColumns: template, columnGap: GAP, rowGap: 12 }} role="group" aria-label={label} data-testid="g1e-compare-graph">
          <span />
          {COLUMNS.map((col, c) => (
            <p key={c} className={cn("font-medium text-secondary", TYPE.small, !active[c] && c !== 0 && c !== LAST && "text-muted")}
              data-testid="g1e-flow-column" data-column={c} data-column-label={col.label}>
              {col.label}
              {diverge === c && <span className="block font-medium text-danger-foreground" data-testid="g1e-flow-diverges">{FLOW_DIVERGES}</span>}
              {c === 1 && !model.placed && <span className="mt-0.5 block font-normal text-muted" data-testid="g1e-compare-not-placed">{COMPARE_NOT_PLACED}</span>}
              {c === 1 && model.placed && !occupied(1) && <span className="mt-0.5 block font-normal text-muted">{FLOW_NO_DOMAIN}</span>}
              {!active[c] && c !== 0 && c !== LAST && <span className="sr-only" data-testid="g1e-compare-band-empty">{COMPARE_BAND_EMPTY}</span>}
            </p>
          ))}
          <p className={cn("font-medium text-primary", TYPE.small)}>{FLOW_HAPPENED}</p>
          {rowCells("observed")}
          <p className={cn("font-medium text-primary", TYPE.small)}>{FLOW_SHOULD}</p>
          {rowCells("expected")}
        </div>
        <svg aria-hidden="true" className="pointer-events-none absolute left-0 top-0" width={geo.width} height={geo.height}>
          <defs>
            <marker id="g1e-flow-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
              <path d="M0,0 L10,5 L0,10 z" fill="var(--color-accent)" />
            </marker>
          </defs>
          {observedEdges.map(([a, b]) => {
            const e = edge(a.key, b.key)
            if (e == null) return null
            return (
              <g key={`o-${a.key}-${b.key}`} data-edge="observed">
                <path d={e.d} fill="none" stroke="var(--color-accent)" strokeWidth={2} markerEnd="url(#g1e-flow-arrow)" />
                <text x={e.mid[0]} y={e.mid[1] - 4} textAnchor="middle" {...SVG_TEXT.kind} fill="var(--text-muted)">{`step ${b.step}`}</text>
              </g>
            )
          })}
          {expectedEdges.map(([a, b]) => {
            const e = edge(a.key, b.key)
            if (e == null) return null
            return <path key={`e-${a.key}-${b.key}`} data-edge="golden" d={e.d} fill="none" stroke="var(--info-foreground)" strokeWidth={2} strokeDasharray="2 4" strokeLinecap="round" />
          })}
        </svg>
      </div>
    </div>
  )
}
