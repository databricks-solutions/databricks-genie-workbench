// Ported from frontend/src/ontology/components/EstateGraph.tsx at commit 49643e2a (ontology branch), ADR-026.
// Keep in sync: a read-only subset of the source's drawing. When the source changes, re-port it and
// update this header. Local changes: only read-only drawing is taken (no expand API, drafts, approve,
// drag or search); domains and sub-domains draw as regions over the tree layout; the run map's path
// overlay (observed path, golden route, expected and ghost nodes, step order, heat) is added (F-161).
/**
 * The read-only estate map: the ported model and tree layout, drawn as regions (a domain holding its
 * sub-domains, each holding its assets) with the run's path over them. Every node is focusable and shows its
 * hover snippet on focus as on hover; the minimap recentres the view on the point chosen; past 600 nodes the
 * layout culls to the viewport. Colour comes from the app's theme tokens, and line style, not colour alone,
 * carries each meaning.
 */
import { useEffect, useMemo, useRef, useState } from "react"
import type { FocusEvent, MouseEvent as ReactMouseEvent, RefObject } from "react"
import { buildEstateModel } from "./estateGraphModel"
import { GraphMinimap } from "./GraphMinimap"
import type { MiniRect } from "./GraphMinimap"
import { GraphTooltip, assembleTooltip } from "./GraphTooltip"
import { graphTokens } from "./graphTokens"
import { DEFAULT_LAYOUT, centerOnTransform, cullToViewport, layoutTree, viewportContentRect } from "./ontologyTreeLayout"
import type { LaidNode, LayoutConfig } from "./ontologyTreeLayout"
import type { OntologyGraph, OntologyGraphNode } from "./types"
import { useAppliedTheme } from "./useAppliedTheme"

export interface EstateMapWords {
  empty: string
  ungrouped: string
  notCited: string
  noDefinition: string
  unreadable: string
  overview: string
  /** A node's kind in words, for its tooltip. */
  kind: (kind: string) => string
  /** A node's fallback description: how many questions touched it. */
  facts: (touched: number) => string
  /** "15 questions", for a region's title. */
  questions: (n: number) => string
  /** The banner for a truncated map: its shown domain and asset counts. */
  capped: (domains: number, assets: number, total?: number | null) => string
}

export interface EstateMapProps {
  graph: OntologyGraph
  /** The map's accessible name. */
  label: string
  words: EstateMapWords
  /** A node as a person reads it; never its ID. */
  nameOf: (node: OntologyGraphNode) => string
  /** The observed path's nodes reached so far, in time order. */
  path?: readonly string[]
  /** The whole path's order, for step numbers; defaults to `path`. */
  order?: readonly string[]
  /** The nodes the newest step reached. */
  newest?: readonly string[]
  /** Expected sources the answer didn't cite. */
  expected?: readonly string[]
  /** Assets the caller can't read: unlabelled grey dots. */
  hidden?: ReadonlySet<string>
  /** The canvas height in px. */
  height?: number
  /** A small map with no minimap (the question panel's). */
  compact?: boolean
}

// Regions read better than a tidy tree's discs: wide sibling gaps fit a pill and its caption.
const LAYOUT: LayoutConfig = { ...DEFAULT_LAYOUT, childCap: 0, dx: 190, dy: 92 }
const PILL_H = 28
const PILL_MAX = 174
const SUB_PAD = 14
const DOMAIN_PAD = 14
const CAPTION = 18
const FALLBACK = { width: 960, height: 420 }

const TRAY = "__tray__"
// Culling only removes nodes once the view is zoomed in past the fit scale.
const ZOOM_STEP = 1.25
const MAX_ZOOM = 4

type Camera = { x: number; y: number; k: number }
/** The camera after one wheel step at (px, py), kept between the fit scale and MAX_ZOOM. */
function zoomAt(cur: Camera, factor: number, px: number, py: number, minK: number): Camera {
  const k = Math.min(MAX_ZOOM, Math.max(minK, cur.k * factor))
  const r = k / cur.k
  return { x: px - (px - cur.x) * r, y: py - (py - cur.y) * r, k }
}

interface Region {
  id: string
  label: string
  touched: number
  depth: number
  holdsRegions?: boolean
  x1: number
  y1: number
  x2: number
  y2: number
}

interface Drawn {
  id: string
  x: number
  y: number
  kind: string
  name: string
  node: OntologyGraphNode
  ghost: boolean
}

const pillWidth = (name: string) => Math.max(90, Math.min(PILL_MAX, name.length * 7.4 + 40))
const isContainer = (kind: string) => kind === "domain" || kind === "sub_domain" || kind === "subdomain"

function useSize(ref: RefObject<HTMLDivElement | null>, height: number) {
  const [size, setSize] = useState({ width: FALLBACK.width, height })
  useEffect(() => {
    const el = ref.current
    if (!el || typeof ResizeObserver === "undefined") return
    const ro = new ResizeObserver(([entry]) => {
      const width = Math.round(entry.contentRect.width)
      if (width > 0) setSize({ width, height })
    })
    ro.observe(el)
    return () => ro.disconnect()
  }, [ref, height])
  return size.height === height ? size : { width: size.width, height }
}

export function EstateMap({ graph, label, words, nameOf, path = [], order, newest = [], expected = [], hidden, height = FALLBACK.height, compact = false }: EstateMapProps) {
  const theme = useAppliedTheme()
  const tokens = graphTokens(theme)
  const box = useRef<HTMLDivElement>(null)
  const size = useSize(box, height)
  const canvas = useRef<SVGSVGElement>(null)
  const [camera, setCamera] = useState<Camera | null>(null)
  const [tip, setTip] = useState<{ id: string; x: number; y: number } | null>(null)

  const byId = useMemo(() => new Map([...graph.domains.nodes, ...graph.assets.nodes].map((n) => [n.id, n])), [graph])
  const scene = useMemo(() => {
    const model = buildEstateModel(graph)
    const expanded = new Set(model.nodes.map((n) => n.id))
    const layout = layoutTree(model, expanded, new Map(), LAYOUT)
    const laid = new Map(layout.nodes.map((n) => [n.id, n]))
    const drawn: Drawn[] = []
    const place = (id: string, x: number, y: number) => {
      const node = byId.get(id)
      if (node == null || isContainer(node.kind)) return
      drawn.push({ id, x, y, kind: node.kind, name: nameOf(node), node, ghost: node.kind === "ghost" })
    }
    for (const n of layout.nodes) if (n.type !== "org") place(n.id, n.x, n.y)
    for (const t of layout.trayItems) place(t.id, t.x, t.y)

    // A region spans its container's own row and every asset below it.
    const regions = new Map<string, Region>()
    const parentOf = (n: LaidNode) => (n.parentId ? laid.get(n.parentId) ?? null : null)
    const extend = (c: LaidNode, x1: number, x2: number, y2: number) => {
      const node = byId.get(c.id)
      const r = regions.get(c.id) ?? {
        id: c.id, label: node ? nameOf(node) : words.ungrouped, touched: node?.size ?? 0, depth: c.depth,
        x1: Infinity, y1: c.y - 26, x2: -Infinity, y2: -Infinity,
      }
      r.x1 = Math.min(r.x1, x1); r.x2 = Math.max(r.x2, x2); r.y2 = Math.max(r.y2, y2)
      regions.set(c.id, r)
    }
    for (const d of drawn) {
      const n = laid.get(d.id)
      if (n == null) continue
      const half = pillWidth(d.name) / 2
      let x1 = d.x - half, x2 = d.x + half
      let y2 = d.y + PILL_H / 2 + CAPTION
      let pad = SUB_PAD
      for (let c = parentOf(n); c && c.type !== "org"; c = parentOf(c)) {
        if (c.type === "domain" || c.type === "subdomain") {
          x1 -= pad; x2 += pad; y2 += pad
          extend(c, x1, x2, y2)
          pad = DOMAIN_PAD
        }
      }
    }
    // A container with no drawn asset still shows its own row.
    for (const n of layout.nodes) {
      if ((n.type === "domain" || n.type === "subdomain") && !regions.has(n.id)) {
        extend(n, n.x - 90, n.x + 90, n.y + PILL_H)
      }
    }
    const tray = layout.trayBounds
    const trayRegion: Region | null = tray && layout.trayItems.some((t) => byId.has(t.id))
      ? { id: TRAY, label: words.ungrouped, touched: 0, depth: 1, x1: tray.minX - 40, y1: tray.minY - 40, x2: tray.maxX + 40, y2: tray.maxY + 30 }
      : null
    // A region holding sub-regions is titled by its name alone; one holding assets also counts its questions.
    for (const r of regions.values()) {
      const parent = laid.get(r.id)?.parentId
      const up = parent ? regions.get(parent) : undefined
      if (up) up.holdsRegions = true
    }
    const all = [...regions.values(), ...(trayRegion ? [trayRegion] : [])].sort((a, b) => a.depth - b.depth)
    let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity
    for (const r of all) { minX = Math.min(minX, r.x1); minY = Math.min(minY, r.y1); maxX = Math.max(maxX, r.x2); maxY = Math.max(maxY, r.y2) }
    for (const d of drawn) { minX = Math.min(minX, d.x - 90); maxX = Math.max(maxX, d.x + 90); minY = Math.min(minY, d.y - 30); maxY = Math.max(maxY, d.y + 40) }
    return { laid, drawn, regions: all, bounds: { minX, minY, maxX, maxY } }
  }, [graph, byId, nameOf, words.ungrouped])

  const fit = useMemo(() => {
    const b = scene.bounds
    if (!Number.isFinite(b.minX)) return { x: 0, y: 0, k: 1 }
    const w = b.maxX - b.minX + 32, h = b.maxY - b.minY + 32
    const k = Math.min(1, size.width / w, size.height / h)
    return { x: (size.width - (b.maxX - b.minX) * k) / 2 - b.minX * k, y: (size.height - (b.maxY - b.minY) * k) / 2 - b.minY * k, k }
  }, [scene.bounds, size.width, size.height])
  const view = camera ?? fit
  const drawable = scene.drawn.length > 0
  useEffect(() => {
    const el = canvas.current
    if (!el || !drawable) return
    const onWheel = (e: WheelEvent) => {
      e.preventDefault()
      const rect = el.getBoundingClientRect()
      const factor = e.deltaY < 0 ? ZOOM_STEP : 1 / ZOOM_STEP
      setCamera((prev) => zoomAt(prev ?? fit, factor, e.clientX - rect.left, e.clientY - rect.top, fit.k))
    }
    el.addEventListener("wheel", onWheel, { passive: false })
    return () => el.removeEventListener("wheel", onWheel)
  }, [drawable, fit])

  const keep = useMemo(() => new Set([...path, ...expected]), [path, expected])
  const viewport = viewportContentRect(view, size)
  const laidDrawn = useMemo(() => {
    // Tray items aren't tree nodes: they cull by their own point.
    const laid = scene.drawn.map((d) => scene.laid.get(d.id) ?? ({ id: d.id, x: d.x, y: d.y, radius: 14 } as LaidNode))
    const kept = new Set(cullToViewport(laid, [], [], viewport, { keep }).nodes.map((n) => n.id))
    return scene.drawn.filter((d) => kept.has(d.id))
  }, [scene, viewport, keep])

  if (scene.drawn.length === 0) {
    return (
      <div className="flex items-center justify-center rounded-lg border border-dashed border-default p-8 text-secondary" data-testid="g1e-map-empty">
        {words.empty}
      </div>
    )
  }

  const pos = new Map(scene.drawn.map((d) => [d.id, d]))
  // A reached node keeps its place in the whole path, so step order doesn't renumber as the replay moves.
  const reachedSet = new Set(path)
  const step = new Map((order ?? path).map((id, i) => [id, i + 1] as const).filter(([id]) => reachedSet.has(id)))
  const newestSet = new Set(newest)
  const expectedSet = new Set(expected.filter((id) => !step.has(id)))
  const maxTouched = Math.max(1, ...scene.drawn.map((d) => d.node.size ?? 0), ...scene.regions.map((r) => r.touched))
  const shade = (n: number) => 0.04 + 0.22 * Math.min(1, n / maxTouched)

  const pathEdges = path.slice(1).map((id, i) => [path[i], id] as const).filter(([a, b]) => pos.has(a) && pos.has(b))
  const anchor = [...path].reverse().find((id) => { const k = byId.get(id)?.kind; return k === "genie_agent" || k === "agent" }) ?? path[0]
  const goldenEdges = anchor != null && pos.has(anchor) ? [...expectedSet].filter((id) => pos.has(id)).map((id) => [anchor, id] as const) : []

  const show = (id: string, x: number, y: number) => setTip({ id, x, y })
  const onFocus = (id: string) => (e: FocusEvent<SVGGElement>) => {
    const r = e.currentTarget.getBoundingClientRect?.()
    show(id, r ? r.left + r.width / 2 : 0, r ? r.bottom : 0)
  }
  const onHover = (id: string) => (e: ReactMouseEvent<SVGGElement>) => show(id, e.clientX, e.clientY)
  const hideTip = () => setTip(null)
  const tipNode = tip ? byId.get(tip.id) ?? null : null
  const tipData = tipNode && !hidden?.has(tipNode.id) ? assembleTooltip({
    typeLabel: words.kind(tipNode.kind),
    name: nameOf(tipNode),
    description: tipNode.description,
    meta: null,
    fallbackDescription: words.facts(tipNode.size ?? 0),
  }) : null

  const miniPoints = scene.drawn.map((d) => ({ id: d.id, x: d.x, y: d.y, color: tokens.typeFill.table }))
  const miniRects: MiniRect[] = scene.regions.map((r) => ({ x1: r.x1, y1: r.y1, x2: r.x2, y2: r.y2, color: tokens.domainTint[0] }))
  const hatchId = compact ? "g1e-hatch-mini" : "g1e-hatch"
  const arrowId = compact ? "g1e-arrow-mini" : "g1e-arrow"

  return (
    <div ref={box} className="relative w-full" data-testid="g1e-estate-map">
      {(graph.domains.truncated || graph.assets.truncated) && (
        <p role="status" className="mb-2 text-secondary" data-testid="g1e-map-capped">{words.capped(graph.domains.nodes.length, graph.assets.nodes.length, graph.assets.total)}</p>
      )}
      <svg ref={canvas} role="group" aria-label={label} width="100%" height={size.height}
        className="block rounded-lg border border-default bg-[var(--bg-elevated)]">
        <defs>
          <pattern id={hatchId} width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
            <line x1="0" y1="0" x2="0" y2="6" stroke="var(--danger-foreground)" strokeWidth="2" />
          </pattern>
          <marker id={arrowId} markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto">
            <path d="M0,0 L8,4 L0,8 z" fill="var(--text-secondary)" />
          </marker>
        </defs>
        <g transform={`translate(${view.x},${view.y}) scale(${view.k})`} data-camera={`${view.x},${view.y},${view.k}`} data-size={JSON.stringify(size)}>
          {scene.regions.map((r) => (
            <g key={r.id} data-region={r.id}>
              <rect x={r.x1} y={r.y1} width={r.x2 - r.x1} height={r.y2 - r.y1} rx={r.depth <= 1 ? 10 : 8}
                fill={r.depth <= 1 ? "var(--bg-surface)" : "var(--color-accent)"} fillOpacity={r.depth <= 1 ? 1 : shade(r.touched)}
                stroke="var(--border-color-strong)" />
              <text x={r.x1 + 12} y={r.y1 + 18} fontSize={r.depth <= 1 ? 14 : 13} fontWeight={r.depth <= 1 ? 600 : 400} fill="var(--text-primary)">
                {r.id === TRAY || r.holdsRegions ? r.label : `${r.label} · ${words.questions(r.touched)}`}
              </text>
            </g>
          ))}
          {pathEdges.map(([a, b]) => {
            const s = pos.get(a)!, t = pos.get(b)!
            return <line key={`p-${a}-${b}`} data-edge="observed" x1={s.x} y1={s.y + PILL_H / 2} x2={t.x} y2={t.y - PILL_H / 2 - 2}
              stroke="var(--text-secondary)" strokeWidth={1.8} markerEnd={`url(#${arrowId})`} />
          })}
          {goldenEdges.map(([a, b]) => {
            const s = pos.get(a)!, t = pos.get(b)!
            const mid = Math.max(s.y, t.y) + PILL_H
            return <path key={`g-${a}-${b}`} data-edge="golden" d={`M${s.x} ${s.y + PILL_H / 2} L${s.x} ${mid} L${t.x} ${mid} L${t.x} ${t.y + PILL_H / 2}`}
              fill="none" stroke="var(--info-foreground)" strokeWidth={2} strokeDasharray="2 4" strokeLinecap="round" />
          })}
          {laidDrawn.map((d) => {
            const isHidden = hidden?.has(d.id) === true
            const deprecated = d.node.meta?.deprecated === "true"
            const certified = d.node.meta?.certified === "true"
            const route = d.kind === "genie_agent" || d.kind === "agent"
            const n = step.get(d.id)
            const isExpected = expectedSet.has(d.id)
            const common = {
              "data-node-id": d.id,
              tabIndex: 0,
              transform: `translate(${d.x},${d.y})`,
              onFocus: onFocus(d.id),
              onBlur: hideTip,
              onMouseOver: onHover(d.id),
              onMouseLeave: hideTip,
              className: "outline-none focus-visible:[&>*:first-child]:stroke-[var(--color-accent)]",
            }
            if (isHidden) {
              return <g key={d.id} {...common} data-hidden="true" role="img" aria-label={words.unreadable}><circle r={6} fill="var(--text-muted)" /></g>
            }
            if (d.ghost) {
              return (
                <g key={d.id} {...common} data-ghost="true" role="img" aria-label={`${d.name}, ${words.noDefinition}`}>
                  <circle r={20} fill="none" stroke="var(--text-muted)" strokeWidth={1.5} strokeDasharray="4 3" />
                  <circle r={4} fill="none" stroke="var(--text-muted)" />
                  <text y={38} textAnchor="middle" fontSize={12} fill="var(--text-secondary)">{d.name}</text>
                  <text y={54} textAnchor="middle" fontSize={12} fill="var(--text-secondary)">{words.noDefinition}</text>
                </g>
              )
            }
            const w = pillWidth(d.name)
            const text = `${d.name}${deprecated ? " ⚠" : ""}${certified ? " ✓" : ""}`
            const stroke = deprecated ? "var(--danger-foreground)" : isExpected ? "var(--success-foreground)" : n != null ? "var(--text-primary)" : "var(--border-color-strong)"
            return (
              <g key={d.id} {...common} role="img" aria-label={[d.name, words.kind(d.kind), isExpected ? words.notCited : null, n != null ? `${n}` : null].filter(Boolean).join(", ")}
                data-path={n != null || undefined} data-step={n} data-newest={newestSet.has(d.id) || undefined}
                data-expected={isExpected || undefined} data-deprecated={deprecated || undefined} data-certified={certified || undefined}
                data-route={route || undefined} data-shade={d.node.size ?? 0}>
                <rect x={-w / 2} y={-PILL_H / 2} width={w} height={PILL_H} rx={route ? 14 : 6}
                  fill={isExpected ? "none" : "var(--bg-surface)"} stroke={stroke}
                  strokeWidth={n != null || deprecated ? 2 : 1.2} strokeDasharray={isExpected ? "5 4" : undefined} />
                {!isExpected && <rect x={-w / 2} y={-PILL_H / 2} width={w} height={PILL_H} rx={route ? 14 : 6} fill="var(--color-accent)" fillOpacity={shade(d.node.size ?? 0)} pointerEvents="none" />}
                {deprecated && <rect data-hatch x={-w / 2} y={-PILL_H / 2} width={10} height={PILL_H} rx={3} fill={`url(#${hatchId})`} />}
                {newestSet.has(d.id) && <rect x={-w / 2 - 4} y={-PILL_H / 2 - 4} width={w + 8} height={PILL_H + 8} rx={route ? 18 : 9} fill="none" stroke="var(--color-accent)" strokeWidth={2.5} />}
                <text x={-w / 2 + (deprecated ? 16 : 12)} y={5} fontSize={13} fontWeight={n != null ? 600 : 400} fill="var(--text-primary)">{text}</text>
                {n != null && (
                  <g transform={`translate(${w / 2 - 12},0)`} aria-hidden>
                    <circle r={8} fill="var(--bg-surface)" stroke="var(--text-primary)" />
                    <text y={4} textAnchor="middle" fontSize={10} fill="var(--text-primary)">{n}</text>
                  </g>
                )}
                {isExpected && <text x={-w / 2} y={PILL_H / 2 + 14} fontSize={12} fill="var(--text-secondary)">{words.notCited}</text>}
              </g>
            )
          })}
        </g>
      </svg>
      {!compact && (
        <div className="absolute bottom-2 right-2" data-testid="g1e-map-minimap"
          data-geom={JSON.stringify({ points: miniPoints, rects: miniRects, viewport })} aria-label={words.overview} role="group">
          <GraphMinimap points={miniPoints} rects={miniRects} viewport={viewport}
            onNavigate={(x, y) => setCamera(centerOnTransform({ x, y }, size, view.k))} />
        </div>
      )}
      <GraphTooltip data={tipData} x={tip?.x ?? 0} y={tip?.y ?? 0} tokens={tokens} />
    </div>
  )
}
