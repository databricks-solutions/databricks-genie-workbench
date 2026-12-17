/**
 * The estate map as the same ladder of layers, top down. Each rung is a layer of MAP_BANDS;
 * a domain's sub-domains and assets sit together in its cluster, and an asset in no domain sits in the ungrouped cluster.
 * An asset a question of the run touched is shaded by how many touched it; one none touched is dashed and worded "Not
 * tested" (a coverage gap). A certified asset is badged, a deprecated one marked. Zoom scales the whole ladder; search
 * narrows it (the caller passes the searched graph). The data is the backend's graph; estateRungsOf only groups it.
 */
import { useMemo, useState } from "react"
import type { CSSProperties } from "react"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import type { OntologyGraph } from "@/types"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { LADDER_NOT_ON_ESTATE, LADDER_NO_DOMAIN, LADDER_ZOOM_IN, LADDER_ZOOM_OUT, LADDER_ZOOM_RESET, ESTATE_CERTIFIED, ESTATE_DEPRECATED, ESTATE_LAYER_TESTED, ESTATE_NOT_TESTED } from "./ladder-copy"
import type { EstateChip, EstateRung } from "./ladder-model"
import { ZOOM_STEPS, estateRungsOf } from "./ladder-model"
import { LadderTip } from "./LadderTip"
import { MAP_WORDS } from "./pathmap-copy"

const DEFAULT_ZOOM = 1

/** A chip's shade: an asset touched by more questions is shaded darker (four steps, as the Path map's whole-run shade). */
const SHADE = ["opacity-10", "opacity-20", "opacity-30", "opacity-40"] as const
function shadeOf(size: number, max: number): string {
  if (size <= 0 || max <= 0) return ""
  return SHADE[Math.min(SHADE.length - 1, Math.floor((size / max) * SHADE.length))]
}

function Chip({ chip, max, layerLabel }: { chip: EstateChip; max: number; layerLabel: string }) {
  const untested = !chip.tested && chip.kind !== "domain" && chip.kind !== "sub_domain"
  const words = [
    untested ? ESTATE_NOT_TESTED : chip.size === 1 ? "1 question" : `${chip.size} questions`,
    chip.certified ? ESTATE_CERTIFIED : null,
    chip.deprecated ? ESTATE_DEPRECATED : null,
  ].filter(Boolean).join(", ")
  // The node takes keyboard focus and its tooltip shows on focus as on hover, through LadderTip,
  // the one rule the run map's ladder follows too; the list item keeps the node's data for the readers that count it.
  return (
    <li role="listitem" data-node-id={chip.id} data-kind={chip.kind} data-size={chip.size} data-tested={untested ? "false" : "true"}
      data-certified={chip.certified ? "true" : undefined} data-deprecated={chip.deprecated ? "true" : undefined}
      data-expected={untested ? "true" : undefined} className="min-w-0">
      <LadderTip name={chip.label} words={words}>
        <div role="img" tabIndex={0} aria-label={`${layerLabel}: ${chip.label}. ${words}.`} data-testid="g1e-estate-node"
          className={cn("relative flex w-full min-w-0 items-center gap-1.5 overflow-hidden border px-2 py-1 text-left",
            untested ? "border-dashed border-[var(--border-color-strong)] bg-transparent" : "border-default bg-surface", TYPE.small, RADIUS.control)}>
          {!untested && <span aria-hidden="true" className={cn("pointer-events-none absolute inset-0 bg-[var(--color-accent)]", RADIUS.control, shadeOf(chip.size, max))} />}
          <span className="relative min-w-0">
            <span className="block truncate font-medium text-primary">
              {chip.label}{chip.deprecated ? " ⚠" : ""}{chip.certified ? " ✓" : ""}
            </span>
            <span className={cn("block", untested ? "text-muted italic" : "text-secondary")}>{words}</span>
          </span>
        </div>
      </LadderTip>
    </li>
  )
}

function Rung({ rung, max }: { rung: EstateRung; max: number }) {
  const empty = rung.clusters.length === 0
  return (
    <li data-testid="g1e-estate-rung" data-column={rung.band + 1} data-column-label={rung.label} data-quiet={empty ? "true" : undefined}
      className={cn("relative border-t border-default", empty ? "py-1.5" : "py-3")}>
      <div className={cn("flex flex-wrap items-baseline gap-x-3", TYPE.small)}>
        <p className={cn("font-medium", empty ? "text-muted" : "text-primary")}>{rung.label}</p>
        {empty
          ? <p className="text-muted">{LADDER_NOT_ON_ESTATE}</p>
          : rung.assets > 0 && <p className="text-muted" data-testid="g1e-estate-rung-tested">{ESTATE_LAYER_TESTED(rung.tested, rung.assets)}</p>}
      </div>
      {!empty && (
        <ul className="mt-2 flex flex-wrap items-start gap-3">
          {rung.clusters.map((cluster) => (
            <li key={cluster.key ?? "__none__"} data-testid="g1e-estate-cluster" data-cluster={cluster.key ?? "none"}
              className={cn("min-w-[12rem] max-w-full border border-default p-2", RADIUS.card, cluster.key == null && "border-dashed")}>
              <p className={cn("mb-1.5 font-medium text-secondary", TYPE.small)}>{cluster.name ?? LADDER_NO_DOMAIN}</p>
              <ul className="flex flex-wrap gap-1.5" aria-label={`${rung.label}${cluster.name ? `, ${cluster.name}` : ""}`}>
                {cluster.chips.map((chip) => <Chip key={chip.id} chip={chip} max={max} layerLabel={rung.label} />)}
              </ul>
            </li>
          ))}
        </ul>
      )}
    </li>
  )
}

export function EstateLadder({ graph, label }: { graph: OntologyGraph; label: string }) {
  const rungs = useMemo(() => estateRungsOf(graph), [graph])
  const max = useMemo(() => Math.max(1, ...graph.assets.nodes.map((n) => n.size ?? 0), ...graph.domains.nodes.map((n) => n.size ?? 0)), [graph])
  const [zoom, setZoom] = useState<number>(DEFAULT_ZOOM)
  const at = ZOOM_STEPS.indexOf(zoom as (typeof ZOOM_STEPS)[number])
  const zoomBy = (step: number) => setZoom(ZOOM_STEPS[Math.max(0, Math.min(ZOOM_STEPS.length - 1, (at < 0 ? 1 : at) + step))])
  const scaled = { zoom } as CSSProperties
  const capped = graph.domains.truncated || graph.assets.truncated
  return (
    <div className="w-full space-y-2" data-testid="g1e-estate-map" data-layout="ladder" data-zoom={zoom}>
      {capped && (
        <p role="status" className="text-secondary" data-testid="g1e-map-capped">
          {MAP_WORDS.capped(graph.domains.nodes.length, graph.assets.nodes.length, graph.assets.total)}
        </p>
      )}
      <div className="flex items-center justify-end gap-1.5">
        <Button variant="secondary" size="sm" aria-label={LADDER_ZOOM_OUT} disabled={at <= 0} onClick={() => zoomBy(-1)} data-testid="g1e-estate-zoom-out">−</Button>
        <Button variant="secondary" size="sm" aria-label={LADDER_ZOOM_RESET} onClick={() => setZoom(DEFAULT_ZOOM)} data-testid="g1e-estate-zoom-reset"
          className={cn(TYPE.small, "tabular-nums")}>{Math.round(zoom * 100)}%</Button>
        <Button variant="secondary" size="sm" aria-label={LADDER_ZOOM_IN} disabled={at >= ZOOM_STEPS.length - 1} onClick={() => zoomBy(1)} data-testid="g1e-estate-zoom-in">+</Button>
      </div>
      <div className="overflow-x-auto">
        <ol className="list-none" aria-label={label} style={scaled}>
          {rungs.map((rung) => <Rung key={rung.band} rung={rung} max={max} />)}
        </ol>
      </div>
    </div>
  )
}
