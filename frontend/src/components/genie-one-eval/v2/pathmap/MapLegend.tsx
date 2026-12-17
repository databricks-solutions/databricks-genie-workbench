/**
 * The map's legend (frame 09-pathmap; lane M's legible map): each encoding drawn as the map draws it, in the frame's
 * order. Line style and shape carry the meaning, not colour alone. `focused`: the map draws the nodes off the
 * question's path quiet, and the legend says so.
 */
import type { ReactNode } from "react"
import { cn } from "@/lib/utils"
import { TermText } from "../shell/Term"
import { SVG_TEXT, TYPE } from "../shell/visual-tokens"
import { LEGEND, LEGEND_LABEL } from "./pathmap-copy"

function Item({ swatch, children, k, width = 26 }: { swatch: ReactNode; children: ReactNode; k: string; width?: number }) {
  return (
    <li className="inline-flex items-center gap-1.5" data-legend={k}>
      <svg width={width} height="16" aria-hidden focusable="false">{swatch}</svg>
      <span>{children}</span>
    </li>
  )
}

export function MapLegend({ className, focused = false }: { className?: string; focused?: boolean }) {
  return (
    <ul className={cn("flex flex-wrap items-center gap-x-4 gap-y-2 text-secondary", TYPE.small, className)} aria-label={LEGEND_LABEL} data-testid="g1e-map-legend">
      <svg width="0" height="0" className="absolute" aria-hidden focusable="false">
        <defs>
          <pattern id="g1e-legend-hatch" width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
            <line x1="0" y1="0" x2="0" y2="6" stroke="var(--danger-foreground)" strokeWidth="2" />
          </pattern>
        </defs>
      </svg>
      <Item k="observed" swatch={<path d="M1,8 H22 M18,4 L24,8 L18,12" fill="none" stroke="var(--color-accent)" strokeWidth="2" />}>{LEGEND.observed}</Item>
      <Item k="golden" swatch={<line x1="0" y1="8" x2="26" y2="8" stroke="var(--info-foreground)" strokeWidth="2" strokeDasharray="1 3" strokeLinecap="round" />}>
        <TermText>{LEGEND.golden}</TermText>
      </Item>
      <Item k="expected" swatch={<rect x="1" y="2" width="24" height="12" rx="3" fill="none" stroke="var(--success-foreground)" strokeWidth="1.5" strokeDasharray="4 2" />}>{LEGEND.expected}</Item>
      <Item k="ghost" swatch={<rect x="1" y="2" width="24" height="12" rx="3" fill="none" stroke="var(--danger-foreground)" strokeWidth="1.5" strokeDasharray="3 2" />}>{LEGEND.ghost}</Item>
      <Item k="deprecated" swatch={<rect x="1" y="2" width="24" height="12" rx="3" fill="url(#g1e-legend-hatch)" stroke="var(--danger-foreground)" />}>{LEGEND.deprecated}</Item>
      <Item k="agent" swatch={<rect x="1" y="2" width="24" height="12" rx="6" fill="var(--bg-surface)" stroke="var(--border-color-strong)" />}>{LEGEND.agent}</Item>
      <Item k="step" width={36} swatch={<text x="1" y="12" {...SVG_TEXT.swatch} fill="var(--text-primary)">step 1</text>}>{LEGEND.step}</Item>
      <Item k="shade" swatch={<rect x="1" y="2" width="24" height="12" rx="3" fill="var(--color-accent)" fillOpacity="0.15" stroke="var(--border-color-strong)" />}>{LEGEND.shade}</Item>
      {focused && (
        <Item k="quiet" swatch={<rect x="1" y="2" width="24" height="12" rx="3" fill="var(--bg-surface)" stroke="var(--border-color-strong)" opacity="0.5" />}>{LEGEND.quiet}</Item>
      )}
    </ul>
  )
}
