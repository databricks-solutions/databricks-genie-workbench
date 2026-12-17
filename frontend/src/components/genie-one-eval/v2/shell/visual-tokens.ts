/**
 * The Visual rules' type scale, radii and tab style, shared
 * by the v2 components in `visual.tsx` and the screens. Kept apart from the
 * components so fast refresh keeps working.
 */
import { cn } from "@/lib/utils"

// Chat controls use the same size as the transcript, but only prose takes its line height.
const CHAT_BASE = "text-base"

/**
 * The type scale (Visual rules: Type, Numbers, Tables). Body text is set once,
 * on the shell; a screen names the step it means.
 */
export const TYPE = {
  body: "text-[14px] leading-normal",
  chat: `${CHAT_BASE} leading-[1.7]`,
  chatBase: CHAT_BASE,
  chatReceipt: "text-[.9375rem]",
  chatDetail: "text-sm",
  chatCaption: "text-xs",
  small: "text-[12.5px]",
  code: "font-mono text-[12.5px]",
  label: "text-[12px] font-semibold uppercase tracking-[0.04em] text-muted",
  h2: "font-display text-[17px] font-bold text-primary",
  h3: "font-display text-[15px] font-bold text-primary",
  h4: "font-display text-[13px] font-bold text-secondary",
  table: "text-[13px]",
  tableHead: "text-[12px] text-muted",
  figure: "font-display text-[40px] font-bold leading-none tracking-[-0.02em] tabular-nums",
  figure2: "font-display text-[26px] font-bold leading-none tabular-nums",
  chart: "text-[12px]",
} as const

/**
 * SVG text on the path map (mock path-map-legible): set in user units against a map laid out to its width,
 * so at Fit a node's name is 13 px, its kind line 12.5 px, and nothing drops below 12.
 */
export const SVG_TEXT = {
  name: { fontSize: 13, fontWeight: 600 },
  kind: { fontSize: 12.5 },
  title: { fontSize: 13, fontWeight: 600 },
  swatch: { fontSize: 12 },
} as const

/** The app's radius tokens: controls and banners medium, cards and tables large, pills and chips round. */
export const RADIUS = { control: "rounded-md", card: "rounded-lg", round: "rounded-full" } as const

/** A tab in a tab row on a 1 px rule: padded 10 by 12, muted; the current one primary, weight 600, a 2 px accent bar. */
export function tabClass(selected: boolean): string {
  return cn(
    "-mb-px border-b-2 px-3 py-2.5 disabled:border-transparent disabled:text-muted",
    selected ? "border-accent font-semibold text-primary" : "border-transparent text-muted hover:text-secondary",
  )
}
