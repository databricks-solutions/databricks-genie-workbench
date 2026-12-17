/**
 * The shared v2 visual components (the UX spec's Visual
 * rules). Screens take type size, font and radius from these, never their own.
 */
import { forwardRef } from "react"
import type { ButtonHTMLAttributes, HTMLAttributes, ReactNode } from "react"
import { Card as BaseCard } from "@/components/ui/card"
import { Table } from "@/components/ui/table"
import { RUN_STATUS_DISPLAY } from "@/lib/genie-one-eval-v2"
import type { Tone } from "@/lib/genie-one-eval-v2"
import { cn } from "@/lib/utils"
import type { EvalRunStatus } from "@/types"
import { RADIUS, TYPE } from "./visual-tokens"

export type { Tone }

const TONE: Readonly<Record<Tone, string>> = {
  right: "bg-success/10 text-success-foreground dark:bg-success/20",
  wrong: "bg-danger/10 text-danger-foreground dark:bg-danger/20",
  warning: "bg-warning/10 text-warning-foreground dark:bg-warning/20",
  info: "bg-info/10 text-info-foreground dark:bg-info/20",
  neutral: "border-default bg-elevated text-secondary",
  accent: "bg-accent/10 text-accent dark:bg-accent/20",
}

type SpanProps = Omit<HTMLAttributes<HTMLSpanElement>, "children">

/** Every status as a pill: icon, word and a tinted tone, 12 at weight 550, fully rounded, padded 2 by 8. */
export function StatusPill({ tone, icon, word, className, ...rest }: { tone: Tone; icon: string; word: ReactNode } & SpanProps) {
  return (
    <span
      data-tone={tone}
      {...rest}
      className={cn("inline-flex items-center gap-[5px] whitespace-nowrap rounded-full border border-transparent px-2 py-0.5 align-middle text-[12px] font-[550] leading-normal", TONE[tone], className)}
    >
      <span aria-hidden>{icon}</span> {word}
    </span>
  )
}

/** A run's status as a pill; `word` replaces the status word ("Finished in 17 min"), `baseline` makes it the accent ★. */
export function RunStatusPill({ status, word, baseline = false, ...rest }: { status: EvalRunStatus; word?: string; baseline?: boolean } & SpanProps) {
  const d = baseline ? { tone: "accent" as const, icon: "★", word: "Baseline" } : RUN_STATUS_DISPLAY[status]
  return <StatusPill {...rest} tone={d.tone} icon={d.icon} word={baseline ? d.word : word ?? d.word} data-status={status} />
}

/**
 * The page head: the H1 in the display font at 22, a status beside it, a
 * one-line subtitle in 13 muted text under it, and the screen's actions on the
 * same row, right-aligned; 12 below.
 */
export function PageHead({ title, status, subtitle, actions, titleTestId, subtitleTestId, headingLevel = 1 }: {
  title: ReactNode
  status?: ReactNode
  subtitle?: ReactNode
  actions?: ReactNode
  titleTestId?: string
  subtitleTestId?: string
  /** One h1 per screen (walk): a screen hosted inside another screen's page head is a level-2 heading. */
  headingLevel?: 1 | 2
}) {
  const Heading = headingLevel === 1 ? "h1" : "h2"
  return (
    <div className="mb-3" data-testid="g1e-page-head">
      <div className="flex flex-wrap items-start justify-between gap-3" data-testid="g1e-page-head-row">
        <Heading className="flex flex-wrap items-center gap-2 font-display text-[22px] font-bold leading-tight text-primary" data-testid={titleTestId}>
          {title}
          {status != null && <> {status}</>}
        </Heading>
        {actions != null && <div className="flex flex-wrap items-start gap-2" data-testid="g1e-page-head-actions">{actions}</div>}
      </div>
      {subtitle != null && <p className="mt-1 text-[13px] text-muted" data-testid={subtitleTestId}>{subtitle}</p>}
    </div>
  )
}

/** A card: the surface, a 1 px border, the large radius, 16 padding and the small shadow. */
export const Card = forwardRef<HTMLDivElement, HTMLAttributes<HTMLDivElement>>(function Card({ className, ...rest }, ref) {
  return <BaseCard ref={ref} {...rest} className={cn(RADIUS.card, "p-4", className)} />
})

const CARD_GRID = "grid gap-4 [grid-template-columns:repeat(auto-fill,minmax(min(340px,100%),1fr))]"

/** Cards filling columns at least 340 wide, 16 apart; a list of cards is a `ul`. */
export function CardGrid({ list = false, className, ...rest }: { list?: boolean } & HTMLAttributes<HTMLElement>) {
  return list ? <ul {...rest} className={cn(CARD_GRID, className)} /> : <div {...rest} className={cn(CARD_GRID, className)} />
}

/** A two-column layout, 16 apart, one column below 860. */
export function Columns({ className, ...rest }: HTMLAttributes<HTMLDivElement>) {
  // Walk 3: each card sizes to its content, never stretched to its neighbour's height.
  return <div {...rest} className={cn("grid items-start gap-4 min-[860px]:grid-cols-2", className)} />
}

/** A count chip: 28 high, round, 12.5 with a tabular count; the chosen one accent-tinted with an accent border. */
export function CountChip({ selected, label, count, className, ...rest }: {
  selected: boolean
  label: ReactNode
  count?: ReactNode
} & Omit<ButtonHTMLAttributes<HTMLButtonElement>, "children">) {
  return (
    <button
      type="button"
      aria-pressed={selected}
      {...rest}
      className={cn(
        "inline-flex h-7 items-center gap-1.5 whitespace-nowrap border px-3 font-medium",
        TYPE.small,
        RADIUS.round,
        selected ? "border-accent bg-accent/10 text-accent dark:bg-accent/20" : "border-default bg-surface text-secondary hover:text-primary",
        className,
      )}
    >
      {label}
      {count != null && <>{" "}<span className="tabular-nums">{count}</span></>}
    </button>
  )
}

/** A table: 13 text, cells padded 9 by 12, a 12 muted header row on the sunken background, in a bordered frame with the large radius. */
export const DataTable = forwardRef<HTMLTableElement, HTMLAttributes<HTMLTableElement>>(function DataTable({ className, ...rest }, ref) {
  return (
    // Lane Q27k (dev at 1440 px): the frame never grows past its column, so a wide table scrolls inside it (the Table's
    // own overflow-auto) and the page never scrolls sideways.
    <div className={cn("min-w-0 max-w-full overflow-hidden border border-default", RADIUS.card)} data-testid="g1e-table-frame">
      <Table
        ref={ref}
        {...rest}
        className={cn(
          TYPE.table,
          "[&_thead]:bg-sunken [&_th]:h-auto [&_th]:px-3 [&_th]:py-[9px] [&_th]:text-[12px] [&_th]:font-medium [&_th]:text-muted [&_td]:px-3 [&_td]:py-[9px]",
          className,
        )}
      />
    </div>
  )
})

