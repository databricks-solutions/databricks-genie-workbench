/**
 * How it works: each step's miniature, the real screen element it describes, drawn with the app's own components
 * and copy functions where they exist, and faithful static versions where the real one needs live data. The copy comes
 * from the same constants the screens read, so the words match the screens. Every figure and name is synthetic.
 */
import type { ReactElement, ReactNode } from "react"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/genie-one-eval/v2/shell/visual"
import { Markdown } from "@/components/genie-one-eval/v2/Markdown"
import { RADIUS, SVG_TEXT, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { cn } from "@/lib/utils"
import {
  ACCEPTED_TEXT, LIVE_ASK_TEXT, LIVE_FIRST_ASK_TEXT, LIVE_TITLE, NEEDS_FACTS_HINT, RIGHT_TEXT, WRONG_TEXT,
  draftSummaryText, liveSourcesText, saveToText, targetChipText, verdictText,
} from "@/components/genie-one-eval/chat/chat-copy"
import type { MiniatureKey } from "./how-steps"

/** A chip, the app's own pill: a word, optionally strong. */
function Chip({ children, strong = false }: { children: ReactNode; strong?: boolean }) {
  return (
    <span className={cn(TYPE.small, RADIUS.round, "inline-flex items-center border border-default bg-surface px-2.5 py-0.5 text-primary",
      strong && "border-accent font-semibold")}>
      {children}
    </span>
  )
}

/** The caption under every miniature: what it is, so no one reads a synthetic figure as a real one. */
const SYNTHETIC = "A synthetic example, drawn from the screen's own words."

/* Write in Chat */

function ChatWrite() {
  return (
    <div className="space-y-3">
      <div className={cn("border border-default bg-surface px-3 py-2 text-primary", RADIUS.control, TYPE.body)}>Which stores opened in Q3?</div>
      <div className="flex flex-wrap items-center gap-2">
        <Button size="sm">{LIVE_ASK_TEXT}</Button>
        <Chip>{targetChipText("Q3 store checks", null)}</Chip>
      </div>
    </div>
  )
}

function ChatAnswer() {
  return (
    <Card className="space-y-2 p-4">
      <p className={cn(TYPE.label)}>{LIVE_TITLE}</p>
      <Markdown text="Four stores opened in Q3: Austin, Denver, Tampa and Reno." className="text-primary" />
      <p className={cn(TYPE.small, "text-secondary")}>{liveSourcesText(["Sales orders"])}</p>
      <p className={cn(TYPE.small, "text-muted")}>{LIVE_FIRST_ASK_TEXT}</p>
    </Card>
  )
}

function ChatGrade() {
  return (
    <div className="space-y-2">
      <div className="flex flex-wrap gap-2" role="group" aria-label="Your verdict on this answer">
        <Button size="sm" aria-pressed="true">{RIGHT_TEXT}</Button>
        <Button size="sm" variant="outline" aria-pressed="false">{WRONG_TEXT}</Button>
      </div>
      <p className={TYPE.small}>{verdictText("right", true)}</p>
      <p className={cn(TYPE.small, "text-secondary")}>{ACCEPTED_TEXT}</p>
      <p className={cn(TYPE.small, "text-muted")}>{NEEDS_FACTS_HINT}</p>
    </div>
  )
}

/* Where they meet */

function Benchmark() {
  return (
    <div className="space-y-3">
      <p className={TYPE.body}>{draftSummaryText(3, 2, 1)}</p>
      <div className="flex flex-wrap items-center gap-2">
        <Chip strong>{targetChipText("Q3 store checks", 1)}</Chip>
        <Button size="sm">{saveToText("Q3 store checks")}</Button>
      </div>
    </div>
  )
}

/* Benchmark a scope */

function Scope() {
  return (
    <Card className="space-y-2 p-4">
      <p className={TYPE.label}>Scope check</p>
      <div className="flex flex-wrap items-center gap-2"><Chip strong>Ready</Chip><span className={cn(TYPE.small, "text-secondary")}>12 assets in scope · 3 with a description</span></div>
    </Card>
  )
}

function Plan() {
  return (
    <Card className="space-y-2 p-4">
      <p className={TYPE.label}>Ground truth forecast</p>
      <div className="flex flex-wrap gap-2">
        <Chip>Certified · 12</Chip><Chip>Defined · 5</Chip><Chip>Inferred · 3</Chip>
      </div>
      <p className={cn(TYPE.small, "text-muted")}>Inferred: the calculation or source needs confirmation.</p>
    </Card>
  )
}

function Generate() {
  return (
    <Card className="space-y-2 p-4">
      <p className={cn(TYPE.body, "text-primary")}>Which stores opened in Q3?</p>
      <p className={cn(TYPE.small, "text-secondary")}>Golden route: Sales orders, then Stores</p>
      <div className="flex flex-wrap items-center gap-2"><Chip strong>Qualified</Chip><span className={cn(TYPE.small, "text-muted")}>Only the questions that qualify are kept to run.</span></div>
    </Card>
  )
}

function Review() {
  const sections = [["Ready to run", 10], ["Needs your approval", 3], ["Set aside", 2]] as const
  return (
    <div className="grid gap-2 sm:grid-cols-3">
      {sections.map(([name, count]) => (
        <Card key={name} className="space-y-1 p-3">
          <p className={cn(TYPE.small, "text-secondary")}>{name}</p>
          <p className={cn(TYPE.figure2, "text-primary")}>{count}</p>
        </Card>
      ))}
    </div>
  )
}

/* After the benchmark, shared by both paths */

function Run() {
  return (
    <Card className="space-y-2 p-4">
      <p className={TYPE.label}>Asked as</p>
      <div className="flex flex-wrap items-center gap-2"><Chip strong>Sales analysts</Chip><span className={cn(TYPE.small, "text-secondary")}>the asking group</span></div>
      <p className={cn(TYPE.small, "text-muted")}>One-time runs as the group · no secret kept by the app</p>
    </Card>
  )
}

function Grade() {
  return (
    <Card className="space-y-2 p-4">
      <p className={cn(TYPE.body, "text-primary")}>The answer matches the calculation.</p>
      <p className={cn(TYPE.small, "text-secondary")}>No separate facts check is needed. Expected sources are checked separately.</p>
    </Card>
  )
}

/** The path map, drawn in CM-1's order: what should have happened (a solid line through every layer) against what
 * happened (a dashed line that stops short), with the miss named in words. */
const PATH_LAYERS = ["Domain", "Page", "Genie Agent", "Table"] as const
function Results() {
  const x = (i: number) => 48 + i * 96
  const y = 58
  return (
    <Card className="p-3">
      <svg role="img" aria-label="What should have happened: domain, page, Genie Agent, table. What happened stopped at the page."
        viewBox="0 0 360 110" className="block h-auto w-full">
        <defs>
          <marker id="g1e-how-mini-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
            <path d="M0,0 L10,5 L0,10 z" fill="var(--text-muted)" />
          </marker>
        </defs>
        <line x1={x(0)} y1={y - 20} x2={x(3)} y2={y - 20} stroke="var(--text-muted)" strokeWidth={2} markerEnd="url(#g1e-how-mini-arrow)" />
        <text x={48} y={y - 30} {...SVG_TEXT.kind} fill="var(--text-secondary)">Should have happened</text>
        <line x1={x(0)} y1={y + 40} x2={x(1)} y2={y + 40} stroke="var(--color-accent)" strokeWidth={2} strokeDasharray="5 4" />
        <text x={48} y={y + 56} {...SVG_TEXT.kind} fill="var(--text-secondary)">Happened</text>
        {PATH_LAYERS.map((layer, i) => (
          <g key={layer}>
            <rect x={x(i) - 40} y={y - 4} width={80} height={22} rx={6} fill="var(--bg-surface)" stroke="var(--border-color-strong)" />
            <text x={x(i)} y={y + 11} textAnchor="middle" {...SVG_TEXT.kind} fill="var(--text-primary)">{layer}</text>
          </g>
        ))}
        <text x={x(2)} y={y + 40} textAnchor="middle" {...SVG_TEXT.kind} fill="var(--color-accent)">Missed here</text>
      </svg>
    </Card>
  )
}

function Fixes() {
  return (
    <Card className="space-y-2 p-4">
      <p className={cn(TYPE.body, "font-semibold text-primary")}>Table or view: comment</p>
      <dl className={cn(TYPE.small, "grid grid-cols-[auto_1fr] gap-x-3 gap-y-1 text-secondary")}>
        <dt className="text-muted">Verdict</dt><dd>Wrong</dd>
        <dt className="text-muted">Cause</dt><dd>Vague context on sales.orders</dd>
        <dt className="text-muted">Owner</dt><dd>The table's owner</dd>
      </dl>
      <div className="flex flex-wrap gap-2">
        <Button size="sm" variant="outline">Copy</Button>
        <Button size="sm" variant="outline">Download</Button>
        <Button size="sm">Mark applied</Button>
        <Button size="sm" variant="outline">Retest now</Button>
      </div>
    </Card>
  )
}

const RETEST_RULES = [
  { word: "Verified", rule: "The fix's questions recover clearly more than the control." },
  { word: "No effect", rule: "None of the fix's questions changed." },
  { word: "Worse", rule: "A must-never-break question breaks, the fix recovers clearly less than its control, or more of its questions got worse than better." },
  { word: "Not enough evidence", rule: "The readings can't decide it." },
] as const

function Retest() {
  return (
    <Card className="space-y-2 p-4">
      <p className={cn(TYPE.small, "text-secondary")}>Fix questions: 4 of 6 recovered · control: 1 of 6</p>
      <ul className="space-y-1.5">
        {RETEST_RULES.map(({ word, rule }) => (
          <li key={word} className="flex flex-wrap items-center gap-2">
            <Chip strong={word === "Verified"}>{word}</Chip>
            <span className={cn(TYPE.small, "text-muted")}>{rule}</span>
          </li>
        ))}
      </ul>
    </Card>
  )
}

const MINIATURES: Readonly<Record<MiniatureKey, () => ReactElement>> = {
  "chat-write": ChatWrite,
  "chat-answer": ChatAnswer,
  "chat-grade": ChatGrade,
  benchmark: Benchmark,
  scope: Scope,
  plan: Plan,
  generate: Generate,
  review: Review,
  run: Run,
  grade: Grade,
  results: Results,
  fixes: Fixes,
  retest: Retest,
}

/** The miniature for a step, with its caption. The key picks the drawing; the drawing uses the app's own words. */
export function Miniature({ kind }: { kind: MiniatureKey }) {
  const Drawing = MINIATURES[kind]
  return (
    <figure className="space-y-2" data-testid={`g1e-how-mini-${kind}`}>
      <Drawing />
      <figcaption className={cn(TYPE.small, "text-muted")}>{SYNTHETIC}</figcaption>
    </figure>
  )
}
