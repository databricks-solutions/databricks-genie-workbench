/**
 * How it works (v2): two paths that both produce benchmark questions, meeting at the benchmark. A toggle (Both,
 * Write in Chat, Benchmark a scope) focuses one path; the shared steps after the benchmark stay in view with either. Each
 * step, when selected, shows the real screen element it describes (miniatures.tsx); a traveller moves along the diagram to
 * the step's station. Stepping works by button, by the arrow keys, Home and End, and the reader hears each headline as it
 * changes. Colour comes only from the shared tokens; every station and path has a word, and the path not in focus is
 * drawn dimmed, never by colour alone.
 */
import { useState, type KeyboardEvent } from "react"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/genie-one-eval/v2/shell/visual"
import { RADIUS, SVG_TEXT, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { cn } from "@/lib/utils"
import { DIAGRAM, HOW_STEPS, HUB, STATIONS, STATION_LABEL, type HowStep, type Track } from "./how-steps"
import { Miniature } from "./miniatures"

export const HOW_TITLE = "How Genie One Eval works"
export const HOW_INTRO = "Two paths both produce benchmark questions, and they meet at the benchmark. Write in Chat is the one you do yourself; Benchmark a scope is the one the app runs for you. The steps after the benchmark run once, for both."

/** Which paths the page shows: both together, or one, with the other dimmed. */
export type Focus = "both" | "chat" | "benchmarks"
const FOCUS_LABEL: Readonly<Record<Focus, string>> = { both: "Both", chat: "Write in Chat", benchmarks: "Benchmark a scope" }
const FOCUS_ORDER: readonly Focus[] = ["both", "chat", "benchmarks"]
const TRACK_NAME: Readonly<Record<Track, string>> = {
  chat: "Write in Chat",
  benchmarks: "Benchmark a scope",
  meet: "Where they meet",
  shared: "After the benchmark, for both",
}
const TRACK_ORDER: readonly Track[] = ["chat", "benchmarks", "meet", "shared"]

/** The diagram's lines: each path's own line, the two links into the benchmark, and the shared line after it. */
const CHAT_LINE = "M40,60 L220,60"
const BENCH_LINE = "M40,240 L310,240"
const CHAT_TO_HUB = `M220,60 L${HUB.x},${HUB.y}`
const BENCH_TO_HUB = `M310,240 L${HUB.x},${HUB.y}`
const SHARED_LINE = `M${HUB.x},${HUB.y} L780,${HUB.y}`

/** The step's word: above its station on the top path, below it everywhere else. */
function stationLabelAt(s: HowStep): { x: number; y: number; anchor: "middle" } {
  const at = STATIONS[s.id]
  return { x: at.x, y: s.track === "chat" ? at.y - 22 : at.y + 30, anchor: "middle" }
}

/** Whether a step is in view for a focus: the shared steps and the meeting point are always in view. */
function inFocus(s: HowStep, focus: Focus): boolean {
  if (focus === "both") return true
  return s.track === focus || s.track === "meet" || s.track === "shared"
}

function Diagram({ focus, active }: { focus: Focus; active: HowStep }) {
  const chatDim = focus === "benchmarks" ? 0.35 : 1
  const benchDim = focus === "chat" ? 0.35 : 1
  const at = STATIONS[active.id]
  const stations = HOW_STEPS.filter((s) => s.id !== "benchmark")
  return (
    <svg role="img" viewBox={`0 0 ${DIAGRAM.width} ${DIAGRAM.height}`} className="block h-auto w-full min-w-[640px]"
      aria-label={`Two paths meet at the benchmark: Write in Chat above, Benchmark a scope below, then the shared steps. Showing ${active.name}.`}
      data-testid="g1e-how-diagram">
      <g opacity={chatDim} className="transition-opacity duration-300 motion-reduce:transition-none" data-track="chat">
        <path d={CHAT_LINE} stroke="var(--border-color-strong)" strokeWidth={2} fill="none" />
        <path d={CHAT_TO_HUB} stroke="var(--border-color-strong)" strokeWidth={2} fill="none" strokeDasharray="4 4" />
      </g>
      <g opacity={benchDim} className="transition-opacity duration-300 motion-reduce:transition-none" data-track="benchmarks">
        <path d={BENCH_LINE} stroke="var(--border-color-strong)" strokeWidth={2} fill="none" />
        <path d={BENCH_TO_HUB} stroke="var(--border-color-strong)" strokeWidth={2} fill="none" strokeDasharray="4 4" />
      </g>
      <g data-track="shared">
        <path d={SHARED_LINE} stroke="var(--border-color-strong)" strokeWidth={2} fill="none" />
      </g>
      {stations.map((s) => {
        const { x, y } = STATIONS[s.id]
        const isActive = s.id === active.id
        const { x: lx, y: ly, anchor } = stationLabelAt(s)
        const dim = s.track === "chat" ? chatDim : s.track === "benchmarks" ? benchDim : 1
        return (
          <g key={s.id} data-station={s.id} data-active={isActive ? "true" : undefined} opacity={dim}>
            <circle cx={x} cy={y} r={12} fill="var(--bg-surface)"
              stroke={isActive ? "var(--color-accent)" : "var(--border-color-strong)"} strokeWidth={isActive ? 3 : 1.5}
              className="transition-[stroke,stroke-width] duration-300 motion-reduce:transition-none" />
            <text x={lx} y={ly} textAnchor={anchor} {...SVG_TEXT.kind}
              fill={isActive ? "var(--text-primary)" : "var(--text-secondary)"} fontWeight={isActive ? 600 : 400}>
              {STATION_LABEL[s.id]}
            </text>
          </g>
        )
      })}
      <g data-testid="g1e-how-hub">
        <circle cx={HUB.x} cy={HUB.y} r={22} fill="var(--bg-elevated)" stroke="var(--color-accent)" strokeWidth={2.5} />
        <text x={HUB.x + 30} y={HUB.y - 18} {...SVG_TEXT.kind} fill="var(--text-primary)" fontWeight={600}>{STATION_LABEL.benchmark}</text>
      </g>
      {/* The traveller: it moves to the active step's station, along the straight line between stations. */}
      <g data-testid="g1e-how-traveller"
        className="transition-transform duration-700 ease-out motion-reduce:transition-none"
        style={{ transform: `translate(${at.x}px, ${at.y}px)` }}>
        <circle r={6} fill="var(--color-accent)" />
      </g>
    </svg>
  )
}

export function HowItWorks() {
  const [focus, setFocus] = useState<Focus>("both")
  const [picked, setPicked] = useState<string>(HOW_STEPS[0].id)
  const visible = HOW_STEPS.filter((s) => inFocus(s, focus))
  // The step shown: the one picked when it's in view, else the first in view (a focus that hides the pick moves on).
  const active = visible.find((s) => s.id === picked) ?? visible[0]
  const at = visible.indexOf(active)
  const last = visible.length - 1
  const go = (i: number) => setPicked(visible[Math.max(0, Math.min(last, i))].id)

  // The arrow keys step the tab from anywhere in it; Home and End go to the first and last step in view.
  const onKey = (e: KeyboardEvent<HTMLElement>) => {
    const to = { ArrowRight: at + 1, ArrowDown: at + 1, ArrowLeft: at - 1, ArrowUp: at - 1, Home: 0, End: last }[e.key]
    if (to === undefined) return
    e.preventDefault()
    go(to)
  }

  return (
    <section aria-labelledby="g1e-how-title" onKeyDown={onKey} className="space-y-4" data-testid="g1e-how-it-works">
      <Card className="space-y-4 p-5">
        <header className="space-y-1">
          <h2 id="g1e-how-title" className={TYPE.h2}>{HOW_TITLE}</h2>
          <p className={cn(TYPE.small, "text-secondary")}>{HOW_INTRO}</p>
        </header>

        <div role="group" aria-label="Which path to show" className="flex flex-wrap gap-2">
          {FOCUS_ORDER.map((f) => (
            <Button key={f} size="sm" variant={focus === f ? "default" : "outline"} aria-pressed={focus === f}
              onClick={() => setFocus(f)} data-testid={`g1e-how-focus-${f}`}>
              {FOCUS_LABEL[f]}
            </Button>
          ))}
        </div>

        <div className={cn("overflow-x-auto border border-default bg-[var(--bg-elevated)] p-2", RADIUS.card)}>
          <Diagram focus={focus} active={active} />
        </div>

        <nav aria-label="Steps" className="space-y-2">
          {TRACK_ORDER.filter((t) => visible.some((s) => s.track === t)).map((track) => (
            <ol key={track} aria-label={`${TRACK_NAME[track]} steps`} className="flex flex-wrap gap-2">
              {visible.filter((s) => s.track === track).map((s) => (
                <li key={s.id}>
                  <button type="button" aria-current={s.id === active.id ? "step" : undefined}
                    aria-label={`${TRACK_NAME[track]}, step ${s.n} of ${HOW_STEPS.length}: ${s.name}`}
                    onClick={() => setPicked(s.id)} data-testid={`g1e-how-step-${s.id}`}
                    className={cn(TYPE.small, RADIUS.round, "border px-3 py-1 transition-colors motion-reduce:transition-none",
                      s.id === active.id ? "border-accent font-semibold text-primary" : "border-default text-secondary hover:text-primary")}>
                    {`${s.n}. ${s.name}`}
                  </button>
                </li>
              ))}
            </ol>
          ))}
        </nav>

        <div className="grid gap-4 md:grid-cols-[minmax(0,1fr)_minmax(0,1.1fr)]">
          <div className="space-y-2" aria-live="polite" data-testid="g1e-how-step-text">
            <p className={cn(TYPE.small, "text-muted")}>{TRACK_NAME[active.track]}</p>
            <h3 className={TYPE.h3} data-testid="g1e-how-headline">{active.headline}</h3>
            <ul className={cn(TYPE.body, "list-disc space-y-1 pl-5 text-secondary")}>
              {active.lines.map((line) => <li key={line}>{line}</li>)}
            </ul>
          </div>
          <div key={active.id} className="motion-safe:animate-[fadeIn_300ms_ease-out]" data-testid="g1e-how-miniature">
            <Miniature kind={active.miniature} />
          </div>
        </div>

        <div className="flex items-center justify-between gap-2">
          <Button variant="outline" size="sm" disabled={at === 0} onClick={() => go(at - 1)} data-testid="g1e-how-prev">
            {at === 0 ? "Previous step" : `Previous: ${visible[at - 1].name}`}
          </Button>
          <span className={cn(TYPE.small, "tabular-nums text-muted")} data-testid="g1e-how-position">{`${at + 1} of ${visible.length}`}</span>
          <Button variant="outline" size="sm" disabled={at === last} onClick={() => go(at + 1)} data-testid="g1e-how-next">
            {at === last ? "Last step" : `Next: ${visible[at + 1].name}`}
          </Button>
        </div>
      </Card>
    </section>
  )
}
