/**
 * Answer accuracy over a set's comparable runs (ux-spec Screens 1 and 12): a
 * card's sparkline and the Runs tab's chart. Each point is a run's shown
 * percentage; a table with the same rows backs the chart.
 */
import { cn } from "@/lib/utils"
import { runLabel, trendRuns } from "@/lib/genie-one-eval-v2"
import type { RunSummary } from "@/types"
import { TermText } from "../shell/Term"
import { Card } from "../shell/visual"
import { TYPE } from "../shell/visual-tokens"
import { NO_LEVEL_FIGURES, runAccuracyPct } from "./run-accuracy"
import type { LevelFigures } from "./run-accuracy"
import type { RunHistory } from "./useRunResults"

/** Each run's point: its shown figure (runAccuracyPct), a run with none left out. */
function pctsOf(runs: readonly RunSummary[], levels: LevelFigures): { run: RunSummary; pct: number }[] {
  return runs.flatMap((run) => {
    const pct = runAccuracyPct(run, levels)
    return pct == null ? [] : [{ run, pct }]
  })
}

/** A card's trend; nothing with fewer than two points. */
export function Sparkline({ runs, levels = NO_LEVEL_FIGURES }: { runs: readonly RunSummary[]; levels?: LevelFigures }) {
  return <SparklineOf points={pctsOf(runs, levels)} />
}

/** BH-1 phase 1: a benchmark's trend as the one reader sends it (Benchmark.trend, its Overview's figures, 0 to 1). */
export function TrendSparkline({ values }: { values: readonly number[] }) {
  return <SparklineOf points={values.map((v) => ({ pct: Math.round(v * 100) }))} />
}

function SparklineOf({ points }: { points: readonly { pct: number }[] }) {
  if (points.length < 2) return null
  const w = 72
  const h = 20
  const lo = Math.min(...points.map((p) => p.pct))
  const hi = Math.max(...points.map((p) => p.pct))
  const y = (pct: number) => hi === lo ? h / 2 : h - 2 - ((pct - lo) / (hi - lo)) * (h - 4)
  const x = (i: number) => (i / (points.length - 1)) * (w - 2) + 1
  return (
    <svg
      width={w}
      height={h}
      viewBox={`0 0 ${w} ${h}`}
      className="text-accent"
      role="img"
      aria-label={`Answer accuracy over the last ${points.length} comparable runs: ${points.map((p) => `${p.pct}%`).join(", ")}`}
      data-testid="g1e-sparkline"
    >
      <polyline fill="none" stroke="currentColor" strokeWidth={1.5} points={points.map((p, i) => `${x(i)},${y(p.pct)}`).join(" ")} />
    </svg>
  )
}

/** A point's label under the chart: its day, or its time when the run before it was the same day. */
function dateLabels(points: readonly { run: RunSummary }[]): string[] {
  const day = (at: string) => new Date(at).toLocaleDateString("en-GB", { day: "numeric", month: "short" })
  const time = (at: string) => new Date(at).toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit", hour12: false })
  return points.map((p, i) => i > 0 && day(points[i - 1].run.started_at) === day(p.run.started_at) ? time(p.run.started_at) : day(p.run.started_at))
}

/** The Runs tab's chart (the prototype's geometry): a gridline every 10 points, each run's date under it, the baseline starred. Its table is the runs table below it. */
export function TrendChart({ runs, baselineId, levels = NO_LEVEL_FIGURES, tableBelow = true, incomplete = false }: {
  runs: readonly RunSummary[]
  baselineId: string | null
  levels?: LevelFigures
  incomplete?: boolean
  /** The Runs tab's table of every run sits under the chart; the scope's Overview has none. */
  tableBelow?: boolean
}) {
  const points = pctsOf(runs, levels)
  if (points.length === 0) return null
  // Walk 3: one run is a figure, not a trend; a line says it, with no tall one-point axis.
  if (points.length === 1) {
    const only = points[0]
    return (
      <p className="text-secondary" data-testid="g1e-trend-one">
        {`${incomplete ? "One score available" : "One comparable run so far"}: ${only.pct}%, ${runLabel(only.run.started_at).replace(/^Run of /, "")}. The trend draws once there are two.`}
      </p>
    )
  }
  const w = 640
  const h = 200
  const pad = { l: 44, r: 16, t: 16, b: 30 }
  const lo = Math.max(0, Math.floor((Math.min(...points.map((p) => p.pct)) - 5) / 10) * 10)
  const hi = Math.min(100, Math.ceil((Math.max(...points.map((p) => p.pct)) + 5) / 10) * 10)
  const grid = Array.from({ length: (hi - lo) / 10 + 1 }, (_, n) => lo + n * 10)
  const y = (pct: number) => pad.t + (1 - (pct - lo) / Math.max(1, hi - lo)) * (h - pad.t - pad.b)
  const x = (i: number) => points.length === 1 ? (w + pad.l - pad.r) / 2 : pad.l + (i / (points.length - 1)) * (w - pad.l - pad.r)
  // A label every `step` points keeps a long history's dates from overlapping.
  const step = Math.ceil(points.length / 10)
  const dates = dateLabels(points)
  return (
    <figure data-testid="g1e-trend">
      <svg viewBox={`0 0 ${w} ${h}`} className="h-auto w-full text-accent" role="img" aria-labelledby="g1e-trend-caption">
        <g className="text-muted" data-testid="g1e-trend-grid">
          {grid.map((v) => (
            <g key={v}>
              <line x1={pad.l} x2={w - pad.r} y1={y(v)} y2={y(v)} stroke="currentColor" strokeOpacity={0.25} />
              <text x={pad.l - 8} y={y(v) + 4} textAnchor="end" className={TYPE.chart} fill="currentColor" data-testid="g1e-trend-grid-label">{v}%</text>
            </g>
          ))}
        </g>
        <polyline fill="none" stroke="currentColor" strokeWidth={2} points={points.map((p, i) => `${x(i)},${y(p.pct)}`).join(" ")} />
        {points.map((p, i) => p.run.run_id === baselineId ? (
          <g key={p.run.run_id}>
            <text x={x(i)} y={y(p.pct) - 10} textAnchor="middle" className={cn("fill-current text-warning-foreground", TYPE.body)} data-testid="g1e-trend-baseline">★</text>
            <circle cx={x(i)} cy={y(p.pct)} r={4} fill="currentColor" data-testid="g1e-trend-baseline-point" />
          </g>
        ) : (
          <circle key={p.run.run_id} cx={x(i)} cy={y(p.pct)} r={3.5} fill="currentColor" data-testid="g1e-trend-point" />
        ))}
        <g className="text-muted">
          {points.map((p, i) => i % step === 0 && (
            <text key={p.run.run_id} x={x(i)} y={h - 8} textAnchor="middle" className={TYPE.chart} fill="currentColor" data-testid="g1e-trend-date">{dates[i]}</text>
          ))}
        </g>
      </svg>
      <figcaption id="g1e-trend-caption" className={cn("mt-1 text-muted", TYPE.small)}>
        Answer accuracy over {points.length === 1 ? "1 comparable run" : `${points.length} comparable runs`}
        {points.length > 0 && `, ${runLabel(points[0].run.started_at).replace(/^Run of /, "")} to ${runLabel(points[points.length - 1].run.started_at).replace(/^Run of /, "")}`}
        {baselineId != null && points.some((p) => p.run.run_id === baselineId) && ". ★ marks the baseline"}.{tableBelow && " The table below lists every run."}
      </figcaption>
    </figure>
  )
}

/**
 * The trend's card (ux-spec Screen 12): Answer accuracy over the runs comparable with the shown one, its baseline
 * starred. The owner provides the same verified figures as the table or Overview.
 */
export function AccuracyTrendCard({ runs, shown, baselineId, history, tableBelow = true, testId }: {
  runs: readonly RunSummary[]
  shown: RunSummary | null
  baselineId: string | null
  history: RunHistory
  tableBelow?: boolean
  testId?: string
}) {
  const trend = trendRuns(runs, shown)
  // A benchmark run's points are its Certified-or-Defined figures (runAccuracyPct): the title says so (frame 12-runs).
  const title = shown?.benchmark_version != null ? "Answer accuracy over time (Certified + Defined questions)" : "Answer accuracy over time"
  return (
    <Card className="p-5" data-testid={testId}>
      <div className="mb-2 flex flex-wrap items-baseline justify-between gap-2">
        <h2 className="font-semibold text-primary" data-testid="g1e-trend-title"><TermText>{title}</TermText></h2>
        <span className={cn("text-muted", TYPE.small)} data-testid="g1e-trend-comparable">Comparable runs only</span>
      </div>
      <p role="status" className="text-secondary">
        {history.pending ? "Loading run scores…" : history.unavailable ? "Some run scores are unavailable." : null}
      </p>
      {history.retry && <button type="button" className="text-accent" data-testid="g1e-trend-retry" onClick={history.retry}>Retry unavailable scores</button>}
      <div aria-busy={history.pending}>
        {trend.length === 0
          ? <p className="text-secondary" data-testid="g1e-trend-none">No finished run to plot yet.</p>
          : <TrendChart runs={trend} baselineId={baselineId} levels={history.figures} tableBelow={tableBelow}
              incomplete={history.pending || history.unavailable} />}
      </div>
      <p className={cn("mt-1 text-muted", TYPE.small)}>Only runs answered as the same identity are plotted{tableBelow ? "; the table says why the others aren't" : ""}.</p>
    </Card>
  )
}
