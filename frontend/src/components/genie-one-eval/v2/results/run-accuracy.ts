/**
 * The one figure a run's accuracy shows on the trend (gap 10): a benchmark run's by-level Certified-or-Defined value,
 * never its blended headline; a curated run's headline. Null when the figure isn't known, so a benchmark run whose
 * by-level card isn't loaded is left out of the trend, not shown as its blend.
 */
import { headlinePct } from "@/lib/genie-one-eval-v2"
import type { HeadlineAccuracy, RunSummary } from "@/types"

/** The by-level figures of the benchmark runs, by run id. */
export type LevelFigures = ReadonlyMap<string, HeadlineAccuracy>

export const NO_LEVEL_FIGURES: LevelFigures = new Map()

export function runAccuracyPct(run: RunSummary, levels: LevelFigures = NO_LEVEL_FIGURES): number | null {
  // api 1.138: a benchmark run's headline is its by-level headline, so it is the
  // one figure; the by-level map is read only from a backend that doesn't send it yet (no levels on the headline).
  if (run.headline?.levels != null) return headlinePct(run.headline)
  if (run.benchmark_version != null) {
    const figure = levels.get(run.run_id)
    return figure == null || figure.value == null || figure.evaluable === 0 ? null : Math.round(figure.value * 100)
  }
  return run.headline == null ? null : headlinePct(run.headline)
}
