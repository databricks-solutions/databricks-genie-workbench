/**
 * A question set's Runs (ux-spec Screen 12): Answer accuracy over
 * the comparable runs, the table of every run backing it, Set as baseline,
 * and two runs compared side by side.
 */
import { useState } from "react"
import type { ReactNode } from "react"
import { Button } from "@/components/ui/button"
import { TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { cn } from "@/lib/utils"
import { getGenieOneEvalRunChanges } from "@/lib/api"
import { errorMessage } from "@/lib/genie-one-eval"
import { useBaselineChange } from "./useBaselineChange"
import {
  answeredAsOf,
  arrowPoints,
  arrowText,
  baselineIdOf,
  baselineRunOf,
  causeRows,
  changeReasonWords,
  askingGroupNameOf,
  headlineCountText,
  headlinePct,
  isRetest,
  NOTHING_IN_BOTH_TEXT,
  notComparableText,
  PARTIAL_EXPLANATION,
  questionsText,
  retestText,
  runLabel,
  shownRunOf,
  versionText,
} from "@/lib/genie-one-eval-v2"
import type { SetGroup } from "@/lib/genie-one-eval-v2"
import type { Recommendation, RunChanges, RunSummary } from "@/types"
import type { QuestionFilter } from "../../QuestionTable"
import { MlflowLine } from "../run/MlflowLine"
import { PartialTag } from "../results/blocks"
import { comparisonFor, hasChangeCounts } from "../results/cohorts"
import { runAccuracyPct } from "../results/run-accuracy"
import type { LevelFigures } from "../results/run-accuracy"
import { AccuracyTrendCard } from "../results/Trend"
import { useLoad } from "../results/useLoad"
import type { Load } from "../results/useLoad"
import { useLevelFigures, useRunRecommendations, type RunHistory } from "../results/useRunResults"
import { Card, Columns, DataTable, RunStatusPill } from "../shell/visual"
import { TYPE } from "../shell/visual-tokens"

interface RunsTabProps {
  /** A question set's runs, or a scope's: the same tab over either. */
  group: SetGroup
  onOpenRun: (runId: string, open?: { filter?: QuestionFilter }) => void
  onForbidden: () => void
  /** A new baseline was set: the page reloads its runs. */
  onBaselineSet: () => void
  history?: RunHistory
  baselineChange?: ReturnType<typeof useBaselineChange>
  /** What shows with no run at all; the set's own words when absent. */
  empty?: ReactNode
  /** The version column's heading: a set's Version, a scope's Benchmark (frame 12-runs). */
  versionHeading?: string
}

/**
 * A row's headline score: a benchmark run's Certified-or-Defined figure (api 1.61), never its blend, "–" until read;
 * a curated run's headline.
 */
function accuracyText(run: RunSummary, levels: LevelFigures): string {
  // api 1.138: a headline with levels is that figure; the by-level map is read
  // only from a backend that doesn't send it yet
  if (run.benchmark_version != null && run.headline?.levels == null) {
    const figure = levels.get(run.run_id)
    if (figure == null) return "–"
    const pct = runAccuracyPct(run, levels)
    return pct == null ? "Nothing evaluable" : `${pct}% (${Math.round((figure.value ?? 0) * figure.evaluable)} of ${figure.evaluable})`
  }
  const h = run.headline ?? null
  const pct = h == null ? null : headlinePct(h)
  return h == null ? "–" : pct == null ? "Nothing evaluable" : `${pct}% (${headlineCountText(h)!.replace(" right", "")})`
}

// Who asked, by kind when no asking group name was recorded. A group run's name is shown instead (askingGroupNameOf).
const ANSWERED_AS_SHORT = {
  group: "the asking group",
  eval_sp: "Asked as the evaluation principal",
  app: "Asked as the app, before asking groups ⚠",
  unknown: "not recorded",
} as const

/**
 * A row's "vs baseline": the arrow when both figures cover the same questions;
 * else why not (another identity, another version, nothing evaluable in both,
 * a partial figure).
 */
function vsBaseText(run: RunSummary, runs: readonly RunSummary[]): string {
  const vs = run.vs_baseline
  if (vs == null) return "–"
  if (vs.reason === "is_baseline") return "–"
  if (!vs.comparable) {
    const words = notComparableText(vs.reason)
    return words.charAt(0).toUpperCase() + words.slice(1)
  }
  if (!hasChangeCounts(vs)) return "–"
  if (vs.evaluable_in_both === 0) return "Nothing evaluable in both"
  if (vs.versions_differ) return `Another version · ${vs.shared_questions} shared`
  const base = baselineRunOf(run, runs)
  const points = arrowPoints(run, base)
  if (points != null) return arrowText(points)
  return run.headline?.partial || base?.headline?.partial ? "Partial, no arrow" : "–"
}

export function RunsTab({ group, onOpenRun, onForbidden, onBaselineSet, empty, history, baselineChange, versionHeading = "Version" }: RunsTabProps) {
  const [picked, setPicked] = useState<string[]>([])
  const [comparing, setComparing] = useState<[string, string] | null>(null)
  const ownBaseline = useBaselineChange(onBaselineSet, onForbidden)
  const baseline = baselineChange ?? ownBaseline
  const shown = shownRunOf(group.runs)
  const baselineId = baselineIdOf(group.runs, shown)
  const own = useLevelFigures(history ? [] : group.runs)
  const scores = history ?? own.history

  const toggle = (runId: string) => setPicked((prev) =>
    prev.includes(runId) ? prev.filter((id) => id !== runId) : [...prev, runId].slice(-2))

  if (group.runs.length === 0) {
    return empty ?? <p className="text-secondary" data-testid="g1e-runs-tab-empty">No runs yet.</p>
  }
  const found = comparing?.map((id) => group.runs.find((r) => r.run_id === id)) ?? []
  // A reload can drop a picked run; then there's no pair to show.
  const pair = found.length === 2 && found[0] != null && found[1] != null ? [found[0], found[1]] as const : null
  return (
    <div className="space-y-4" data-testid="g1e-runs-tab">
      <AccuracyTrendCard runs={group.runs} shown={shown} baselineId={baselineId} history={scores} />

      <div className="flex flex-wrap items-center gap-2" data-testid="g1e-compare-bar">
        <span className="text-secondary" role="status">
          Compare: {picked.length === 0 ? "pick two runs below" : picked.map((id) => {
            const r = group.runs.find((x) => x.run_id === id)
            return r == null ? id : runLabel(r.started_at).replace(/^Run of /, "") + (id === baselineId ? " ★" : "")
          }).join(" and ")}
        </span>
        <Button
          variant="secondary"
          size="sm"
          disabled={picked.length !== 2}
          onClick={() => setComparing([picked[0], picked[1]])}
          data-testid="g1e-compare-go"
        >
          Compare these two
        </Button>
      </div>
      {baseline.error && <p className="text-danger-foreground" role="alert" data-testid="g1e-runs-baseline-error">{baseline.error}</p>}

      {pair && <CompareView a={pair[0]} b={pair[1]} onOpenRun={onOpenRun} onForbidden={onForbidden} onClose={() => setComparing(null)} />}

      <DataTable data-testid="g1e-runs-table">
        <TableHeader>
          <TableRow>
            {["", "Run", versionHeading, "Answered as", "Accuracy", "vs baseline", "Status", ""].map((c, i) => <TableHead key={i}>{c}</TableHead>)}
          </TableRow>
        </TableHeader>
        <TableBody>
          {group.runs.map((run) => {
            const finished = run.status === "succeeded" || run.status === "partial"
            const isBaseline = run.run_id === baselineId
            const h = run.headline ?? null
            const pct = h == null ? null : headlinePct(h)
            const accuracy = accuracyText(run, scores.figures)
            return (
              <TableRow key={run.run_id} data-testid="g1e-runs-row" data-run-id={run.run_id}>
                <TableCell>
                  {finished && !isRetest(run) && (
                    <input
                      type="checkbox"
                      checked={picked.includes(run.run_id)}
                      onChange={() => toggle(run.run_id)}
                      aria-label={`Compare ${runLabel(run.started_at)}`}
                      data-testid="g1e-runs-pick"
                    />
                  )}
                </TableCell>
                <TableCell>
                  <button type="button" className="text-left font-medium text-primary hover:text-accent" onClick={() => onOpenRun(run.run_id)}>
                    {runLabel(run.started_at).replace(/^Run of /, "")}
                  </button>
                  {isBaseline && <span className="ml-1 text-accent" role="img" data-testid="g1e-runs-baseline-star" aria-label="baseline">★</span>}
                </TableCell>
                <TableCell className={cn(TYPE.code)} data-testid="g1e-runs-version">{versionText(run)}</TableCell>
                {/* Walk 3 (L3-4): the recorded name when there is one, else the kind; the one helper's form elsewhere. */}
                <TableCell data-testid="g1e-runs-answered-as">{askingGroupNameOf(run) ?? ANSWERED_AS_SHORT[answeredAsOf(run.eval_identity)]}</TableCell>
                {isRetest(run) ? (
                  <TableCell colSpan={2} data-testid="g1e-runs-retest">
                    {retestText(run.retest_of!.length)}
                  </TableCell>
                ) : (
                  <>
                    <TableCell data-testid="g1e-runs-accuracy">
                      {accuracy}
                      {h?.partial && pct != null && <PartialTag testId="g1e-runs-partial" />}
                    </TableCell>
                    <TableCell data-testid="g1e-runs-vs">{vsBaseText(run, group.runs)}</TableCell>
                  </>
                )}
                <TableCell>
                  <RunStatusPill
                    status={run.status}
                    baseline={isBaseline && finished}
                    title={run.status === "partial" ? PARTIAL_EXPLANATION : undefined}
                    data-testid="g1e-runs-status"
                  />
                  <MlflowLine run={run} className="mt-0.5" />
                </TableCell>
                <TableCell>
                  {finished && !isBaseline && !isRetest(run) && (
                    <Button
                      variant="ghost"
                      size="sm"
                      onClick={() => void baseline.setAsBaseline(run.run_id)}
                      aria-label={`Set as baseline: ${runLabel(run.started_at)}`}
                      aria-busy={baseline.runId === run.run_id}
                      disabled={baseline.runId != null}
                      data-testid="g1e-runs-set-baseline"
                    >
                      {baseline.runId === run.run_id ? "Setting…" : "Set as baseline"}
                    </Button>
                  )}
                </TableCell>
              </TableRow>
            )
          })}
        </TableBody>
      </DataTable>
    </div>
  )
}

type CompareKind = "regressed" | "improved" | "new" | "retired"
const COMPARE_LABEL: Readonly<Record<CompareKind, string>> = {
  regressed: "Regressed", improved: "Improved", new: "New", retired: "Retired",
}

function compareFilterLabel(kind: CompareKind, newer: RunSummary, older: RunSummary): string {
  const before = runLabel(older.started_at).replace(/^Run/, "run")
  if (kind === "retired") return `Not asked in ${runLabel(newer.started_at).replace(/^Run/, "run")}`
  if (kind === "new") return `Not asked in ${before}`
  return `${COMPARE_LABEL[kind]} since ${before}`
}

/**
 * Two runs side by side: each headline, the causes as
 * changes, and the questions that changed, each count opening them. The newer
 * run is compared with the older; retired questions open in the older run.
 */
function CompareView({ a, b, onOpenRun, onForbidden, onClose }: {
  a: RunSummary
  b: RunSummary
  onOpenRun: RunsTabProps["onOpenRun"]
  onForbidden: () => void
  onClose: () => void
}) {
  const [newer, older] = Date.parse(a.started_at) >= Date.parse(b.started_at) ? [a, b] : [b, a]
  const [changes] = useLoad<RunChanges>(`${newer.run_id}|${older.run_id}`, async () => ({ built: true, data: await getGenieOneEvalRunChanges(newer.run_id, older.run_id) }), onForbidden)
  const [newerRecs, , newerPending] = useRunRecommendations(newer.run_id, onForbidden)
  const [olderRecs, , olderPending] = useRunRecommendations(older.run_id, onForbidden)

  const comparison = changes.status === "ready" ? comparisonFor(changes.data, newer.run_id, older.run_id, "selected") : null
  const summary = comparison?.status === "comparable" ? comparison.summary : null
  const ids = comparison?.status === "comparable" ? comparison.ids : null
  const nothingChecked = summary?.evaluable_in_both === 0
  const kinds = nothingChecked
    ? (["new", "retired"] as const)
    : (["regressed", "improved", "new", "retired"] as const)
  return (
    <Card className="space-y-4 p-5" data-testid="g1e-compare">
      <div className="flex items-start justify-between gap-3">
        <h2 className="font-semibold text-primary">
          {runLabel(newer.started_at)} compared with {runLabel(older.started_at).replace(/^Run/, "run")}
        </h2>
        <Button variant="ghost" size="sm" onClick={onClose} data-testid="g1e-compare-close">Close</Button>
      </div>
      <Columns>
        {[newer, older].map((r) => {
          const h = r.headline ?? null
          const pct = h == null ? null : headlinePct(h)
          return (
            <div key={r.run_id} data-testid="g1e-compare-side">
              <p className={cn("text-muted", TYPE.small)}>{runLabel(r.started_at)} · {versionText(r)}</p>
              <p className={cn(TYPE.figure2, "text-primary")}>
                {pct == null ? "–" : `${pct}%`}
                {h?.partial && pct != null && <PartialTag testId="g1e-compare-partial" />}
              </p>
              <p className="text-secondary">{h == null ? "No headline" : headlineCountText(h) ?? "No questions could be checked"}</p>
            </div>
          )
        })}
      </Columns>
      {changes.status === "loading" && <p className="text-muted" role="status" data-testid="g1e-compare-loading">Comparing…</p>}
      {(changes.status === "error" || (changes.status === "ready" && !comparison)) && (
        <p className="text-danger-foreground" role="alert" data-testid="g1e-compare-error">
          {changes.status === "error" ? errorMessage(changes.error, "Couldn't compare these runs.") : "Couldn't compare these runs."}
        </p>
      )}
      {comparison?.status === "not_comparable" && (
        <p className="text-secondary" data-testid="g1e-compare-not-comparable">
          These runs can't be compared{changeReasonWords(comparison.reason) ? `: ${changeReasonWords(comparison.reason)}` : ""}.
        </p>
      )}
      {summary && (
        <div className="space-y-2">
          {summary.versions_differ && (
            <p className="text-warning-foreground" data-testid="g1e-compare-versions-differ">
              These runs asked different versions of the question set. Comparing the {summary.shared_questions} questions both share.
            </p>
          )}
          <p className="text-secondary" data-testid="g1e-compare-evaluable">
            {nothingChecked ? NOTHING_IN_BOTH_TEXT : `Of the ${summary.evaluable_in_both} evaluable in both:`}
          </p>
          {!ids && (
            <p role="status" className="text-warning-foreground" data-testid="g1e-compare-error">
              The question lists for this comparison are unavailable. Open either run to review its answers.
            </p>
          )}
          <p className="flex flex-wrap gap-4" data-testid="g1e-compare-counts">
            {kinds.map((kind) => {
              const list = ids?.[kind]
              const target = kind === "retired" ? older : newer
              const count = kind === "new" || kind === "retired" ? list?.length : summary[kind]
              const label = `${COMPARE_LABEL[kind]} ${count ?? "–"}`
              return !list?.length ? (
                <span key={kind} className="text-secondary" data-testid={`g1e-compare-${kind}`}>{label}</span>
              ) : (
                <button
                  key={kind}
                  type="button"
                  className="font-semibold text-accent underline-offset-4 hover:underline"
                  onClick={() => onOpenRun(target.run_id, { filter: { label: compareFilterLabel(kind, newer, older), questionIds: list } })}
                  data-testid={`g1e-compare-${kind}`}
                >
                  {label}
                </button>
              )
            })}
          </p>
        </div>
      )}
      {ids && !nothingChecked && !newerPending && !olderPending && <CauseChanges newer={newerRecs} older={olderRecs} />}
    </Card>
  )
}

/** The causes as changes: each cause's question count in both runs. */
function CauseChanges({ newer, older }: { newer: Load<Recommendation[]>; older: Load<Recommendation[]> }) {
  if (newer.status !== "ready" || older.status !== "ready") return null
  const a = new Map(causeRows(newer.data).map((r) => [r.category, r]))
  const b = new Map(causeRows(older.data).map((r) => [r.category, r]))
  const categories = [...new Set([...a.keys(), ...b.keys()])]
  if (categories.length === 0) return null
  return (
    <div data-testid="g1e-compare-causes">
      <h3 className="mb-1 font-semibold text-primary">Suggested changes, newer against older</h3>
      <p className="text-secondary">A question can appear in more than one group.</p>
      <ul className="space-y-0.5">
        {categories.map((c) => {
          const row = a.get(c) ?? b.get(c)!
          const now = a.get(c)?.questionIds.length ?? 0
          const before = b.get(c)?.questionIds.length ?? 0
          return (
            <li key={c} className="flex justify-between gap-3" data-testid="g1e-compare-cause">
              <span className="text-secondary">{row.stepLabel != null && `${row.stepLabel} ▸ `}<span className="text-primary">{row.label}</span></span>
              <span className="text-secondary">{questionsText(now)} (was {before})</span>
            </li>
          )
        })}
      </ul>
    </div>
  )
}
