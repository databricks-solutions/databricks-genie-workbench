import { type ReactNode, useCallback, useEffect, useState } from "react"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { Skeleton } from "@/components/ui/skeleton"
import { ApiError, compareGenieOneEvalRuns, getGenieOneEvalRunReport, listGenieOneEvalRuns } from "@/lib/api"
import {
  FIX_WITHHELD_TEXT,
  NO_AGENT_NAMES,
  REPORT_NONE_TEXT,
  REPORT_NOT_BUILT_TEXT,
  REPORT_WITHHELD_TEXT,
  errorMessage,
  isForbidden,
  isTerminalStatus,
  isUpstream,
  isWithheldFix,
  recommendationTitle,
  saveTextFile,
  type AgentNames,
} from "@/lib/genie-one-eval"
import { DIRECT_UNAVAILABLE, retestVerification, verificationSummary } from "@/lib/genie-one-eval-fixes"
import { REPORT_WRITING_LINE, reportLead, reportPayload } from "@/lib/genie-one-eval-report"
import { identityKeyOf, isRetest } from "@/lib/genie-one-eval-v2"
import type { BaselineRun, EvalRunStatus, Recommendation, RunSummary } from "@/types"
import { ComparePanel } from "./ComparePanel"
import type { CompareState } from "./ComparePanel"
import { UpstreamError } from "./UpstreamError"
import { Markdown } from "./v2/Markdown"
import { PartialTag } from "./v2/results/blocks"
import { useBaselineRun, useRunRecommendations } from "./v2/results/useRunResults"

const NO_EARLIER_RUN_TEXT = "No earlier run of this question set"
const RUNS_LOOKUP_FAILED_TEXT = "Couldn't look for an earlier run."
const REPORT_LOAD_ERROR_TEXT = "Couldn't load the report."
/** A compare 409 with no detail of its own (A-04): true of every 409 from this route. */
export const COMPARE_CONFLICT_FALLBACK_TEXT = "These runs can't be compared like for like."

/**
 * The compare 409's detail as the backend wrote it, for different sets or different
 * versions of one (api 1.13), or the fallback; never a reason of the view's own.
 */
function conflictDetail(err: ApiError): string {
  const detail = (err.body as { detail?: unknown } | null)?.detail
  return typeof detail === "string" && detail.trim() !== "" ? detail : COMPARE_CONFLICT_FALLBACK_TEXT
}

/**
 * How many runs the previous-run lookup asks for: the newest 100 of the set, so
 * an older run opened from the Runs list still finds its predecessor
 * (AC-WI-M2-26.2 and ux-spec J7 as of architect 7154cc65, Q-03).
 */
const PREVIOUS_LOOKUP_LIMIT = 100

const COMPARABLE: ReadonlySet<RunSummary["status"]> = new Set(["succeeded", "partial"])

/** A question set name that can carry a version label: a string with something besides whitespace. */
function isKnownName(name: unknown): name is string {
  return typeof name === "string" && name.trim().length > 0
}

/**
 * The previous finished run (A-11): among `runs`, the newest that isn't `run`,
 * started before it, has the same question set and the same `question_set_name`,
 * and finished with results (succeeded or partial). The name carries the YAML
 * version's label, "<name> (v<sha8>)" (api 1.13); `question_set_version` is the
 * dataset digest at each pin and differs on every run (question_set 1.6), so it
 * never pairs two runs (architect's R6 ruling). The ref is checked
 * here too, so a run of another set never counts even if the lookup's filter was
 * ignored (F-055 A-04); the backend still decides like for like (api 1.13
 * `compareRuns`), and its 409 shows in place of the deltas.
 *
 * A retest asks only its fixes' questions, so it neither has nor is a previous
 * run; and runs answered as another identity, or an unknown one, never pair
 * (the backend's `identity_key`).
 */
function previousRun(
  run: Pick<RunSummary, "run_id" | "started_at" | "question_set_ref" | "question_set_name"> & { identity: string },
  runs: RunSummary[],
): RunSummary | null {
  const startedAt = Date.parse(run.started_at)
  const candidates = runs.filter((r) =>
    r.run_id !== run.run_id &&
    Date.parse(r.started_at) < startedAt &&
    r.question_set_ref === run.question_set_ref &&
    isKnownName(r.question_set_name) &&
    r.question_set_name === run.question_set_name &&
    !isRetest(r) &&
    identityKeyOf(r) === run.identity &&
    COMPARABLE.has(r.status))
  candidates.sort((a, b) => Date.parse(b.started_at) - Date.parse(a.started_at))
  return candidates[0] ?? null
}

type ReportState =
  | { kind: "loading" }
  | { kind: "ready"; report: string | null; status: EvalRunStatus; withheld?: boolean }
  | { kind: "not_built" }
  | { kind: "error"; error: unknown }

type PreviousState =
  | { kind: "loading" }
  | { kind: "ready"; previous: RunSummary | null }
  | { kind: "error" }

/** `report-<run_id first 8>.md` (A-13). */
function reportFilename(runId: string): string {
  return `report-${runId.slice(0, 8)}.md`
}

/** The original run can show its latest results. A retest must show only its own recorded pair. */
function verificationNotes(run: RunSummary, recs: Recommendation[] | null, names: AgentNames): string[] {
  const retest = isRetest(run)
  if (!recs || (retest && !run.retest_of?.length)) return retest ? [DIRECT_UNAVAILABLE] : []
  const byId = new Map<string, Recommendation | null>()
  for (const rec of recs) {
    const id = rec.recommendation_id
    byId.set(id, byId.has(id) ? null : rec)
  }
  const ids = new Set(run.retest_of ?? byId.keys())
  const notes: { broken: boolean; text: string }[] = []
  for (const id of ids) {
    const rec = byId.get(id)
    if (!rec || isWithheldFix(rec)) {
      notes.push({ broken: false, text: rec ? FIX_WITHHELD_TEXT : DIRECT_UNAVAILABLE })
      continue
    }
    const result = !retest || retestVerification(rec, run) ? verificationSummary(rec) : null
    if (!result && !retest) continue
    const title = recommendationTitle(rec, names).replace(/\s+/g, " ").replace(/[\\`*_<>[\]()|~]/g, "\\$&")
    notes.push({ broken: result?.broken ?? false, text: `**${title}**\n\n${result?.lines.join("\n\n") ?? DIRECT_UNAVAILABLE}` })
  }
  return notes.sort((a, b) => Number(b.broken) - Number(a.broken)).map((note) => note.text)
}

/** Older reports predate the notes in report/markdown.py. Keep their original Markdown intact in every export. */
function withReportNotes(run: RunSummary, text: string, notes: string[]): string {
  if (isRetest(run) && !text.includes("\nAnswer impact:")) {
    notes.push("Answer impact: this retest covers selected questions, not the full benchmark. " +
      "Better answers don't prove a particular change worked. Held-out results show this run only, not improvement.")
  }
  if (text.includes("| Fix confidence |") && !text.includes("\nFix confidence:")) {
    notes.push("Fix confidence: the share of diagnosed questions with a Likely suggestion, not the probability that a fix will work.")
  }
  return [...notes, text].join("\n\n")
}

/**
 * Report tab (ux-spec Screen 13): the run's report
 * rendered, led by the headline, the main cause and the top fix; its download
 * as Markdown or PDF (the print view), copy, and the comparison with the
 * previous run.
 */
/** `agentNames`: the run's agents and Pages by their cited names (`agentNamesOf`), for a top fix. */
interface ReportTabProps {
  run: RunSummary; onForbidden: () => void; agentNames?: AgentNames
  /** The run detail's `baseline_run` (api 1.27); absent, the baseline run is read. */
  baselineRun?: BaselineRun | null
}

export function ReportTab(props: ReportTabProps) {
  return <RunReportTab key={props.run.run_id} {...props} />
}

function RunReportTab({ run, baselineRun, onForbidden, agentNames = NO_AGENT_NAMES }: ReportTabProps) {
  const [report, setReport] = useState<ReportState>({ kind: "loading" })
  const [lookup, setPrevious] = useState<PreviousState>({ kind: "loading" })
  const [compare, setCompare] = useState<CompareState | null>(null)

  // Primitive deps: a parent re-render with an equal run doesn't fetch again.
  const { run_id: runId, started_at: startedAt, question_set_ref: setRef, question_set_name: setName } = run
  const identity = identityKeyOf(run)
  // A retest, unknown identity or missing version label can never match a
  // previous run. Decide that before asking for up to 100 rows.
  const canCompare = !isRetest(run) && identity != null && isKnownName(setName)
  const previous: PreviousState = canCompare ? lookup : { kind: "ready", previous: null }

  // Try again bumps this; state is set only in the promise callbacks (react-hooks/set-state-in-effect).
  const [reportAttempt, setReportAttempt] = useState(0)
  useEffect(() => {
    let live = true
    getGenieOneEvalRunReport(runId).then(
      (result) => {
        if (!live) return
        if (!result.built) setReport({ kind: "not_built" })
        // Another run's report is never shown as this run's (F-055 R-01 wrong owner).
        else if (result.data.run_id !== runId) setReport({ kind: "error", error: null })
        // A blank report reads as none written (F-055 A-06).
        else setReport({ kind: "ready", report: result.data.report?.trim() ? result.data.report : null, status: result.data.status,
          withheld: result.data.withheld === true })
      },
      (err: unknown) => {
        if (!live) return
        if (isForbidden(err)) onForbidden()
        setReport({ kind: "error", error: err })
      },
    )
    return () => { live = false }
  }, [runId, reportAttempt, onForbidden])

  const loadReport = () => {
    setReport({ kind: "loading" })
    setReportAttempt((n) => n + 1)
  }
  useEffect(() => {
    if (!canCompare) return
    let live = true
    const self = { run_id: runId, started_at: startedAt, question_set_ref: setRef, question_set_name: setName, identity }
    listGenieOneEvalRuns(PREVIOUS_LOOKUP_LIMIT, setRef).then(
      (runs) => { if (live) setPrevious({ kind: "ready", previous: previousRun(self, runs) }) },
      (err: unknown) => {
        if (!live) return
        if (isForbidden(err)) onForbidden()
        setPrevious({ kind: "error" })
      },
    )
    return () => { live = false }
  }, [runId, startedAt, setRef, setName, canCompare, identity, onForbidden])

  const earlier = previous.kind === "ready" ? previous.previous : null

  const runCompare = useCallback(async () => {
    if (earlier == null) return
    setCompare({ kind: "loading" })
    try {
      const result = await compareGenieOneEvalRuns(run.run_id, earlier.run_id)
      if (!result.built) setCompare({ kind: "not_built" })
      // A comparison of another pair is never shown as this one (F-055 A-05: by run IDs only).
      else if (result.data.run_id !== run.run_id || result.data.with_run_id !== earlier.run_id) setCompare({ kind: "error", error: null })
      else setCompare({ kind: "done", comparison: result.data })
    } catch (err) {
      if (isForbidden(err)) onForbidden()
      if (err instanceof ApiError && err.status === 409) setCompare({ kind: "conflict", detail: conflictDetail(err) })
      else setCompare({ kind: "error", error: err })
    }
  }, [run.run_id, earlier, onForbidden])

  if (report.kind === "loading") {
    return (
      <div className="space-y-2" data-testid="g1e-report" data-state="loading" aria-busy="true">
        <Skeleton className="h-4 w-1/2" data-testid="g1e-report-loading" />
        <Skeleton className="h-4 w-5/6" />
        <Skeleton className="h-4 w-2/3" />
      </div>
    )
  }
  if (report.kind === "not_built") {
    return <p className="text-sm text-secondary" data-testid="g1e-report-not-built">{REPORT_NOT_BUILT_TEXT}</p>
  }
  if (report.kind === "error") {
    if (isUpstream(report.error)) {
      return <UpstreamError detail={errorMessage(report.error, "")} onRetry={() => void loadReport()} testId="g1e-report-upstream" />
    }
    return (
      <Card className="p-5" data-testid="g1e-report-error">
        <p className="text-sm font-medium text-primary">{REPORT_LOAD_ERROR_TEXT}</p>
        <p className="mt-1 text-xs text-muted" data-testid="g1e-report-error-detail">{errorMessage(report.error, "")}</p>
        <Button variant="secondary" size="sm" className="mt-3" onClick={() => void loadReport()} data-testid="g1e-report-retry">
          Try again
        </Button>
      </Card>
    )
  }
  // The report's own status (RunReport.status): Running only while queued or running.
  if (report.report == null && !isTerminalStatus(report.status)) {
    return (
      <p className="text-sm text-secondary" role="status" data-testid="g1e-report-pending">
        {REPORT_WRITING_LINE}
      </p>
    )
  }

  const compareReason =
    previous.kind === "error" ? RUNS_LOOKUP_FAILED_TEXT
      : previous.kind === "ready" && previous.previous == null ? NO_EARLIER_RUN_TEXT
        : undefined
  const compareDisabled = earlier == null || compare?.kind === "loading"
  const compareButton = (
    <span className="inline-flex flex-wrap items-center gap-2" title={compareReason} data-testid="g1e-report-compare-wrap">
      <Button
        variant="secondary"
        size="sm"
        onClick={() => void runCompare()}
        disabled={compareDisabled}
        aria-busy={previous.kind === "loading" || compare?.kind === "loading"}
        title={compareReason}
        data-testid="g1e-report-compare"
      >
        {/* The pre-walk review 3.11: it compares with the previous run, not the baseline the lead names */}
        Compare with the previous run
      </Button>
      <span className="text-sm text-secondary" role="status">
        {previous.kind === "loading" ? "Looking for an earlier run…" : compare?.kind === "loading" ? "Comparing runs…" : compareReason}
      </span>
    </span>
  )
  const comparePanel = compare != null && earlier != null && (
    <ComparePanel state={compare} withStartedAt={earlier.started_at} onRetry={() => void runCompare()} />
  )

  // Compare reads scorecards, so a succeeded or partial run keeps it; a failed or
  // cancelled run has none, with or without a report (F-055 A-02).
  const comparable = COMPARABLE.has(report.status)

  if (report.withheld) {
    // the written report holds every answer, and one cites an asset this caller can't read.
    return (
      <div className="space-y-4" data-testid="g1e-report" data-state="withheld">
        <p className="text-sm text-secondary" role="status" data-testid="g1e-report-withheld">{REPORT_WITHHELD_TEXT}</p>
        {comparable && <div className="flex flex-wrap items-center gap-2">{compareButton}</div>}
        {comparable && comparePanel}
      </div>
    )
  }
  if (report.report == null) {
    // Finished, no report: no Download or Copy.
    return (
      <div className="space-y-4" data-testid="g1e-report" data-state="no_report">
        <p className="text-sm text-secondary" data-testid="g1e-report-none">{REPORT_NONE_TEXT}</p>
        {comparable && <div className="flex flex-wrap items-center gap-2">{compareButton}</div>}
        {comparable && comparePanel}
      </div>
    )
  }

  return <ReportReady run={run} baselineRun={baselineRun} text={report.report} agentNames={agentNames} toolbar={comparable && compareButton} below={comparable && comparePanel} onForbidden={onForbidden} />
}

/**
 * A written report: a (from the run, its baseline and its fixes, read
 * only once there is a report to lead), the rendered report, and Download and
 * Copy, which carry the same payload.
 */
function ReportReady({ run, baselineRun, text, agentNames, toolbar, below, onForbidden }: {
  run: RunSummary
  baselineRun?: BaselineRun | null
  text: string
  agentNames: AgentNames
  toolbar: ReactNode
  below: ReactNode
  onForbidden: () => void
}) {
  const [copied, setCopied] = useState<"idle" | "copied" | "failed">("idle")
  const [downloadOpen, setDownloadOpen] = useState(false)
  const [downloadStatus, setDownloadStatus] = useState<"started" | "failed" | null>(null)
  const baseline = useBaselineRun(run, [], onForbidden, baselineRun)
  // Like RetestSummary, read the suggestions of the before run, not new ones from the retest.
  const retest = isRetest(run)
  const [recs, , pending] = useRunRecommendations(retest ? run.retest_before_run_id || null : run.run_id,
    onForbidden, retest ? run.run_id : undefined)
  useEffect(() => {
    if (copied === "idle") return
    const id = setTimeout(() => setCopied("idle"), 2000)
    return () => clearTimeout(id)
  }, [copied])

  const source = recs.status === "ready" && !pending ? recs.data : null
  const visible = !retest && source ? source.filter((rec) => !isWithheldFix(rec)) : null
  const lead = reportLead(run, baseline.status === "ready" ? baseline.data : null,
    visible?.length === 0 && source?.length ? null : visible, agentNames)
  const body = withReportNotes(run, text, verificationNotes(run, source, retest ? NO_AGENT_NAMES : agentNames))
  const payload = reportPayload(lead, body)
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(payload)
      setCopied("copied")
    } catch {
      setCopied("failed")
    }
  }
  const download = (kind: "md" | "pdf") => {
    setDownloadOpen(false)
    if (kind === "pdf") return window.print()
    try {
      saveTextFile(payload, "text/markdown", reportFilename(run.run_id))
      setDownloadStatus("started")
    } catch {
      setDownloadStatus("failed")
    }
  }

  return (
    <div className="space-y-4" data-testid="g1e-report" data-state="ready">
      <div className="relative flex flex-wrap items-center gap-2 print:hidden">
        <Button variant="secondary" size="sm" aria-haspopup="menu" aria-expanded={downloadOpen}
          onClick={() => { setDownloadStatus(null); setDownloadOpen((o) => !o) }} data-testid="g1e-report-download">
          Download ▾
        </Button>
        <span role="status" className="text-sm text-secondary" data-testid="g1e-report-download-status">
          {downloadStatus === "started" && "Download started"}
        </span>
        {downloadStatus === "failed" && <span role="alert">Couldn't start the download. Try again or copy the report.</span>}
        {downloadOpen && (
          <div role="menu" className="absolute left-0 top-full z-10 mt-1 w-40 rounded-md border border-default bg-surface p-1 shadow-lg" data-testid="g1e-report-download-menu">
            {([["md", "Markdown"], ["pdf", "PDF (print)"]] as const).map(([kind, label]) => (
              <button key={kind} type="button" role="menuitem" className="block w-full rounded px-2 py-1 text-left text-sm hover:bg-elevated" onClick={() => download(kind)} data-testid={`g1e-report-download-${kind}`}>
                {label}
              </button>
            ))}
          </div>
        )}
        <Button variant="secondary" size="sm" onClick={() => void copy()} data-testid="g1e-report-copy">
          {copied === "copied" ? "Copied" : copied === "failed" ? "Couldn't copy" : "Copy"}
        </Button>
        {toolbar}
      </div>
      <Card className="space-y-3 p-5" data-print-root data-testid="g1e-report-body">
        <div className="space-y-1" data-testid="g1e-report-lead">
          <h2 className="font-semibold text-primary" data-testid="g1e-report-title">
            {lead.title}{lead.partial && <PartialTag testId="g1e-report-partial" />}
          </h2>
          <p className="text-primary" data-testid="g1e-report-headline">{lead.headline}</p>
          {lead.cause && <p className="text-primary" data-testid="g1e-report-cause">{lead.cause}</p>}
          {lead.fix && <p className="text-primary" data-testid="g1e-report-fix">{lead.fix}</p>}
        </div>
        {/* W2: under the report's h2 title, so its "#" is an h3 */}
        <Markdown text={body} className="border-t border-default pt-3" testId="g1e-report-text" headingLevel={2} />
      </Card>
      {below}
    </div>
  )
}
