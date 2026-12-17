/**
 * ADR-112 BM3 (api 1.99): questions from a CSV file, added to the chat's draft from the composer. The file goes to the
 * draft's CSV route (POST /question-sets/drafts/{id}/csv) at the revision the panel read. With no draft yet, one is
 * opened first. The rows come back as draft questions, which run and are graded like typed ones, with a report per row,
 * shown in words: how many were added, and each refused row with its reason. A file the route refuses (too big, not
 * UTF-8, empty, no question column) is a 422 in the route's own words, and nothing is added.
 *
 * The chat is told afterwards (draft_opened), so the agent's session holds the draft and knows its questions.
 * Type, radius and font come only from the shared tokens and components.
 */
import { useEffect, useId, useLayoutEffect, useRef, useState, type MutableRefObject } from "react"
import { createPortal } from "react-dom"
import { Paperclip } from "lucide-react"
import { Button } from "@/components/ui/button"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { cn } from "@/lib/utils"
import type { CsvRowReport, Draft, DraftCsvResult } from "@/types"
import { statusOf, type DraftClient } from "./draft-types"
import {
  CSV_ADDING_TEXT, CSV_BUTTON_LABEL, csvAddedText, csvRefusedText,
} from "./chat-copy"

export const CSV_SELECTION = "Selecting a file imports questions into a draft."
export const CSV_COLUMNS = "Header: question. Optional: expected_answer, expected_sources, expected_tools."

export interface CsvReport {
  file: string
  draftId?: string
  owner?: string
  revision?: number
  added: number
  refused: CsvRowReport[]
  destination?: string
  accepted?: { row: number; id?: string; question: string }[]
  /** The route's refusal of the whole file, in its words. */
  error?: string
  /** A file refusal is safe to correct. A lost reply isn't permission to repeat the import. */
  canCorrect?: boolean
}

function reportOf(file: File, result: DraftCsvResult): CsvReport {
  const questions = new Map(result.questions.map((q) => [q.id, q.question]))
  const added = result.rows.filter((r) => r.status === "added")
  const accepted = added.map(({ row, question_id }) => ({
    row, id: question_id && questions.has(question_id) && questions.size === result.questions.length ? question_id : undefined,
    question: (question_id && questions.get(question_id)) || "Question text unavailable",
  }))
  return {
    file: file.name, draftId: result.draft_id, destination: result.name, accepted, added: accepted.length,
    revision: result.revision, owner: result.owner,
    refused: result.rows.filter((r) => r.status === "refused"),
  }
}

interface CsvCallbacks {
  toolbar?: HTMLDivElement | null
  draft: Draft | null
  /** Chat knows the active ID before its draft read finishes. */
  draftId?: string | null
  disabled?: boolean
  onBusy?: (busy: boolean) => void
  onOpened: (draft: Draft) => void
  /** Chat adopts a newly opened draft even when the subsequent upload fails. */
  onImported: (draft: Draft) => void
  onReport: (report: CsvReport | null) => void
  openRef?: MutableRefObject<(() => void) | null>
}

/** One Chat entry point, either below the first composer or in its toolbar. */
export function CsvButton({ client, name, first = false, ...props }: CsvCallbacks & {
  client: DraftClient
  name: string
  first?: boolean
}) {
  const { create, importCsv } = client
  if (!importCsv || (!props.draft && !create)) return null
  return <CsvFilePicker {...props} mode={first ? "first" : "compact"} importCsv={importCsv}
    create={create && (() => create(name, null))} />
}

/** Chat and the library choose different destinations but use the same upload and row report. */
export function CsvFilePicker({ draft, draftId = draft?.draft_id ?? null, create, importCsv, mode, disabled, onOpened, onImported, onReport, openRef, onBusy, toolbar }: CsvCallbacks & {
  mode: "first" | "compact" | "library"
  create?: (file: File) => Promise<Draft>
  importCsv: NonNullable<DraftClient["importCsv"]>
}) {
  const help = useId()
  const input = useRef<HTMLInputElement>(null)
  const active = useRef<{ draftId: string | null } | null>(null)
  const [filename, setFilename] = useState<string | null>(null)
  const busy = filename != null
  const can = !disabled && !busy
  useLayoutEffect(() => () => { active.current = null }, [])
  useLayoutEffect(() => {
    if (active.current && active.current.draftId !== draftId) {
      active.current = null
      if (input.current) input.current.value = ""
      setFilename(null)
      onBusy?.(false)
    }
  }, [draftId, onBusy])
  useEffect(() => {
    if (!openRef) return
    openRef.current = can ? () => input.current?.click() : null
    return () => { openRef.current = null }
  }, [openRef, can])

  const add = async (file: File) => {
    if (!can || active.current || (draftId && draftId !== draft?.draft_id)) return
    const request = { draftId }
    active.current = request
    setFilename(file.name)
    onBusy?.(true)
    onReport(null)
    let target = draft
    try {
      if (!target) {
        if (!create) return
        target = await create(file)
        if (active.current !== request) return
        request.draftId = target.draft_id
        onOpened(target)
      }
      const result = await importCsv(target.draft_id, target.revision, file)
      if (active.current !== request) return
      if (result.draft_id !== target.draft_id) throw new Error("Unexpected draft")
      onImported(result)
      onReport(reportOf(file, result))
    } catch (err) {
      if (active.current !== request) return
      const status = statusOf(err)
      const error = status === 422 && err instanceof Error && err.message ? err.message
        : !target ? "Couldn't open the draft. No file was uploaded."
        : status === 409 ? "The draft changed. Check its latest questions before importing again."
        : "Couldn't confirm the import. Check the draft before importing again."
      onReport({ file: file.name, draftId: target?.draft_id, added: 0, refused: [], error, canCorrect: status === 422, destination: target?.name })
      if (!draft && target) onImported(target)
    } finally {
      if (active.current === request) {
        active.current = null
        setFilename(null)
        onBusy?.(false)
        if (input.current) input.current.value = ""
      }
    }
  }

  const compact = mode === "compact"
  const library = mode === "library"
  const pick = () => input.current?.click()
  // Move only the trigger. A draft may appear during an import; keep the upload and file input alive.
  const trigger = (
    <Button type="button" size={compact ? "icon" : "sm"} variant="ghost" disabled={!can} aria-busy={busy || undefined}
      className={compact ? "h-8 w-8 text-muted" : "gap-1.5"} aria-describedby={help}
      aria-label={compact ? CSV_BUTTON_LABEL : undefined} title={compact ? CSV_SELECTION : undefined}
      onClick={pick} data-testid={compact ? "g1e-chat-csv" : "g1e-chat-way-csv"}>
      <Paperclip className="h-3.5 w-3.5" aria-hidden />
      {!compact && "Upload CSV"}
    </Button>
  )
  return (
    <>
      <input ref={input} type="file" accept=".csv,text/csv" className="hidden" aria-hidden tabIndex={-1} disabled={!can}
        onChange={(e) => { const f = e.target.files?.[0]; if (f) void add(f) }}
        data-testid={library ? "g1e-benchmarks-csv-input" : "g1e-chat-csv-input"} />
      {library ? (
        <Button type="button" size="sm" onClick={pick} disabled={!can} aria-busy={busy || undefined} data-testid="g1e-benchmarks-csv-pick">
          Choose a CSV file
        </Button>
      ) : (
        <>
          {compact && toolbar ? createPortal(trigger, toolbar) : trigger}
          {compact ? <span id={help} className="sr-only">{CSV_SELECTION} <code>{CSV_COLUMNS}</code></span> : (
            <div className={cn(TYPE.small, "order-last basis-full text-center text-secondary [overflow-wrap:anywhere]")}>
              <span id={help}>{CSV_SELECTION}</span>
              <details className="inline-block align-top">
                <summary className="ml-2 cursor-pointer font-medium text-accent">CSV format</summary>
                <code>{CSV_COLUMNS}</code>
              </details>
            </div>
          )}
        </>
      )}
      <span role="status" className={cn(TYPE.small, "block min-w-0 text-secondary [overflow-wrap:anywhere]", !library && "basis-full text-center", !busy && "sr-only")}>
        {busy && <>{CSV_ADDING_TEXT} {filename}</>}
      </span>
    </>
  )
}

/** The file's report, in words, above the composer. */
export function CsvReportLine({ report, onReview }: { report: CsvReport; onReview?: () => void }) {
  if (report.error) {
    return <>
      <p className={cn(TYPE.small, "text-danger-foreground")} role="alert" data-testid="g1e-chat-csv-report" data-error>{report.error}</p>
      {report.destination && <p className={cn(TYPE.small, "text-secondary")}>Draft: {report.destination}</p>}
      {onReview && report.destination && <Button type="button" size="sm" variant="secondary" onClick={onReview}>Review draft</Button>}
    </>
  }
  return (
    <div className={cn(TYPE.small, "space-y-1 border border-default bg-surface-secondary px-3 py-2 text-secondary [overflow-wrap:anywhere]", RADIUS.control)}
      data-testid="g1e-chat-csv-report" data-added={report.added} data-refused={report.refused.length}>
      <p className="text-primary" role="status">
        {csvAddedText(report.added, report.file)} {report.refused.length} refused. {report.destination && `Draft: ${report.destination}`}
      </p>
      {!!report.accepted?.length && (
        <details>
          <summary className="cursor-pointer font-semibold">Review added questions</summary>
          <ul className="max-h-32 overflow-y-auto">
            {report.accepted.map(({ row, question }) => <li key={row}>Row {row}: {question}</li>)}
          </ul>
        </details>
      )}
      {report.refused.length > 0 && (
        <>
          <ul className="max-h-32 space-y-0.5 overflow-y-auto">
            {report.refused.map((r) => <li key={r.row} data-testid="g1e-chat-csv-refused">{csvRefusedText(r.row, r.reason ?? "No reason provided")}</li>)}
          </ul>
          <p>In your next upload, include only the rows that were refused.</p>
        </>
      )}
      {report.added > 0 && <p>Review the questions, then save a version.</p>}
      {onReview && <Button type="button" size="sm" variant="secondary" onClick={onReview}>Review draft</Button>}
    </div>
  )
}
