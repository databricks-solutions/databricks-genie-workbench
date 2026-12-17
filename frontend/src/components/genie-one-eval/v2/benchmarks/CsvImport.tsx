/**
 * a CSV of questions into a benchmark from the Benchmarks screen itself. The
 * file goes into a draft, through B2's route (POST /question-sets/drafts/{id}/csv): a draft of a new benchmark (its
 * name typed, else the file's), or of a chosen authored one (opened from its newest version, so the save carries its
 * questions too). Each row's report is Chat's own (CsvReportLine, one source of truth), and Save writes the next
 * version (POST .../save), then opens it. A generated benchmark takes no CSV: its questions are generate's.
 */
import { useLayoutEffect, useRef, useState } from "react"
import { Button } from "@/components/ui/button"
import { createQuestionSetDraft, importQuestionSetDraftCsv, readQuestionSetDraft, saveQuestionSetDraft } from "@/lib/api"
import { cn } from "@/lib/utils"
import { BENCHMARK_NAME_MAX_CHARS } from "@/lib/genie-one-eval-bounds"
import type { Benchmark, Draft } from "@/types"
import { CSV_COLUMNS, CSV_SELECTION, CsvFilePicker, CsvReportLine, type CsvReport } from "../../chat/CsvUpload"
import { statusOf } from "../../chat/draft-types"
import { SAVE_TIMED_OUT_TEXT, SAVING_BENCHMARK_TEXT } from "../../chat/chat-copy"
import { Card } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"

export const CSV_IMPORT_TITLE = "Add questions from a CSV file"
// every column the import reads, and the formats its cells take (genie_one_eval_benchmark_csv).
export const CSV_IMPORT_HELP = "Sources are kind:ref values (page, table_or_metric_view, agent, snippet, dashboard) or three-part table names; "
  + "tools are kind:name values (mcp, skill, tool) or names. Separate several with ;"
export const CSV_NEW_BENCHMARK_TEXT = "A new benchmark"
export const CSV_SAVE_TEXT = "Save as a version"

/** "q4-finance.csv" reads as "q4-finance": the draft's name when none is typed, so the core's dated default reads
 *  "q4-finance <date>". */
const stem = (file: string) => file.replace(/\.[^.]+$/, "") || file

export function CsvImport({ benchmarks, onSaved, onClose }: {
  /** The list as the screen read it: only its authored benchmarks are offered. */
  benchmarks: readonly Benchmark[]
  /** The version was saved: the screen opens its benchmark. */
  onSaved: (benchmarkId: string) => void
  onClose: () => void
}) {
  const authored = benchmarks.filter((b) => b.source === "authored")
  const [target, setTarget] = useState("")
  const [name, setName] = useState("")
  const [pending, setPending] = useState<"import" | "check" | "save" | null>(null)
  const busy = pending !== null
  const active = useRef(false)
  useLayoutEffect(() => () => { active.current = false }, [])
  const [report, setReport] = useState<CsvReport | null>(null)
  const [draft, setDraft] = useState<Draft | null>(null)
  const [checked, setChecked] = useState<Draft | "failed" | null>(null)
  const [saveError, setSaveError] = useState<string | null>(null)
  const chosen = authored.find((b) => b.benchmark_id === target)
  const stale = target !== "" && !chosen
  // A partial success must stay available for review, not turn into another upload.
  const uncertain = !!draft && !!report?.error && !report.canCorrect
  const canPick = !busy && !stale && !uncertain && !report?.added

  // A read can recover the questions, never the lost per-row report.
  const checkDraft = async () => {
    if (!draft || busy || active.current || stale) return
    active.current = true
    setPending("check")
    setChecked(null)
    try {
      const current = await readQuestionSetDraft(draft.draft_id)
      setChecked(current.draft_id === draft.draft_id && (current.benchmark_id ?? "") === target ? current : "failed")
    } catch {
      setChecked("failed")
    } finally {
      active.current = false
      setPending(null)
    }
  }
  const reviewed = checked && checked !== "failed" ? checked : null
  const changed = reviewed && draft && reviewed.revision > draft.revision && reviewed.questions.length > 0
  const toSave = changed ? reviewed : report?.added ? draft : null

  const save = async () => {
    if (!toSave || stale || busy || active.current) return
    active.current = true
    setPending("save")
    setSaveError(null)
    try {
      // A new benchmark takes the typed name at its first save, else the core's dated default.
      const typed = target === "" ? name.trim() : ""
      const saved = await saveQuestionSetDraft(toSave.draft_id, { revision: toSave.revision, ...(typed ? { name: typed } : {}) })
      if (active.current) onSaved(saved.benchmark_id)
    } catch (err) {
      const status = statusOf(err)
      setSaveError(status === 409 ? "The draft or benchmark changed. Check the latest version before saving."
        : status === 408 ? SAVE_TIMED_OUT_TEXT
        : status === 422 && err instanceof Error && err.message ? err.message
        : "Couldn't confirm the save. Check the latest version before saving again.")
    } finally {
      active.current = false
      setPending(null)
    }
  }

  const field = cn("max-w-full border border-default bg-surface px-2 py-1 text-primary", RADIUS.control)
  return (
    <Card className="space-y-3" data-testid="g1e-benchmarks-csv">
      <div>
        <h2 className={cn("text-primary", TYPE.h3)}>{CSV_IMPORT_TITLE}</h2>
        <p className={cn("text-secondary", TYPE.small)}>{CSV_SELECTION} You choose when to save a version.</p>
        <details className={cn("text-secondary [overflow-wrap:anywhere]", TYPE.small)}>
          <summary className="cursor-pointer">CSV format</summary>
          <p>{CSV_COLUMNS} {CSV_IMPORT_HELP}</p>
        </details>
      </div>
      <div className="flex flex-wrap items-end gap-3">
        <label className="min-w-0 space-y-1">
          <span className={cn("block", TYPE.label)}>Into</span>
          <select className={field} value={target} onChange={(e) => setTarget(e.target.value)} disabled={busy || !!draft}
            data-testid="g1e-benchmarks-csv-target">
            {stale && <option disabled value={target}>Unavailable benchmark</option>}
            <option value="">{CSV_NEW_BENCHMARK_TEXT}</option>
            {authored.map((b) => <option key={b.benchmark_id} value={b.benchmark_id}>{b.name}</option>)}
          </select>
        </label>
        {target === "" && (
          <label className="min-w-0 space-y-1">
            <span className={cn("block", TYPE.label)}>Name</span>
            <input className={cn(field, "w-72")} value={name} onChange={(e) => setName(e.target.value)} disabled={busy}
              maxLength={BENCHMARK_NAME_MAX_CHARS}
              placeholder="the file's name and today's date" data-testid="g1e-benchmarks-csv-name" />
          </label>
        )}
        <CsvFilePicker mode="library" draft={draft} disabled={!canPick} onBusy={(uploading) => setPending(uploading ? "import" : null)}
          create={(file) => createQuestionSetDraft(chosen
            ? { name: chosen.name, benchmark_id: chosen.benchmark_id }
            : { name: name.trim() || stem(file.name), benchmark_id: null })}
          importCsv={importQuestionSetDraftCsv} onOpened={setDraft} onImported={setDraft} onReport={setReport} />
        <Button size="sm" variant="ghost" onClick={onClose} disabled={busy}>{draft ? "Close" : "Cancel"}</Button>
      </div>
      {stale && <p role="alert" className={cn(TYPE.small, "text-danger-foreground")}>
        This benchmark is no longer available. {draft ? "Check the benchmark list." : "Choose another destination."}
      </p>}
      {report && <CsvReportLine report={report} />}
      {uncertain && !stale && (
        <div className={cn(TYPE.small, "space-y-1 text-secondary")}>
          <Button size="sm" variant="secondary" disabled={busy} aria-busy={pending === "check" || undefined}
            onClick={() => void checkDraft()} data-testid="g1e-benchmarks-csv-check">
            Check draft
          </Button>
          <span role="status" className="ml-2">{pending === "check" && "Checking draft…"}</span>
          {checked === "failed" && <p role="alert">Couldn't read this draft. Check again.</p>}
          {reviewed && <>
            <p role="status">Current draft: {reviewed.questions.length} {reviewed.questions.length === 1 ? "question" : "questions"}. The import report is unavailable.</p>
            <ul className="max-h-40 overflow-y-auto [overflow-wrap:anywhere]">
              {reviewed.questions.map((q) => <li key={q.id}>{q.question}</li>)}
            </ul>
          </>}
        </div>
      )}
      {saveError && <p role="alert" className={cn(TYPE.small, "text-danger-foreground")}>{saveError}</p>}
      {toSave && (
        <div className="flex flex-wrap items-center gap-2">
          <Button size="sm" onClick={() => void save()} disabled={busy || stale} aria-busy={pending === "save" || undefined} data-testid="g1e-benchmarks-csv-save">
            {CSV_SAVE_TEXT}
          </Button>
          <span role="status" className={cn(TYPE.small, "text-secondary")}>{pending === "save" && SAVING_BENCHMARK_TEXT}</span>
        </div>
      )}
    </Card>
  )
}
