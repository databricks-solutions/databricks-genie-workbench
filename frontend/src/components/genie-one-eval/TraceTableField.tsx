import { useEffect, useState } from "react"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { CopyableCodeBlock } from "@/components/CopyableCodeBlock"
import {
  getGenieOneEvalTraceTable,
  runGenieOneEvalTraceTableGrants,
  saveGenieOneEvalTraceTable,
} from "@/lib/api"
import type { GrantStatementResult, TraceTableSetting } from "@/types"
import { TRACE_SOURCE_WORDS, TRACE_STATEMENTS_TEXT, traceReadsText } from "./trace-table-copy"

function errorText(error: unknown): string {
  return error instanceof Error && error.message ? error.message : "Something went wrong."
}

function ResultLine({ result }: { result: GrantStatementResult }) {
  return (
    <li className="text-sm text-secondary" data-testid={`g1e-trace-result-${result.statement_id}`} data-status={result.status}>
      {result.status === "done" ? "Done" : result.status === "refused" ? "Refused" : "Failed"}: {result.reason}
      {result.ask_owner != null && ` Ask ${result.ask_owner}.`}
    </li>
  )
}

/**
 * Setup's Trace table field (api 1.194): what the app reads for Genie One's unified trace, set,
 * changed or cleared here without reinstalling. Saving re-checks Setup's trace table row; the next run reads the new
 * value. When the setting names a table, the filtered view's statements show with Run these grants as me.
 */
export function TraceTableField({ admin, onChanged }: { admin: boolean; onChanged?: () => void }) {
  const [setting, setSetting] = useState<TraceTableSetting | null>(null)
  const [value, setValue] = useState("")
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [results, setResults] = useState<GrantStatementResult[] | null>(null)

  const show = (next: TraceTableSetting) => {
    setSetting(next)
    setValue(next.trace_table ?? "")
  }

  useEffect(() => {
    let live = true
    // Read in a promise, so a failed read of any kind is the field's own error line, never the page's
    Promise.resolve()
      .then(() => getGenieOneEvalTraceTable())
      .then((next) => { if (live) show(next) })
      .catch((e: unknown) => { if (live) setError(errorText(e)) })
    return () => { live = false }
  }, [])

  const save = async (next: string | null) => {
    setBusy(true)
    setError(null)
    setResults(null)
    try {
      show(await saveGenieOneEvalTraceTable(next))
      onChanged?.()
    } catch (e) {
      setError(errorText(e))
    } finally {
      setBusy(false)
    }
  }

  const run = async () => {
    if (setting == null) return
    setBusy(true)
    setError(null)
    try {
      const answer = await runGenieOneEvalTraceTableGrants(setting.statements.map((s) => s.id))
      setResults(answer.results)
      show(answer.setting)
      onChanged?.()
    } catch (e) {
      setError(errorText(e))
    } finally {
      setBusy(false)
    }
  }

  const changed = setting != null && value.trim() !== (setting.trace_table ?? "")
  return (
    <section className="mt-3 rounded-md border border-default px-3 py-3" data-testid="g1e-trace-table">
      <h3 className="text-sm font-semibold text-primary">Trace table</h3>
      {setting == null && error == null && <p className="mt-1 text-xs text-muted">Reading the setting…</p>}
      {setting != null && (
        <>
          <p className="mt-1 text-sm text-secondary" data-testid="g1e-trace-table-reads">
            {traceReadsText(setting)}
          </p>
          <p className="mt-0.5 text-xs text-muted" data-testid="g1e-trace-table-source">
            {TRACE_SOURCE_WORDS[setting.source]}{setting.set_by != null && setting.source === "app" ? ` by ${setting.set_by}` : ""}
          </p>
          {admin && (
            <div className="mt-2 flex flex-wrap items-center gap-2">
              <Input
                aria-label="Trace table"
                className="h-8 max-w-md font-mono text-sm"
                placeholder="catalog.schema.table"
                value={value}
                onChange={(e) => setValue(e.target.value)}
                disabled={busy}
                data-testid="g1e-trace-table-input"
              />
              <Button size="sm" onClick={() => save(value.trim() || null)} disabled={busy || !changed} data-testid="g1e-trace-table-save">
                Save
              </Button>
              {setting.trace_table != null && (
                <Button size="sm" variant="ghost" onClick={() => save(null)} disabled={busy} data-testid="g1e-trace-table-clear">
                  Turn off
                </Button>
              )}
            </div>
          )}
          {admin && setting.statements.length > 0 && (
            <div className="mt-2" data-testid="g1e-trace-table-statements">
              <p className="text-sm text-secondary">{TRACE_STATEMENTS_TEXT}</p>
              <CopyableCodeBlock
                code={setting.statements.map((s) => `${s.sql};`).join("\n")}
                copyLabel="Copy the trace table statements"
                testId="g1e-trace-table-sql"
              />
              <Button size="sm" variant="secondary" className="mt-2" onClick={run} disabled={busy} data-testid="g1e-trace-table-run">
                Run these grants as me
              </Button>
            </div>
          )}
        </>
      )}
      {results != null && results.length > 0 && <ul className="mt-2 space-y-1">{results.map((r) => <ResultLine key={r.statement_id} result={r} />)}</ul>}
      {error != null && <p className="mt-2 text-sm text-warning" role="alert" data-testid="g1e-trace-table-error">{error}</p>}
    </section>
  )
}
