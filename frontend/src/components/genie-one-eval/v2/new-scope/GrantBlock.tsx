/**
 * L2b (api 1.199) and SH-1 (api 1.201): the one grant block. The Access step shows it (the scope's combined run_grants, or
 * each owner's own statements), and a start refused for its asking group shows the same block for the refusal's
 * run_grants. Each line is copied as one. A Genie Agent share is a manual step (its lines are in the block, its words and
 * CLI command), so "Run these grants as me" runs only the SQL lines, by their run IDs, after a confirmation; the results
 * come back in words. Copy and the words live in access-view.ts.
 */
import { useState } from "react"
import { Button } from "@/components/ui/button"
import { runGenieOneEvalScopeGrants } from "@/lib/api"
import { NOT_RUNNABLE_TEXT, STATEMENT_NOT_GENERATED_TEXT } from "@/lib/genie-one-eval-scope"
import { grantLinesOf } from "@/lib/genie-one-eval-scope-assets"
import { cn } from "@/lib/utils"
import type { GrantRunResult, MissingGrantsError } from "@/types"
import { GrantText } from "../../scope/GrantText"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { combinedBlockLines, runAsMeText, runGrantAfterwards, runItemsOf, type RunItem } from "./access-view"

export type { RunItem } from "./access-view"

/** What a "Run these grants as me" needs: the scope, and what to do with the answer. */
export interface RunContext {
  scopeId: string
  onDone: (result: GrantRunResult, items: RunItem[]) => void
}

/** The last run, kept by its block so its results stay after the rows turn ready. */
export interface LastRun {
  result: GrantRunResult
  items: RunItem[]
}

const plural = (n: number, one: string) => `${n} ${n === 1 ? one : `${one}s`}`

/** The grant lines in one code block, with Copy and (when the ship guard is on) Run these grants as me. */
export function GrantBlock({ lines, items = [], afterwards = [], runAs, ownerLabel }: {
  lines: readonly string[]
  ownerLabel?: string
  items?: readonly RunItem[]
  afterwards?: readonly string[]
  runAs?: RunContext
}) {
  return (
    <GrantText text={lines.join("\n")} testId="g1e-access-sql" ownerLabel={ownerLabel}
      copyTestId={ownerLabel ? "g1e-access-send-copy" : "g1e-access-copy"} copyLabel="Copy the grant statements">
      {runAs != null && items.length > 0 && (
        <RunAsMe items={items} afterwards={afterwards} scopeId={runAs.scopeId} onDone={runAs.onDone} />
      )}
    </GrantText>
  )
}

/** Count and words for a run's result, so the status is never a colour alone. */
const STATUS_WORD = { done: "Done", refused: "Refused", failed: "Failed" } as const

/**
 * "Run these grants as me". Beside Copy. A confirmation first: each SQL line in words and in its SQL,
 * and who will be able to do what afterwards (a share is never listed here, it is a manual step). Nothing runs until the confirm. While it runs, the words say
 * so. A failed call says why, in words, and runs nothing.
 */
function RunAsMe({ items, afterwards, scopeId, onDone }: { items: readonly RunItem[]; afterwards: readonly string[]; scopeId: string; onDone: RunContext["onDone"] }) {
  const [phase, setPhase] = useState<"idle" | "confirm" | "running" | "failed">("idle")
  const [failure, setFailure] = useState("")
  const n = items.length
  const go = async () => {
    setPhase("running")
    try {
      // Each SQL line goes by its own run ID; a share is never sent (the app never runs it).
      const next = await runGenieOneEvalScopeGrants(scopeId, items.map((i) => i.id))
      if (!next.built) {
        setFailure(RUN_FAILED_TEXT)
        setPhase("failed")
        return
      }
      setPhase("idle")
      onDone(next.data, [...items])
    } catch (err) {
      setFailure(runFailureText(err))
      setPhase("failed")
    }
  }
  return (
    <>
      {phase === "idle" && (
        <Button variant="secondary" size="sm" onClick={() => setPhase("confirm")} data-testid="g1e-access-run-as-me">
          {runAsMeText(n)}
        </Button>
      )}
      {phase === "confirm" && (
        <section aria-label="Confirm: run these grants as you" data-testid="g1e-access-run-confirm"
          className={cn("w-full space-y-2 border border-default bg-elevated p-3 text-secondary", RADIUS.control, TYPE.small)}>
          <h3 className={cn("font-medium text-primary", TYPE.small)}>{`Run ${plural(n, "grant")} as you?`}</h3>
          <p>
            They run with your own access. Unity Catalog allows only what you may grant; anything else is refused, and the
            rest still run. Nothing is revoked.
          </p>
          <ol className="list-decimal space-y-2 pl-5" data-testid="g1e-access-run-list">
            {items.map((item) => (
              <li key={item.id} data-testid="g1e-access-run-item">
                <p className="text-primary">{`${item.words}.`}</p>
                <pre className={cn("mt-1 overflow-auto whitespace-pre-wrap bg-slate-800 p-2 text-slate-100", RADIUS.control)} data-code>{item.sql}</pre>
              </li>
            ))}
          </ol>
          {afterwards.map((line) => <p key={line} data-testid="g1e-access-run-afterwards">{line}</p>)}
          <div className="flex flex-wrap items-center gap-2">
            <Button size="sm" onClick={() => void go()} data-testid="g1e-access-run-go">{runAsMeText(n)}</Button>
            <Button variant="secondary" size="sm" onClick={() => setPhase("idle")} data-testid="g1e-access-run-cancel">Cancel</Button>
          </div>
        </section>
      )}
      {phase === "running" && (
        <p className="w-full text-secondary" role="status" data-testid="g1e-access-run-running">{`Running ${plural(n, "grant")} as you. Each one runs on its own.`}</p>
      )}
      {phase === "failed" && (
        <div className="flex w-full flex-wrap items-center gap-2">
          <p className="text-primary" role="alert" data-testid="g1e-access-run-failed">{failure}</p>
          <Button variant="secondary" size="sm" onClick={() => setPhase("confirm")} data-testid="g1e-access-run-retry">Try again</Button>
        </div>
      )}
    </>
  )
}

const RUN_FAILED_TEXT = "Couldn't run these grants, so nothing ran. Try again."

/** The words for a failed run call, by the contract's code (ScopeErrorResponse), never the server's message. */
function runFailureText(err: unknown): string {
  const body = (err as { body?: { code?: unknown } } | null)?.body
  const code = body?.code
  const status = (err as { status?: unknown } | null)?.status
  if (code === "statement_not_generated") return STATEMENT_NOT_GENERATED_TEXT
  if (code === "not_runnable") return NOT_RUNNABLE_TEXT
  if (code === "user_token_missing") return "Your sign-in carries no token this can run with. Nothing ran."
  if (code === "warehouse_not_configured") return "No SQL warehouse is set for this deployment. Nothing ran."
  if (status === 404) return "Running grants as you isn't turned on in this deployment. Nothing ran."
  return RUN_FAILED_TEXT
}

/** X.next (ADR-119 decision 4 and 5): each line's own result in words, then the count, and whether it was logged. */
export function GrantRunPanel({ run }: { run: LastRun }) {
  const words = new Map(run.items.map((i) => [i.id, i]))
  const count = (status: string) => run.result.results.filter((r) => r.status === status).length
  const summary = `${count("done")} done, ${count("refused")} refused, ${count("failed")} failed. The access below was read again after the run.`
  return (
    <section aria-label="Results of running these grants as you" className={cn("space-y-2 border border-default p-3", RADIUS.control, TYPE.small)}
      data-testid="g1e-access-run-results">
      <h3 className={cn("font-medium text-primary", TYPE.small)}>Results</h3>
      <p className="text-primary" role="status" data-testid="g1e-access-run-summary">{summary}</p>
      <ul className="list-disc space-y-1 pl-5">
        {run.result.results.map((r) => {
          const item = words.get(r.statement_id)
          return (
            <li key={r.statement_id} data-testid="g1e-access-run-result" data-status={r.status}>
              <span className="text-primary">{item ? `${item.words}: ` : ""}</span>
              <strong>{STATUS_WORD[r.status]}.</strong> <span className="text-secondary">{r.reason}</span>
            </li>
          )
        })}
      </ul>
      {!run.result.logged && <p className="text-secondary" data-testid="g1e-access-run-unlogged">The run couldn't be written to the log. These results still stand.</p>}
    </section>
  )
}

/**
 * L2b (step 2): a start refused for its asking group (asking_group_cannot_read) shows the whole run_grants block, the
 * same block the Access step shows. Run these grants as me runs it when the refusal names its scope; nothing otherwise
 * (no run list: nothing shown). Renders nothing for any other refusal.
 */
export function StartRefusalBlock({ error }: { error: unknown }) {
  const [last, setLast] = useState<LastRun | null>(null)
  const body = (error as { body?: unknown } | null)?.body as MissingGrantsError | undefined
  const refused = body != null && body.code === "asking_group_cannot_read"
  const grants = refused ? body.run_grants ?? [] : []
  // the refusal's words carry no SQL, so with no run list its unreadable blocks' statements are
  // the block (each once, USE CATALOG and USE SCHEMA first); copy only, since they carry no run IDs.
  const fallback = refused && grants.length === 0
    ? grantLinesOf((Array.isArray(body.unreadable) ? body.unreadable : []).flatMap((b) => (Array.isArray(b.grant_sql) ? b.grant_sql : [])))
    : []
  if (!body || (grants.length === 0 && fallback.length === 0)) return null
  if (grants.length === 0) {
    return <div className="w-full space-y-2" data-testid="g1e-refusal-grants"><GrantBlock lines={fallback} /></div>
  }
  const scopeId = body.scope_id ?? null
  return (
    <div className="w-full space-y-2" data-testid="g1e-refusal-grants">
      <GrantBlock
        lines={combinedBlockLines(grants)}
        items={runItemsOf(grants)}
        afterwards={runGrantAfterwards(grants)}
        runAs={scopeId ? { scopeId, onDone: (result, items) => setLast({ result, items }) } : undefined}
      />
      {last && <GrantRunPanel run={last} />}
    </div>
  )
}
