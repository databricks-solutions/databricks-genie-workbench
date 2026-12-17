/**
 * A scope's run settings on its Settings tab (the prototype's Repeats, History and Cost limit rows), only
 * those the backend holds:
 * - Repeats, read only: the scope's plan sets them (the estimate's `repeats`); no scope field stores them. A version
 *   with no plan, or a plan that sets none, asks the default.
 * - History, read only: the scope page's Run benchmark always clears the role's earlier chats (`clear_history`, a
 *   per-run option on POST /runs); no scope field stores it.
 * - Cost limit: the definition's `cost_cap`, an admin's to change (403 otherwise). Saved as Edit scope saves, the
 *   whole definition with only the cap changed (PUT /scopes/{id}, the next version), then resolved again (POST
 *   /resolve, the version after), so the newest version keeps its resolution.
 * Schedule, fiscal calendar and archive have no row: nothing in the backend holds them.
 */
import { useState, type ReactNode } from "react"
import { Button } from "@/components/ui/button"
import { getGenieOneEvalScopeEstimate, listGenieOneEvalScopeBenchmarks, resolveGenieOneEvalScope, saveGenieOneEvalScope } from "@/lib/api"
import { DEFAULT_REPEATS, isForbidden, isNotFound, plainErrorWords } from "@/lib/genie-one-eval"
import { adoptResolve, adoptVersionRef, routeErrorOf, scopeErrorText, scopeInputFrom } from "@/lib/genie-one-eval-scope"
import { cn } from "@/lib/utils"
import type { Scope, ScopeCostCap } from "@/types"
import { SCOPE_SAVE_ERROR_TEXT } from "../../scope/scope-copy"
import { newestFirst } from "../benchmark/benchmark-view"
import { useLoad } from "../results/useLoad"
import { Card } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { repeatsOf } from "./useRunBenchmark"

export const HISTORY_TEXT = "Cleared before each run: the asking group's earlier Genie One chats are deleted, so they can't shape new answers."
export const REPEATS_UNSET_TEXT = "Set by the scope's plan once a benchmark is generated."
/** follow-up 2: a benchmark whose run recorded no plan, and whose plan the scope no longer holds. */
export const PLAN_NOT_RECORDED_TEXT = "This benchmark's plan wasn't recorded."
export const COST_ADMIN_ONLY_TEXT = "Only a workspace admin can change the cost limit."
/** BH-1 phase 1: the run and generation limits are one stored setting, the scope's, until phase 2 splits them. */
export const ONE_LIMIT_TEXT = "For now one limit holds both a scope's generation and its benchmark's runs: changing it here changes both."
export const COST_INVALID_TEXT = "Each limit is a whole number of 1 or more, or blank for no limit."
export const COST_STALE_TEXT = "This scope changed since it was read. Load it again before changing the limit."

/** What the save did, kept by the Settings tab across its reload. */
export type CostMessage = { kind: "saved" | "error"; text: string }

const NO_FORBIDDEN = () => {}
const count = (n: number) => n.toLocaleString("en-US")

function costText(cap: ScopeCostCap | null | undefined): string {
  const parts = [
    ...(cap?.asks != null ? [`${count(cap.asks)} asks`] : []),
    ...(cap?.model_calls != null ? [`${count(cap.model_calls)} model calls`] : []),
  ]
  return parts.length === 0 ? "No limit: any plan can be generated." : `A plan over ${parts.join(" or ")} isn't generated.`
}

/** A field's limit: blank is none, a whole number of 1 or more is itself; anything else is invalid (undefined). */
function limitOf(text: string): number | null | undefined {
  const t = text.trim()
  if (t === "") return null
  return /^\d+$/.test(t) && Number(t) >= 1 && Number.isSafeInteger(Number(t)) ? Number(t) : undefined
}

export function RunSettings({ scope, admin, message, onMessage, onSaved, part = "runs" }: {
  scope: Scope
  admin: boolean | undefined
  message: CostMessage | null
  onMessage: (message: CostMessage | null) => void
  /** A version was stored: read the scope again. */
  onSaved: () => void
  /**
   * BH-1 phase 1 (a BH-1 brief): the cost limit splits, generation's on the scope and the run
   * limit on the benchmark. A benchmark's Settings shows its runs (repeats, history, the run cost limit); a scope's,
   * its generation's cost limit. One stored limit (the definition's cost_cap) holds both until phase 2.
   */
  part?: "runs" | "generation"
}) {
  const scopeId = scope.scope_id
  const d = scope.definition
  const [versionsLoad] = useLoad(`settings-benchmarks:${scopeId}`, () => listGenieOneEvalScopeBenchmarks(scopeId), NO_FORBIDDEN)
  const latest = versionsLoad.status === "ready" && Array.isArray(versionsLoad.data) ? newestFirst(versionsLoad.data)[0] ?? null : null
  const planVersion = latest?.plan_version ?? null
  const [estimateLoad] = useLoad(planVersion == null ? null : `settings-estimate:${scopeId}:${planVersion}`,
    () => getGenieOneEvalScopeEstimate(scopeId, planVersion!), NO_FORBIDDEN)
  const repeats = repeatsOf(estimateLoad.status === "ready" ? estimateLoad.data ?? null : null)
  // Lane H1b (3 L3-32): what a run of this scope actually asks. With no plan of its own (a curated version), or a
  // plan that sets none, Run benchmark sends no repeats and the run takes the default (POST /runs, DEFAULT_REPEATS).
  const asked = (n: number) => `Each question is asked ${n} ${n === 1 ? "time" : "times"} in a run`
  const repeatsText = versionsLoad.status !== "ready" ? "Not read yet."
    : latest == null ? REPEATS_UNSET_TEXT
      : planVersion == null ? `${asked(DEFAULT_REPEATS)} (the default: this version has no plan of its own).`
        : repeats != null ? `${asked(repeats)}.`
          : estimateLoad.status === "ready" ? `${asked(DEFAULT_REPEATS)} (the default: the plan doesn't set them).`
            // follow-up 2 (api 1.153): the estimate reads the plan the benchmark's run recorded; a 404 is a
            // run from before uc 1.59 whose plan a later save replaced, said so, never guessed.
            : estimateLoad.status === "error" && isNotFound(estimateLoad.error) ? PLAN_NOT_RECORDED_TEXT
              : "Not read yet."

  const [editing, setEditing] = useState(false)
  const [asks, setAsks] = useState("")
  const [calls, setCalls] = useState("")
  const [saving, setSaving] = useState(false)
  const askLimit = limitOf(asks)
  const callLimit = limitOf(calls)
  const valid = askLimit !== undefined && callLimit !== undefined

  const edit = () => {
    setAsks(d.cost_cap?.asks != null ? String(d.cost_cap.asks) : "")
    setCalls(d.cost_cap?.model_calls != null ? String(d.cost_cap.model_calls) : "")
    onMessage(null)
    setEditing(true)
  }
  const save = async () => {
    if (!valid || saving) return
    setSaving(true)
    onMessage(null)
    const screen = { domains: d.domains, assets: d.assets, ...(Object.hasOwn(d, "excludes") ? { excludes: d.excludes } : {}) }
    const definition = { ...scopeInputFrom(d, screen), cost_cap: { asks: askLimit, model_calls: callLimit } }
    const saved = scope.version + 1
    try {
      const reply = await saveGenieOneEvalScope(scopeId, { definition })
      if (!reply.built || !adoptVersionRef(reply.data, scopeId, saved)) return onMessage({ kind: "error", text: COST_STALE_TEXT })
      setEditing(false)
      let text = `Saved as scope version ${saved}, but it couldn't be resolved again. Open Edit scope and save it to resolve it.`
      let kind: CostMessage["kind"] = "error"
      try {
        const resolved = await resolveGenieOneEvalScope(scopeId)
        // The resolve is stored on the saved version itself.
        if (resolved.built && adoptResolve(resolved.data, scopeId, saved)) {
          text = `Saved as scope version ${saved}.`
          kind = "saved"
        }
      } catch {
        // The limit is saved; the message says the resolve didn't follow.
      }
      onMessage({ kind, text })
      onSaved()
    } catch (err) {
      if (isForbidden(err)) return onMessage({ kind: "error", text: COST_ADMIN_ONLY_TEXT })
      const error = routeErrorOf(err, "saveScope")
      onMessage({ kind: "error", text: error ? scopeErrorText(error, SCOPE_SAVE_ERROR_TEXT) : `${SCOPE_SAVE_ERROR_TEXT} ${plainErrorWords(err, "")}`.trim() })
    } finally {
      setSaving(false)
    }
  }
  const field = cn("w-28 border border-default bg-surface px-2 py-1 text-primary", RADIUS.control)
  const row = (label: string, value: ReactNode, action?: ReactNode) => (
    <tr className="border-t border-default first:border-t-0">
      <th scope="row" className="w-40 py-2 pr-3 text-left align-top font-medium text-secondary">{label}</th>
      <td className="py-2 text-primary">{value}</td>
      <td className="py-2 pl-3 text-right align-top">{action}</td>
    </tr>
  )
  return (
    <Card className="p-4" data-testid={part === "runs" ? "g1e-scope-settings-runs" : "g1e-scope-settings-generation"}>
      <h2 className={TYPE.h3}>{part === "runs" ? "Runs" : "Generation"}</h2>
      <table className={cn("mt-2 w-full", TYPE.table)}>
        <tbody>
          {part === "runs" && row("Repeats", <span data-testid="g1e-scope-settings-repeats">{repeatsText}</span>)}
          {part === "runs" && row("History", <span data-testid="g1e-scope-settings-history">{HISTORY_TEXT}</span>)}
          {row(part === "runs" ? "Run cost limit" : "Generation cost limit", (
            <div className="space-y-2">
              <span data-testid="g1e-scope-settings-cost">{costText(d.cost_cap)}</span>
              <p className={cn("text-muted", TYPE.small)} data-testid="g1e-scope-settings-cost-shared">{ONE_LIMIT_TEXT}</p>
              {editing && (
                <div className="flex flex-wrap items-center gap-2" data-testid="g1e-scope-settings-cost-form">
                  <label className="flex items-center gap-1 text-secondary">Asks
                    <input className={field} inputMode="numeric" value={asks} onChange={(e) => setAsks(e.target.value)} aria-label="Ask limit" data-testid="g1e-scope-settings-cost-asks" />
                  </label>
                  <label className="flex items-center gap-1 text-secondary">Model calls
                    <input className={field} inputMode="numeric" value={calls} onChange={(e) => setCalls(e.target.value)} aria-label="Model call limit" data-testid="g1e-scope-settings-cost-calls" />
                  </label>
                  <Button size="sm" onClick={() => void save()} disabled={!valid || saving} data-testid="g1e-scope-settings-cost-save">Save</Button>
                  <Button size="sm" variant="ghost" onClick={() => setEditing(false)} disabled={saving}>Cancel</Button>
                  {!valid && <p className={cn("basis-full text-danger-foreground", TYPE.small)} role="alert" data-testid="g1e-scope-settings-cost-invalid">{COST_INVALID_TEXT}</p>}
                  <p className={cn("basis-full text-muted", TYPE.small)}>Saving stores a new scope version and resolves it again, as Edit scope does.</p>
                </div>
              )}
              {admin !== true && <p className={cn("text-muted", TYPE.small)} data-testid="g1e-scope-settings-cost-admin">{COST_ADMIN_ONLY_TEXT}</p>}
              {message && (
                <p className={cn(TYPE.small, message.kind === "saved" ? "text-secondary" : "text-danger-foreground")} role={message.kind === "saved" ? "status" : "alert"}
                  data-testid={message.kind === "saved" ? "g1e-scope-settings-cost-saved" : "g1e-scope-settings-cost-error"}>{message.text}</p>
              )}
            </div>
          ), admin === true && !editing
            ? <Button variant="secondary" size="sm" onClick={edit} data-testid="g1e-scope-settings-cost-edit">Edit</Button>
            : null)}
        </tbody>
      </table>
    </Card>
  )
}
