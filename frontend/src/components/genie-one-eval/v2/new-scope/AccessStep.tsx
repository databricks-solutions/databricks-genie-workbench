/** Check access: who asks, what the app and the group can read, then optional persona setup.
 * A failed check isn't a refusal. Only the existing explicit ADR-119 confirmation can run a grant. */
import { useEffect, useRef, useState } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { getGenieOneEvalScope, getGenieOneEvalScopeAccess } from "@/lib/api"
import { isForbidden } from "@/lib/genie-one-eval"
import { SCOPES_NOT_BUILT_TEXT, adoptScope } from "@/lib/genie-one-eval-scope"
import { SCOPE_LOAD_ERROR_TEXT, THIN_SENTENCE_TEXT, definitionHelpText } from "../../scope/scope-copy"
import { cn } from "@/lib/utils"
import type { ScopeAccess } from "@/types"
import { GrantBlock, GrantRunPanel, type LastRun, type RunContext } from "./GrantBlock"
import { ScopesDeadEnd } from "../../scope/ScopesDeadEnd"
import { AppReadGrants, AssetName } from "../../scope/AssetGroups"
import { CopyGrantText } from "../../scope/GrantText"
import { useAssetNames } from "../../scope/useAssetNames"
import { appReadRowsOf, kindNoun, scopeAssetLabel, type AssetNames } from "@/lib/genie-one-eval-scope-assets"
import { PersonaSetup } from "../../personas/PersonaSetup"
import { NON_ADMIN_TEXT, PERSONAS_HEADING } from "../../personas/personas-copy"
import { useLoad } from "../results/useLoad"
import { Card, DataTable } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { TermText } from "../shell/Term"
import {
  ACCESS_ERROR_TEXT, COPY_ONLY_TEXT, COULDNT_CHECK_LABEL, identityNotCheckedText, NO_ASKING_GROUP_TEXT,
  MAX_ROWS_PER_OWNER, NOT_A_MISSING_GRANT_TEXT, NOT_RESOLVED_ACCESS_TEXT, CONTINUE_GUIDE, QUICK_START_TEXT,
  QUICK_START_WARNING_TEXT, RECHECK_FAILED_TEXT, DRAFTS_TEXT, accessViewOf, breakdownText, combinedBlockLines, copyForText, countText,
  grantsLineText, requestAccessHref, sendToText, sentText, type AccessGroup, type AccessRow, ACCESS_CHECKING_TEXT,
  recheckOutcome, unresolvedText, afterwardsLines, runGrantAfterwards, runItemsOf, runItemsOfStatements,
  ANSWERS_AS_TEXT, GROUP_ONLY_TEXT, GROUP_HISTORY_TEXT, GROUP_GRANT_TEXT, accessDecisionOf, definitionReadsOf,
  APP_GRANTS_ID, APP_READ_HEADING, appReadLineText } from "./access-view"

export { ACCESS_ERROR_TEXT, COPY_ONLY_TEXT, CONTINUE_GUIDE, RECHECK_FAILED_TEXT } from "./access-view"

/** Quick start is a historical label. New runs always ask as a group. */
export type AnswersAs = "asking_group" | "quick_start"

interface AccessStepProps {
  scopeId: string
  onPlannedChange?: (planned: boolean | null) => void
  /** Opened from the Plan step's way to the grants: the app's grant block is scrolled into view. */
  focusAppGrants?: boolean
  focusPersonas?: boolean
  /** A7 (pre-walk review 2): GET /config's caller_is_admin. Only an admin edits personas (the PUT's rule); unknown reads only. */
  admin?: boolean
  /** X.next (ADR-119 decision 7): GET /config's run_grants_as_me, the ship guard. False: no "Run these grants as me". */
  runAsMe?: boolean
  onForbidden: () => void
  /** The step's one Back, at the bottom. */
  onBack: () => void
  onContinue: () => void
  // no onOpenSetup. What the step needs is set up in the step.
  /** An unresolved scope's way on: back to Choose, to save it. */
  onOpenChoose: () => void
  /** A 501's way on: back to Benchmarks. */
  onBackToBenchmarks: () => void
  answersAs?: AnswersAs
}

export function AccessStep(props: AccessStepProps) {
  // Local drafts, confirmations and in-flight rechecks belong to this scope only.
  return <ScopeAccessStep key={props.scopeId} {...props} />
}

function ScopeAccessStep({ scopeId, onPlannedChange, onForbidden, onBack, onContinue, onOpenChoose, onBackToBenchmarks,
  answersAs = "asking_group", admin, runAsMe = false, focusAppGrants = false, focusPersonas = false }: AccessStepProps) {
  const [scopeLoad, retryScope] = useLoad(`access-scope:${scopeId}`, () => getGenieOneEvalScope(scopeId), onForbidden)
  const scope = scopeLoad.status === "ready" && adoptScope(scopeLoad.data, scopeId) ? scopeLoad.data : null
  const planned = scope == null ? null : scope.plan != null
  useEffect(() => { onPlannedChange?.(planned) }, [planned, onPlannedChange])
  const resolved = scope?.resolution != null
  const [accessLoad, retryAccess] = useLoad(resolved ? `access:${scopeId}:${scope.version}:${scope.resolution?.resolved_at}` : null,
    () => getGenieOneEvalScopeAccess(scopeId), onForbidden)
  // Undefined means no recheck yet. A null reply supersedes the initial read too.
  const [fresh, setFresh] = useState<ScopeAccess | null>()
  /** The Request access list, open or shut; the owners whose message was opened (the banner names them). */
  const [requesting, setRequesting] = useState(false)
  const [sentOwners, setSentOwners] = useState<string[]>([])
  const [recheck, setRecheck] = useState<"idle" | "checking" | "still" | "unknown" | "failed">("idle")
  const [again, setAgain] = useState<"idle" | "checking" | "failed">("idle")
  const checking = useRef(false)
  useEffect(() => () => { checking.current = false }, [scopeId, scope?.version])
  /**
   * each owner's SQL is open
   * until its Hide SQL; Show all SQL shows the one combined block in their place, so a statement is never shown twice.
   */
  const [allSql, setAllSql] = useState(false)
  const [closedSql, setClosedSql] = useState<ReadonlySet<string>>(new Set())
  const appGrants = useRef<HTMLDivElement>(null)
  const personas = useRef<HTMLDivElement>(null)
  /** The last "Run these grants as me", its results and the statements it ran. */
  const [lastRun, setLastRun] = useState<LastRun | null>(null)
  // A dashboard's or Genie Agent's name, where the picker's options have it (read only when the scope has one).
  const names = useAssetNames([...(scope?.resolution?.assets ?? []), ...(scope?.resolution?.excluded ?? [])].some((a) => SHARED_KINDS.has(a.kind)))
  // The scope check's source reads. Plan points here instead of repeating them.
  const appRows = appReadRowsOf(scope?.readiness?.scope_check, scope?.resolution)
  const settled = scopeLoad.status === "ready" && !(resolved && accessLoad.status === "loading")
  const showApp = settled && appRows.length > 0
  useEffect(() => {
    if (focusPersonas && settled) focusSection(personas.current)
    else if (focusAppGrants && showApp) focusSection(appGrants.current)
  }, [focusPersonas, settled, focusAppGrants, showApp])

  // the loading and error states keep the step's Back, as the ready state does.
  const backRow = (
    <div className="flex items-center gap-3">
      <Button variant="secondary" onClick={onBack} data-testid="g1e-wizard-back">Back</Button>
    </div>
  )
  if (scopeLoad.status === "loading" || (resolved && accessLoad.status === "loading")) {
    return (
      <div className="space-y-4">
        <div className="space-y-2" aria-busy="true" data-testid="g1e-access-loading">
          <p className="text-secondary">{ACCESS_CHECKING_TEXT}</p>
          <Skeleton className="h-40 w-full" aria-hidden="true" />
        </div>
        <span className="sr-only" role="status">{ACCESS_CHECKING_TEXT}</span>
        {backRow}
      </div>
    )
  }
  if (scopeLoad.status === "not_built") {
    return <Card><ScopesDeadEnd text={SCOPES_NOT_BUILT_TEXT} onBackToBenchmarks={onBackToBenchmarks} testId="g1e-access-not-built" /></Card>
  }
  if (scopeLoad.status === "error" || !scope) {
    return (
      <div className="space-y-4">
        <Card className="flex flex-wrap items-center gap-3" data-testid="g1e-access-error">
          {/* Pre-walk review 2 A12: the shared words, as every other screen that couldn't load a scope. */}
          <p className="text-primary">{SCOPE_LOAD_ERROR_TEXT}</p>
          <Button variant="secondary" size="sm" onClick={retryScope}>Try again</Button>
        </Card>
        {backRow}
      </div>
    )
  }
  const matches = (data: ScopeAccess) => data?.scope_id === scopeId && data.scope_version === scope.version
  const latest = fresh !== undefined ? fresh : accessLoad.status === "ready" ? accessLoad.data : null
  const mismatch = latest != null && !matches(latest)
  const result = latest && !mismatch ? accessViewOf(latest, scope) : null
  const view = result?.unavailable ? null : result
  const access = view ? latest : null
  const retryCheck = () => {
    setFresh(undefined)
    setLastRun(null)
    setSentOwners([])
    setRequesting(false)
    setAgain("idle")
    setRecheck("idle")
    if (mismatch) retryScope()
    // Invalidate the old access result even if the scope comes back at the same
    // version. Its null load key holds this read until the scope is validated.
    retryAccess()
  }
  const readFailed = resolved && !access
  // Older scopes can have exclusions without a corresponding request in the source access block.
  const requested = new Set(appRows.map((row) => `${row.kind}:${row.ref}`))
  const unresolved = view?.unresolved.filter((row) => !requested.has(`${row.kind}:${row.ref}`)) ?? []
  const group = access?.asking_group?.name?.trim()
  const app = definitionReadsOf(scope.resolution)
  const decision = accessDecisionOf(scope, access, view, app, appRows)
  const breakdown = view && breakdownText(view)
  // Show additional confirmed persona grants even when the checked group also needs SQL.
  // The combined view replaces these and the per-owner blocks; only it has the combined confirmation.
  const shownSql = new Set(view?.statements)
  const optional = view?.combined?.filter((step) => step.kind !== "sql" || (step.sql && !shownSql.has(step.sql))) ?? []
  const personaGrants = optional.filter((step) => step.kind === "sql").length
  const shares = optional.length - personaGrants
  const extraSteps = [personaGrants && plural(personaGrants, "persona grant"), shares && plural(shares, "manual share")].filter(Boolean).join(" · ")
  // A partial combined reply must neither hide an owner's confirmed text nor offer to run a different set.
  const combinedLines = allSql && view?.combined ? combinedBlockLines(view.combined) : view?.statements ?? []
  const included = new Set(combinedLines)
  const partial = view?.statements.some((line) => !included.has(line))
  const allLines = partial ? [...shownSql, ...combinedBlockLines(optional)] : combinedLines
  const scopeName = typeof scope?.definition.name === "string" && scope.definition.name ? scope.definition.name : scopeId
  const canRequest = access?.identity === "observed" && view != null && view.sendTo.length > 0
  /** One mailto per person owner, each with that owner's statements only. */
  const sendLinks = canRequest && view != null
    ? view.groups.filter((g) => g.address != null && g.statements.length > 0).map((g) => ({
      owner: g.address as string,
      statements: g.statements.length,
      href: requestAccessHref([g.address as string], scopeName, g.statements, access),
    }))
    : []
  /** Owners the request can't reach: their statements to copy. */
  const copyOwners = access?.identity === "observed" && view != null ? view.groups.filter((g) => g.copyOnly) : []
  const foldedOwners = copyOwners.filter((g) => allSql ? g.statements.length !== allLines.length : closedSql.has(g.key))

  const checkAccess = async (continueAfter: boolean) => {
    if (checking.current) return
    if (continueAfter && sentOwners.length === 0) { onContinue(); return }
    checking.current = true
    if (continueAfter) setRecheck("checking")
    else setAgain("checking")
    try {
      const next = await getGenieOneEvalScopeAccess(scopeId)
      if (!checking.current) return
      if (!next.built) {
        if (continueAfter) setRecheck("failed")
        else setAgain("failed")
        return
      }
      setFresh(next.data ?? null)
      setAgain("idle")
      setRecheck("idle")
      if (!matches(next.data)) {
        return
      }
      if (continueAfter && access) {
        const outcome = recheckOutcome(access, next.data)
        if (outcome === "confirmed") onContinue()
        else setRecheck(outcome)
      }
    } catch (err) {
      if (!checking.current) return
      if (isForbidden(err)) onForbidden()
      if (continueAfter) setRecheck("failed")
      else setAgain("failed")
    } finally {
      if (checking.current && continueAfter) setSentOwners([])
      checking.current = false
    }
  }

  const toggleSql = (key: string) => setClosedSql((closed) => {
    const next = new Set(closed)
    if (allSql || next.has(key)) next.delete(key)
    else next.add(key)
    return next
  })

  /** X.next (ADR-119 decision 5): the run's results, and the access it read after them, which the rows use. */
  const runAs: RunContext | undefined = runAsMe ? {
    scopeId,
    onDone: (result, items) => {
      setLastRun({ result, items })
      setFresh(result.access ?? null)
    },
  } : undefined
  const busy = recheck === "checking" || again === "checking"
  const checkAgain = (
    <Button variant="secondary" size="sm" onClick={() => void checkAccess(false)} disabled={busy}
      aria-label="Check again" aria-busy={again === "checking"} data-testid="g1e-access-check-again">
      {again === "checking" ? "Checking…" : "Check again"}
    </Button>
  )

  return (
    <div className="min-w-0 space-y-3 wrap-anywhere" data-testid="g1e-access">
      <Card className="min-w-0 space-y-2" data-testid="g1e-access-read">
        {/* Identity comes first in reading order (UX2-11.23). Keep the conclusion alongside it on wide screens. */}
        <div className="grid min-w-0 gap-4 lg:grid-cols-2 lg:gap-6">
          <div className="min-w-0 space-y-2">
            <h2 className={TYPE.h3}>Who Genie One answers as</h2>
            <div className="space-y-2" data-testid="g1e-access-identity">
              <p className="font-medium text-primary" data-testid="g1e-access-asking-group">
                {group ? `Checked group: ${group} (last used or default).` : NO_ASKING_GROUP_TEXT}
              </p>
              <p className="text-secondary">{ANSWERS_AS_TEXT}</p>
              <p className="text-secondary">{GROUP_ONLY_TEXT} For personal access, use Write in Chat → Ask Genie One.</p>
              <p className="text-secondary">
                Saved personas run alongside your chosen group to compare answers by role.{" "}
                <Button variant="link" size="sm" className="h-auto min-h-7 px-0" aria-controls="g1e-access-personas"
                  onClick={() => focusSection(personas.current)} data-testid="g1e-access-jump-personas">See personas</Button>
              </p>
              <p className={cn("border-l-2 border-warning pl-3 font-medium text-primary", TYPE.small)}>{GROUP_HISTORY_TEXT}</p>
            </div>
            {answersAs === "quick_start" && (
              <div className="space-y-1" data-testid="g1e-access-quick">
                <p className="text-primary">
                  <TermText>{QUICK_START_TEXT}</TermText>{" "}
                  <span className={cn("border border-default px-2 py-0.5", RADIUS.round, TYPE.small)}>Admins only</span>
                </p>
                <p className="text-secondary">
                  <span role="img" aria-label="warning">⚠</span> {QUICK_START_WARNING_TEXT}
                </p>
              </div>
            )}
          </div>
          <div className="min-w-0 space-y-2 border-t border-default pt-3 lg:border-t-0 lg:border-l lg:pt-0 lg:pl-6">
            <h2 className={TYPE.h3}>Can Genie One read the scope?</h2>
            <div className="space-y-1" role="status">
              <p className={cn(TYPE.h2, decision.tone === "blocked" ? "text-danger-foreground" : decision.tone === "warning" ? "text-warning-foreground" : "text-primary")}
                data-testid="g1e-access-decision">{decision.title}</p>
              {decision.next && <p className="text-secondary" data-testid="g1e-access-next">{decision.next}</p>}
              {scope.readiness?.scope_check?.verdict === "thin" && (
                <p className={cn("text-warning-foreground", TYPE.small)} data-testid="g1e-access-thin">{THIN_SENTENCE_TEXT}</p>
              )}
            </div>
            {resolved && (
              <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
                <p className={cn("tabular-nums", app.unreadable || app.unknown ? "text-warning-foreground" : "text-primary")} data-testid="g1e-access-readers">
                  App: {app.unknown || !app.total ? "unknown" : `${app.readable} of ${plural(app.total, "definition")}`}
                </p>
                {app.personal && <p className="text-secondary" data-testid="g1e-access-personal-read">{app.personal}</p>}
                {showApp && (
                  <Button variant="link" size="sm" className="h-auto whitespace-normal px-0" aria-controls={APP_GRANTS_ID}
                    onClick={() => focusSection(appGrants.current)} data-testid="g1e-access-jump-app">See source access steps</Button>
                )}
              </div>
            )}
            {view && (
              <div className="flex flex-wrap items-baseline gap-x-2 gap-y-1">
                <span className="text-secondary" data-testid="g1e-access-read-by">{group || "Asking group"} can read:</span>
                <span className="text-primary tabular-nums" data-testid="g1e-access-count">{countText(view)}</span>
                {view.incomplete && <span className="text-warning-foreground" data-testid="g1e-access-incomplete">Incomplete check</span>}
                {view.couldntRows.length === 0 && (decision.tone !== "ready" || view.incomplete) && checkAgain}
              </div>
            )}
            {breakdown && <p className="text-secondary" data-testid="g1e-access-breakdown">{breakdown}</p>}
          </div>
        </div>
        {readFailed ? (
          <div className="flex flex-wrap items-center gap-3" role="alert" data-testid="g1e-access-error">
            <p className="text-primary">{mismatch ? "The access check doesn't match this scope version. Try again to reload both." : ACCESS_ERROR_TEXT}</p>
            <Button variant="secondary" size="sm" onClick={retryCheck} data-testid="g1e-access-retry">Try again</Button>
          </div>
        ) : view == null || access == null ? (
          <div className="flex flex-wrap items-center gap-3" data-testid="g1e-access-unresolved-state">
            <p className="text-secondary" data-testid="g1e-access-unresolved">{NOT_RESOLVED_ACCESS_TEXT}</p>
            <Button variant="secondary" size="sm" onClick={onOpenChoose} data-testid="g1e-access-to-choose">Back to Choose data</Button>
          </div>
        ) : (
          <>
            {view.sourceIssues && <p className="text-warning-foreground" data-testid="g1e-access-source-issues">{view.sourceIssues}</p>}
            {access.identity !== "observed" && (
              <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-access-not-observed">
                {identityNotCheckedText(access.identity)}
              </p>
            )}
            {view.need > 0 && (
              <div className={cn("space-y-1 border border-default bg-elevated p-2 text-secondary", RADIUS.control, TYPE.small)}
                role="note" data-testid="g1e-access-or-continue">
                <p className="font-medium text-primary" data-testid="g1e-access-continue-shows">{CONTINUE_GUIDE.shows}</p>
                <p><span data-testid="g1e-access-continue-later">{CONTINUE_GUIDE.later}</span>{" "}
                  <span data-testid="g1e-access-continue-now">{CONTINUE_GUIDE.now}</span></p>
              </div>
            )}
            {(view.need > 0 || personaGrants > 0) && (
              <p className={cn("text-warning-foreground", TYPE.small)} data-testid="g1e-access-grant-risk">{GROUP_GRANT_TEXT}</p>
            )}
            {view.groups.length > 0 || view.couldntRows.length > 0 || unresolved.length > 0 ? (
              <DataTable aria-label="Missing or unconfirmed access" data-testid="g1e-access-table"
                className="table-fixed [&_th]:text-left [&_td]:wrap-anywhere max-sm:block max-sm:[&_tbody]:block max-sm:[&_tbody_tr]:grid max-sm:[&_tbody_tr]:grid-cols-1 max-sm:[&_td]:min-w-0 max-sm:[&_td+td]:pt-0">
                <thead className="max-sm:sr-only"><tr><th scope="col">Asset</th><th scope="col">Type</th><th scope="col">Why</th></tr></thead>
                {view.groups.map((g) => (
                  <OwnerGroup key={g.key} group={g} sqlOpen={!allSql && !closedSql.has(g.key)}
                    ownerLabel={g.copyOnly && access.identity === "observed" ? copyForText(g.owner, g.statements.length) : undefined}
                    onToggleSql={() => { setAllSql(false); toggleSql(g.key) }} names={names} runAs={runAs} />
                ))}
                {view.couldntRows.length > 0 && (
                  <tbody data-testid="g1e-access-couldnt">
                    <tr>
                      <td colSpan={3} className="text-primary">
                        <strong><TermText>{COULDNT_CHECK_LABEL}</TermText></strong>{" "}
                        <span className={cn("text-muted", TYPE.small)}>· {NOT_A_MISSING_GRANT_TEXT}</span>{" "}
                        {checkAgain}
                      </td>
                    </tr>
                    {view.couldntRows.map((r) => (
                      <tr key={r.key} data-testid="g1e-access-couldnt-row">
                        <td className="wrap-anywhere text-primary"><span aria-hidden>?</span> {r.name}</td>
                        <td className="text-secondary">{r.type}</td>
                        <td className="text-secondary">{r.why}</td>
                      </tr>
                    ))}
                  </tbody>
                )}
                {unresolved.length > 0 && <UnresolvedGroup rows={unresolved} line={unresolvedText({ unresolved }) ?? ""} names={names} />}
              </DataTable>
            ) : null}
            {again === "failed" && <p className="text-warning-foreground" role="alert" data-testid="g1e-access-check-again-failed">{RECHECK_FAILED_TEXT}</p>}
            {optional.length > 0 && (!allSql || !shownSql.size) && (
              <details open={personaGrants > 0} className="min-w-0 space-y-2" data-testid="g1e-access-optional-steps">
                <summary className="cursor-pointer text-primary">Access steps: {extraSteps}</summary>
                <GrantBlock lines={combinedBlockLines(optional)} />
              </details>
            )}
            {view.statements.length > 0 && (
              <div className="space-y-2" data-testid="g1e-access-grants">
                <div className="flex flex-wrap items-center gap-2">
                  <span className="tabular-nums text-primary" data-testid="g1e-access-grants-line">
                    {extraSteps && "Checked group: "}{grantsLineText(view)}{canRequest ? DRAFTS_TEXT : ""}
                    {allSql && extraSteps && ` · Also included: ${extraSteps}`}
                  </span>
                  {sendLinks.length > 0 && (
                    <Button variant="secondary" size="sm" aria-expanded={requesting} onClick={() => setRequesting((r) => !r)} data-testid="g1e-access-request">
                      Request access
                    </Button>
                  )}
                  <Button variant="link" size="sm" className="h-auto min-h-8 px-0" aria-expanded={allSql} onClick={() => setAllSql((on) => !on)} data-testid="g1e-access-show-all-sql">
                    {allSql ? "Hide all SQL" : "Show all SQL"}
                  </Button>
                </div>
                {requesting && sendLinks.length > 0 && (
                  <ul className="space-y-1" data-testid="g1e-access-send-list">
                    {sendLinks.map((l) => (
                      <li key={l.owner}>
                        <a
                          href={l.href}
                          data-owner={l.owner}
                          onClick={() => { setSentOwners((o) => (o.includes(l.owner) ? o : [...o, l.owner])); setRecheck("idle") }}
                          className="text-accent underline"
                          data-testid="g1e-access-send-to"
                        >
                          {sendToText(l.owner, l.statements)}
                        </a>
                      </li>
                    ))}
                  </ul>
                )}
                {allSql && (
                  // L2 (api 1.198, 1.199): the scope's one combined block when the access read gives run_grants: the SQL
                  // GRANTs and each Genie Agent share, each share's run ID in the same list.
                  <GrantBlock
                    lines={allLines}
                    items={view.combined ? runItemsOf(view.combined) : runItemsOfStatements(view.runnable)}
                    afterwards={view.combined ? runGrantAfterwards(view.combined) : afterwardsLines(view.runnable)}
                    runAs={partial ? undefined : runAs} />
                )}
                {sentOwners.length > 0 && <p className="text-primary" role="status" data-testid="g1e-access-sent">{sentText(sentOwners)}</p>}
                {copyOwners.length > 0 && (
                  <div className="space-y-1">
                    <p className={cn("text-muted", TYPE.small)} data-testid="g1e-access-copy-only">{COPY_ONLY_TEXT}</p>
                    {foldedOwners.map((g) => (
                      <CopyGrantText key={`${g.key}:${g.statements.join("\n")}`} text={g.statements.join("\n")}
                        ownerLabel={copyForText(g.owner, g.statements.length)} testId="g1e-access-send-copy" />
                    ))}
                  </div>
                )}
              </div>
            )}
            {recheck === "still" && (
              <p className="text-warning-foreground" role="status" data-testid="g1e-access-still">
                The group still needs access to {plural(view.need, "asset")}. Continue opens the plan.
              </p>
            )}
            {recheck === "unknown" && (
              <p className="text-warning-foreground" role="status" data-testid="g1e-access-recheck-unknown">
                We couldn’t confirm the requested access. Continue opens the plan.
              </p>
            )}
            {recheck === "failed" && <p className="text-warning-foreground" role="alert" data-testid="g1e-access-recheck-failed">{RECHECK_FAILED_TEXT}</p>}
            {lastRun != null && <GrantRunPanel run={lastRun} />}
          </>
        )}
      </Card>
      {showApp && (
        // The scope check's request_access steps, the one place they show.
        <Card className="min-w-0 scroll-mt-4 space-y-2" id={APP_GRANTS_ID} ref={appGrants} tabIndex={-1}
          role="region" aria-label={APP_READ_HEADING} data-testid="g1e-access-app-read">
          <h2 className={TYPE.h3}>{APP_READ_HEADING}</h2>
          <p className="text-secondary" data-testid="g1e-access-app-read-line">{appReadLineText(appRows)}</p>
          <AppReadGrants rows={appRows} />
        </Card>
      )}
      <Card className="min-w-0 scroll-mt-4 space-y-2" id="g1e-access-personas" data-testid="g1e-access-personas"
        ref={personas} tabIndex={-1} role="region" aria-label={PERSONAS_HEADING}>
        <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
          <h3 className={TYPE.h3}>{PERSONAS_HEADING}</h3>
          {admin !== true && <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-personas-non-admin">{NON_ADMIN_TEXT}</p>}
        </div>
        <PersonaSetup scopeId={scopeId} scopeLoad={scopeLoad} canEdit={admin === true} onForbidden={onForbidden} scopeLocked />
      </Card>
      <div className="flex flex-wrap items-center justify-between gap-3">
        <Button variant="secondary" onClick={onBack} data-testid="g1e-wizard-back">Back</Button>
        <span role="status" className="sr-only">{busy ? ACCESS_CHECKING_TEXT : ""}</span>
        <Button onClick={() => void checkAccess(true)} disabled={(view == null && !readFailed) || busy}
          aria-label="Continue" aria-busy={recheck === "checking"} data-testid="g1e-access-continue">
          {recheck === "checking" ? "Checking…" : "Continue"}
        </Button>
      </div>
    </div>
  )
}

const plural = (n: number, one: string) => `${n} ${n === 1 ? one : `${one}s`}`

function focusSection(section: HTMLElement | null) {
  section?.focus({ preventScroll: true })
  section?.scrollIntoView?.({ block: "start" })
}

/** An owner's rows as shown: one asset alone, or several of one kind and one reason as one group. */
type Shown = { one: AccessRow } | { kind: string; why: string; type: string; rows: AccessRow[] }

/** A table, view or metric view reads by its own name, so it stays a row; dashboards and Genie Agents of one reason,
 *  which read the same without a name, are one group. */
function unitsOf(rows: readonly AccessRow[]): Shown[] {
  const byKey = new Map<string, AccessRow[]>()
  for (const r of rows) {
    const key = SHARED_KINDS.has(r.kind) ? `${r.kind}\u0000${r.why}` : `row\u0000${r.key}`
    byKey.set(key, [...(byKey.get(key) ?? []), r])
  }
  return [...byKey.values()].map((list) => (list.length === 1 ? { one: list[0] }
    : { kind: list[0].kind, why: list[0].why, type: list[0].type, rows: list }))
}

const SHARED_KINDS: ReadonlySet<string> = new Set(["dashboard", "genie_agent"])

/** A group of one kind and reason: its count row, then who grants what (a dashboard's or agent's steps), and its assets. */
function KindRows({ unit, names, unresolved }: {
  unit: Extract<Shown, { rows: AccessRow[] }>; names: AssetNames
  unresolved?: boolean
}) {
  const [open, setOpen] = useState(false)
  const n = unit.rows.length
  return (
    <>
      <tr data-testid="g1e-access-kind-row" data-kind={unit.kind}>
        <td className="wrap-anywhere text-primary">{unit.rows[0].unconfirmed ? "?" : "✕"} {`${n} ${kindNoun(unit.kind, n)}`}</td>
        <td className="text-secondary">{unit.type}</td>
        <td className="text-secondary" data-testid="g1e-access-why">{unit.why}</td>
      </tr>
      <tr>
        <td colSpan={3} className={cn("space-y-1.5 text-secondary", TYPE.small)}>
          {unresolved && <p data-testid="g1e-access-kind-how">{definitionHelpText(unit.kind, n)}</p>}
          <details onToggle={(e) => setOpen(e.currentTarget.open)}>
            <summary className="cursor-pointer">{`${open ? "Hide" : "Show"} the ${n} ${kindNoun(unit.kind, n)}`}</summary>
            <ul className="mt-1 grid gap-x-4 gap-y-0.5 sm:grid-cols-2">
              {unit.rows.map((r) => <AssetName key={r.key} refId={r.ref} kind={r.kind} names={names} testId="g1e-access-kind-item" />)}
            </ul>
          </details>
        </td>
      </tr>
    </>
  )
}

function OwnerGroup({ group, sqlOpen, onToggleSql, names, runAs, ownerLabel }: {
  group: AccessGroup; sqlOpen: boolean; onToggleSql: () => void; names: AssetNames; runAs?: RunContext; ownerLabel?: string
}) {
  const [all, setAll] = useState(false)
  const units = unitsOf(group.rows)
  const shownUnits = all ? units : units.slice(0, MAX_ROWS_PER_OWNER)
  const more = units.slice(shownUnits.length).reduce((n, u) => n + ("one" in u ? 1 : u.rows.length), 0)
  const where = group.schemas.length === 1 ? ` in ${group.schemas[0]}` : ""
  return (
    <tbody data-testid="g1e-access-group">
      <tr data-testid="g1e-access-owner-row">
        <td colSpan={3} className="text-primary">
          <strong>Owner: {group.owner}</strong> <span className={cn("text-muted", TYPE.small)}>· {plural(group.rows.length, "asset")}{where}</span>
          {group.statements.length > 0 && (
            <Button variant="link" size="sm" className="ml-2 h-auto min-h-8 px-0" aria-expanded={sqlOpen} onClick={onToggleSql} data-testid="g1e-access-group-sql">
              {sqlOpen ? "Hide SQL" : `Show SQL (${group.statements.length})`}
            </Button>
          )}
        </td>
      </tr>
      {shownUnits.map((u) => ("one" in u ? (
        <tr key={u.one.key} data-testid="g1e-access-row">
          <td className="wrap-anywhere text-primary">{u.one.unconfirmed ? "?" : "✕"} {SHARED_KINDS.has(u.one.kind) ? scopeAssetLabel(u.one.ref, u.one.kind, names) : u.one.name}</td>
          <td className="text-secondary">{u.one.type}</td>
          <td className="text-secondary">
            <span data-testid="g1e-access-why">{u.one.why}</span>
            {u.one.missing && (
              <span data-testid="g1e-access-privileges"> · {u.one.missing.map((p) => p.replace("_", " ")).join(", ")}</span>
            )}
            {u.one.missing && u.one.statements.length < u.one.missing.length && (
              <p className={cn("text-warning-foreground", TYPE.small)} data-testid="g1e-access-sql-unavailable">
                The check didn’t return all SQL. Ask the owner to verify the permissions above, then check again.
              </p>
            )}
          </td>
        </tr>
      ) : <KindRows key={`${u.kind}:${u.why}`} unit={u} names={names} />))}
      {more > 0 && (
        <tr>
          <td colSpan={3}>
            <Button variant="link" size="sm" className="h-auto max-w-full wrap-anywhere whitespace-normal px-0" onClick={() => setAll(true)} data-testid="g1e-access-more">
              {`Show ${more} more from ${group.owner}`}
            </Button>
          </td>
        </tr>
      )}
      {sqlOpen && group.statements.length > 0 && (
        <tr>
          <td colSpan={3}><GrantBlock lines={group.statements} ownerLabel={ownerLabel}
            items={runItemsOfStatements(group.runnable)} afterwards={afterwardsLines(group.runnable)} runAs={runAs} /></td>
        </tr>
      )}
    </tbody>
  )
}

/** The scope's excluded sources are never counted in the asking group's read. */
function UnresolvedGroup({ rows, line, names }: { rows: AccessRow[]; line: string; names: AssetNames }) {
  return (
    <tbody data-testid="g1e-access-resolve-excluded">
      <tr>
        <td colSpan={3} className="text-primary"><strong data-testid="g1e-access-resolve-excluded-line">{line}</strong></td>
      </tr>
      {unitsOf(rows).map((u) => ("one" in u ? (
        <tr key={u.one.key} data-testid="g1e-access-resolve-excluded-row">
          <td className="wrap-anywhere text-primary">✕ {SHARED_KINDS.has(u.one.kind) ? scopeAssetLabel(u.one.ref, u.one.kind, names) : u.one.name}</td>
          <td className="text-secondary">{u.one.type}</td>
          <td className="text-secondary">{u.one.why}. {definitionHelpText(u.one.kind, 1)}</td>
        </tr>
      ) : <KindRows key={`${u.kind}:${u.why}`} unit={u} names={names} unresolved />))}
    </tbody>
  )
}



