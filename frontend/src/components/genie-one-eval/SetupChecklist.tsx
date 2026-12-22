import { type ReactNode, useEffect, useState } from "react"
import { AlertTriangle, CheckCircle2, ChevronDown, ChevronRight, Clock, HelpCircle, Info, RefreshCw } from "lucide-react"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { Skeleton } from "@/components/ui/skeleton"
import { CopyableCodeBlock } from "@/components/CopyableCodeBlock"
import {
  GENIE_ONE_API_PREVIEW_GRANT,
  GENIE_ONE_MCP_GRANT,
  NOT_YET_OBSERVED_TEXT,
  domainsStatusWord,
  grantDomainsText,
  grantPrincipalOf,
  grantRowId,
  grantStatusOf,
  READY_TO_RUN_TEXT,
  setupPendingText,
  setupState,
} from "@/lib/genie-one-eval"
import {
  COULDNT_CHECK_PREFIX,
  GRANT_WAIT_TEXT,
  SETUP_GROUP_TITLES,
  attentionCount,
  couldntCheckOf,
  grantLetsText,
  grantObjectWords,
  grantReasonText,
  grantableMissing,
  instructionParts,
  isNoGrantRow,
  isNotCheckedYet,
  NOT_CHECKED_YET_TEXT,
  NOT_CHECKED_YET_WORD,
  notUsedText,
  requestAccessSql,
  setupGroups,
  type NotUsedItem,
  type SetupGroupId,
  setupViewerText,
} from "@/lib/genie-one-eval-setup"
import type { GenieOneEvalConfig, GrantProbeStatus, GrantStatus } from "@/types"
import { firstRunText } from "@/lib/genie-one-eval-first-run"
import { RelativeTime } from "./RelativeTime"
import { TRACE_TABLE_ROW_ID, traceArrivalWords } from "./trace-table-copy"

export const SETUP_CHECKLIST_ID = "g1e-setup"

interface SetupChecklistProps {
  config: GenieOneEvalConfig | null
  loading: boolean
  /** Set when the last `/config` fetch failed. */
  error: string | null
  onRecheck: () => void
  /** Opens the run a `source: run` row was recorded by. */
  onOpenRun?: (runId: string) => void
  /** A missing-grant reason was followed: expand, then focus this grant's row. */
  focusGrantId?: string | null
  /** The row got focus, so a later visit doesn't focus it again. */
  onGrantFocused?: () => void
  /** Setup was opened (the page's setup indicator): mount expanded. */
  expand?: boolean
  /** Bumped each time Setup is opened again: with `expand`, expand and take focus. */
  expandRequest?: number
  /** No run exists yet (the page has loaded the runs): the first install's banner names the three steps. */
  firstRun?: boolean
  now?: number
}

interface GrantRowProps {
  grant: GrantStatus
  onOpenRun?: (runId: string) => void
  now?: number
}

export { READ_ONLY_TEXT } from "@/lib/genie-one-eval-setup"

const STATUS_WORDS: Record<GrantProbeStatus, string> = {
  ok: "In place",
  missing: "Not set up",
  unknown: "Couldn't check",
  not_yet_observed: "Not yet observed",
  not_configured: "Not turned on (optional)",
  not_applicable: "Doesn't apply here",
}

/** "run started <time>", linked to the run when it can be opened. */
function RecordedRun({ grant, onOpenRun, now, prefix }: GrantRowProps & { prefix: string }) {
  const text = <>{prefix}run started <RelativeTime iso={grant.recorded_at!} now={now} /></>
  const runId = grant.recorded_run_id
  if (runId == null || onOpenRun == null) return text
  return (
    <button
      type="button"
      className="text-accent underline-offset-4 hover:underline"
      onClick={() => onOpenRun(runId)}
      data-testid={`g1e-setup-run-${grant.id}`}
    >
      {text}
    </button>
  )
}

/**
 * A `source: run` row that is ok or missing: the newest run's record, not a
 * probe. It never blocks Start, since `prepare` probes again before
 * any ask. An unknown one couldn't be checked (`CouldntCheckLines`).
 */
function RecordedStatus({ grant, onOpenRun, now }: GrantRowProps) {
  const timed = grant.recorded_at != null && grant.recorded_at !== ""
  if (grant.status === "ok") {
    return (
      <p className="mt-1 text-sm text-secondary" data-testid={`g1e-setup-recorded-${grant.id}`}>
        Checked by {timed ? <RecordedRun grant={grant} onOpenRun={onOpenRun} now={now} prefix="the " /> : "the last run"}
      </p>
    )
  }
  if (grant.id === GENIE_ONE_API_PREVIEW_GRANT) {
    return (
      <p className="mt-1 text-sm text-secondary" data-testid={`g1e-setup-recorded-${grant.id}`}>
        The last run couldn't use the Genie One API
        {timed && <> (<RecordedRun grant={grant} onOpenRun={onOpenRun} now={now} prefix="" />)</>}
        , so it couldn't clear the asking group's history. A workspace admin turns on the preview "Genie One API" under Previews; the next run checks again.
      </p>
    )
  }
  // The Genie One copy is for the row it was written for; any other
  // run-recorded row gets neutral copy.
  const genieOne = grant.id === GENIE_ONE_MCP_GRANT
  return (
    <p className="mt-1 text-sm text-secondary" data-testid={`g1e-setup-recorded-${grant.id}`}>
      {genieOne ? "The last run couldn't reach Genie One" : "The last run found this missing"}
      {timed && <> (<RecordedRun grant={grant} onOpenRun={onOpenRun} now={now} prefix="" />)</>}
      {genieOne
        ? ". Fix access, then start a run: it checks again before asking anything."
        : ". Fix access; the next run checks it again."}
    </p>
  )
}

/** "? Couldn't check: {reason}", never ✓ or ✕, with what would let it run. */
function CouldntCheckLines({ grant, onOpenRun, now }: GrantRowProps) {
  const couldnt = couldntCheckOf(grant)!
  const timed = couldnt.run && grant.recorded_at != null && grant.recorded_at !== ""
  return (
    <>
      <p className="mt-1 text-sm text-secondary" data-testid={`g1e-setup-couldnt-${grant.id}`}>
        {COULDNT_CHECK_PREFIX}{couldnt.reason}
        {timed && <> (<RecordedRun grant={grant} onOpenRun={onOpenRun} now={now} prefix="" />)</>}
      </p>
      <p className="mt-0.5 text-sm text-secondary" data-testid={`g1e-setup-next-${grant.id}`}>{couldnt.next}</p>
    </>
  )
}

function StatusMark({ status, notYet = false }: { status: GrantProbeStatus; notYet?: boolean }) {
  if (status === "ok") return <CheckCircle2 className="mt-0.5 h-4 w-4 flex-shrink-0 text-success" aria-hidden />
  if (status === "missing") return <AlertTriangle className="mt-0.5 h-4 w-4 flex-shrink-0 text-warning" aria-hidden />
  // A row no run has checked yet is waiting, not a check that failed: a neutral mark, never the "?".
  if (notYet) return <Clock className="mt-0.5 h-4 w-4 flex-shrink-0 text-muted" aria-hidden data-testid="g1e-setup-mark-not-yet" />
  return <HelpCircle className="mt-0.5 h-4 w-4 flex-shrink-0 text-muted" aria-hidden />
}

/** "Not checked yet: your first run checks it", the one line for a run-proven row before any run. */
function NotCheckedYetLine({ grant }: { grant: GrantStatus }) {
  return <p className="mt-1 text-sm text-secondary" data-testid={`g1e-setup-not-checked-${grant.id}`}>{NOT_CHECKED_YET_TEXT}</p>
}

/**
 * One check, led by what it lets you do. Principals and SQL sit behind Show
 * SQL, for admins only (ux-spec Screen 11); a non-admin's way to a grant is
 * Request access.
 */
/**
 * An in-place check is a compact chip, not a row: what it lets you do, and nothing else. Two in-place
 * rows stay rows because they carry something the reader needs: an admin's principal behind Show SQL (so it is
 * reachable), and the domains count (api 1.51: "Some domains (n)", never ok alone).
 */
/** A chip is an in-place check with nothing more to show: a row keeps an admin's principal, the domains count, or the
 * run that recorded it (its "Checked by the run started …" evidence never goes). */
function isChip(grant: GrantStatus, admin: boolean): boolean {
  const recordedByRun = grant.recorded_at != null && grant.recorded_at !== ""
  return grantStatusOf(grant) === "ok" && !(admin && grantPrincipalOf(grant) != null) && grantDomainsText(grant) == null &&
    domainsStatusWord(grant) == null && !recordedByRun
}

function GrantChip({ grant }: { grant: GrantStatus }) {
  return (
    <li
      id={grantRowId(grant.id)}
      tabIndex={-1}
      className="inline-flex items-center gap-1.5 rounded-full border border-default bg-elevated px-2.5 py-0.5 text-xs text-secondary"
      data-testid={`g1e-setup-grant-${grant.id}`}
      data-status="ok"
      data-form="chip"
    >
      <CheckCircle2 className="h-3.5 w-3.5 flex-shrink-0 text-success" aria-hidden />
      <span data-testid={`g1e-setup-lets-${grant.id}`}>{grantLetsText(grant)}</span>
      {grant.stage_label != null && <span className="text-muted" data-testid={`g1e-setup-stage-${grant.id}`}>{grant.stage_label}</span>}
    </li>
  )
}

/** Whom a row's grant is for: the app, or the asking group a run asks as. */
function grantForText(grant: GrantStatus): string {
  return grant.identity === "app_sp" ? "As the app" : "As the asking group"
}

function GrantRow({ grant: sent, admin, onOpenRun, now, onCopied }: GrantRowProps & {
  admin: boolean; onCopied: (id: string) => void
}) {
  // A status a newer backend sends renders as unknown, never ok.
  const status = grantStatusOf(sent)
  const grant = status === sent.status ? sent : { ...sent, status }
  const [showSql, setShowSql] = useState(false)
  const label = `${grant.privilege} on ${grantObjectWords(grant.object, grant.id)}`
  const principal = grantPrincipalOf(grant)
  const domains = grantDomainsText(grant)
  // a row no GRANT fixes (the trace store's egress) shows its reason and instruction as text.
  const noGrant = isNoGrantRow(grant) && status === "missing"
  const sqlFixes = grant.source !== "run" && status === "missing" && !noGrant
  const hasSql = admin && (sqlFixes || principal != null)
  const notYet = isNotCheckedYet(grant)
  return (
    <li id={grantRowId(grant.id)} tabIndex={-1} className="py-3" data-testid={`g1e-setup-grant-${grant.id}`} data-status={status} data-not-checked-yet={notYet ? "true" : undefined} data-form="row">
      <div className="flex items-start gap-2">
        <StatusMark status={status} notYet={notYet} />
        <div className="min-w-0 flex-1">
          <div className="flex flex-wrap items-baseline justify-between gap-x-3">
            <span className="text-sm font-medium text-primary" data-testid={`g1e-setup-lets-${grant.id}`}>{grantLetsText(grant)}</span>
            <span className="text-xs text-muted" data-testid={`g1e-setup-status-${grant.id}`}>{domainsStatusWord(grant) ?? (notYet ? NOT_CHECKED_YET_WORD : STATUS_WORDS[status])}</span>
          </div>
          <p className="mt-0.5 text-xs text-muted">
            {grantForText(grant)} · {label}
            {grant.stage_label != null && <span className="ml-2 text-secondary" data-testid={`g1e-setup-stage-${grant.id}`}>{grant.stage_label}</span>}
          </p>
          {domains != null && (
            <p className="mt-1 text-sm text-secondary" data-testid={`g1e-setup-domains-${grant.id}`}>{domains}</p>
          )}
          {grant.id === TRACE_TABLE_ROW_ID && status === "ok" && (
            // api 1.197: what is readable and what arrived, in words (no environment variable name).
            <p className="mt-1 text-sm text-secondary" data-testid={`g1e-setup-arrival-${grant.id}`}>
              {traceArrivalWords(grant.reason, grant.observed_at)}
            </p>
          )}
          {status === "not_yet_observed" ? (
            <p className="mt-1 text-sm text-secondary" data-testid={`g1e-setup-not-yet-${grant.id}`}>{NOT_YET_OBSERVED_TEXT}</p>
          ) : notYet ? (
            <NotCheckedYetLine grant={grant} />
          ) : status === "unknown" ? (
            <CouldntCheckLines grant={grant} onOpenRun={onOpenRun} now={now} />
          ) : grant.source === "run" && (
            <RecordedStatus grant={grant} onOpenRun={onOpenRun} now={now} />
          )}
          {noGrant && (
            <div data-testid={`g1e-setup-no-grant-${grant.id}`}>
              {grantReasonText(grant) && <p className="mt-1 text-sm text-secondary">{grantReasonText(grant)}</p>}
              {/* GR3 (api 1.214): its steps as a numbered list, never prose in a code block. */}
              {instructionParts(grant.grant_sql).map((part, i) => (part.kind === "text"
                ? <p key={i} className="mt-1 text-sm text-secondary">{part.text}</p>
                : <ol key={i} className="mt-1 list-decimal space-y-0.5 pl-5 text-sm text-secondary">{part.steps.map((s) => <li key={s}>{s}</li>)}</ol>))}
            </div>
          )}
          {sqlFixes && !grant.required && grant.needed_for.length > 0 && (
            <p className="mt-1 text-sm text-secondary">
              Runs can start. Until it's granted, these are not evaluable: {grant.needed_for.join(", ")}.
            </p>
          )}
          {hasSql && (
            <Button
              variant="ghost"
              size="sm"
              className="mt-1 h-7 px-2"
              aria-expanded={showSql}
              onClick={() => setShowSql((v) => !v)}
              data-testid={`g1e-setup-show-sql-${grant.id}`}
            >
              {showSql ? "Hide SQL" : "Show SQL"}
            </Button>
          )}
          {hasSql && showSql && (
            <div data-testid={`g1e-setup-reveal-${grant.id}`}>
              {principal != null && (
                <p className="mt-1 text-xs text-muted">
                  Principal <span className="font-mono" data-testid={`g1e-setup-principal-${grant.id}`}>{principal}</span>
                </p>
              )}
              {sqlFixes && (
                <>
                  <p className="mt-1 text-sm text-secondary">Run this as an admin:</p>
                  <CopyableCodeBlock code={grant.grant_sql} copyLabel={`Copy SQL for ${label}`} testId={`g1e-setup-sql-${grant.id}`} onCopy={() => onCopied(grant.id)} />
                </>
              )}
            </div>
          )}
        </div>
      </div>
    </li>
  )
}

function SettingRow({ ok, label }: { ok: boolean; label: string }) {
  return (
    <li className="flex items-center gap-2 py-3 text-sm">
      {ok
        ? <CheckCircle2 className="h-4 w-4 text-success" aria-hidden />
        : <AlertTriangle className="h-4 w-4 text-warning" aria-hidden />}
      <span className="font-medium text-primary">{label}</span>
      <span className="text-xs text-muted">{ok ? STATUS_WORDS.ok : STATUS_WORDS.missing}</span>
    </li>
  )
}

function NotUsedRow({ item }: { item: NotUsedItem }) {
  return (
    <li className="py-3" data-testid={`g1e-setup-not-used-${item.id}`} data-why={item.why}>
      <span className="text-sm font-medium text-primary">{grantLetsText({ needed_for: item.needed_for, privilege: "A check", object: "this install" })}</span>
      <p className="mt-0.5 text-sm text-secondary">{notUsedText(item.why)}</p>
    </li>
  )
}

const GROUP_SUMMARY: Record<SetupGroupId, (attention: number) => string> = {
  needed: (n) => (n > 0 ? `${n} to look at` : "Everything a run needs is in place."),
  improves: (n) => (n > 0 ? `${n} to look at` : "All in place."),
  not_used: (n) => (n > 0 ? `${n} couldn't be checked` : "Nothing is checked for these."),
}

/**
 * A group, open only when it needs attention or holds the row being followed; the reader can open or close it.
 * Needed to run, when Setup is ready, is the verdict itself: its title is "Ready to run" and carries the summary's test id.
 */
function SetupGroup({ id, attention, open: startOpen, count, title, verdict = false, children }: { id: SetupGroupId; attention: number; open: boolean; count: number; title: string; verdict?: boolean; children: ReactNode }) {
  const [open, setOpen] = useState(startOpen)
  return (
    <section className="rounded-md border border-default" data-testid={`g1e-setup-group-${id}`} data-open={open} data-attention={attention > 0}>
      <button
        type="button"
        className="flex w-full items-center gap-2 px-3 py-2 text-left"
        aria-expanded={open}
        onClick={() => setOpen((v) => !v)}
        data-testid={`g1e-setup-group-${id}-toggle`}
      >
        {open ? <ChevronDown className="h-4 w-4 flex-shrink-0 text-muted" aria-hidden /> : <ChevronRight className="h-4 w-4 flex-shrink-0 text-muted" aria-hidden />}
        {id !== "not_used" && (attention > 0
          ? <AlertTriangle className="h-4 w-4 flex-shrink-0 text-warning" aria-hidden />
          : <CheckCircle2 className="h-4 w-4 flex-shrink-0 text-success" aria-hidden />)}
        <span className="text-sm font-semibold text-primary" data-testid={verdict ? "g1e-setup-summary" : undefined}>{title}</span>
        <span className="text-sm text-secondary" data-testid={`g1e-setup-group-${id}-summary`}>{GROUP_SUMMARY[id](attention)}</span>
        <span className="ml-auto text-xs text-muted">{count} {count === 1 ? "item" : "items"}</span>
      </button>
      {open && <ul className="divide-y divide-default border-t border-default px-3">{children}</ul>}
    </section>
  )
}

/**
 * Setup and access (ux-spec Screen 11): the checks of
 * `GET /config` in three groups, Needed to run, Improves results and Not used,
 * each open only when it needs attention. The summary keeps "Setup: Ready"
 * (with the checks only the first run settles) or "Setup needed".
 * An admin's rows carry Show SQL; anyone else sees a read-only view whose way
 * to a grant is Request access. The app never grants anything.
 */
export function SetupChecklist({ config, loading, error, onRecheck, onOpenRun, focusGrantId = null, onGrantFocused, expand = false, expandRequest = 0, firstRun = false, now }: SetupChecklistProps) {
  const setup = config == null ? null : setupState(config)
  const ready = setup?.ready ?? false
  const opened = `${expand}|${expandRequest}`
  const [openedSeen, setOpenedSeen] = useState(opened)
  const [focusRequest, setFocusRequest] = useState(0)
  if (opened !== openedSeen) {
    setOpenedSeen(opened)
    if (expand) setFocusRequest((n) => n + 1)
  }
  // The last grant followed here: its group stays open after the row takes focus and the parent clears it.
  const [followed, setFollowed] = useState(focusGrantId)
  if (focusGrantId != null && focusGrantId !== followed) setFollowed(focusGrantId)
  // Rows whose SQL was copied here: the wait shows while any is still missing.
  const [copied, setCopied] = useState<ReadonlySet<string>>(new Set())
  const [requestOpen, setRequestOpen] = useState(false)
  const markCopied = (ids: readonly string[]) => setCopied((prev) => new Set([...prev, ...ids]))

  useEffect(() => {
    if (focusRequest === 0) return
    const card = document.getElementById(SETUP_CHECKLIST_ID)
    card?.scrollIntoView?.({ block: "start" })
    card?.focus()
  }, [focusRequest])

  useEffect(() => {
    if (focusGrantId == null || config == null) return
    const row = document.getElementById(grantRowId(focusGrantId))
    if (row == null) return
    row.scrollIntoView?.({ block: "center" })
    row.focus()
    onGrantFocused?.()
  }, [focusGrantId, config, onGrantFocused])

  const recheck = (
    <Button size="sm" onClick={onRecheck} disabled={loading} data-testid="g1e-setup-recheck">
      <RefreshCw className={`mr-1.5 h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`} aria-hidden />
      Check again
    </Button>
  )

  if (config == null && loading) {
    return (
      <Card id={SETUP_CHECKLIST_ID} tabIndex={-1} className="p-5" data-testid="g1e-setup" data-state="loading" aria-busy="true">
        <div className="mb-3 flex items-center justify-between">
          <h2 className="text-base font-semibold text-primary">Setup</h2>
          {recheck}
        </div>
        <div className="space-y-3">
          {Array.from({ length: 4 }, (_, i) => <Skeleton key={i} className="h-5 w-3/4" />)}
        </div>
      </Card>
    )
  }

  if (config == null) {
    return (
      <Card id={SETUP_CHECKLIST_ID} tabIndex={-1} className="p-5" data-testid="g1e-setup" data-state="failed">
        <div className="flex items-center justify-between gap-3">
          <div>
            <h2 className="text-base font-semibold text-primary">Setup</h2>
            <p className="mt-1 text-sm text-secondary" role="alert">Couldn't check setup.</p>
            {error && <p className="mt-1 text-xs text-muted">{error}</p>}
          </div>
          <Button size="sm" onClick={onRecheck} disabled={loading} data-testid="g1e-setup-retry">
            Try again
          </Button>
        </div>
      </Card>
    )
  }

  const admin = config.caller_is_admin === true
  const groups = setupGroups(config)
  const grantable = grantableMissing(config)
  const waiting = grantable.some((g) => copied.has(g.id))
  const requestSql = requestAccessSql(config)
  const schemaLabel = config.catalog && config.schema ? `${config.catalog}.${config.schema}` : "the eval schema"
  const holds = (rows: readonly GrantStatus[]) => followed != null && rows.some((g) => g.id === followed)
  const row = (grant: GrantStatus) => (
    <GrantRow key={grant.id} grant={grant} admin={admin} onOpenRun={onOpenRun} now={now} onCopied={(id) => markCopied([id])} />
  )
  // The rows to look at, then the in-place checks as chips under them.
  const rowsAndChips = (grants: readonly GrantStatus[]) => {
    const chips = grants.filter((g) => isChip(g, admin))
    return (
      <>
        {grants.filter((g) => !isChip(g, admin)).map(row)}
        {chips.length > 0 && (
          <li className="py-3">
            <ul className="flex flex-wrap gap-2" data-testid="g1e-setup-chips">
              {chips.map((g) => <GrantChip key={g.id} grant={g} />)}
            </ul>
          </li>
        )}
      </>
    )
  }
  const group = (id: SetupGroupId, count: number, focused: boolean, children: ReactNode) => {
    const attention = attentionCount(config, id)
    const open = attention > 0 || focused
    const verdict = id === "needed" && ready
    // Remounted when it starts needing attention, a followed row lands in it, or Setup is opened again.
    return (
      <SetupGroup key={`${id}|${open}|${focusRequest}`} id={id} attention={attention} open={open} count={count} verdict={verdict}
        title={verdict ? READY_TO_RUN_TEXT : SETUP_GROUP_TITLES[id]}>
        {children}
      </SetupGroup>
    )
  }

  return (
    <Card id={SETUP_CHECKLIST_ID} tabIndex={-1} className="p-5" data-testid="g1e-setup" data-state={ready ? "ready" : "needed"} data-admin={admin}>
      <div className="flex items-start justify-between gap-3">
        <div>
          {/* Ready to run is the needed group's title below; the header names only a verdict that needs a fix. */}
          {!ready && <h2 className="text-base font-semibold text-primary" data-testid="g1e-setup-summary">Setup needed</h2>}
          <p className="mt-0.5 text-xs text-muted" data-testid="g1e-setup-viewer">{setupViewerText(config.checked_at, admin)}</p>
          {!admin && (
            <p className="mt-1 text-sm text-secondary" data-testid="g1e-setup-can-run">
              {config.can_start ? "You can start a run." : "Runs can't start until a workspace admin fixes what's under Needed to run."}
            </p>
          )}
        </div>
        {recheck}
      </div>
      {firstRun && (
        <div role="note" className="mt-3 flex items-start gap-2 rounded-md border border-default bg-elevated px-3 py-2 text-sm text-secondary" data-testid="g1e-setup-first-run">
          <Info className="mt-0.5 h-4 w-4 flex-shrink-0 text-accent" aria-hidden />
          <span>{firstRunText()}</span>{/* pre-walk review 2, S8: Home's list, one source */}
        </div>
      )}
      {waiting && <p className="mt-2 text-sm text-secondary" role="status" data-testid="g1e-setup-wait">{GRANT_WAIT_TEXT}</p>}
      {error && <p className="mt-2 text-xs text-muted" role="status">Couldn't check setup. Showing the last result. {error}</p>}
      {!config.configured && (
        <p className="mt-2 text-sm text-secondary">
          Genie One Eval isn't configured: the job or the schema setting is missing. Runs can't start until both are set.
        </p>
      )}
      <div className="mt-3 space-y-2">
        {ready && setup?.pending.length ? (
          <p className="text-sm text-secondary" data-testid="g1e-setup-pending">{setupPendingText(setup.pending.length)}</p>
        ) : null}
        {group("needed", groups.needed.length + (config.configured ? 0 : 2), holds(groups.needed), <>
          {!config.configured && (
            <>
              <SettingRow ok={config.job_id != null} label="Job is deployed" />
              <SettingRow ok={Boolean(config.catalog && config.schema)} label={`Schema ${schemaLabel} is set`} />
            </>
          )}
          {rowsAndChips(groups.needed)}
        </>)}
        {group("improves", groups.improves.length, holds(groups.improves), rowsAndChips(groups.improves))}
        {groups.notUsed.length > 0 && group("not_used", groups.notUsed.length, false,
          groups.notUsed.map((item) => <NotUsedRow key={item.id} item={item} />))}
      </div>
      {!admin && requestSql !== "" && (
        <div className="mt-3" data-testid="g1e-setup-request">
          <Button variant="secondary" size="sm" aria-expanded={requestOpen} onClick={() => setRequestOpen((v) => !v)} data-testid="g1e-setup-request-access">
            Request access
          </Button>
          {requestOpen && (
            <>
              <p className="mt-2 text-sm text-secondary">Send these to a workspace admin to run. The app never grants anything.</p>
              <CopyableCodeBlock
                code={requestSql}
                copyLabel="Copy the GRANT statements"
                testId="g1e-setup-request-sql"
                onCopy={() => markCopied(grantable.map((g) => g.id))}
              />
            </>
          )}
        </div>
      )}
    </Card>
  )
}
