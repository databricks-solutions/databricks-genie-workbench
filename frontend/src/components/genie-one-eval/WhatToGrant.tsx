/**
 * SU-1 (c): Setup's one "What to grant" section. It gathers, from the existing generators only: the
 * app service principal's grant rows (their grant_sql, from GET /config), the trace table's statements when it is set (or
 * what turning it on needs, when it's off), the default asking group's role steps as words, and a link per scope to its
 * Access step, where its data grants are one combined block. Copy-all copies the SQL lines only.
 */
import { useEffect, useState } from "react"
import { Button } from "@/components/ui/button"
import { buildAppRouteUrl, scopeStepRoute } from "@/lib/navigation"
import { getGenieOneEvalDefaultAskingGroup, getGenieOneEvalTraceTable, listGenieOneEvalScopes } from "@/lib/api"
import { grantLetsText } from "@/lib/genie-one-eval-setup"
import type { DefaultAskingGroupSetting, GenieOneEvalConfig, GrantStatus, ScopeSummary, TraceTableSetting } from "@/types"
import { traceGrantText } from "./trace-table-copy"
import {
  ACT_AS_STEP_TEXT, APP_GRANTS_HEAD, ASKING_GROUP_HEAD, ENTITLEMENTS_STEP_TEXT, NO_DEFAULT_TEXT, SCOPE_CATALOG_NOTE,
  SCOPE_LINKS_TEXT, SQL_COPY_LABEL, SQL_HEAD, SQL_NEEDS_ADMIN_TEXT, WHAT_TO_GRANT_TITLE, appGrantRows, isSqlLine,
  namesScopeCatalog, sqlLinesOf,
} from "./what-to-grant-copy"

/** A row's words: what it lets you do, and for a non-SQL row, its instruction as the generator wrote it. */
function WordRow({ grant }: { grant: GrantStatus }) {
  return (
    <li className="text-sm text-secondary" data-testid={`g1e-what-grant-row-${grant.id}`}>
      {grantLetsText(grant)}
      {grant.grant_sql ? <span className="block text-xs text-muted">{grant.grant_sql}</span> : null}
    </li>
  )
}

export function WhatToGrant({ config, admin }: { config: GenieOneEvalConfig; admin: boolean }) {
  const [trace, setTrace] = useState<TraceTableSetting | null>(null)
  const [defaultGroup, setDefaultGroup] = useState<DefaultAskingGroupSetting | null>(null)
  const [scopes, setScopes] = useState<ScopeSummary[]>([])
  const [copied, setCopied] = useState(false)

  useEffect(() => {
    let live = true
    // Each read is its own line's, read in a promise: a failed one leaves that part out, never the section or the page
    const read = <T,>(load: () => Promise<T>, apply: (value: T) => void) => {
      Promise.resolve().then(load).then((value) => { if (live) apply(value) }, () => {})
    }
    read(() => getGenieOneEvalTraceTable(), setTrace)
    read(() => getGenieOneEvalDefaultAskingGroup(), setDefaultGroup)
    read(() => listGenieOneEvalScopes(), (r) => setScopes(r.built ? r.data : []))
    return () => { live = false }
  }, [])

  const rows = appGrantRows(config)
  const sqlRows = rows.filter((g) => isSqlLine(g.grant_sql))
  const wordRows = rows.filter((g) => !isSqlLine(g.grant_sql))
  const askingRows = config.grants.filter((g) => g.identity === "asking_group" && g.status !== "ok")
  const lines = sqlLinesOf(config, trace, admin)
  const groupName = defaultGroup?.group_name ?? null

  const copy = () => {
    void navigator.clipboard?.writeText(lines.join("\n"))
    setCopied(true)
  }

  return (
    <section className="mt-3 space-y-4 rounded-md border border-default px-3 py-3" data-testid="g1e-what-grant">
      <h2 className="text-sm font-semibold text-primary">{WHAT_TO_GRANT_TITLE}</h2>

      <div className="space-y-1" data-testid="g1e-what-grant-app">
        <h3 className="text-sm font-medium text-primary">{APP_GRANTS_HEAD}</h3>
        {rows.length === 0 ? (
          <p className="text-sm text-secondary">In place: nothing for the app to be granted.</p>
        ) : (
          <ul className="list-disc space-y-1 pl-5">
            {wordRows.map((g) => <WordRow key={g.id} grant={g} />)}
            {sqlRows.map((g) => <li key={g.id} className="text-sm text-secondary" data-testid={`g1e-what-grant-row-${g.id}`}>{grantLetsText(g)}</li>)}
          </ul>
        )}
      </div>

      {trace != null && (
        <div className="space-y-1" data-testid="g1e-what-grant-trace">
          <h3 className="text-sm font-medium text-primary">Trace table</h3>
          {/* W11: what runs read, from the setting's reads, in the Trace table field's own words */}
          <p className="text-sm text-secondary">{traceGrantText(trace)}</p>
        </div>
      )}

      <div className="space-y-1" data-testid="g1e-what-grant-default">
        <h3 className="text-sm font-medium text-primary">{ASKING_GROUP_HEAD}</h3>
        {groupName ? (
          <>
            <p className="text-sm text-primary">{groupName}</p>
            <ul className="list-disc space-y-1 pl-5 text-sm text-secondary">
              <li>{ACT_AS_STEP_TEXT}</li>
              <li>{ENTITLEMENTS_STEP_TEXT}</li>
              {askingRows.map((g) => <li key={g.id}>{g.grant_sql}</li>)}
            </ul>
          </>
        ) : (
          <p className="text-sm text-secondary">{NO_DEFAULT_TEXT}</p>
        )}
      </div>

      {lines.length > 0 && (
        <div className="space-y-2" data-testid="g1e-what-grant-sql-block">
          <h3 className="text-sm font-medium text-primary">{SQL_HEAD}</h3>
          {admin ? (
            <>
              <pre className="max-h-48 overflow-auto whitespace-pre-wrap rounded bg-sunken p-3 text-xs" data-testid="g1e-what-grant-sql">
                {lines.join("\n")}
              </pre>
              {namesScopeCatalog(lines) && (
                <p className="text-xs text-muted" data-testid="g1e-what-grant-scope-catalog-note">{SCOPE_CATALOG_NOTE}</p>
              )}
              <Button size="sm" variant="secondary" onClick={copy} data-testid="g1e-what-grant-copy-sql">
                {copied ? "Copied" : SQL_COPY_LABEL}
              </Button>
            </>
          ) : (
            <p className="text-sm text-secondary">{SQL_NEEDS_ADMIN_TEXT}</p>
          )}
        </div>
      )}

      {scopes.length > 0 && (
        <div className="space-y-1" data-testid="g1e-what-grant-scopes">
          <p className="text-sm text-secondary">{SCOPE_LINKS_TEXT}</p>
          <ul className="flex flex-wrap gap-3">
            {scopes.map((s) => (
              <li key={s.scope_id}>
                <a
                  className="text-sm text-accent underline-offset-4 hover:underline"
                  href={buildAppRouteUrl(scopeStepRoute(s.scope_id, "access"), window.location.href)}
                  data-testid="g1e-what-grant-scope-link"
                >
                  Access for {s.name ?? s.scope_id}
                </a>
              </li>
            ))}
          </ul>
        </div>
      )}
    </section>
  )
}
