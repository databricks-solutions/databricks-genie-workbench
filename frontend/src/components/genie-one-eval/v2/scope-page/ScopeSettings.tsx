/**
 * A scope's Settings tab (a2; ux-spec Screen 14, prototype `#/scope/settings`): the scope's own
 * settings, on the screens built for them. Its name and definition, as its latest version holds them, with Edit
 * scope (the New scope wizard on this scope); its run settings the backend holds (RunSettings, lane Q27b: repeats and
 * history clearing read only, the cost limit an admin edits); its owners (F-104's Owners section in scope mode); and its personas
 * (the one persona setup, PersonaSetup, fixed to this scope: no scope picker, as the wizard's Access step mounts it).
 */
import { useState, type ReactNode } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { getGenieOneEvalScope, resolveGenieOneEvalScope, saveGenieOneEvalScope } from "@/lib/api"
import { isNotFound, plainErrorWords } from "@/lib/genie-one-eval"
import {
  SCOPES_NOT_BUILT_TEXT, SCOPE_NOT_FOUND_TEXT, adoptResolve, adoptVersionRef, browserTimeZone, planRecheckText, routeErrorOf, scopeErrorText, scopeInputFrom,
} from "@/lib/genie-one-eval-scope"
import { SCOPE_SAVE_ERROR_TEXT } from "../../scope/scope-copy"
import { cn } from "@/lib/utils"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import type { Scope } from "@/types"
import { OwnersSection } from "../../owners/OwnersSection"
import { PERSONAS_HEADING } from "../../personas/personas-copy"
import { useLoad } from "../results/useLoad"
import { RunSettings } from "./RunSettings"
import type { CostMessage } from "./RunSettings"
import { Card, PageHead } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"

export const SCOPE_SETTINGS_ERROR_TEXT = "Couldn't load this scope's settings."
export const SCOPE_SETTINGS_PERSONAS_INTRO = "Who this scope's runs ask Genie One as, besides the asking group a run names."
/** BH-1 phase 1: who asks a benchmark is its own setting; a generated one shows its scope's personas there for now. */
export const SCOPE_SETTINGS_PERSONAS_MOVED = "Who asks Genie One for this scope's benchmark is set on that benchmark's Settings."

const plural = (n: number, one: string) => `${n} ${one}${n === 1 ? "" : "s"}`

/** "2 domains (Finance, Sales) · 41 assets · 1 exclusion": the prototype's Definition row; a count of none is left out. */
function definitionText(scope: Scope): string {
  const d = scope.definition
  const domains = Array.isArray(d.domains) ? d.domains : []
  const names = domains.map((x) => x.name ?? x.tag_key)
  const assets = Array.isArray(scope.resolution?.assets) ? scope.resolution.assets.length : (Array.isArray(d.assets) ? d.assets.length : 0)
  const excludes = Array.isArray(d.excludes) ? d.excludes.length : 0
  return [
    ...(domains.length > 0 ? [`${plural(domains.length, "domain")} (${names.join(", ")})`] : []),
    plural(assets, "asset"),
    ...(excludes > 0 ? [plural(excludes, "exclusion")] : []),
  ].join(" · ")
}

/** Every IANA zone the browser knows, the browser's own first; just the browser's (or UTC) where it can't list them. */
function timeZones(): string[] {
  const own = browserTimeZone()
  let all: string[] = []
  try {
    const list = (Intl as { supportedValuesOf?: (key: string) => string[] }).supportedValuesOf?.("timeZone")
    all = Array.isArray(list) ? list : []
  } catch {
    all = []
  }
  const rest = all.filter((z) => z !== own)
  return own != null ? [own, ...rest] : rest.length > 0 ? rest : ["UTC"]
}

export const TIMEZONE_NOTE_TEXT = "Generate needs a time zone to pin relative dates such as \"last quarter\"."

/**
 * a scope saved with no time zone (a browser that reported none) gets one here: the
 * whole definition saved as the next version with the zone picked, then resolved, as the cost limit's save is.
 */
function TimeZoneSetter({ scope, onSaved, setMessage }: { scope: Scope; onSaved: () => void; setMessage: (text: string | null) => void }) {
  const [zones] = useState(timeZones)
  const [zone, setZone] = useState(zones[0])
  const [saving, setSaving] = useState(false)
  const d = scope.definition
  const save = async () => {
    if (saving) return
    setSaving(true)
    setMessage(null)
    const screen = { domains: d.domains, assets: d.assets, ...(Object.hasOwn(d, "excludes") ? { excludes: d.excludes } : {}) }
    const saved = scope.version + 1
    try {
      const reply = await saveGenieOneEvalScope(scope.scope_id, { definition: { ...scopeInputFrom(d, screen), user_timezone: zone } })
      if (!reply.built || !adoptVersionRef(reply.data, scope.scope_id, saved)) return setMessage(SCOPE_CHANGED_TEXT)
      let text = `Saved as scope version ${saved}, but it couldn't be resolved again. Open Edit scope and save it to resolve it.`
      try {
        const resolved = await resolveGenieOneEvalScope(scope.scope_id)
        // The resolve is stored on the saved version itself.
        if (resolved.built && adoptResolve(resolved.data, scope.scope_id, saved)) text = `Saved as scope version ${saved}.`
      } catch {
        // The zone is saved; the message says the resolve didn't follow.
      }
      setMessage(text)
      onSaved()
    } catch (err) {
      const error = routeErrorOf(err, "saveScope")
      setMessage(error ? scopeErrorText(error, SCOPE_SAVE_ERROR_TEXT) : `${SCOPE_SAVE_ERROR_TEXT} ${plainErrorWords(err, "")}`.trim())
    } finally {
      setSaving(false)
    }
  }
  return (
    <div className="flex flex-col items-end gap-1">
      <div className="flex flex-wrap items-center justify-end gap-2">
        <select className={cn("border border-default bg-surface px-2 py-1 text-primary", TYPE.small)} value={zone}
          onChange={(e) => setZone(e.target.value)} aria-label="Time zone" data-testid="g1e-scope-settings-timezone-pick">
          {zones.map((z) => <option key={z} value={z}>{z}</option>)}
        </select>
        <Button variant="secondary" size="sm" onClick={save} disabled={saving} data-testid="g1e-scope-settings-timezone-save">Save time zone</Button>
      </div>
      <p className={cn("text-muted", TYPE.small)}>{TIMEZONE_NOTE_TEXT}</p>
    </div>
  )
}

const SCOPE_CHANGED_TEXT = "This scope changed since it was read. Load it again before setting its time zone."

export interface ScopeSettingsProps {
  access: GenieOneEvalAccess
  scopeId: string
  /** Edit scope: the New scope wizard on this scope, at its first step. */
  onEditScope: () => void
  onForbidden: () => void
}

export function ScopeSettings({ access, scopeId, onEditScope, onForbidden }: ScopeSettingsProps) {
  const [load, retry] = useLoad(`scope-settings:${scopeId}`, () => getGenieOneEvalScope(scopeId), onForbidden)
  // The cost limit's save message outlives the reload its save starts.
  const [costMessage, setCostMessage] = useState<CostMessage | null>(null)
  // So does the time zone's.
  const [zoneMessage, setZoneMessage] = useState<string | null>(null)
  const scope = load.status === "ready" && load.data?.scope_id === scopeId ? load.data : null
  const admin = access.config?.caller_is_admin
  const head = (
    <PageHead
      title="Settings"
      titleTestId="g1e-scope-title"
      actions={scope && <span className={cn("text-muted", TYPE.small)} data-testid="g1e-scope-settings-version">Scope version {scope.version}</span>}
    />
  )
  if (load.status === "loading") {
    return <div className="space-y-4" data-testid="g1e-scope-settings" data-state="loading" aria-busy="true">{head}<Skeleton className="h-40 w-full" /></div>
  }
  if (load.status === "not_built" || (load.status === "error" && isNotFound(load.error)) || (load.status === "ready" && scope == null)) {
    return (
      <div className="space-y-4" data-testid="g1e-scope-settings" data-state="empty">
        {head}
        <Card className="p-5 text-secondary">{load.status === "not_built" ? SCOPES_NOT_BUILT_TEXT : SCOPE_NOT_FOUND_TEXT}</Card>
      </div>
    )
  }
  if (load.status === "error") {
    return (
      <div className="space-y-4" data-testid="g1e-scope-settings" data-state="error">
        {head}
        <Card className="flex flex-wrap items-center gap-3 p-5" role="alert" data-testid="g1e-scope-settings-error">
          <p className="text-secondary">{SCOPE_SETTINGS_ERROR_TEXT} {plainErrorWords(load.error, "")}</p>
          <Button variant="secondary" size="sm" onClick={retry}>Try again</Button>
        </Card>
      </div>
    )
  }
  const d = scope!.definition
  const rubric = Array.isArray(d.rubric_items) ? d.rubric_items : []
  const row = (label: string, value: ReactNode, action?: ReactNode) => (
    <tr className="border-t border-default first:border-t-0">
      <th scope="row" className="w-40 py-2 pr-3 text-left align-top font-medium text-secondary">{label}</th>
      <td className="py-2 text-primary">{value}</td>
      <td className="py-2 pl-3 text-right align-top">{action}</td>
    </tr>
  )
  return (
    <div className="space-y-4" data-testid="g1e-scope-settings" data-state="ready">
      {head}
      {/* Lane M24j follow-up (api 1.153): a saved plan a resolve changed under isn't generated from until it's saved again. */}
      {scope!.plan?.needs_recheck === true && (
        <p className={cn("border border-warning bg-warning/5 p-3 text-primary", RADIUS.control)} role="note" data-testid="g1e-scope-settings-plan-recheck">
          {planRecheckText(scope!.plan)}
        </p>
      )}
      <Card className="p-4" data-testid="g1e-scope-settings-definition-card">
        <h2 className={TYPE.h3}>Definition</h2>
        <table className={cn("mt-2 w-full", TYPE.table)}>
          <tbody>
            {row("Name", <span data-testid="g1e-scope-settings-name">{d.name}</span>,
              <Button variant="secondary" size="sm" onClick={onEditScope} data-testid="g1e-scope-settings-edit">Edit scope</Button>)}
            {row("What it covers", <span data-testid="g1e-scope-settings-definition">{definitionText(scope!)}</span>)}
            {row("Timezone", <>
              <span data-testid="g1e-scope-settings-timezone">{d.user_timezone ?? "Not set"}</span>
              {zoneMessage && <p className={cn("text-secondary", TYPE.small)} role="status" data-testid="g1e-scope-settings-timezone-message">{zoneMessage}</p>}
            </>, d.user_timezone == null ? <TimeZoneSetter scope={scope!} onSaved={retry} setMessage={setZoneMessage} /> : undefined)}
            {row("Rubric", <span data-testid="g1e-scope-settings-rubric">{rubric.length > 0 ? rubric.join("; ") : "None"}</span>)}
          </tbody>
        </table>
        <p className={cn("mt-2 text-muted", TYPE.small)}>Edit scope opens it in the New scope wizard; a change saves as a new version.</p>
      </Card>
      {/* BH-1 phase 1 (the lead's BH-1 brief, 2026-12-06): a scope keeps its definition, its generation's cost limit and its
          owners; its runs' repeats and run cost limit, and the personas that ask, are its benchmark's Settings now. */}
      <RunSettings scope={scope!} admin={admin} message={costMessage} onMessage={setCostMessage} onSaved={retry} part="generation" />
      <OwnersSection scope={{ owners: Array.isArray(d.owners) ? d.owners : [], createdBy: scope!.created_by }} />
      <Card className="space-y-1 p-4" data-testid="g1e-scope-settings-personas-moved">
        <h2 className={TYPE.h3}>{PERSONAS_HEADING}</h2>
        <p className={cn("text-secondary", TYPE.small)}>{SCOPE_SETTINGS_PERSONAS_MOVED}</p>
      </Card>
    </div>
  )
}
