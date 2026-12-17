import { useState } from "react"
import { Button } from "@/components/ui/button"
import { listGenieOneEvalScopes } from "@/lib/api"
import { isScopeSummaryRow } from "@/lib/genie-one-eval-scope"
import { shortId } from "@/lib/genie-one-eval-scope-assets"
import { cn } from "@/lib/utils"
import { useLoad } from "../v2/results/useLoad"
import { Card } from "../v2/shell/visual"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"
import { Loaded, PersonaSetup } from "./PersonaSetup"
import {
  NEW_SCOPE_FOR_PERSONAS_LABEL,
  NON_ADMIN_TEXT,
  NO_SCOPES_FOR_PERSONAS_TEXT,
  PERSONAS_HEADING,
  PERSONAS_INTRO,
  SCOPES_LOAD_FAILED_TEXT,
  SCOPE_CHOOSER_LABEL,
} from "./personas-copy"

export const PERSONAS_SECTION_ID = "g1e-personas"

interface PersonasSectionProps {
  /** `GET /config`'s caller_is_admin: false hides save and add (a stale true still meets the PUT's 403). */
  admin?: boolean
  /** A 403 on a read: the page's no-access state. */
  onForbidden: () => void
  now?: number
  /** opens New scope from the empty state; absent, the empty state is text only. */
  onNewScope?: () => void
}

const small = cn("text-secondary", TYPE.small)

/**
 * Personas on the Setup page (a 2026-11-24 ruling on AC-WI-M3-21.3's "is shown"). Personas
 * belong to a scope, so a chooser over `GET /scopes` picks one; for it the one persona setup (PersonaSetup),
 * which the scope wizard's Access step mounts too.
 */
export function PersonasSection({ admin, onForbidden, now, onNewScope }: PersonasSectionProps) {
  const [scopesLoad, retryScopes] = useLoad("persona-scopes", () => listGenieOneEvalScopes(), onForbidden)
  const [chosen, setChosen] = useState<string | null>(null)
  return (
    <Card id={PERSONAS_SECTION_ID} className="min-w-0 wrap-anywhere" data-testid="g1e-personas" data-admin={admin === true}>
      <h2 className={TYPE.h2}>{PERSONAS_HEADING}</h2>
      <p className={cn("mt-1", small)}>{PERSONAS_INTRO}</p>
      <div className="mt-3 space-y-4">
        <Loaded load={scopesLoad} testId="g1e-personas-scopes" failedText={SCOPES_LOAD_FAILED_TEXT} onRetry={retryScopes}>
          {(rows) => {
            const names = new Map((Array.isArray(rows) ? rows : []).filter(isScopeSummaryRow)
              .map((r) => [r.scope_id, r.name?.trim() || `Scope ${shortId(r.scope_id)}`]))
            const ids = [...names.keys()]
            if (ids.length === 0) {
              return (
                <div className="flex flex-wrap items-center gap-3">
                  <p className="text-secondary" data-testid="g1e-personas-no-scopes">{NO_SCOPES_FOR_PERSONAS_TEXT}</p>
                  {onNewScope != null && (
                    <Button variant="secondary" size="sm" onClick={onNewScope} data-testid="g1e-personas-new-scope">
                      {NEW_SCOPE_FOR_PERSONAS_LABEL}
                    </Button>
                  )}
                </div>
              )
            }
            const scopeId = chosen != null && ids.includes(chosen) ? chosen : ids[0]
            return (
              <>
                <div className="flex flex-wrap items-center gap-2">
                  <label htmlFor="g1e-personas-scope" className="font-medium text-primary">{SCOPE_CHOOSER_LABEL}</label>
                  <select
                    id="g1e-personas-scope"
                    className={cn("h-8 min-w-0 max-w-full border border-default bg-surface px-2 text-primary", RADIUS.control)}
                    value={scopeId}
                    onChange={(e) => setChosen(e.target.value)}
                    data-testid="g1e-personas-scope"
                  >
                    {ids.map((id) => <option key={id} value={id}>{names.get(id)}</option>)}
                  </select>
                </div>
                {admin !== true && <p className={small} data-testid="g1e-personas-non-admin">{NON_ADMIN_TEXT}</p>}
                {/* Pre-walk review 2, S15: edit only once /config says admin; the PUT's 403 stays the backstop */}
                <PersonaSetup key={scopeId} scopeId={scopeId} canEdit={admin === true} onForbidden={onForbidden} now={now} />
              </>
            )
          }}
        </Loaded>
      </div>
    </Card>
  )
}
