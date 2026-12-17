/**
 * BH-1 phase 1 (a BH-1 brief): a benchmark's Settings: repeats, which personas ask it,
 * and the run cost limit. A generated benchmark's come from its scope, where they're stored today: its runs' repeats
 * and history, the run cost limit (RunSettings' runs part; one stored limit with the scope's generation until phase 2),
 * and the scope's personas (the persona registry is per scope; phase 2 makes it one shared list each benchmark picks
 * from). A benchmark with no scope has none of these stored: its runs ask the default repeats as the evaluation
 * identity, with no cost limit.
 */
import { useState } from "react"
import { Skeleton } from "@/components/ui/skeleton"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { getGenieOneEvalScope } from "@/lib/api"
import { DEFAULT_REPEATS } from "@/lib/genie-one-eval"
import { cn } from "@/lib/utils"
import { PersonaSetup } from "../../personas/PersonaSetup"
import { NON_ADMIN_TEXT, PERSONAS_HEADING } from "../../personas/personas-copy"
import { useLoad } from "../results/useLoad"
import { HISTORY_TEXT, RunSettings, type CostMessage } from "../scope-page/RunSettings"
import { Card } from "../shell/visual"
import { TYPE } from "../shell/visual-tokens"
import {
  NO_SCOPE_COST_TEXT, NO_SCOPE_PERSONAS_TEXT, PERSONAS_FROM_SCOPE_TEXT, SETTINGS_LOAD_ERROR_TEXT,
} from "./benchmark-settings-view"

export function BenchmarkSettings({ access, scopeId, onForbidden }: {
  access: GenieOneEvalAccess
  /** A generated benchmark's scope; null for any other. */
  scopeId: string | null
  onForbidden: () => void
}) {
  const admin = access.config?.caller_is_admin
  if (scopeId == null) {
    return (
      <div className="space-y-4" data-testid="g1e-benchmark-settings" data-state="no-scope">
        <Card className="p-4" data-testid="g1e-benchmark-settings-runs">
          <h2 className={TYPE.h3}>Runs</h2>
          <dl className={cn("mt-2 grid grid-cols-[10rem_1fr] gap-y-2", TYPE.table)}>
            <dt className="font-medium text-secondary">Repeats</dt><dd data-testid="g1e-benchmark-settings-repeats">{DEFAULT_REPEATS}</dd>
            <dt className="font-medium text-secondary">History</dt><dd>{HISTORY_TEXT}</dd>
            <dt className="font-medium text-secondary">Run cost limit</dt><dd data-testid="g1e-benchmark-settings-cost">{NO_SCOPE_COST_TEXT}</dd>
          </dl>
        </Card>
        <Card className="space-y-2 p-4" data-testid="g1e-benchmark-settings-personas">
          <h2 className={TYPE.h3}>{PERSONAS_HEADING}</h2>
          <p className={cn("text-secondary", TYPE.small)}>{NO_SCOPE_PERSONAS_TEXT}</p>
        </Card>
      </div>
    )
  }
  return <ScopedSettings scopeId={scopeId} admin={admin} onForbidden={onForbidden} />
}

function ScopedSettings({ scopeId, admin, onForbidden }: { scopeId: string; admin: boolean | undefined; onForbidden: () => void }) {
  const [load, retry] = useLoad(`benchmark-settings:${scopeId}`, () => getGenieOneEvalScope(scopeId), onForbidden)
  const [message, setMessage] = useState<CostMessage | null>(null)
  if (load.status === "loading") return <Skeleton className="h-40 w-full" data-testid="g1e-benchmark-settings-loading" />
  if (load.status !== "ready") {
    return <Card className="p-4 text-secondary" role="alert" data-testid="g1e-benchmark-settings-error">{SETTINGS_LOAD_ERROR_TEXT}</Card>
  }
  return (
    <div className="space-y-4" data-testid="g1e-benchmark-settings" data-state="ready">
      <RunSettings scope={load.data} admin={admin} message={message} onMessage={setMessage} onSaved={retry} part="runs" />
      <Card className="space-y-3 p-4" data-testid="g1e-benchmark-settings-personas">
        <div>
          <h2 className={TYPE.h3}>{PERSONAS_HEADING}</h2>
          <p className={cn("mt-1 text-secondary", TYPE.small)}>{PERSONAS_FROM_SCOPE_TEXT}</p>
        </div>
        {admin === false && <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-personas-non-admin">{NON_ADMIN_TEXT}</p>}
        <PersonaSetup scopeId={scopeId} canEdit={admin === true} onForbidden={onForbidden} scopeLocked />
      </Card>
    </div>
  )
}
