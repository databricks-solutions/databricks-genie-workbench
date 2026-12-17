/**
 * A scope's Fixes tab (a2): the Fixes list in its scope mode, over the scope's finished runs
 * (GET /runs?scope_id, each run's recommendations), never a retest's or one still going. Like a run's Fixes tab, it
 * waits for the newest runs too, for each retest's run before and the set's must-never-break run.
 */
import { useMemo } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { plainErrorWords } from "@/lib/genie-one-eval"
import { scopeFixesFromLine } from "@/lib/genie-one-eval-fixes"
import type { RunSummary } from "@/types"
import { useSets } from "../home/useSets"
import { Fixes } from "./Fixes"
import type { FixesProps } from "./Fixes"
import { Card } from "../shell/visual"

export function FixesForScope({ scopeRuns, onOpenQuestions, onRunsChanged, onForbidden }: {
  /** The scope's finished runs (scopeFixRuns), newest first; at least one. */
  scopeRuns: readonly RunSummary[]
  onOpenQuestions: FixesProps["onOpenQuestions"]
  /** A retest started: the scope's runs should be read again. */
  onRunsChanged: () => void
  onForbidden: () => void
}) {
  const data = useSets(onForbidden)
  // The newest runs, as Home lists them, with the scope's own: a retest of one of its fixes is among them.
  const runs = useMemo(() => {
    const ids = new Set(data.runs.map((r) => r.run_id))
    return [...data.runs, ...scopeRuns.filter((r) => !ids.has(r.run_id))]
  }, [data.runs, scopeRuns])
  if (data.loading) return <Skeleton className="h-40 w-full" data-testid="g1e-fixes-loading" />
  if (data.error != null) {
    return (
      <Card className="space-y-3 p-6" role="alert" data-testid="g1e-fixes-error">
        <p className="text-danger-foreground">Couldn't load the runs the fixes compare with. {plainErrorWords(data.error, "")}</p>
        <Button onClick={data.reload} data-testid="g1e-fixes-retry">Try again</Button>
      </Card>
    )
  }
  return (
    <Fixes
      run={scopeRuns[0]}
      scopeRuns={scopeRuns}
      runs={runs}
      groups={data.groups}
      fromLine={scopeFixesFromLine(scopeRuns)}
      onOpenQuestions={onOpenQuestions}
      onRunsChanged={() => { data.refresh(); onRunsChanged() }}
      onForbidden={onForbidden}
    />
  )
}
