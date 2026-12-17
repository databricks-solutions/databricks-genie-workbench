/**
 * CM-5 (b): the Coverage tab's table "the expected sources missed most" (missed-sources.ts): a source, its layer, how
 * many questions missed it, and a link that opens those questions. The rows are the scope's newest finished run's
 * estate reply, the same one the estate map draws. The link opens that run's Questions filtered to the missing ones;
 * the Compare view is the question panel's third view.
 */
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import type { RunMap } from "@/types"
import type { QuestionFilter } from "../../QuestionTable"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { MAP_BANDS, bandOf } from "./map-layers"
import { MISSED_NONE, MISSED_NOTE, MISSED_SHOWN, MISSED_TITLE, missedCompareLabel, missedSourcesOf } from "./missed-sources"

const COLUMNS = ["Source", "Layer", "Missed by"] as const

export function MissedSources({ runId, map, onOpenQuestions }: {
  runId: string
  map: RunMap
  /** Opens the run's Questions filtered to these questions (the question panel's Compare is one toggle in). */
  onOpenQuestions: (runId: string, filter: QuestionFilter) => void
}) {
  const rows = missedSourcesOf(map)
  const shown = rows.slice(0, MISSED_SHOWN)
  return (
    <section className="space-y-2" aria-labelledby="g1e-missed-title" data-testid="g1e-missed-sources">
      <h2 id="g1e-missed-title" className="font-medium text-primary">{MISSED_TITLE}</h2>
      <p className={cn("text-muted", TYPE.small)}>{MISSED_NOTE}</p>
      {rows.length === 0 ? (
        <p className="text-secondary" role="status" data-testid="g1e-missed-none">{MISSED_NONE}</p>
      ) : (
        <div className={cn("overflow-x-auto border border-default", RADIUS.card)}>
          <table className={cn("w-full", TYPE.small)} data-testid="g1e-missed-table">
            <thead>
              <tr className="border-b border-default text-left text-muted">
                {COLUMNS.map((c) => <th key={c} scope="col" className="px-3 py-2 font-medium">{c}</th>)}
                <th scope="col" className="px-3 py-2"><span className="sr-only">Questions</span></th>
              </tr>
            </thead>
            <tbody>
              {shown.map((row) => (
                <tr key={row.id} className="border-b border-default last:border-b-0" data-testid="g1e-missed-row">
                  <th scope="row" className="px-3 py-2 text-left font-medium text-primary">{row.label}</th>
                  <td className="px-3 py-2 text-secondary">{MAP_BANDS[bandOf(row.layer)].label}</td>
                  <td className="px-3 py-2 tabular-nums text-secondary">{row.missed}</td>
                  <td className="px-3 py-2 text-right">
                    <Button variant="secondary" size="sm" aria-label={`${missedCompareLabel(row.missed)} that missed ${row.label}`}
                      onClick={() => onOpenQuestions(runId, { label: `Missed: ${row.label}`, questionIds: row.questionIds })}>
                      {missedCompareLabel(row.missed)}
                    </Button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {rows.length > shown.length && (
        <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-missed-more">
          {`Showing the ${shown.length} most missed of ${rows.length}.`}
        </p>
      )}
    </section>
  )
}
