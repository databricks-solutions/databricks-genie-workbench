/**
 * Route flow (frame 09-pathmap route): the run's questions by domain, route and outcome, each column
 * summing to the run's questions, each band opening Questions filtered to it, and the computed line naming where most
 * wrong answers pass.
 */
import { cn } from "@/lib/utils"
import type { QuestionFilter } from "../../QuestionTable"
import { TermText } from "../shell/Term"
import { Card } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import {
  BANDS_BETWEEN, BANDS_D2R, BANDS_R2O, BAND_HEAD, COLUMN, HOTSPOT_LEAD, ROUTE_DEFINITION, bandFilterLabel, hotspotText, outcomeNote, routeFlowLine,
} from "./pathmap-copy"
import type { Band, BandPair, RouteFlow } from "./pathmap-model"

function Column({ id, title, bands, total, note, onOpen }: {
  id: "domain" | "route" | "outcome"
  title: string
  bands: readonly Band[]
  total: number
  note?: string
  onOpen: (filter: QuestionFilter) => void
}) {
  // One card per column, read top to bottom; each band's bar is its share of the run's questions (a width, no colour).
  return (
    <section aria-labelledby={`g1e-flow-${id}-title`} data-testid={`g1e-flow-${id}`}
      className={cn("border border-default bg-surface p-3", RADIUS.card)}>
      {/* W78 (F-120 10.3): each column card is a top-level section of the Path map tab, so an h2 under the page's h1. */}
      <h2 id={`g1e-flow-${id}-title`} className="font-medium text-primary">
        {id === "route" ? <TermText>{title}</TermText> : title} <span className={cn("text-muted", TYPE.small)}>({total})</span>
      </h2>
      {note && <p className={cn("mt-1 text-muted", TYPE.small)} data-testid={`g1e-flow-${id}-note`}>{note}</p>}
      <ul className="mt-3 space-y-2.5">
        {bands.map((b) => {
          const share = total > 0 ? Math.round((b.questionIds.length / total) * 100) : 0
          return (
            <li key={b.key} className="space-y-1">
              <div className={cn("flex items-baseline justify-between gap-3", TYPE.small)}>
                <button type="button" className="min-w-0 text-left text-accent underline underline-offset-4"
                  onClick={() => onOpen({ label: bandFilterLabel(title, b.label), questionIds: b.questionIds })}>{b.label}</button>
                {" "}<span className="shrink-0 tabular-nums text-primary">{b.questionIds.length}</span>
              </div>
              <span aria-hidden="true" className="block h-1.5 w-full bg-elevated" data-testid="g1e-flow-bar">
                <span className="block h-full bg-[var(--color-accent)]" style={{ width: `${share}%` }} />
              </span>
            </li>
          )
        })}
      </ul>
    </section>
  )
}

function Pairs({ label, from, to, pairs }: { label: string; from: string; to: string; pairs: readonly BandPair[] }) {
  return (
    <table aria-label={label} className={cn("w-full", TYPE.small)}>
      <thead>
        <tr>
          <th scope="col" className="text-left font-medium text-muted">{from}</th>
          <th scope="col" className="text-left font-medium text-muted">{to}</th>
          <th scope="col" className="text-right font-medium text-muted">{BAND_HEAD.questions}</th>
        </tr>
      </thead>
      <tbody>
        {pairs.map((p) => (
          <tr key={`${p.from}|${p.to}`}>
            <td>{p.from}</td><td>{p.to}</td><td className="text-right tabular-nums">{p.count}</td>
          </tr>
        ))}
      </tbody>
    </table>
  )
}

export function RouteFlowView({ flow, onOpenQuestions }: { flow: RouteFlow; onOpenQuestions: (filter: QuestionFilter) => void }) {
  return (
    <Card className="p-4" data-testid="g1e-route-flow">
      <p className={cn("text-muted", TYPE.small)} data-testid="g1e-flow-line"><TermText>{routeFlowLine(flow.total)}</TermText></p>
      {/* HW-3: the same sequence top to bottom, domain, then route, then outcome, joined by a rule. */}
      <div className="mt-3 space-y-3 border-l-2 border-default pl-4" data-testid="g1e-flow-sequence">
        <Column id="domain" title={COLUMN.domain} bands={flow.domain} total={flow.total} onOpen={onOpenQuestions} />
        <Column id="route" title={COLUMN.route} bands={flow.route} total={flow.total} onOpen={onOpenQuestions} />
        <Column id="outcome" title={COLUMN.outcome} bands={flow.outcome} total={flow.total} note={outcomeNote(flow.evaluable)} onOpen={onOpenQuestions} />
      </div>
      <details className="mt-4 border-t border-default pt-3" data-testid="g1e-flow-bands">
        <summary className="cursor-pointer font-medium text-primary">{BANDS_BETWEEN}</summary>
        <div className="mt-2 grid gap-4 md:grid-cols-2">
          <Pairs label={BANDS_D2R} from={BAND_HEAD.fromDomain} to={BAND_HEAD.toRoute} pairs={flow.domainToRoute} />
          <Pairs label={BANDS_R2O} from={BAND_HEAD.fromRoute} to={BAND_HEAD.toOutcome} pairs={flow.routeToOutcome} />
        </div>
      </details>
      <p className={cn("mt-3 text-primary", TYPE.small)} data-testid="g1e-flow-definition">{ROUTE_DEFINITION}</p>
      <p className={cn("mt-2 text-primary", TYPE.small)} data-testid="g1e-flow-hotspot">
        <strong>{HOTSPOT_LEAD}</strong> {hotspotText(flow.hotspot, flow.off, flow.on)}
      </p>
    </Card>
  )
}
