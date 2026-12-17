import { Fragment } from "react"
import { countText } from "@/lib/genie-one-eval-scope"
import { cn } from "@/lib/utils"
import { LevelExplainerLink } from "../v2/levels/LevelExplainer"
import { LevelMarker } from "../v2/levels/LevelMarker"
import { TermText } from "../v2/shell/Term"
import { TYPE } from "../v2/shell/visual-tokens"
import { forecastReasonText } from "./forecast-reason-copy"
import { coverageGapText, type ForecastPart, type PlanSelection } from "./plan-view"

/** A single-level row already has its count in Total. In mixed rows each count stays with its own explanation. */
export function ForecastParts({ parts, row = false }: { parts: ForecastPart[]; row?: boolean }) {
  if (!parts.length) return <span className="text-muted">—</span>
  return parts.map(({ word, count, reasons, codes }) => (
    <Fragment key={word ?? "unknown"}>
      <span className={cn("tabular-nums text-primary", row && "block")} data-testid="g1e-plan-forecast-part">
        {(!row || parts.length > 1) && `${countText(count)} `}
        {word != null ? <LevelMarker word={word} /> : row && codes.length ? codes.join(", ") : "Unknown"}
      </span>
      {row && reasons.map((reason) => (
        <span key={reason} className={cn("block wrap-anywhere whitespace-normal text-secondary", TYPE.small)} data-testid="g1e-plan-row-key-reason">
          {forecastReasonText(reason)}
        </span>
      ))}
    </Fragment>
  ))
}

export function PlanForecast({ selection, allShown }: { selection: PlanSelection; allShown: boolean }) {
  const { forecast, topics, rows, gaps, canRaise, itemised } = selection
  const other = (part: ForecastPart) => part.word === "handoff" || part.word === "not_scored"
  const levels = forecast.filter((part) => !other(part))
  const checks = forecast.filter(other)
  const hasDefinition = levels.some(({ word }) => word === "certified" || word === "defined")
  const hasInferred = levels.some(({ word }) => word === "inferred")
  const hiddenGap = !allShown && rows.slice(itemised).some((row) => row.count === 0)
  const gap = coverageGapText(gaps.map((row) => row.name), hiddenGap, canRaise)
  return (
    <>
      {forecast.length > 0 && (
        <div className="flex min-w-0 flex-wrap items-center gap-x-3 gap-y-1" data-testid="g1e-plan-forecast">
          {levels.length > 0 && (
            <>
              <span className={TYPE.h4}><TermText>Ground truth forecast</TermText></span>
              <ForecastParts parts={levels} />
            </>
          )}
          {checks.length > 0 && (
            <>
              <span className={TYPE.h4}>Other checks</span>
              <ForecastParts parts={checks} />
            </>
          )}
          <LevelExplainerLink />
        </div>
      )}
      {(hasDefinition || hasInferred) && (
        <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-plan-level-guide">
          {hasDefinition && "Certified and Defined use business definitions. "}
          {hasInferred && "Check Inferred calculations and sources in Review. Inferred questions don’t count toward the headline score."}
        </p>
      )}
      {topics.length > 0 && (
        <p className="text-secondary wrap-anywhere" data-testid="g1e-plan-topics">
          <span className={TYPE.h4}>Planned topics</span>{" "}{topics.join(" · ")}
        </p>
      )}
      {gap && <p className="text-primary wrap-anywhere" role="note" data-testid="g1e-plan-gap">{gap}</p>}
    </>
  )
}

/** The same row counts as the editor, grouped by level for the read-only estimate details. */
export function ForecastBreakdown({ selection }: { selection: PlanSelection }) {
  if (!selection.forecast.length) return null
  return (
    <div className={cn("min-w-0 space-y-1 text-secondary", TYPE.small)} data-testid="g1e-plan-breakdown">
      <p><TermText>These are planned questions, not the number that will pass checks. Certified or Defined describes the basis for an expected answer, not whether Genie will get it right.</TermText></p>
      <ul className="space-y-1">
        {selection.forecast.map((part) => {
          const assets = selection.rows.flatMap((row) => {
            const selected = row.parts.find(({ word }) => word === part.word)
            return selected ? [`${row.name} (${countText(selected.count)})`] : []
          })
          return (
            <li key={part.word ?? "unknown"} className="wrap-anywhere">
              <ForecastParts parts={[part]} /> {assets.join(" · ")}
            </li>
          )
        })}
      </ul>
      {selection.extras > 0 && <p>The estimate also includes the separate counts under Also.</p>}
    </div>
  )
}
