import { Fragment, type ReactNode } from "react"
import {
  COST_ACTUAL_LABEL,
  COST_NONE_TEXT,
  COST_NOT_ATTRIBUTABLE_TEXT,
  costActualText,
  graderCallCount,
  statementCount,
  type CostReason,
} from "@/lib/genie-one-eval"
import type { RunCost as RunCostData } from "@/types"
import { cn } from "@/lib/utils"
import type { GrantLinks } from "../../QuestionTable"
import { TYPE } from "../shell/visual-tokens"

interface RunCostProps extends GrantLinks {
  /** `Scorecard.cost`: null when the run recorded none. */
  cost: RunCostData | null
}

interface CostRowProps {
  label: string
  value: string
  detail: ReactNode
  testId: string
}

function CostRow({ label, value, detail, testId }: CostRowProps) {
  return (
    // The value column may shrink and wraps unbroken text: a reason is free text of any length.
    <div className="grid grid-cols-[12rem_minmax(0,1fr)] gap-2 py-1" data-testid={testId}>
      <dt className="text-secondary" data-testid={`${testId}-label`}>{label}</dt>
      <dd className="min-w-0 wrap-anywhere" data-testid={`${testId}-cell`}>
        <span className="font-medium text-primary" data-testid={`${testId}-value`}>{value}</span>
        {detail != null && <span className={cn("block text-muted", TYPE.small)} data-testid={`${testId}-detail`}>{detail}</span>}
      </dd>
    </div>
  )
}

/**
 * The part `actual_reason` names. A `no_access:` with a grant row reads "no
 * access to <object>" and links to that row (ux-spec missing-grant reasons).
 */
function CostReasonText({ reason, onOpenGrant }: { reason: CostReason; onOpenGrant?: (grantId: string) => void }) {
  const prefix = reason.component == null ? "" : `${reason.component}: `
  const { grant } = reason
  if (grant == null) return <>{prefix}{reason.text}</>
  const words = <>no access to <code className={cn(TYPE.code)}>{reason.text}</code></>
  return (
    <>
      {prefix}
      {onOpenGrant == null ? words : (
        <button
          type="button"
          className="text-left text-accent underline-offset-4 hover:underline"
          onClick={() => onOpenGrant(grant.id)}
          data-testid="g1e-overview-cost-grant"
          data-grant-id={grant.id}
        >
          {words}
        </button>
      )}
    </>
  )
}

/**
 * The run's cost, in the Summary's This run block (ux-spec "Run cost",
 * api 1.14): job compute and Genie One priced only when joined, with the part
 * that isn't named otherwise; warehouse and graders counted, never priced. No
 * line reads "Total", and an unknown cost never shows as 0.
 */
export function RunCost({ cost, grants = [], onOpenGrant }: RunCostProps) {
  const actual = cost == null ? null : costActualText(cost, grants)
  return (
    <div data-testid="g1e-overview-cost">
      {cost == null || actual == null ? (
        <p className="text-secondary" data-testid="g1e-overview-cost-none">{COST_NONE_TEXT}</p>
      ) : (
        <dl>
          <CostRow
            label={COST_ACTUAL_LABEL}
            value={actual.amount}
            detail={actual.reasons.length === 0 ? null : actual.reasons.map((reason, i) => (
              <Fragment key={i}>{i > 0 && "; "}<CostReasonText reason={reason} onOpenGrant={onOpenGrant} /></Fragment>
            ))}
            testId="g1e-overview-cost-actual"
          />
          <CostRow
            label="Warehouse compute"
            value={statementCount(cost.warehouse_statements)}
            detail={COST_NOT_ATTRIBUTABLE_TEXT}
            testId="g1e-overview-cost-warehouse"
          />
          <CostRow
            label="Graders"
            value={graderCallCount(cost.grader_calls)}
            detail={COST_NOT_ATTRIBUTABLE_TEXT}
            testId="g1e-overview-cost-graders"
          />
        </dl>
      )}
    </div>
  )
}
