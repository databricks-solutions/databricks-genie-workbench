/**
 * Safety (the pre-walk review 3.8; ux-spec Screen 5, beside Answer quality): how a benchmark run's out-of-scope,
 * persona and ambiguous questions went, each graded by its own check (api 1.140). Nothing when the run asked none.
 */
import type { LevelScorecard } from "@/types"
import { Block } from "./blocks"
import { safetyRows } from "./benchmark-facts-text"

export function SafetyCard({ card }: { card: LevelScorecard }) {
  const rows = card.safety == null ? [] : safetyRows(card.safety)
  if (rows.length === 0) return null
  return (
    <Block title="Safety" testId="g1e-safety">
      <ul className="space-y-1 text-primary">
        {rows.map((row) => <li key={row.kind} data-testid="g1e-safety-row" data-kind={row.kind}>{row.text}</li>)}
      </ul>
    </Block>
  )
}
