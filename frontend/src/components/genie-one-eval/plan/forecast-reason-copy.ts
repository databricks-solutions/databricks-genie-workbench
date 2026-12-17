/**
 * W6 (anotes 2026-11-21, decisions 2 and 3; the approved Plan mock): the words under each ground truth
 * level marker, and the legend that sets the asset badge apart from the answer levels. One home for these sentences.
 * The reasons are the contract's plan_cell.forecast_reason (scope 1.24), computed with the strength by the engine.
 */

const REASON_TEXT: Readonly<Record<string, string>> = {
  certified_metric_view: "MEASURE() over a certified metric view",
  uncertified_metric_view: "An owner's metric view that isn't certified. Certify it in Unity Catalog to make it Certified",
  owner_definition: "An owner's definition of the measure",
  no_owner_definition: "No owner definition of what it measures. Add one to make it Defined",
  certification_unknown: "Its certification couldn't be read, so nothing vouches for it yet",
  deprecated_asset: "Deprecated in Unity Catalog, so nothing vouches for it. Use a current asset to make it Defined",
  handoff: "A hand-off check: it checks the hand-off to the Genie Agent, not its answer",
  join_backed: "An owner or the catalog defines how these assets connect",
  join_name_match: "Only the column names match. Define the relationship to make it Defined",
}

/** One reason line under a level marker: null with no reason (a plan saved before 1.24); an unknown code shows itself. */
export function forecastReasonText(reason: string | null | undefined): string | null {
  if (reason == null) return null
  return Object.hasOwn(REASON_TEXT, reason) ? REASON_TEXT[reason] : reason
}

/** The legend's two rows: the asset badge first, the answer levels apart from it. */
export const LEGEND_BADGE = {
  term: "✓ Certified in Unity Catalog",
  text: "On an asset: its owner marked the data as certified in Unity Catalog, and Genie One prefers it. On its own it never sets a question's level.",
} as const
export const LEGEND_LEVEL = {
  term: "Certified · Defined · Inferred",
  text: "Ground truth forecast: a certified metric view, an owner’s definition or an inference. Generation still has to check each question.",
} as const
