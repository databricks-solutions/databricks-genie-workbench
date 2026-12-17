/**
 * The words of the vertical ladder, the Path map's Map view and the estate map. The layer
 * names are MAP_BANDS' (map-layers.ts), the wrong turn's are the run's own diagnosis words, and nothing here names a
 * layer or a cause another way.
 */

export const LADDER_GENIE = "Genie One"
export const LADDER_NOT_ON_ROUTE = "Not on this route"
export const LADDER_NOT_ON_ESTATE = "Nothing in this layer"
export const LADDER_ANSWER = "Answer"
export const LADDER_DIVERGENCE = "First divergence"
export const LADDER_WRONG_TURN_LEAD = "Wrong turn: "
export const LADDER_DOMAIN_UNPLACED = "Domains and sub-domains can't be placed for this run: its scope's domains couldn't be read."
export const LADDER_DOMAIN_NONE = "No domain holds this question's assets."
export const LADDER_ZOOM_IN = "Zoom in"
export const LADDER_ZOOM_OUT = "Zoom out"
export const LADDER_ZOOM_RESET = "Reset zoom"
export const LADDER_NO_DOMAIN = "Not in a domain"
/** Where an asset sits, top down ("In Finance › Revenue"), on its chip. */
export const LADDER_WITHIN = "In "
/** The steps of the path a domain (or "Not in a domain") holds: "Holds step 2", "Holds steps 1, 2 and 3". */
export function ladderHoldsSteps(steps: readonly number[]): string {
  const s = [...new Set(steps)].sort((a, b) => a - b)
  if (s.length === 0) return "Holds no step"
  if (s.length === 1) return `Holds step ${s[0]}`
  return `Holds steps ${s.slice(0, -1).join(", ")} and ${s[s.length - 1]}`
}
/** The expected sources a domain holds on the golden route. */
export const ladderHoldsExpected = (n: number): string => (n === 1 ? "Holds 1 expected source" : `Holds ${n} expected sources`)
export const ESTATE_NOT_TESTED = "Not tested"
export const ESTATE_CERTIFIED = "Certified"
export const ESTATE_DEPRECATED = "Deprecated"
export const ESTATE_TESTED_OF = (tested: number, total: number) => `${tested} of ${total} tested`
export const ESTATE_LAYER_TESTED = (tested: number, total: number) => (total === 0 ? "No assets" : `${tested} of ${total} tested`)
