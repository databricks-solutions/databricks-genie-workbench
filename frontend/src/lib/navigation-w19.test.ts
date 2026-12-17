/** A run URL's tab opens that tab on load, for each of the run's tabs; `fixes` opens the Fixes tab. */
import { describe, expect, it } from "vitest"
import { EVAL_TABS, parseAppRoute } from "@/lib/navigation"

describe("W19 the run page honours its tab parameter", () => {
  it("tab=fixes opens the Fixes tab (recommendations), not Summary", () => {
    expect(parseAppRoute("?view=genie-one-eval&run=r1&tab=fixes")).toMatchObject({ runId: "r1", evalTab: "recommendations" })
  })

  it("each of the run's own tab names opens that tab", () => {
    for (const tab of EVAL_TABS) {
      expect(parseAppRoute(`?view=genie-one-eval&run=r1&tab=${tab}`)).toMatchObject({ runId: "r1", evalTab: tab })
    }
  })

  it("a tab the run doesn't have, or none, opens Summary", () => {
    expect(parseAppRoute("?view=genie-one-eval&run=r1&tab=nope")).toMatchObject({ evalTab: "overview" })
    expect(parseAppRoute("?view=genie-one-eval&run=r1")).toMatchObject({ evalTab: "overview" })
  })
})
