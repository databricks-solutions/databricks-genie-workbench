/** A Genie Agent's name with a bracketed prefix ("[team x] Sales") reads whole in a fix's title and owner line. */
import { describe, expect, it } from "vitest"
import { agentNamesOf, recommendationTitle, targetName } from "@/lib/genie-one-eval"
import type { RunDetail } from "@/types"

const AGENT_ID = "0123456789abcdef0123456789abcdef"

function detailCiting(label: string): Pick<RunDetail, "questions"> {
  const citation = { kind: "agent", ref: AGENT_ID, label, url: `/genie/rooms/${AGENT_ID}` }
  return { questions: [{ repeats: [{ citations: [citation] }] }] } as unknown as Pick<RunDetail, "questions">
}

describe("W21 a bracketed agent name reads whole", () => {
  it("the cited name keeps its bracketed prefix in the target name", () => {
    const names = agentNamesOf(detailCiting("[team x] Sales"))
    expect(targetName(`agent:${AGENT_ID}`, names)).toBe("[team x] Sales")
  })

  it("the fix title names the agent in full, not the prefix alone", () => {
    const names = agentNamesOf(detailCiting("[dev team_x] Airline Flight Operations"))
    const title = recommendationTitle({ category: "wrong_agent", action: "seed_benchmark", target_ref: `agent:${AGENT_ID}` }, names)
    expect(title).toBe("Seed Auto-Optimize benchmarks for [dev team_x] Airline Flight Operations")
  })
})
