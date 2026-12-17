/**
 * How it works: the two paths' content, the meeting point, the shared steps and the diagram's stations. The answer
 * path's words are CM-1's bands, read from map-layers.ts, so the tab can't name a layer order the map doesn't draw. The
 * claims the code doesn't back (a model that judges, a token minted, the old verdict codes) are checked absent.
 */
import { describe, expect, it } from "vitest"
import { MAP_BANDS } from "@/components/genie-one-eval/v2/pathmap/map-layers"
import { BENCHMARK_STEPS, CHAT_STEPS, DIAGRAM, HOW_STEPS, HUB, MEET_STEPS, SHARED_STEPS, STATIONS, STATION_LABEL } from "./how-steps"

const byId = (id: string) => HOW_STEPS.find((s) => s.id === id)!
const allText = () => HOW_STEPS.flatMap((s) => [s.headline, ...s.lines, s.source]).join(" ")

describe("the two paths, the meeting point and the shared steps", () => {
  it("Write in Chat has three steps, Benchmark a scope has four, the benchmark is one, and the shared steps are five", () => {
    expect(CHAT_STEPS.map((s) => s.name)).toEqual(["Write", "Answer as you", "Mark Right or Wrong"])
    expect(BENCHMARK_STEPS.map((s) => s.name)).toEqual(["Scope", "Plan", "Generate", "Review"])
    expect(MEET_STEPS.map((s) => s.name)).toEqual(["Benchmark"])
    expect(SHARED_STEPS.map((s) => s.name)).toEqual(["Run as the group", "Grade", "Results and the path map", "Fixes", "Retest"])
    expect(HOW_STEPS).toHaveLength(13)
    expect(new Set(HOW_STEPS.map((s) => s.id)).size).toBe(13)
  })

  it("numbers the steps across the whole tab, in reading order", () => {
    expect(HOW_STEPS.map((s) => s.n)).toEqual(HOW_STEPS.map((_, i) => i + 1))
  })

  it("the paths both lead to the benchmark: the chat's last step and the scope's last step feed it, and the shared steps follow it", () => {
    expect(byId("benchmark").track).toBe("meet")
    expect(byId("benchmark").headline).toMatch(/Both paths end at the benchmark/)
    expect(byId("run").track).toBe("shared")
    expect(byId("retest").track).toBe("shared")
  })
})

describe("each step's text", () => {
  it("has a takeaway headline, two or three plain lines, a source and a miniature", () => {
    for (const s of HOW_STEPS) {
      expect(s.headline.length, s.id).toBeGreaterThan(20)
      expect(s.lines.length, s.id).toBeGreaterThanOrEqual(2)
      expect(s.lines.length, s.id).toBeLessThanOrEqual(3)
      expect(s.source.length, s.id).toBeGreaterThan(0)
      expect(s.miniature, s.id).toBeTruthy()
    }
  })

  it("W7 (JUDGE-1): never says the judges are checked against your grades; AI verdicts count, no run calibrates a judge", () => {
    expect(allText()).not.toMatch(/checked against your grades|check the judges|calibrat|JUDGE_CHECK/i)
  })

  it("never says a model judges generated questions, or that a token is minted", () => {
    expect(allText()).not.toMatch(/No model judges/)
    expect(allText()).not.toMatch(/mints? (no |a )?token/i)
  })
})

describe("the claims the code backs", () => {
  it("Scope uses the screen's own verdict words, Ready, Thin and Can't plan", () => {
    expect(byId("scope").lines.join(" ")).toMatch(/Ready, Thin or Can't plan/)
    expect(allText()).not.toMatch(/adequate|not_plannable|not plannable/)
  })

  it("Plan forecasts ground truth levels and distinguishes the headline from Inferred and held-out questions", () => {
    expect(allText()).not.toMatch(/\b(?:answer[ -]keys?|Inferred keys?|key strength)\b/i)
    expect(byId("plan").headline).toContain("forecasts")
    expect(byId("plan").lines.join(" ")).toMatch(/Certified, Defined or Inferred/)
    expect(byId("plan").lines.join(" ")).toMatch(/score counts Certified and Defined/)
    expect(byId("plan").lines.join(" ")).toContain("weren't held out")
    expect(byId("plan").lines.join(" ")).toContain("Inferred results are shown separately")
  })

  it("Review names the three sections the review screen shows", () => {
    expect(byId("review").lines.join(" ")).toMatch(/Ready to run[\s\S]*Needs your approval[\s\S]*Set aside/)
    expect(byId("review").lines.join(" ")).toContain("eligible")
    expect(byId("benchmark").lines.join(" ")).toContain("doesn't guarantee")
  })

  it("Run as the group: one-time runs per asking group, and the app keeps no secret", () => {
    const run = byId("run")
    expect(run.lines.join(" ")).toMatch(/one-time job runs as that group/)
    expect(run.lines.join(" ")).toMatch(/keeps no secret/)
  })

  it("Grade puts the exact checks first, and an AI judge's verdict counts with its reason (JUDGE-1)", () => {
    expect(byId("grade").lines.join(" ")).toMatch(/Exact checks come first/)
    expect(byId("grade").lines.join(" ")).toContain("the calculation takes priority over expected facts and text")
    expect(byId("grade").lines.join(" ")).toContain("conversation counts once")
    expect(byId("grade").lines.join(" ")).toMatch(/An AI judge's verdict counts, with its reason shown/)
    expect(byId("grade").lines.join(" ").toLowerCase()).not.toContain("calibrat")
    expect(byId("grade").headline).toMatch(/an AI judge never overrides an exact check that failed/)
  })

  it("Results: the answer path names CM-1's seven bands in their order, as the map draws them", () => {
    expect(byId("results").lines.join(" ")).toContain(
      "domain, sub-domain, page, Genie Agent or dashboard, metric view, table or view, skill or MCP server",
    )
    expect(MAP_BANDS).toHaveLength(7)
  })

  it("Fixes: the app applies nothing, and the card's buttons are Copy, Download, Mark applied", () => {
    const fixes = byId("fixes")
    expect(fixes.headline).toMatch(/The app applies nothing/)
    expect(fixes.lines.join(" ")).toMatch(/Copy or Download/)
    expect(fixes.lines.join(" ")).toMatch(/Mark applied/)
    expect(allText()).not.toMatch(/Drafted|run as the person|handed off/)
  })

  it("Retest names the four verdicts, the Worse rule, and Retest now", () => {
    const retest = byId("retest")
    expect(retest.lines.join(" ")).toMatch(/Verified, No effect, Worse or Not enough evidence/)
    expect(retest.lines.join(" ")).toMatch(/must-never-break question that breaks makes it Worse/)
    expect(retest.lines.join(" ")).toMatch(/Retest now/)
  })

  it("Write in Chat's answer and grade are the chat's own copy and the drafts' thresholds", () => {
    expect(byId("chat-answer").lines.join(" ")).toMatch(/Genie One's/)
    expect(byId("chat-grade").lines.join(" ")).toMatch(/Right/)
    // W7 (JUDGE-1): no judges' check at five graded; the AI judges' verdicts count.
    expect(byId("benchmark").lines.join(" ")).toMatch(/AI judges' verdicts both count/)
  })
})

describe("the diagram's stations", () => {
  it("every step has a station inside the diagram, with its word", () => {
    for (const s of HOW_STEPS) {
      const at = STATIONS[s.id]
      expect(at, s.id).toBeDefined()
      expect(at.x).toBeGreaterThanOrEqual(0)
      expect(at.x).toBeLessThanOrEqual(DIAGRAM.width)
      expect(at.y).toBeGreaterThanOrEqual(0)
      expect(at.y).toBeLessThanOrEqual(DIAGRAM.height)
      expect(STATION_LABEL[s.id]).toBeTruthy()
    }
  })

  it("the benchmark is the hub both paths meet at; the scope path runs along one line and the shared steps along another", () => {
    expect(STATIONS.benchmark).toEqual(HUB)
    const bench = BENCHMARK_STEPS.map((s) => STATIONS[s.id].y)
    expect(new Set(bench).size).toBe(1)
    const shared = SHARED_STEPS.map((s) => STATIONS[s.id])
    expect(new Set(shared.map((p) => p.y))).toEqual(new Set([HUB.y]))
    const xs = shared.map((p) => p.x)
    expect(xs).toEqual([...xs].sort((a, b) => a - b))
  })
})
