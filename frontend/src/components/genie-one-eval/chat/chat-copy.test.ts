/** What each finished step found, in words beside its name, read from its result (or an edit's input). */
import { describe, expect, it } from "vitest"
import { rerunHelpText, rerunLineText, rerunWaitText, toolLabel, toolSummary } from "./chat-copy"

describe("toolSummary", () => {
  it("counts what each read found, and what each edit set", () => {
    expect(toolSummary({ tool: "list_runs", result: { runs: [{}, {}, {}] } })).toBe("3 runs")
    expect(toolSummary({ tool: "run_results", result: { questions: [{}] } })).toBe("1 question")
    expect(toolSummary({ tool: "run_fixes", result: { owners: [{ levers: [{ fixes: [{}, {}] }, { fixes: [{}] }] }] } })).toBe("3 fixes")
    expect(toolSummary({ tool: "read_draft", result: { draft: { questions: [{}, {}] } } })).toBe("2 questions")
    expect(toolSummary({ tool: "add_questions", args: { questions: [{}] }, result: {} })).toBe("1 question added")
    expect(toolSummary({ tool: "propose_facts", result: { proposed: ["12"] } })).toBe("1 fact")
    expect(toolSummary({ tool: "suggest_sources", result: { assets: [{}, {}] } })).toBe("2 assets")
    const changed = { draft_id: "d", revision: 4 }
    const result = { changed, draft: { ...changed, questions: [{ id: "q", expected_sources: [{}, {}], expected_tools: [{}] }] } }
    expect(toolSummary({ tool: "set_expected_sources", args: { question_id: "q", sources: [{}, {}] }, result })).toBe("2 sources")
    expect(toolSummary({ tool: "set_expected_tools", args: { question_id: "q", tools: [{}, {}] }, result })).toBe("1 tool")
    expect(toolSummary({ tool: "set_expected_tools", args: { question_id: "q", tools: [] }, result: {} })).toBeNull()
    expect(toolSummary({ tool: "set_expected_sources", args: { question_id: "q", sources: [] },
      result: { ...result, changed: { ...changed, revision: 5 } } })).toBeNull()
  })

  it("says nothing for a refusal, a shape it doesn't know, or a tool with nothing to count", () => {
    expect(toolSummary({ tool: "list_runs", result: { error: "upstream", message: "x" } })).toBeNull()
    expect(toolSummary({ tool: "list_runs", result: {} })).toBeNull()
    expect(toolSummary({ tool: "ask_to_save", result: { confirm: {} } })).toBeNull()
  })

  it.each([
    { ready: false }, { ready: null }, { review: { state: "partial" } }, { review: { state: "unavailable" } },
    { review: { state: "withheld" } }, { owners: [{}] }, { owners: [{ levers: [{}] }] }, { benchmark_fixes: [{}] },
  ])("doesn't summarize incomplete, mixed or withheld results as zero fixes: %j", (change) => {
    expect(toolSummary({ tool: "run_fixes", result: { ready: true, owners: [], ...change } })).toBeNull()
    expect(toolSummary({ tool: "run_fixes", result: { ready: true, owners: [], review: {
      state: "complete", clean_confirmed: false, question_count: 2,
    } } })).toBe("0 fixes")
  })

  it("CD2: the sources step reads in words", () => {
    expect(toolLabel("set_expected_sources")).toBe("Set the expected sources")
  })
})

describe("RM2: the re-run from one graded question, the judges' check its own line at five", () => {
  it("the re-run's wait line says the count and the one graded answer that offers it", () => {
    expect(rerunWaitText(0, 1)).toBe("0 of 1 graded. Mark 1 more answer Right, then Chat offers the automatic re-run.")
    expect(rerunWaitText(0, 2)).toBe("0 of 2 graded. Mark 2 more answers Right, then Chat offers the automatic re-run.")
  })

  it("states the saved-version requirement without suggesting a verdict or promising a run", () => {
    expect(rerunLineText(0, 1, true)).toBe("A re-run needs at least 1 question with an answer kept as correct.")
    expect(rerunLineText(1, 2, true)).toContain("at least 2 questions")
    expect(rerunLineText(1, 1, true)).toBe("1 question meets the re-run grading requirement.")
    expect(rerunLineText(3, 1, true)).toBe("3 questions meet the re-run grading requirement.")
    expect(rerunLineText(1, 1, false)).toContain("saved version")
    expect(rerunLineText(0, 1, false)).not.toMatch(/Mark|Right|automatic/i)
  })

  it("W7 (JUDGE-1): the re-run's help says what it does, and offers no judges' check (no run calibrates a judge)", () => {
    expect(rerunHelpText(1)).toBe("1 graded question. A re-run asks Genie One each of them again and shows its results beside your grades.")
    expect(rerunHelpText(3)).toContain("3 graded questions.")
    expect(rerunHelpText(1)).not.toMatch(/judges are checked|checked against your grades|calibrat/i)
  })

  it("W7 (JUDGE-1): chat-copy has no judges' check words left", async () => {
    const copy = await import("./chat-copy") as Record<string, unknown>
    expect(copy.judgeCheckText).toBeUndefined()
    expect(copy.judgeReadyText).toBeUndefined()
    expect(copy.JUDGE_READY_TEXT).toBeUndefined()
  })
})
