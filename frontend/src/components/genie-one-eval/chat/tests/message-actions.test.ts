// @vitest-environment jsdom
import { act, createElement } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { FIX_WITHHELD_TEXT, WITHHELD_PLACEHOLDER } from "@/lib/genie-one-eval"
import { groupSets } from "@/lib/genie-one-eval-v2"
import { recommendation, runDetail, runSummary } from "../../fixtures"
import { MessageActionCard, type ActionContext } from "../MessageActions"
import { messageActionOf, type MessageAction } from "../message-actions"

const api = vi.hoisted(() => ({
  getAskingGroupChoice: vi.fn(), listGenieOneEvalRunRecommendations: vi.fn(),
  markGenieOneEvalRecommendationApplied: vi.fn(),
  getGenieOneEvalRun: vi.fn(), getGenieOneEvalRunQuestion: vi.fn(),
}))
vi.mock("@/lib/api", async (original) => ({ ...await original<typeof import("@/lib/api")>(), ...api }))
vi.mock("@/hooks/useWorkspaceHost", () => ({ useWorkspaceHost: () => null }))

const step = (tool: string, result: unknown) => messageActionOf({ role: "tool", id: "t", tool, result, open: false, text: "" })
const target = { draft_id: "d1", revision: 3 }
const ref = "/private/versions/sales.yaml"
const save = () => step("ask_to_save", { confirm: { action: "save", ...target } })!
const run = () => step("ask_to_run", { confirm: { action: "run", ...target, question_set_ref: ref } })!

describe("typed proposals", () => {
  it("retains the exact confirmation, including the revision on edits when supplied", () => {
    expect(save()).toEqual({ action: "save", draftId: "d1", revision: 3 })
    expect(run()).toEqual({ action: "run", draftId: "d1", revision: 3, questionSetRef: ref })
    expect(step("add_questions", { confirm: { ...target, action: "add_questions", questions: [{ question: "Costs?" }] } }))
      .toMatchObject({ draftId: "d1", revision: 3 })
  })

  it("never turns a refusal, malformed revision, unnamed removal or partial list into a decision", () => {
    expect(step("ask_to_save", { error: "stale", confirm: { action: "save", ...target } })).toBeNull()
    expect(step("ask_to_save", { confirm: { action: "save", ...target, revision: "3" } })).toBeNull()
    expect(step("remove_question", { confirm: { action: "remove_question", ...target, question_id: "q1" } })).toBeNull()
    for (const invalid of [null, { question: " " }, { question: "Sales?", expected_answer: 5 }]) {
      expect(step("add_questions", { confirm: { action: "add_questions", ...target, questions: [{ question: "A?" }, invalid] } })).toBeNull()
    }
  })
})

describe("message decisions", () => {
  let host: HTMLDivElement
  let root: Root
  let ctx: ActionContext
  const show = async (action: MessageAction) => {
    await act(async () => root.render(createElement(MessageActionCard, { action, ctx })))
    if (action.action === "run_answers") await act(async () => { await import("../RunAnswers") })
  }
  const button = (name: string) => host.querySelector<HTMLButtonElement>(`[data-testid="g1e-chat-message-${name}"]`)
  beforeEach(() => {
    vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true)
    vi.clearAllMocks()
    api.getAskingGroupChoice.mockResolvedValue(null)
    host = document.createElement("div")
    root = createRoot(host)
    const runs = [runSummary({ run_id: "r1" })]
    ctx = {
      draft: {
        draft: { ...target, name: "Sales", owner: "tester", created_at: "", updated_at: "",
          questions: [{ id: "q1", question: "Revenue?", expected_answer: null, expected_sources: [], expected_facts: [] }] },
        benchmarkName: "Quarterly sales", namesBenchmark: true,
        saved: null, busy: false, problem: null, canSave: true, confirmed: new Set(),
        save: vi.fn().mockResolvedValue(true), run: vi.fn().mockResolvedValue(true),
        removeQuestion: vi.fn(), addQuestions: vi.fn().mockResolvedValue(true), correct: vi.fn(), confirmFact: vi.fn(),
      },
      sets: { sets: [], runs, groups: groupSets([], runs), loading: false, error: null, setsLoading: false, runsLoading: false,
        setsError: null, runsError: null, reload: vi.fn(), reloadRuns: vi.fn(), refresh: vi.fn() },
      live: { client: { stream: vi.fn(), verdict: vi.fn(), current: vi.fn(async (id) => ({ ref: id, verdict: "wrong" as const, assessment_id: null, trace_id: "trace" })) },
        sessionId: "session", runId: null, onStarted: vi.fn() },
      fixesRead: 0, onNote: vi.fn(), onForbidden: vi.fn(), onFixesChanged: vi.fn(),
    }
  })
  afterEach(async () => {
    await act(async () => root.unmount())
    vi.unstubAllGlobals()
  })

  it.each([{ draft_id: "other" }, { revision: 4 }])("does not transfer a decision to %o", async (change) => {
    ctx.draft.draft = { ...ctx.draft.draft!, ...change }
    await show(save())
    expect(button("save")).toBeNull()
    await show(run())
    expect(button("run")).toBeNull()
    expect(api.getAskingGroupChoice).not.toHaveBeenCalled()
    await show(step("add_questions", { confirm: { action: "add_questions", ...target, questions: [{ question: "Costs?" }] } })!)
    expect(button("add")).toBeNull()
  })

  it("never substitutes today's saved version for an incomplete or superseded offer", async () => {
    await show({ action: "run", questionSetRef: null, draftId: "d1", revision: 3 })
    expect(button("run")).toBeNull()
    ctx.draft.saved = { revision: 3, ref: "another-version" }
    await show({ action: "save" })
    expect(host.textContent).not.toContain("Saved.")
    for (const action of [run(), { action: "run", questionSetRef: null, draftId: "d1", revision: 3 } as const]) {
      await show(action)
      expect(button("run")).toBeNull()
    }
    expect(api.getAskingGroupChoice).not.toHaveBeenCalled()
  })

  it("checks the text as well as the id before removing or trying a reused question", async () => {
    const question = { draft_id: "d1", question_id: "q1", question: "Old question?" }
    await show(step("remove_question", { confirm: { action: "remove_question", ...question } })!)
    expect(button("remove")).toBeNull()
    expect(host.textContent).toContain(question.question)
    await show(step("offer_try", { offered: { action: "try_question", ...question } })!)
    expect(host.querySelector("[data-testid=g1e-live-ask]")).toBeNull()
  })

  it("binds a revisionless edit to the first matching draft read, not a later revision", async () => {
    const action = step("add_questions", { confirm: { action: "add_questions", draft_id: "d1", questions: [{ question: "Costs?" }] } })!
    const draft = ctx.draft.draft!
    ctx = { ...ctx, draft: { ...ctx.draft, draft: null } }
    await show(action)
    expect(button("add")).toBeNull()
    ctx = { ...ctx, draft: { ...ctx.draft, draft } }
    await show(action)
    expect(button("add")).not.toBeNull()
    ctx = { ...ctx, draft: { ...ctx.draft, draft: { ...draft, revision: 4 } } }
    await show(action)
    expect(button("add")).toBeNull()
  })

  it("names the target, requires a press and replaces the proposal with its receipt", async () => {
    await show(save())
    expect(host.textContent).toContain("Quarterly sales")
    expect(ctx.draft.save).not.toHaveBeenCalled()
    await act(async () => button("save")!.click())
    expect(ctx.draft.save).toHaveBeenCalledTimes(1)
    expect(button("save")).toBeNull()
    expect(host.textContent).toContain("Saved.")
    ctx = { ...ctx, draft: { ...ctx.draft, saved: { revision: 3, ref, version: 2 } } }
    await show(run())
    expect(host.textContent).toContain("v2")
    expect(host.textContent).not.toContain(ref)
    expect(ctx.draft.run).not.toHaveBeenCalled()
    await act(async () => button("run")!.click())
    expect(ctx.draft.run).toHaveBeenCalledWith(ref, null)
    expect(host.textContent).toContain("Run started")
    expect(host.querySelector("[data-testid=g1e-asking-group-line]")).toBeNull()
  })

  it("lists the whole proposal before the press and keeps the items under a compact result", async () => {
    const questions = [{ question: "Costs?" }, { question: "Sales?", expected_answer: "Ten" }]
    const offer = step("add_questions", { confirm: { action: "add_questions", ...target, questions } })!
    await show(offer)
    expect(host.textContent).toContain("2 questions")
    expect(host.textContent).toContain("Ten")
    const before = ctx.draft.draft!
    const after = { ...before, revision: 4, questions: [...before.questions,
      { ...before.questions[0], id: "q3", question: "Sales?", expected_answer: "Ten" },
      { ...before.questions[0], id: "q2", question: "Costs?" }] }
    const reviewRows = vi.fn()
    ctx.draft.addQuestions = vi.fn(async () => {
      ctx = { ...ctx, reviewRows, draft: { ...ctx.draft, draft: after } }
      root.render(createElement(MessageActionCard, { action: offer, ctx }))
      return true
    })
    await act(async () => button("add")!.click())
    expect(ctx.draft.addQuestions).toHaveBeenCalledWith(questions)
    expect(host.querySelector("details:not([open]) summary")?.textContent).toContain("Added 2 questions")
    expect(host.querySelector("details")?.textContent).toContain("Sales?")
    expect(button("add")).toBeNull()
    const review = host.querySelector<HTMLButtonElement>('[data-testid=g1e-chat-review-questions]')
    expect(review?.textContent).toBe("Review questions")
    await act(async () => review!.click())
    expect(reviewRows).toHaveBeenCalledWith(["q3", "q2"])
  })

  it("doesn't attribute another writer's matching wording to a bulk edit with different issued ids", async () => {
    const questions = [{ question: "Costs?" }]
    const offer = step("add_questions", { confirm: { action: "add_questions", ...target, questions } })!
    const before = ctx.draft.draft!
    const after = { ...before, revision: 4, questions: [...before.questions,
      { ...before.questions[0], id: "q8", question: "Costs?" }] }
    ctx.draft.addQuestions = vi.fn(async () => {
      ctx = { ...ctx, reviewRows: vi.fn(), draft: { ...ctx.draft, draft: after } }
      root.render(createElement(MessageActionCard, { action: offer, ctx }))
      return true
    })
    await show(offer)
    await act(async () => button("add")!.click())
    expect(host.textContent).toContain("Check the current draft")
    expect(host.querySelector("[data-testid=g1e-chat-review-questions]")).toBeNull()
  })

  it("reports partial Mark confirmation without claiming success, exposing raw errors or replaying members", async () => {
    const rec = recommendation({ recommendation_id: "f1", run_id: "r1", lever: "comment", fix_state: "proposed" })
    const twin = { ...rec, recommendation_id: "f2" }
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: { run_id: "r1", ready: true, status: "succeeded",
      groups: [{ owner_role: rec.owner_role, owner_ref: rec.owner_ref, levers: [{ lever: rec.lever, recommendations: [rec, twin] }] }] } })
    api.markGenieOneEvalRecommendationApplied.mockResolvedValueOnce({ ...rec, fix_state: "applied" })
      .mockRejectedValueOnce(Object.assign(new Error("raw timeout detail"), { status: 408 }))
    await show({ action: "mark_applied", runId: "r1", fixId: "f1" })
    await act(async () => button("mark-applied")!.click())
    expect(host.querySelector("[role=alert]")?.textContent).toMatch(/1 of 2.*confirm.*fixes/i)
    expect(host.textContent).not.toMatch(/raw timeout detail|Marked applied\./)
    expect(button("mark-applied")).toBeNull()
    expect(api.markGenieOneEvalRecommendationApplied).toHaveBeenCalledTimes(2)
    expect(ctx.onNote).not.toHaveBeenCalled()
  })

  it.each(["mark_applied", "retest"] as const)("gates %s on resolved sets and exact run membership", async (action) => {
    const rec = recommendation({ recommendation_id: "f1", run_id: "r1", lever: "comment", fix_state: action === "retest" ? "applied" : "proposed" })
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: { run_id: "r1", ready: true, status: "succeeded",
      groups: [{ owner_role: rec.owner_role, owner_ref: rec.owner_ref, levers: [{ lever: rec.lever, recommendations: [rec] }] }] } })
    const proposal = { action, runId: "r1", fixId: "f1" }
    const name = action === "retest" ? "retest" : "mark-applied"
    const ready = ctx.sets
    for (const change of [{ loading: true }, { error: new Error() }, { runs: [] }, { groups: [] }]) {
      ctx = { ...ctx, sets: { ...ready, ...change } }
      await show(proposal)
      expect(button(name)).toBeNull()
    }
    ctx = { ...ctx, sets: ready }
    await show(proposal)
    expect(button(name)).not.toBeNull()
    expect(host.textContent).toContain(action === "retest" ? "Review the retest" : "doesn’t verify")
    if (action === "mark_applied") {
      api.markGenieOneEvalRecommendationApplied.mockResolvedValue({ ...rec, fix_state: "applied" })
      await act(async () => button(name)!.click())
      expect(ctx.onNote).toHaveBeenCalledWith({ kind: "fix_marked_applied", recommendation_id: "f1" })
      expect(ctx.onFixesChanged).toHaveBeenCalledOnce()
      expect(host.textContent).toContain("Marked applied.")
      expect(button(name)).toBeNull()
    }
  })

  it.each(["mark_applied", "retest"] as const)("withdraws %s on revisiting a now-withheld suggestion", async (action) => {
    const rec = recommendation({ recommendation_id: "f1", run_id: "r1", lever: "comment", target_ref: "table:private-target",
      fix_state: action === "retest" ? "applied" : "proposed" })
    const offer = { action, runId: "r1", fixId: "f1" }
    const read = async (item: typeof rec) => {
      api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: { run_id: "r1", ready: true,
        groups: [{ levers: [{ recommendations: [item] }] }] } })
      ctx = { ...ctx, fixesRead: ctx.fixesRead + 1 }
      await show(offer)
    }
    await read(rec)
    expect(button(action === "retest" ? "retest" : "mark-applied")).not.toBeNull()
    for (const hidden of [{ proposed_content: WITHHELD_PLACEHOLDER }, { target_ref: WITHHELD_PLACEHOLDER }]) {
      await read({ ...rec, ...hidden })
      expect(button("mark-applied")).toBeNull()
      expect(button("retest")).toBeNull()
      expect(host.querySelector("[role=status]")?.textContent).toContain(FIX_WITHHELD_TEXT)
      expect(host.textContent).not.toContain("private-target")
    }
    expect(api.markGenieOneEvalRecommendationApplied).not.toHaveBeenCalled()
    expect(ctx.onNote).not.toHaveBeenCalled()
  })

  it("doesn't expose a dataset name or let a previous version supply corrections to the new version", async () => {
    const q = { ...runDetail().questions[0], question_id: "q1", question: "Revenue?" }
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: [q] }, {
      run_id: "r1", benchmark_id: "internal_benchmark", benchmark_version: 1,
      question_set_ref: "schema.benchmark_internal_benchmark__b1", question_set_name: "benchmark_internal_benchmark__b1",
    }))
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: false })
    ctx.draft.savedTarget = { benchmarkId: "internal_benchmark", version: 2 }
    ctx.draft.saved = { revision: 3, version: 2, ref: "schema.benchmark_internal_benchmark__b2" }
    await show({ action: "run_answers", runId: "r1", questionId: "q1" })
    expect(host.textContent).not.toContain("internal_benchmark")
    expect(host.textContent).toContain("v1")
    expect(host.querySelector("[data-testid=g1e-live-right]:enabled")).not.toBeNull()
    expect(host.querySelector("[data-testid=g1e-live-fix-facts]:enabled")).toBeNull()
  })

  it("separates this run's verdict, saved grade and AI verdict; a reused id cannot edit another question", async () => {
    const q = { ...runDetail().questions[0], question_id: "q1", question: "Costs?",
      saved_grade: { verdict: "right" as const, graded_by_you: true } }
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: [q] }, { run_id: "r1", status: "succeeded" }))
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: { run_id: "other", question_id: "q1",
      repeats: [{ repeat: 1, final_answer: "Different run" }] } })
    await show({ action: "run_answers", runId: "r1", questionId: "q1" })
    const grades = host.querySelector("[data-testid=g1e-run-answer-grades]")?.textContent
    expect(grades).toContain("Your verdict: Wrong")
    expect(grades).toContain("Your grade at save: Right")
    expect(grades).toContain("AI verdict: Calculation matched")
    expect(grades).not.toContain("AI verdict: Right")
    expect(host.textContent).not.toContain("Different run")
    expect(host.querySelector("[data-testid=g1e-live-right]")).not.toBeNull()
    expect(host.querySelector("[data-testid=g1e-live-fix-facts]:enabled")).toBeNull()
  })

  it("keeps the run visible after a draft switch but never edits the new draft's identical question", async () => {
    const q = { ...runDetail().questions[0], question_id: "q1", question: "Revenue?" }
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: [q] }, { run_id: "r1" }))
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: false })
    const action = { action: "run_answers", runId: "r1", questionId: "q1" } as const
    await show(action)
    expect(host.querySelector("[data-testid=g1e-live-fix-facts]:enabled")).not.toBeNull()
    ctx = { ...ctx, draft: { ...ctx.draft, draft: { ...ctx.draft.draft!, draft_id: "another" } } }
    await show(action)
    expect(host.querySelector("[data-testid=g1e-live-right]:enabled")).not.toBeNull()
    expect(host.querySelector("[data-testid=g1e-live-fix-facts]:enabled")).toBeNull()
    expect(api.getGenieOneEvalRun).toHaveBeenCalledTimes(1)
  })
})
