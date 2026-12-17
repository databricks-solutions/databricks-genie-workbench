// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { Draft, DraftQuestion, QuestionDetail, QuestionResult } from "@/types"
import { QUESTION_DETAIL_EXAMPLE, RUN_ID, m2Question } from "../../fixtures"
import type { DraftActions } from "../../chat/useDraft"
import { NarrowRequirements } from "../../chat/NarrowRequirements"
import { GroundTruthEditor, QuestionWorkspace } from "./QuestionWorkspace"
import type { GroundTruthEditing, GroundTruthPatch } from "./ground-truth"

const api = vi.hoisted(() => ({ getGenieOneEvalRunQuestion: vi.fn(), listGenieOneEvalRunVerdicts: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

;(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

function makeDraftQuestion(overrides: Partial<DraftQuestion> = {}): DraftQuestion {
  return {
    id: "q-flight-y1",
    question: "How many flights were operated in Year 1?",
    expected_answer: "604 flights were operated in Year 1. Carrier code history changed in 2019.",
    expected_facts: ["604 flights operated"],
    expected_sources: [{ kind: "table_or_metric_view", ref: "main.flights.ops", name: "ops" }],
    expected_tools: [{ kind: "tool", name: "flight_ops" }],
    origin: "chat",
    graded_by: "author@example.com",
    verdict_trace_id: "tr-1",
    ...overrides,
  }
}

function makeDraft(question: DraftQuestion, overrides: Partial<Draft> = {}): Draft {
  return {
    draft_id: "d-1",
    name: "Flight benchmark",
    owner: "author@example.com",
    revision: 1,
    benchmark_id: "bench-flight",
    base_version: 2,
    questions: [question],
    ...overrides,
  }
}

function makeDraftActions(draft: Draft, overrides: Partial<DraftActions> = {}): DraftActions {
  return {
    draft,
    problem: null,
    busy: false,
    saved: null,
    confirmed: new Set(),
    confirmFact: vi.fn(async () => true),
    correct: vi.fn(async () => true),
    save: vi.fn(async () => true),
    run: vi.fn(async () => true),
    canSave: false,
    reload: vi.fn(async () => {}),
    ...overrides,
  }
}

function makeReadyEditing(
  draft: Draft,
  overrides: Partial<Extract<GroundTruthEditing, { state: "ready" }>> = {},
): Extract<GroundTruthEditing, { state: "ready" }> {
  return {
    state: "ready",
    benchmark: { id: "bench-flight", name: "Flight benchmark", source: "authored", scopeId: null, latestVersion: draft.base_version ?? 2 },
    runVersion: 2,
    draft: makeDraftActions(draft),
    editing: draft.questions[0]?.id ?? "q-flight-y1",
    opening: false,
    applying: false,
    applied: null,
    problem: null,
    refusal: null,
    edit: vi.fn(),
    write: vi.fn(async () => true),
    ...overrides,
  }
}

function makeFlightQ2Detail(overrides: Partial<QuestionDetail> = {}): QuestionDetail {
  return {
    ...QUESTION_DETAIL_EXAMPLE,
    run_id: RUN_ID,
    question_id: "q-flight-y2",
    question: "How many flights were operated in Year 2?",
    repeats: [
      {
        ...QUESTION_DETAIL_EXAMPLE.repeats[0],
        repeat: 1,
        status: "completed",
        final_answer: "712 flights were operated in Year 2.",
        checks: [],
        citations: [],
      },
    ],
    reference: null,
    // Q2 has no answer verdict. Do not inherit the example's passing reference query.
    answer_outcome: null,
    checks: [{ check_id: "groundedness", outcome: "fail", reason: null }],
    review_findings: [{ direction: "improve_benchmark", code: "add_expectation", asker_ref: "base" }],
    ground_truth: { expected_answer: null, expected_facts: [] },
    sources: { expected: [], answer_status: "not_checked" },
    ...overrides,
  }
}

let container: HTMLDivElement
let root: Root

beforeEach(() => {
  container = document.createElement("div")
  document.body.appendChild(container)
  root = createRoot(container)
  api.getGenieOneEvalRunQuestion.mockReset()
  api.listGenieOneEvalRunVerdicts.mockReset()
  api.listGenieOneEvalRunVerdicts.mockResolvedValue({ verdicts: [] })
})

afterEach(() => {
  act(() => { root.unmount() })
  container.remove()
})

const qByTestId = (id: string) => container.querySelector(`[data-testid="${id}"]`) as HTMLElement | null

describe("Task 5: Option B ground-truth capture & narrowing accidental requirements", () => {
  it("shows 'What the next run will check' and supports explicit 'Use only these facts' with preview, Cancel, and explicit expected_answer: null", async () => {
    const q = makeDraftQuestion()
    const draft = makeDraft(q)
    const write = vi.fn<(qid: string, patch: GroundTruthPatch, turn?: number) => Promise<boolean>>(async () => true)
    const editing = makeReadyEditing(draft, { write })

    await act(async () => {
      root.render(<GroundTruthEditor questionId={q.id} editing={editing} />)
    })

    // Option B honesty: clearly states BOTH facts and saved answer are checked
    expect(qByTestId("g1e-ws-gt-next-check")?.textContent).toContain(
      "The next run checks your facts and the saved answer. Remove details you don't want to require.",
    )

    // Clicking "Use only these facts" opens inline preview showing exact prose to be removed
    await act(async () => {
      qByTestId("g1e-ws-gt-facts-only")?.click()
    })
    expect(qByTestId("g1e-ws-gt-facts-only-removed")?.textContent).toContain("Carrier code history changed in 2019")
    expect(qByTestId("g1e-ws-gt-facts-only-confirm")?.textContent).toContain("removes its previous Right attribution")
    expect(write).not.toHaveBeenCalled()

    // Cancel closes confirmation without modifying anything
    await act(async () => {
      qByTestId("g1e-ws-gt-facts-only-cancel")?.click()
    })
    expect(qByTestId("g1e-ws-gt-facts-only-confirm")).toBeNull()
    expect(write).not.toHaveBeenCalled()

    // Re-open and Confirm -> sends explicit expected_answer: null while retaining facts and sources
    await act(async () => {
      qByTestId("g1e-ws-gt-facts-only")?.click()
    })
    await act(async () => {
      qByTestId("g1e-ws-gt-facts-only-confirm-btn")?.click()
    })

    expect(write).toHaveBeenCalledTimes(1)
    expect(write).toHaveBeenCalledWith(
      q.id,
      {
        expected_answer: null,
        expected_facts: ["604 flights operated"],
        expected_sources: [{ kind: "table_or_metric_view", ref: "main.flights.ops", name: "ops" }],
      },
      undefined,
    )
  })

  it("refuses 'Use only these facts' when zero facts exist and guides qualitative definitions back to Expected answer", async () => {
    const q = makeDraftQuestion({ expected_facts: [] })
    const draft = makeDraft(q)
    const write = vi.fn(async () => true)
    const editing = makeReadyEditing(draft, { write })

    await act(async () => {
      root.render(<GroundTruthEditor questionId={q.id} editing={editing} />)
    })
    await act(async () => {
      qByTestId("g1e-ws-gt-facts-only")?.click()
    })

    expect(qByTestId("g1e-ws-gt-facts-only-needs-fact")?.textContent).toContain("qualitative definition")
    expect((qByTestId("g1e-ws-gt-facts-only-confirm-btn") as HTMLButtonElement).disabled).toBe(true)
    expect(write).not.toHaveBeenCalled()
  })

  it("does NOT offer 'Use only these facts' on SQL-backed generated benchmarks or conversation turns", async () => {
    const q = makeDraftQuestion({ origin: "generated" })
    const draft = makeDraft(q)
    const generatedEditing = makeReadyEditing(draft, {
      benchmark: { id: "bench-gen", name: "Generated", source: "generated", scopeId: "sc-1", latestVersion: 2 },
    })

    await act(async () => {
      root.render(<GroundTruthEditor questionId={q.id} editing={generatedEditing} />)
    })
    expect(qByTestId("g1e-ws-gt-facts-only")).toBeNull()

    const convQ = makeDraftQuestion({
      turns: [
        { turn: 1, question: "Turn 1?", expected_answer: "Answer 1", expected_facts: ["1"], expected_sources: [] },
        { turn: 2, question: "Turn 2?", expected_answer: "Answer 2", expected_facts: ["2"], expected_sources: [] },
      ],
    })
    const convDraft = makeDraft(convQ)
    const convEditing = makeReadyEditing(convDraft)
    await act(async () => {
      root.render(<GroundTruthEditor questionId={convQ.id} editing={convEditing} />)
    })
    expect(qByTestId("g1e-ws-gt-facts-only")).toBeNull()
  })

  it("Flight Q2: offers explicit 'Add ground truth', shows version warning when latestVersion > runVersion, checks wording drift, and offers optional 'Copy answer into editor'", async () => {
    const detail = makeFlightQ2Detail()
    api.getGenieOneEvalRunQuestion.mockResolvedValue(detail)
    const list: QuestionResult[] = [m2Question("q-flight-y2", "not_evaluable", {})]
    const edit = vi.fn()
    const qInV4 = makeDraftQuestion({
      id: "q-flight-y2",
      question: "How many flights were operated in Year 2?",
      expected_answer: null,
      expected_facts: [],
    })
    const draft = makeDraft(qInV4, { base_version: 4 })
    const readyNotEditing = makeReadyEditing(draft, {
      benchmark: { id: "bench-flight", name: "Flight benchmark", source: "authored", scopeId: null, latestVersion: 4 },
      runVersion: 2,
      editing: null,
      edit,
    })

    const questionLoad: [{ status: "ready"; data: QuestionDetail }, () => void] = [{ status: "ready", data: detail }, vi.fn()]

    // First: QuestionWorkspace renders explicit "Add ground truth" CTA without auto-opening editor
    await act(async () => {
      root.render(
        <QuestionWorkspace
          runId={RUN_ID}
          questions={list}
          questionId="q-flight-y2"
          stopped={false}
          onOpenQuestion={vi.fn()}
          onBack={vi.fn()}
          questionLoad={questionLoad}
          groundTruth={readyNotEditing}
        />,
      )
    })
    expect(qByTestId("g1e-ws-gt-editor")).toBeNull()
    expect(qByTestId("g1e-ws-missing-gt-cta")?.textContent).toContain("No expected answer or facts were saved for this question in version 2.")
    await act(async () => {
      qByTestId("g1e-ws-add-ground-truth")?.click()
    })
    expect(edit).toHaveBeenCalledWith("q-flight-y2")

    // Second: opened editor on v4 while run used v2 shows clear version warning + optional Copy answer into editor
    const readyEditing = { ...readyNotEditing, editing: "q-flight-y2" }
    await act(async () => {
      root.render(
        <QuestionWorkspace
          runId={RUN_ID}
          questions={list}
          questionId="q-flight-y2"
          stopped={false}
          onOpenQuestion={vi.fn()}
          onBack={vi.fn()}
          questionLoad={questionLoad}
          groundTruth={readyEditing}
        />,
      )
    })
    expect(qByTestId("g1e-ws-gt-version-warning")?.textContent).toBe(
      "This run used v2. You're editing v4 for v5.",
    )
    await act(async () => {
      qByTestId("g1e-ws-gt-copy-answer")?.click()
    })
    expect((qByTestId("g1e-ws-gt-answer") as HTMLTextAreaElement).value).toBe(
      "712 flights were operated in Year 2.",
    )
    // Copy only populates the local editor; never auto-applies or auto-saves
    expect(readyEditing.write).not.toHaveBeenCalled()

    // Third: if wording changed between v2 and v4, warn and disable one-click copy
    const driftedDraft = makeDraft({ ...qInV4, question: "How many international flights were operated in Year 2?" }, { base_version: 4 })
    const driftedEditing = makeReadyEditing(driftedDraft, {
      benchmark: { id: "bench-flight", name: "Flight benchmark", source: "authored", scopeId: null, latestVersion: 4 },
      runVersion: 2,
      editing: "q-flight-y2",
    })
    await act(async () => {
      root.render(
        <QuestionWorkspace
          runId={RUN_ID}
          questions={list}
          questionId="q-flight-y2"
          stopped={false}
          onOpenQuestion={vi.fn()}
          onBack={vi.fn()}
          questionLoad={questionLoad}
          groundTruth={driftedEditing}
        />,
      )
    })
    expect(qByTestId("g1e-ws-gt-wording-changed")?.textContent).toContain("wording changed since v2")
    expect(qByTestId("g1e-ws-gt-copy-answer")).toBeNull()
  })

  it("Chat NarrowRequirements sends explicit expected_answer: null on confirmation and stays hidden for generated items", async () => {
    const q = makeDraftQuestion()
    const draft = makeDraft(q)
    const correct = vi.fn(async () => true)
    const actions = makeDraftActions(draft, { correct })

    await act(async () => {
      root.render(<NarrowRequirements question={q} draft={actions} />)
    })
    expect(qByTestId("g1e-next-run-check")?.textContent).toContain("The next run checks your facts and the saved answer.")

    await act(async () => {
      qByTestId("g1e-use-only-facts")?.click()
    })
    expect(qByTestId("g1e-use-only-facts-removed")?.textContent).toContain("Carrier code history changed in 2019")
    await act(async () => {
      qByTestId("g1e-use-only-facts-confirm-btn")?.click()
    })

    expect(correct).toHaveBeenCalledWith(q.id, {
      expected_answer: null,
      expected_facts: ["604 flights operated"],
    })

    // Generated item renders nothing
    await act(async () => {
      root.render(<NarrowRequirements question={{ ...q, origin: "generated" }} draft={actions} />)
    })
    expect(qByTestId("g1e-narrow-requirements")).toBeNull()
  })
})
