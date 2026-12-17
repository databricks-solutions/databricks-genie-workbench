// @vitest-environment jsdom
// the question workspace's ground truth, edited through the drafts of the run's own
// benchmark. Behaviour only: which benchmark a run is, which draft Edit opens, what each edit and the save send, and
// what is said. Synthetic data only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import type { Benchmark, BenchmarkVersionEntry, ConversationTurn, Draft, DraftSummary, QuestionDetail, RunSummary } from "@/types"
import { conversationVerdictText } from "@/lib/genie-one-eval-conversation"
import { QUESTION_DETAIL_EXAMPLE, RUN_ID, m2Question } from "../../fixtures"

const api = vi.hoisted(() => ({ getGenieOneEvalRunQuestion: vi.fn(), listGenieOneEvalRunVerdicts: vi.fn(), listBenchmarks: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunQuestionWorkspace } from "./RunQuestionWorkspace"
import { apiGroundTruthClient, type GroundTruthClient } from "./ground-truth"
import { EXPECTED_ANSWER_MAX_CHARS, FACTS_MAX, FACT_MAX_CHARS } from "@/lib/genie-one-eval-bounds"

const Q = QUESTION_DETAIL_EXAMPLE.question_id
const KEY = "finance_checks"
const REF_V2 = `main.demo.benchmark_${KEY}__b2`
const BENCHMARK: Benchmark = { benchmark_id: KEY, name: "Finance checks", owner: "me", source: "authored", scope_id: null, latest_version: 3, created_at: "2026-12-04T09:00:00Z" }
const VERSIONS: BenchmarkVersionEntry[] = [2, 3].map((v) => ({ benchmark_id: KEY, version: v, dataset_ref: `main.demo.benchmark_${KEY}__b${v}`, item_count: null, created_at: null }))

it("resolves edit eligibility from benchmark identity, without reading run summaries again", async () => {
  api.listBenchmarks.mockResolvedValue([BENCHMARK])
  expect(await apiGroundTruthClient.benchmarks()).toEqual([BENCHMARK])
  expect(api.listBenchmarks).toHaveBeenCalledExactlyOnceWith("first_paint")
})

const draftOf = (id: string, over: Partial<Draft> = {}): Draft => ({
  draft_id: id, name: "Finance checks", owner: "me", revision: 4, created_at: "2026-12-04T09:00:00Z", updated_at: "2026-12-04T09:00:00Z",
  benchmark_id: KEY, base_version: 3,
  questions: [{ id: Q, question: QUESTION_DETAIL_EXAMPLE.question, expected_answer: "About 3.9 million.", expected_facts: ["Net revenue is 3.9 million"],
    expected_sources: [{ kind: "page", ref: "00000000-0000-4000-8000-000000000101" }] }],
  ...over,
})
// A summary names its draft's benchmark and base version, as the list route now does.
const TARGETS: Record<string, Pick<DraftSummary, "benchmark_id" | "base_version">> = {
  "d-old": { benchmark_id: KEY, base_version: 2 }, "d-other": { benchmark_id: "other", base_version: 3 }, "d-mine": { benchmark_id: KEY, base_version: 3 },
}
const summary = (id: string): DraftSummary => ({ draft_id: id, name: "x", revision: 1, question_count: 1, updated_at: "2026-12-04T09:00:00Z", ...TARGETS[id] })

// The run names its benchmark and the version's dataset; the workspace parses no dataset name.
const run = (over: Partial<RunSummary> = {}) =>
  ({ question_set_ref: REF_V2, scope_id: null, benchmark_version: null, benchmark_id: KEY, dataset_ref: REF_V2, ...over }) as RunSummary

let host: HTMLDivElement
let root: Root
let client: { [K in keyof GroundTruthClient]-?: ReturnType<typeof vi.fn> }
let verdictClient: { verdict: ReturnType<typeof vi.fn>; current: ReturnType<typeof vi.fn> }

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  vi.stubGlobal("localStorage", { getItem: () => null, setItem: () => {}, removeItem: () => {} })
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} }))
  api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: QUESTION_DETAIL_EXAMPLE })
  api.listGenieOneEvalRunVerdicts.mockResolvedValue({ run_id: RUN_ID, verdicts: [] })
  const drafts = new Map<string, Draft>([["d-old", draftOf("d-old", { base_version: 2 })], ["d-other", draftOf("d-other", { benchmark_id: "other" })], ["d-mine", draftOf("d-mine")]])
  client = {
    benchmarks: vi.fn(async () => [BENCHMARK]),
    versions: vi.fn(async () => VERSIONS),
    drafts: vi.fn(async () => [...drafts.keys()].map(summary)),
    read: vi.fn(async (id: string) => drafts.get(id) ?? draftOf(id)),
    create: vi.fn(async () => { const d = draftOf("d-new"); drafts.set("d-new", d); return d }),
    edit: vi.fn(async (id: string, revision: number) => { const d = { ...drafts.get(id)!, revision: revision + 1 }; drafts.set(id, d); return d }),
    save: vi.fn(async () => ({ benchmark_id: KEY, version: 4, question_set_ref: `main.demo.benchmark_${KEY}__b4`, skipped: 0 })),
    startRun: vi.fn(),
  }
  verdictClient = { verdict: vi.fn(), current: vi.fn(async (ref: string) => ({ ref, verdict: null, assessment_id: null, trace_id: "t" })) }
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})

afterEach(() => {
  act(() => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
})

const $ = (sel: string) => host.querySelector<HTMLElement>(sel)
const settle = async () => { for (let i = 0; i < 8; i++) await act(async () => {}) }

async function render(r: RunSummary, detail: QuestionDetail = QUESTION_DETAIL_EXAMPLE) {
  api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: detail })
  await act(async () => root.render(
    <RunQuestionWorkspace run={r} groundTruthClient={client} runId={RUN_ID} questionId={detail.question_id} questions={[m2Question(detail.question_id, "fail")]}
      stopped={false} evalIdentity={null} client={verdictClient} onOpenQuestion={vi.fn()} onBack={vi.fn()} onOpenFix={vi.fn()} onForbidden={vi.fn()} />,
  ))
  await settle()
}

async function openEditor() {
  await act(async () => $("[data-testid='g1e-ws-edit-ground-truth']")!.click())
  await settle()
}

describe("lane Q4: the ground truth, edited as the run's benchmark's next version", () => {
  it("labels the correction region with the question without nesting another main landmark inside the app", async () => {
    await render(run())
    await openEditor()
    expect($("main, [role=main]")).toBeNull()
    const region = $("section[aria-labelledby='g1e-ws-title']")!
    expect(region.contains($("#g1e-ws-title"))).toBe(true)
    expect(region.contains($("textarea"))).toBe(true)
  })

  it("edits a generated benchmark's run through its curated version (GT1), and says so on save", async () => {
    const GENERATED: Benchmark = { ...BENCHMARK, benchmark_id: "scope_1", name: "scope-1", source: "generated", scope_id: "scope-1", latest_version: 3 }
    client.benchmarks.mockResolvedValue([GENERATED])
    client.versions.mockResolvedValue([2, 3].map((v) => ({ ...VERSIONS[0], benchmark_id: "scope_1", version: v, dataset_ref: `main.demo.benchmark_scope_1__b${v}` })))
    client.drafts.mockResolvedValue([])
    client.create.mockResolvedValue(draftOf("d-gen", { benchmark_id: "scope_1", base_version: 3 }))
    client.read.mockResolvedValue(draftOf("d-gen", { benchmark_id: "scope_1", base_version: 3 }))
    client.save.mockResolvedValue({ benchmark_id: "scope_1", version: 4, question_set_ref: "main.demo.benchmark_scope_1__b4", skipped: 0 })
    await render(run({ scope_id: "scope-1", benchmark_version: 2, question_set_ref: "main.demo.benchmark_scope_1__b2",
      benchmark_id: "scope_1", dataset_ref: "main.demo.benchmark_scope_1__b2" }))
    await openEditor()
    expect(client.create).toHaveBeenCalledWith("scope-1", "scope_1")
    await act(async () => $("[data-testid='g1e-ws-gt-save']")!.click())
    await settle()
    expect($("[data-testid='g1e-ws-gt-saved']")?.textContent).toMatch(/version 4, curated/)
    expect($("[data-testid='g1e-ws-gt-saved']")?.textContent).toContain("This run keeps version 2 and its scores.")
    expect($("[data-testid='g1e-ws-gt-saved']")?.textContent).not.toContain("asks the new ground truth")
    expect(client.startRun).not.toHaveBeenCalled()
  })

  it("says only the scope's owners can edit when the draft is refused as not theirs", async () => {
    const GENERATED: Benchmark = { ...BENCHMARK, benchmark_id: "scope_1", name: "scope-1", source: "generated", scope_id: "scope-1", latest_version: 2 }
    client.benchmarks.mockResolvedValue([GENERATED])
    client.versions.mockResolvedValue([{ ...VERSIONS[0], benchmark_id: "scope_1", version: 2, dataset_ref: "main.demo.benchmark_scope_1__b2" }])
    client.drafts.mockResolvedValue([])
    client.create.mockRejectedValue(new ApiError("Only an owner of this benchmark's scope can read or correct its items", 403))
    await render(run({ scope_id: "scope-1", benchmark_version: 2, question_set_ref: "main.demo.benchmark_scope_1__b2",
      benchmark_id: "scope_1", dataset_ref: "main.demo.benchmark_scope_1__b2" }))
    await openEditor()
    expect($("[data-testid='g1e-ws-gt-draft']")?.textContent).toMatch(/owner/i)
  })

  it("keeps editing off for a run of a question set that isn't a benchmark", async () => {
    await render(run({ question_set_ref: "/Volumes/main/demo/question_sets/finance.yaml", benchmark_id: null, dataset_ref: null }))
    expect(($("[data-testid='g1e-ws-edit-ground-truth']") as HTMLButtonElement).disabled).toBe(true)
    expect($("[data-testid='g1e-ws-ground-truth-off']")?.dataset.reason).toBe("not_a_benchmark")
  })

  it("W1: says why Edit is off while the benchmark is still being checked", async () => {
    client.benchmarks.mockReturnValue(new Promise(() => {}))
    await render(run())
    expect(($("[data-testid='g1e-ws-edit-ground-truth']") as HTMLButtonElement).disabled).toBe(true)
    expect($("[data-testid='g1e-ws-ground-truth-resolving']")?.textContent).toMatch(/Checking whether this benchmark can be edited/)
    expect($("[data-testid='g1e-ws-ground-truth-off']")).toBeNull()
  })

  it("shows the comparison while eligibility is pending and skips the versions read after leaving", async () => {
    let finish!: (rows: Benchmark[]) => void
    client.benchmarks.mockReturnValue(new Promise((done) => { finish = done }))
    await render(run())
    expect($("[data-testid='g1e-answer-pair']")).not.toBeNull()
    expect(client.drafts).not.toHaveBeenCalled()
    await act(async () => root.render(null))
    await act(async () => finish([BENCHMARK]))
    expect(client.versions).not.toHaveBeenCalled()
  })

  it("keeps the editor off for a version of another benchmark even with a matching dataset", async () => {
    client.versions.mockResolvedValue([{ ...VERSIONS[0], benchmark_id: "another" }])
    await render(run())
    expect($("[data-testid='g1e-answer-pair']")).not.toBeNull()
    expect($("[data-testid='g1e-ws-edit-ground-truth']")?.hasAttribute("disabled")).toBe(true)
    expect(client.drafts).not.toHaveBeenCalled()
  })

  it("W1: settles a run that names no question set as read-only, never resolving for ever", async () => {
    await render(run({ question_set_ref: null as unknown as string, benchmark_id: null, dataset_ref: null }))
    expect($("[data-testid='g1e-ws-ground-truth-resolving']")).toBeNull()
    expect($("[data-testid='g1e-ws-ground-truth-off']")?.dataset.reason).toBe("not_a_benchmark")
  })

  it("keeps editing off, in words, when the run's benchmark can't be read", async () => {
    client.benchmarks.mockRejectedValue(new Error("boom"))
    await render(run())
    expect($("[data-testid='g1e-ws-ground-truth-off']")?.dataset.reason).toBe("unreadable")
  })

  it("opens no draft until Edit is pressed", async () => {
    await render(run())
    expect(($("[data-testid='g1e-ws-edit-ground-truth']") as HTMLButtonElement).disabled).toBe(false)
    expect(client.drafts).not.toHaveBeenCalled()
    expect(client.create).not.toHaveBeenCalled()
  })

  it("reuses your draft of the benchmark's newest version, never one of an older version or another benchmark", async () => {
    await render(run())
    await openEditor()
    expect(client.create).not.toHaveBeenCalled()
    expect($("[data-testid='g1e-ws-gt-editor']")?.dataset.draftId).toBe("d-mine")
    expect($("[data-testid='g1e-ws-gt-effect']")).toBeNull()  // authored, not generated
    expect(($("[data-testid='g1e-ws-gt-answer']") as HTMLTextAreaElement).value).toBe("About 3.9 million.")
    // Chosen from the one list read; no other draft is read to find it.
    expect(client.drafts).toHaveBeenCalledTimes(1)
    expect(new Set(client.read.mock.calls.map((c) => c[0]))).toEqual(new Set(["d-mine"]))
  })

  it.each([{ benchmark_id: "another" }, { base_version: 2 }, { base_version: null }])(
    "doesn't open a draft whose target changed since it was listed: %o", async (target) => {
      client.read.mockResolvedValueOnce(draftOf("d-mine", { ...target, questions: [
        { ...draftOf("d-mine").questions[0], expected_answer: "private reply" },
      ] }))
      await render(run())
      await openEditor()
      expect($("[data-testid='g1e-ws-gt-editor']")).toBeNull()
      expect(host.innerHTML).not.toContain("private reply")
      await act(async () => $("[data-testid='g1e-ws-gt-retry-read']")!.click())
      expect($("[data-testid='g1e-ws-gt-editor']")?.dataset.draftId).toBe("d-mine")
      expect(client.save).not.toHaveBeenCalled()
    },
  )

  it("finds the run's version by the dataset the run names, not by parsing a dataset name", async () => {
    // The ref reads like version 2, but the run names version 3's dataset: the versions list decides.
    await render(run({ dataset_ref: `main.demo.benchmark_${KEY}__b3` }))
    await openEditor()
    await act(async () => $("[data-testid='g1e-ws-gt-save']")!.click())
    await settle()
    expect($("[data-testid='g1e-ws-gt-saved']")?.dataset.runVersion).toBe("3")
  })

  it("keeps editing off when the run names no benchmark, whatever its ref looks like", async () => {
    await render(run({ benchmark_id: null, dataset_ref: null }))
    expect($("[data-testid='g1e-ws-ground-truth-off']")?.dataset.reason).toBe("not_a_benchmark")
    expect(client.benchmarks).not.toHaveBeenCalled()
  })

  it("opens a new draft from the newest version when you have none to reuse", async () => {
    client.drafts.mockResolvedValue([summary("d-old"), summary("d-other")])
    await render(run())
    await openEditor()
    expect(client.create).toHaveBeenCalledWith(BENCHMARK.name, KEY)
    expect($("[data-testid='g1e-ws-gt-editor']")?.dataset.draftId).toBe("d-new")
  })

  it("writes the expected answer, facts and sources as one draft edit at the draft's revision", async () => {
    await render(run())
    await openEditor()
    const answer = $("[data-testid='g1e-ws-gt-answer']") as HTMLTextAreaElement
    const facts = $("[data-testid='g1e-ws-gt-facts']") as HTMLTextAreaElement
    await act(async () => {
      setValue(answer, "About 4.1 million.")
      setValue(facts, "Net revenue is 4.1 million\nRefunds are out")
    })
    await act(async () => $("[data-testid='g1e-ws-gt-source-remove']")!.click())
    const updated = draftOf("d-mine", { revision: 5, questions: [{ ...draftOf("d-mine").questions[0],
      expected_answer: "About 4.1 million.", expected_facts: ["Net revenue is 4.1 million", "Refunds are out"], expected_sources: [] }] })
    client.edit.mockResolvedValueOnce(updated)
    client.read.mockResolvedValueOnce(updated)
    await act(async () => $("[data-testid='g1e-ws-gt-apply']")!.click())
    await settle()
    expect(client.edit).toHaveBeenCalledWith("d-mine", 4, [{
      op: "edit", question_id: Q, expected_answer: "About 4.1 million.",
      expected_facts: ["Net revenue is 4.1 million", "Refunds are out"], expected_sources: [],
    }])
    expect(($("[data-testid='g1e-ws-gt-save']") as HTMLButtonElement).disabled).toBe(false)
  })

  it("saves the draft as the next version and says which, and that this run keeps its own", async () => {
    await render(run())
    await openEditor()
    await act(async () => $("[data-testid='g1e-ws-gt-save']")!.click())
    await settle()
    expect(client.save).toHaveBeenCalledWith("d-mine", 4, undefined)  // chat-3w: the shared save takes a name; a workspace edit never names a benchmark
    const saved = $("[data-testid='g1e-ws-gt-saved']")!
    expect(saved.dataset.version).toBe("4")
    expect(saved.dataset.runVersion).toBe("2")
    const save = $("[data-testid='g1e-ws-gt-save']") as HTMLButtonElement
    expect(save.textContent).toBe("Saved as version 4")
    expect(save.disabled).toBe(true)
    expect(saved.compareDocumentPosition(save) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    await act(async () => setValue($("[data-testid='g1e-ws-gt-answer']") as HTMLTextAreaElement, "A new local value"))
    expect(save.textContent).not.toContain("Saved as")
    expect(save.disabled).toBe(true)
  })

  it("keeps the confirmed save when the benchmark view switches to its new version", async () => {
    await render(run())
    await openEditor()
    await act(async () => $("[data-testid='g1e-ws-gt-save']")!.click())
    const ref = `main.demo.benchmark_${KEY}__b4`
    client.versions.mockResolvedValue([...VERSIONS, { ...VERSIONS[0], version: 4, dataset_ref: ref }])
    client.benchmarks.mockResolvedValue([{ ...BENCHMARK, latest_version: 4 }])
    client.read.mockResolvedValue(draftOf("d-mine", { base_version: 4 }))
    await render(run({ question_set_ref: ref, dataset_ref: ref }))
    expect($("[data-testid='g1e-ws-gt-saved']")?.dataset.version).toBe("4")
    expect(($("[data-testid='g1e-ws-gt-save']") as HTMLButtonElement).disabled).toBe(true)
    expect(client.read).toHaveBeenCalledTimes(1)
  })

  it("hands the opened draft to Chat's AnswerJudging, so its corrections write to the same draft", async () => {
    await render(run())
    const fix = () => $("[data-testid='g1e-ws-repeat'] [data-testid='g1e-live-fix-sources']") as HTMLButtonElement
    expect(fix().disabled).toBe(true)
    await openEditor()
    expect(fix().disabled).toBe(false)
  })

  it("says so when the newest version no longer holds the question, and offers no editor", async () => {
    client.read.mockImplementation(async (id: string) => draftOf(id, { questions: [] }))
    await render(run())
    await openEditor()
    expect($("[data-testid='g1e-ws-gt-editor']")).toBeNull()
    expect($("[data-testid='g1e-ws-gt-not-in-draft']")).not.toBeNull()
  })
})

describe("lane Q12 (F-105's seam): a persona's own ground truth, edited in the workspace", () => {
  const withPersona = { ...m2Question(Q, "fail"), personas: [{ persona: "emea", outcome: "fail" as const, checks: [], expect: "answer" as const }] }
  const renderWithPersonas = async (draft: Draft) => {
    let revision = draft.revision
    client.edit.mockImplementation(async (id: string, base: number) => {
      if (base !== revision) throw new ApiError("stale revision", 409)
      return { ...draft, draft_id: id, revision: ++revision }
    })
    client.read.mockImplementation(async (id: string) => ({ ...draft, draft_id: id, revision }))
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: QUESTION_DETAIL_EXAMPLE })
    await act(async () => root.render(
      <RunQuestionWorkspace run={run()} groundTruthClient={client} runId={RUN_ID} questionId={Q} questions={[withPersona]}
        stopped={false} evalIdentity={null} client={verdictClient} onOpenQuestion={vi.fn()} onBack={vi.fn()} onOpenFix={vi.fn()} onForbidden={vi.fn()} />,
    ))
    await settle()
    await openEditor()
  }
  const withOutsider = (): Draft => {
    const d = draftOf("d-mine")
    return { ...d, questions: [{ ...d.questions[0], personas: { outsider: { expect: "refusal" } } }] }
  }
  const lastEdit = () => client.edit.mock.calls.at(-1)![2][0]

  it("offers each persona the run asked as and each the draft already has, and writes one persona's own expectations", async () => {
    await renderWithPersonas(withOutsider())
    expect($("[data-testid='g1e-ws-gt-persona'][data-persona='emea']")).not.toBeNull()
    expect($("[data-testid='g1e-ws-gt-persona'][data-persona='outsider']")).not.toBeNull()
    const emea = $("[data-testid='g1e-ws-gt-persona'][data-persona='emea']")!
    await act(async () => (emea.querySelector("[data-testid='g1e-ws-gt-persona-own']") as HTMLButtonElement).click())
    await act(async () => {
      setValue(emea.querySelector("[data-testid='g1e-ws-gt-persona-answer']") as HTMLTextAreaElement, "About 1.2 million.")
      setValue(emea.querySelector("[data-testid='g1e-ws-gt-persona-facts']") as HTMLTextAreaElement, '"1.2 million"')
    })
    await act(async () => $("[data-testid='g1e-ws-gt-apply']")!.click())
    await settle()
    expect(lastEdit().personas).toEqual({
      emea: { expect: "answer", expected_answer: "About 1.2 million.", expected_facts: ['"1.2 million"'] },
    })
    // An incremented revision alone isn't confirmation: this reply left the new persona out.
    expect(($("[data-testid='g1e-ws-gt-persona-answer']") as HTMLTextAreaElement).value).toBe("About 1.2 million.")
    expect(($("[data-testid='g1e-ws-gt-save']") as HTMLButtonElement).disabled).toBe(true)
  })

  it("removes a persona's own expectations with null, and sends no personas when none changed", async () => {
    await renderWithPersonas(withOutsider())
    await act(async () => $("[data-testid='g1e-ws-gt-apply']")!.click())
    await settle()
    expect(lastEdit()).not.toHaveProperty("personas")
    const outsider = $("[data-testid='g1e-ws-gt-persona'][data-persona='outsider']")!
    await act(async () => (outsider.querySelector("[data-testid='g1e-ws-gt-persona-remove']") as HTMLButtonElement).click())
    const removed = draftOf("d-mine", { revision: 6 })
    client.edit.mockResolvedValueOnce(removed)
    client.read.mockResolvedValueOnce(removed)
    await act(async () => $("[data-testid='g1e-ws-gt-apply']")!.click())
    await settle()
    expect(client.edit.mock.calls.map((call) => call[1])).toEqual([4, 5])
    expect(lastEdit().personas).toEqual({ outsider: null })
    expect(($("[data-testid='g1e-ws-gt-save']") as HTMLButtonElement).disabled).toBe(false)
  })
})

describe("adr113_screen a run's conversation in the question workspace (ADR-113 increment 4)", () => {
  const citation = { kind: "table_or_metric_view" as const, ref: "main.air.routes", label: "routes", url: "https://workspace.example.test/x" }
  const TURNS: ConversationTurn[] = [
    { turn: 1, question: "Busiest route?", outcome: "pass", checks: [{ check_id: "rows_match", outcome: "pass", reason: null }],
      repeats: [{ repeat: 1, status: "completed", final_answer: "JFK to LAX, by far.", citations: [citation] }],
      ground_truth: { expected_answer: "JFK to LAX.", expected_facts: [] }, expected_sources: [],
      saved_grade: { verdict: "right", graded_by_you: true } },
    { turn: 2, question: "And its load?", outcome: "fail", checks: [{ check_id: "facts_match", outcome: "fail", reason: null }],
      repeats: [{ repeat: 1, status: "completed", final_answer: "About 88%.", citations: [] }],
      ground_truth: { expected_answer: null, expected_facts: ["\"91%\""] }, expected_sources: [{ kind: "table_or_metric_view", ref: "main.air.routes" }],
      saved_grade: null },
  ]
  const CONVERSATION: QuestionDetail = {
    ...QUESTION_DETAIL_EXAMPLE, question: "Busiest route?", repeats: [], checks: [{ check_id: "conversation", outcome: "fail", reason: "wrong_turn" }],
    outcome: "fail", conversation: { turns: 2, outcome: "fail", reason: "wrong_turn", wrong_turns: [2] }, turns: TURNS,
  }

  it("links the first recorded miss in turn order, not the order the evidence arrived", async () => {
    await render(run(), { ...CONVERSATION, turns: [{ ...TURNS[1], turn: 3 }, TURNS[1], TURNS[0]],
      conversation: { turns: 3, outcome: "fail", reason: "wrong_turn", wrong_turns: [3, 2] } })
    const link = $("[data-testid='g1e-first-miss']") as HTMLButtonElement
    expect(link.textContent).toMatch(/turn 2/)
    link.click()
    expect(document.activeElement?.getAttribute("data-turn")).toBe("2")
    expect([...host.querySelectorAll("[data-testid='g1e-ws-turn']")].map(t => t.getAttribute("data-turn"))).toEqual(["1", "2", "3"])
  })

  it("does not claim a first error when an earlier turn is missing", async () => {
    await render(run(), { ...CONVERSATION, turns: [TURNS[1]] })
    expect($("[data-testid='g1e-first-miss']")).toBeNull()
  })

  it("adr113_screen shows the verdict naming the wrong turn, then each turn in order as a single answer shows", async () => {
    await render(run(), CONVERSATION)
    expect($("[data-testid='g1e-ws-conversation-verdict']")?.textContent).toBe(conversationVerdictText(CONVERSATION.conversation!))
    const turns = [...host.querySelectorAll("[data-testid='g1e-ws-turn']")]
    expect(turns.map((t) => t.getAttribute("data-turn"))).toEqual(["1", "2"])
    expect(turns.map((t) => t.getAttribute("data-outcome"))).toEqual(["pass", "fail"])
    expect(turns[0].querySelector("[data-testid='g1e-ws-turn-question']")?.textContent).toContain("Busiest route?")
    expect(turns[0].querySelector("[data-testid='g1e-ws-turn-answer']")?.textContent).toContain("JFK to LAX, by far.")
    expect(turns[0].querySelector("[data-testid='g1e-ws-turn-cited']")?.textContent).toContain("routes")
    expect(turns[1].querySelector("[data-testid='g1e-ws-turn-checks']")?.textContent).toMatch(/Facts/i)
    expect(turns[1].querySelector("[data-testid='g1e-ws-turn-ground-truth']")?.textContent).toContain("91%")
  })

  it("adr113_screen shows a person's grade on the turn they graded, and none on the others", async () => {
    await render(run(), CONVERSATION)
    const [one, two] = [...host.querySelectorAll("[data-testid='g1e-ws-turn']")]
    expect(one.querySelector("[data-testid='g1e-ws-turn-saved-grade']")).not.toBeNull()
    expect(two.querySelector("[data-testid='g1e-ws-turn-saved-grade']")).toBeNull()
  })

  // Lane M24i (the a turn's disagreement is the server's, never false by default.
  it("M24i a turn the judges failed against a saved Right is marked as disagreeing", async () => {
    const turns = [{ ...TURNS[0], outcome: "fail" as const, disagrees: true }, TURNS[1]]
    await render(run(), { ...CONVERSATION, turns })
    const [one] = [...host.querySelectorAll("[data-testid='g1e-ws-turn']")]
    expect(one.querySelector("[data-testid='g1e-ws-turn-disagrees']")).not.toBeNull()
  })

  it("adr113_screen a single question shows no conversation view", async () => {
    await render(run())
    expect($("[data-testid='g1e-ws-conversation']")).toBeNull()
  })
})

describe("lane B19's bounds in the ground-truth editor (question_set draft.bounds, lane Q21)", () => {
  const refuse = (detail: string) => client.edit.mockRejectedValueOnce(new ApiError(detail, 422))

  it("caps the expected answer and the facts at the drafts core's bounds", async () => {
    await render(run())
    await openEditor()
    expect(($("[data-testid='g1e-ws-gt-answer']") as HTMLTextAreaElement).maxLength).toBe(EXPECTED_ANSWER_MAX_CHARS)
    const facts = $("[data-testid='g1e-ws-gt-facts']") as HTMLTextAreaElement
    const tooMany = Array.from({ length: FACTS_MAX + 3 }, (_, i) => `fact ${i}`).join("\n")
    await act(async () => setValue(facts, `${"x".repeat(FACT_MAX_CHARS + 10)}\n${tooMany}`))
    const lines = ($("[data-testid='g1e-ws-gt-facts']") as HTMLTextAreaElement).value.split("\n")
    expect(lines.length).toBeLessThanOrEqual(FACTS_MAX)
    expect(Math.max(...lines.map((l) => l.length))).toBeLessThanOrEqual(FACT_MAX_CHARS)
  })

  it("shows a bound's 422 in its own words beside the field it names", async () => {
    await render(run())
    await openEditor()
    const words = `at most ${FACT_MAX_CHARS.toLocaleString("en-US")} characters (this one has 1,001)`
    refuse(`edits[0].expected_facts[2]: ${words}`)
    await act(async () => $("[data-testid='g1e-ws-gt-apply']")!.click())
    await settle()
    expect($("[data-testid='g1e-ws-gt-facts-refused']")?.textContent).toContain(words)
    expect($("[data-testid='g1e-ws-gt-answer-refused']")).toBeNull()
  })

  it("never renders private error text masquerading as a field bound", async () => {
    await render(run())
    await openEditor()
    refuse("edits[0].expected_answer: private error detail")
    await act(async () => $("[data-testid='g1e-ws-gt-apply']")!.click())
    expect($("[data-testid='g1e-ws-gt-draft'] [role='alert']")).not.toBeNull()
    expect(host.innerHTML).not.toContain("private error detail")
    expect(($("[data-testid='g1e-ws-gt-save']") as HTMLButtonElement).disabled).toBe(true)
  })

  it("puts a persona's refusal beside that persona's field", async () => {
    const d = draftOf("d-mine")
    const withOutsider = { ...d, questions: [{ ...d.questions[0], personas: { outsider: { expect: "refusal" as const } } }] }
    client.read.mockImplementation(async (id: string) => ({ ...withOutsider, draft_id: id }))
    await render(run())
    await openEditor()
    const words = "at most 16,000 characters (this one has 16,004)"
    refuse(`edits[0].personas.outsider.expected_answer: ${words}`)
    await act(async () => $("[data-testid='g1e-ws-gt-apply']")!.click())
    await settle()
    const outsider = $("[data-testid='g1e-ws-gt-persona'][data-persona='outsider']")!
    expect(outsider.querySelector("[data-testid='g1e-ws-gt-persona-answer-refused']")?.textContent).toContain(words)
    expect($("[data-testid='g1e-ws-gt-answer-refused']")).toBeNull()
  })
})

// CV1 (a dev run, question q1, a two-turn conversation): the question view says what failed, shows each turn's
// ground truth, puts Edit the ground truth in the Ground truth header, and edits one turn through the same editor.
const SOUTHWEST = { kind: "agent" as const, ref: "00000000000040008000000000000a01", name: "Southwest Airlines Flight Operations (twin)" }
const TURN_ONE_ANSWER = "Southwest had 1,200,000 scheduled flights in 2024."
const TURN_TWO_ANSWER = "Southwest had 1,180,000 scheduled flights in 2025."
const turnCheck = (check_id: string, outcome: "pass" | "fail" | "not_evaluable", reason: string | null = null) =>
  ({ check_id, outcome, reason, object: null })
const turnOf = (n: number, answer: string, checks: ConversationTurn["checks"]): ConversationTurn => ({
  turn: n, question: `Question ${n}`, outcome: checks.some((c) => c.outcome === "fail") ? "fail" : "pass", checks, repeats: [],
  ground_truth: { expected_answer: answer, expected_facts: [] }, expected_sources: [SOUTHWEST], saved_grade: null,
})
const CONVERSATION_DETAIL: QuestionDetail = {
  ...QUESTION_DETAIL_EXAMPLE,
  ground_truth: null,
  conversation: { turns: 2, outcome: "fail", reason: "wrong_turn", wrong_turns: [1, 2] },
  turns: [
    turnOf(1, TURN_ONE_ANSWER, [turnCheck("citation_match", "fail", "expected_source_not_cited"), turnCheck("correctness", "fail")]),
    turnOf(2, TURN_TWO_ANSWER, [turnCheck("correctness", "fail")]),
  ],
}
const CONVERSATION_DRAFT = draftOf("d-mine", {
  questions: [{ id: Q, question: "Question 1", expected_answer: null, expected_facts: [], expected_sources: [],
    turns: [
      { turn: 1, question: "Question 1", expected_answer: TURN_ONE_ANSWER, expected_facts: [], expected_sources: [SOUTHWEST] },
      { turn: 2, question: "Question 2", expected_answer: TURN_TWO_ANSWER, expected_facts: [], expected_sources: [SOUTHWEST] },
    ] }],
})

describe("G9: what a generated correction changes, before saving from a run", () => {
  const sources: NonNullable<QuestionDetail["sources"]> = { outcome: "pass", answer_status: "checked", repeat: 1,
    expected: [], cited: [], missing: [], extra: [] }
  const reference = { sql: "SELECT 4500000 AS sales", result: null }
  const generated = { ...BENCHMARK, source: "generated", scope_id: "sales" }
  const effect = () => $("[data-testid='g1e-ws-gt-effect']")
  const draftQuestion = { id: Q, question: QUESTION_DETAIL_EXAMPLE.question, origin: "generated" as const,
    expected_answer: null, expected_facts: [], expected_sources: [SOUTHWEST] }
  const applied = (answer: string) => draftOf("d-mine", { revision: 5, questions: [{ ...draftQuestion, expected_answer: answer }] })
  const button = (action: string) => $(`[data-testid='g1e-ws-gt-${action}']`) as HTMLButtonElement
  const answerField = () => $("[data-testid='g1e-ws-gt-answer']") as HTMLTextAreaElement

  async function show(over: Partial<QuestionDetail> = {}, version = 3) {
    const ref = VERSIONS[version - 2].dataset_ref
    client.benchmarks.mockResolvedValue([generated])
    client.read.mockResolvedValue(draftOf("d-mine", { questions: [draftQuestion] }))
    await render(run({ question_set_ref: ref, dataset_ref: ref, scope_id: "sales", benchmark_version: version }),
      { ...QUESTION_DETAIL_EXAMPLE, run_id: RUN_ID, reference, sources, ...over })
    expect(client.drafts).not.toHaveBeenCalled()
    expect(effect()).toBeNull()
  }

  describe("T4a: the owner selects one calculation at save", () => {
    const id = "g-abcd0000abcd0001"
    const net = { item_id: "g-abcd0000abcd0002", label: "Net sales after refunds (USD)" }
    const other = { item_id: "g-abcd0000abcd0003", label: "Sales before discounts (USD)" }
    const question = { ...draftQuestion, id, calculation_options: [net, other] }
    const before = draftOf("d-mine", { revision: 1, questions: [question, { ...draftQuestion, id: other.item_id, calculation_options: [net] }] })
    const picker = () => $("[data-testid='g1e-ws-gt-calculation']") as HTMLSelectElement
    async function choose(value: string) {
      expect(picker()).not.toBeNull()
      await act(async () => {
        picker().value = value
        picker().dispatchEvent(new Event("change", { bubbles: true }))
      })
    }
    async function open(draft = before, version = 3) {
      await show({ question_id: id }, version)
      client.read.mockResolvedValue(draft)
      await openEditor()
    }

    it("reopens a saved draft on the new base with only that base's eligible calculations", async () => {
      await open()
      await choose(net.item_id)
      await act(async () => button("save").click())
      expect(picker()).toBeNull() // A receipt must not carry the old options into the new version.
      await act(async () => root.render(null))
      const ref = `main.demo.benchmark_${KEY}__b4`
      client.benchmarks.mockResolvedValue([{ ...generated, latest_version: 4 }])
      client.versions.mockResolvedValue([...VERSIONS, { ...VERSIONS[1], version: 4, dataset_ref: ref }])
      client.drafts.mockResolvedValue([summary("d-old"), { ...summary("d-mine"), base_version: 4 }])
      client.read.mockResolvedValue({ ...before, base_version: 4, questions: [{ ...question, calculation_options: [other] }] })
      await render(run({ question_set_ref: ref, dataset_ref: ref, scope_id: "sales", benchmark_version: 4 }),
        { ...QUESTION_DETAIL_EXAMPLE, question_id: id, run_id: RUN_ID, reference, sources })
      await openEditor()
      expect(client.create).not.toHaveBeenCalled()
      expect(client.read).toHaveBeenLastCalledWith("d-mine")
      expect([...picker().options].map(o => o.value)).toEqual(["", other.item_id])
      await choose(other.item_id)
      expect(effect()?.textContent).toMatch(/version 5.*Sales before discounts/)
      expect(button("save").disabled).toBe(false)
      expect(client.save).toHaveBeenCalledTimes(1)
    })

    it("opens a fresh revision for a calculation-only change after a prose save; a retry keeps it", async () => {
      await show({ question_id: id })
      client.drafts.mockResolvedValue([{ ...summary("d-mine"), revision_saved: true }])
      const fresh = { ...before, draft_id: "d-new" }
      client.create.mockResolvedValue(fresh)
      client.read.mockResolvedValue(fresh)
      await openEditor()
      expect(client.create).toHaveBeenCalledExactlyOnceWith(generated.name, KEY)
      expect(client.read).toHaveBeenLastCalledWith("d-new")
      await choose(net.item_id)
      client.save.mockRejectedValueOnce(new ApiError("timeout", 408))
      await act(async () => button("save").click())
      await settle()
      await act(async () => button("save").click())
      await settle()
      expect(client.edit).not.toHaveBeenCalled()
      expect(client.create).toHaveBeenCalledTimes(1)
      expect(client.save.mock.calls).toEqual(Array(2).fill(["d-new", 1, undefined, { [id]: net.item_id }]))
      expect(picker()).toBeNull()
    })

    it("preserves a choice across Apply but keeps it out of the edit, then confirms only the visible option", async () => {
      await open()
      await choose(other.item_id)
      const expected_answer = "Net sales after refunds: $4.2M"
      await act(async () => setValue(answerField(), expected_answer))
      expect(button("save").disabled).toBe(true)
      const after = { ...before, revision: 2, questions: [{ ...question, expected_answer }, before.questions[1]] }
      client.edit.mockResolvedValueOnce(after)
      client.read.mockResolvedValue(after)
      await act(async () => button("apply").click())
      expect(client.edit).toHaveBeenCalledExactlyOnceWith("d-mine", 1, [{ op: "edit", question_id: id, expected_answer,
        expected_facts: [], expected_sources: [SOUTHWEST] }])
      expect(picker().value).toBe(other.item_id)
      expect(answerField().value).toBe(expected_answer)
      await choose(net.item_id)
      expect(effect()?.textContent).toContain(net.label)
      expect(effect()?.textContent).not.toContain(other.label)
      expect(button("save").disabled).toBe(false)
      await act(async () => button("save").click())
      expect(client.save).toHaveBeenCalledExactlyOnceWith("d-mine", 2, undefined, { [id]: net.item_id })
      expect(client.startRun).not.toHaveBeenCalled()
      expect($("[data-testid='g1e-ws-gt-saved']")?.textContent).toContain("This run keeps version 3 and its scores.")
      expect($("[data-testid='g1e-ws-gt-saved']")?.textContent).toContain(net.label)
      expect(host.textContent).not.toContain("The new version will save")
    })

    it("keeps an applied edit but never silently falls back when the selected option changes on reread", async () => {
      await open()
      await choose(net.item_id)
      const expected_answer = "Applied answer"
      await act(async () => setValue(answerField(), expected_answer))
      const after = { ...before, revision: 2, questions: [{ ...question, expected_answer, calculation_options: [{ ...net, label: "Different meaning" }] }] }
      client.edit.mockResolvedValueOnce(after)
      client.read.mockResolvedValue(after)
      await act(async () => button("apply").click())
      expect(answerField().value).toBe(expected_answer)
      expect(button("save").disabled).toBe(true)
      expect(host.textContent).toMatch(/calculation.*no longer available/i)
      await choose("")
      expect(effect()?.textContent).toContain("The calculation still decides the score.")
      await act(async () => button("save").click())
      expect(client.save).toHaveBeenCalledExactlyOnceWith("d-mine", 2, undefined)
    })

    it("does not offer the newest version's options under an old run or carry a choice into another question", async () => {
      await open(before, 2)
      expect(picker()).toBeNull()
      await act(async () => root.render(null))
      client.drafts.mockClear()
      await open()
      await choose(other.item_id)
      const ref = VERSIONS[1].dataset_ref
      await render(run({ question_set_ref: ref, dataset_ref: ref, scope_id: "sales", benchmark_version: 3 }),
        { ...QUESTION_DETAIL_EXAMPLE, question_id: other.item_id, run_id: RUN_ID, reference, sources })
      await openEditor()
      expect(picker().value).toBe("")
      expect(button("save").disabled).toBe(true)
      await choose(net.item_id)
      await act(async () => button("save").click())
      expect(client.save).toHaveBeenCalledExactlyOnceWith("d-mine", 1, undefined, { [other.item_id]: net.item_id })
    })

    it.each([409, 422, 403])("keeps the choice visible after refusal %i, with no automatic fallback or disclosure", async (status) => {
      await open()
      await choose(net.item_id)
      client.save.mockRejectedValueOnce(new ApiError(status === 409 ? "stale_version" : "calculation_replacements: private detail", status))
      await act(async () => button("save").click())
      expect(picker().value).toBe(net.item_id)
      expect(button("save").disabled).toBe(true)
      expect(host.textContent).toMatch(status === 409 ? /newer version/i : status === 403 ? /only an owner/i : /calculation.*unavailable/i)
      expect(host.textContent).not.toMatch(/private detail|ask the chat/i)
      expect($("[data-testid='g1e-ws-gt-saved']")).toBeNull()
      expect(client.save).toHaveBeenCalledExactlyOnceWith("d-mine", 1, undefined, { [id]: net.item_id })
    })

    it.each([408, 502])("checks the original revision after a %i before letting the owner retry the identical save", async (status) => {
      await open()
      await choose(net.item_id)
      client.save.mockRejectedValueOnce(new ApiError("private detail", status))
      await act(async () => button("save").click())
      expect(client.read).toHaveBeenCalledTimes(2)
      expect(client.save).toHaveBeenCalledTimes(1)
      expect(picker().value).toBe(net.item_id)
      expect(picker().disabled).toBe(true)
      expect(button("apply").disabled).toBe(true)
      expect(button("save").disabled).toBe(false)
      expect(host.textContent).not.toMatch(/nothing was saved|private detail/i)
      await act(async () => button("save").click())
      expect(client.save.mock.calls).toEqual(Array(2).fill(["d-mine", 1, undefined, { [id]: net.item_id }]))
      expect($("[data-testid='g1e-ws-gt-saved']")?.dataset.version).toBe("4")
    })

    it("preserves the choice but does not infer success if the base advanced during a lost save", async () => {
      await open()
      await choose(net.item_id)
      client.save.mockRejectedValueOnce(new ApiError("timeout", 408))
      client.read.mockResolvedValueOnce({ ...before, base_version: 4 })
      await act(async () => button("save").click())
      expect(picker().value).toBe(net.item_id)
      expect(button("save").disabled).toBe(true)
      expect(button("retry-read")).toBeNull()
      expect(host.textContent).toMatch(/copy your changes.*reload/i)
      expect($("[data-testid='g1e-ws-gt-saved']")).toBeNull()
      expect(client.save).toHaveBeenCalledTimes(1)
    })

    it("keeps a valid choice editable when an expectation, not the calculation, is refused", async () => {
      await open({ ...before, revision: 3 })
      await choose(net.item_id)
      client.save.mockRejectedValueOnce(new ApiError("questions[0].expected_facts: private detail", 422))
      await act(async () => button("save").click())
      expect(picker().value).toBe(net.item_id)
      expect(effect()?.textContent).toContain(net.label)
      expect(host.textContent).toMatch(/check its expected answer, facts and sources/i)
      expect(host.textContent).not.toMatch(/unavailable|private detail/i)
    })

    it("does not treat malformed, self-referencing or duplicate options as choices", async () => {
      await open({ ...before, questions: [{ ...question, calculation_options: [
        { ...net, item_id: id }, { ...net, item_id: "not-an-item" }, { ...other, label: " " }, net, { ...net, label: "Conflicting option" },
      ] }] })
      expect(picker()).toBeNull()
      expect(button("save").disabled).toBe(true)
      expect(effect()?.textContent).toMatch(/calculation still decides.*benchmark owner/i)
    })

    it("does not mistake a previous save of this revision for confirmation of a new calculation", async () => {
      await open()
      await choose(net.item_id)
      client.save.mockResolvedValueOnce({ benchmark_id: KEY, version: 3, question_set_ref: VERSIONS[1].dataset_ref, skipped: 0 })
      await act(async () => button("save").click())
      expect($("[data-testid='g1e-ws-gt-saved']")).toBeNull()
      expect(button("save").disabled).toBe(true)
      expect(host.textContent).toMatch(/copy your changes.*reload/i)
    })
  })

  it("explains retained calculations as you edit and still does after Apply, before Save, without another evidence read", async () => {
    await show({ held_out: true })
    await openEditor()
    expect(client.read).toHaveBeenCalledTimes(1)
    expect($("[data-testid='g1e-ws-gt-editor']")?.textContent).not.toContain("AI compares Genie One's answer with this one")
    const answer = "Net sales were $4.2 million."
    await act(async () => setValue($("[data-testid='g1e-ws-gt-answer']") as HTMLTextAreaElement, answer))
    const warning = "The new version will save your expected answer. The calculation still decides the score."
    expect(effect()?.textContent).toContain(warning)
    expect(effect()?.classList.contains("border-warning")).toBe(true)
    expect(effect()?.textContent).toContain("stays held out")
    expect(effect()?.textContent).not.toContain(reference.sql)
    expect(client.edit).not.toHaveBeenCalled()
    client.edit.mockResolvedValueOnce(applied(answer))
    client.read.mockResolvedValue(applied(answer))
    await act(async () => $("[data-testid='g1e-ws-gt-apply']")!.click())
    await settle()
    expect(client.edit).toHaveBeenCalledWith("d-mine", 4, [{ op: "edit", question_id: Q, expected_answer: answer,
      expected_facts: [], expected_sources: [SOUTHWEST] }])
    const save = $("[data-testid='g1e-ws-gt-save']")!
    expect(save.getAttribute("aria-describedby")).toBe(effect()!.id)
    expect(effect()!.closest("details, [hidden]")).toBeNull()
    expect(effect()!.compareDocumentPosition(save) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(effect()!.textContent).toContain(warning)
    expect((save as HTMLButtonElement).disabled).toBe(false)
    expect(client.save).not.toHaveBeenCalled()
    expect(client.startRun).not.toHaveBeenCalled()
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledTimes(1)
    expect(client.versions).toHaveBeenCalledTimes(1)
  })

  it.each([false, true])("announces a confirmed Apply and focuses Save unless focus moved elsewhere (%s)", async (moved) => {
    await show()
    await openEditor()
    const updated = applied("Net sales")
    let confirm!: (value: Draft) => void
    client.edit.mockResolvedValueOnce(updated)
    client.read.mockReturnValueOnce(new Promise<Draft>((done) => { confirm = done }))
    await act(async () => setValue(answerField(), "Net sales"))
    button("apply").focus()
    await act(async () => button("apply").click())
    const status = () => $("[data-testid='g1e-ws-gt-draft'] [role='status']")
    expect(status()?.textContent ?? "").not.toContain("revision 5")
    const back = $("[data-testid='g1e-ws-back']")!
    if (moved) back.focus()
    await act(async () => confirm(updated))
    expect(document.activeElement === (moved ? back : button("save"))).toBe(true)
    expect(status()?.textContent).toMatch(/applied.*draft revision 5/i)
    expect(answerField().value).toBe("Net sales")
    expect(client.edit).toHaveBeenCalledTimes(1)
    expect(client.save).not.toHaveBeenCalled()
  })

  it("never saves a previous draft under a different visible correction, including during Apply and its read back", async () => {
    await show()
    await openEditor()
    const save = () => $("[data-testid='g1e-ws-gt-save']") as HTMLButtonElement
    const apply = () => $("[data-testid='g1e-ws-gt-apply']") as HTMLButtonElement
    const answer = "$4.2 million after refunds."
    expect(save().disabled).toBe(false) // An earlier confirmed edit already exists on this draft.
    await act(async () => setValue($("[data-testid='g1e-ws-gt-answer']") as HTMLTextAreaElement, answer))
    expect(save().disabled).toBe(true)
    expect($("[data-testid='g1e-ws-gt-apply-note']")?.textContent).toContain("Apply your changes")
    let confirm!: (value: Draft) => void
    let read!: (value: Draft) => void
    const updated = draftOf("d-mine", { revision: 5, questions: [{ ...draftQuestion, expected_answer: answer }] })
    client.edit.mockReturnValueOnce(new Promise<Draft>((done) => { confirm = done }))
    client.read.mockReturnValueOnce(new Promise<Draft>((done) => { read = done }))
    await act(async () => { apply().click(); apply().click() })
    expect(apply().textContent).toContain("Applying")
    expect(apply().disabled).toBe(true)
    expect(client.edit).toHaveBeenCalledTimes(1)
    await act(async () => confirm(updated))
    expect(save().disabled).toBe(true)
    await act(async () => { apply().click(); save().click() })
    expect(client.edit).toHaveBeenCalledTimes(1)
    expect(client.save).not.toHaveBeenCalled()
    await act(async () => read(updated))
    expect(save().disabled).toBe(false)
    await act(async () => save().click())
    expect(client.save).toHaveBeenCalledExactlyOnceWith("d-mine", 5, undefined)
    expect(client.startRun).not.toHaveBeenCalled()
  })

  it.each(["timeout", "stale revision", "other draft"])("offers a read-only retry when the applied revision cannot be confirmed: %s", async (failure) => {
    await show()
    await openEditor()
    const answer = "Net after returns"
    await act(async () => setValue($("[data-testid='g1e-ws-gt-answer']") as HTMLTextAreaElement, answer))
    client.edit.mockResolvedValueOnce(applied(answer))
    if (failure === "timeout") client.read.mockRejectedValueOnce(new Error("timeout"))
    if (failure === "other draft") client.read.mockResolvedValueOnce(draftOf("d-other", { revision: 5 }))
    // Otherwise the old revision comes back from show after the write of revision 5.
    await act(async () => $("[data-testid='g1e-ws-gt-apply']")!.click())
    expect(($("[data-testid='g1e-ws-gt-answer']") as HTMLTextAreaElement).value).toBe(answer)
    expect(($("[data-testid='g1e-ws-gt-apply']") as HTMLButtonElement).disabled).toBe(true)
    expect(($("[data-testid='g1e-ws-gt-save']") as HTMLButtonElement).disabled).toBe(true)
    expect(host.textContent).not.toContain("Applied to draft revision")
    client.read.mockResolvedValue(draftOf("d-mine", { revision: 5, questions: [{ ...draftQuestion, expected_answer: answer }] }))
    button("retry-read").focus()
    await act(async () => $("[data-testid='g1e-ws-gt-retry-read']")!.click())
    expect(($("[data-testid='g1e-ws-gt-save']") as HTMLButtonElement).disabled).toBe(false)
    expect(document.activeElement === button("save")).toBe(true)
    expect(host.textContent).toContain("Applied to draft revision 5")
    expect(client.edit).toHaveBeenCalledTimes(1)
    expect(client.save).not.toHaveBeenCalled()
  })

  const answer = "Net after refunds"
  const exact = applied(answer)
  const other = "private conflicting reply"
  const mismatches: [string, Draft][] = [
    ["intervening change", { ...applied(other), revision: 6 }],
    ["later revision with identical fields", { ...exact, revision: 6 }],
    ["different draft", { ...exact, draft_id: "d-other" }],
    ["different benchmark", { ...exact, benchmark_id: "another" }],
    ["different base version", { ...exact, base_version: 4 }],
    ["different owner", { ...exact, owner: "another" }],
    ["different question", { ...exact, questions: [{ ...exact.questions[0], id: "other" }] }],
    ["changed question", { ...exact, questions: [{ ...exact.questions[0], question: other }] }],
    ["different answer", applied(other)],
    ["different facts", { ...exact, questions: [{ ...exact.questions[0], expected_facts: [other] }] }],
    ["different source", { ...exact, questions: [{ ...exact.questions[0], expected_sources: [{ ...SOUTHWEST, ref: "other" }] }] }],
  ]
  for (const leg of ["edit reply", "ordered read"]) {
    it.each(mismatches)(`preserves the visible correction on a conflicting ${leg}: %s`, async (_, conflict) => {
      await show()
      await openEditor()
      await act(async () => setValue(answerField(), answer))
      client.edit.mockResolvedValueOnce(leg === "edit reply" ? conflict : exact)
      client.read.mockResolvedValueOnce(leg === "ordered read" ? conflict : exact)
      await act(async () => button("apply").click())
      expect(answerField()?.value).toBe(answer)
      expect(answerField().readOnly).toBe(true)
      expect(answerField().matches(":disabled")).toBe(false) // Keyboard users can still copy their edits.
      expect(host.innerHTML).not.toContain(other)
      expect(button("apply").disabled).toBe(true)
      expect(button("save").disabled).toBe(true)
      expect($("[data-testid='g1e-ws-gt-draft']")?.textContent).toMatch(/copy your changes.*reload/i)
      await act(async () => { button("apply").click(); button("save").click() })
      expect(client.edit).toHaveBeenCalledTimes(1)
      expect(client.save).not.toHaveBeenCalled()
      expect(client.startRun).not.toHaveBeenCalled()
    })
  }

  it("a 409 isn't a lost acknowledgement, even when the next draft happens to have matching fields", async () => {
    await show()
    await openEditor()
    await act(async () => setValue(answerField(), answer))
    client.edit.mockRejectedValueOnce(new ApiError(other, 409))
    client.read.mockResolvedValue(exact)
    await act(async () => button("apply").click())
    expect(client.read).toHaveBeenCalledTimes(2)
    expect(answerField().value).toBe(answer)
    expect(button("save").disabled).toBe(true)
    expect(button("apply").disabled).toBe(true)
    expect(host.textContent).not.toMatch(/private conflicting reply|here's the latest/i)
    expect(host.textContent).toMatch(/draft changed.*copy your changes.*reload/i)
    expect(client.edit).toHaveBeenCalledTimes(1)
    expect(client.save).not.toHaveBeenCalled()
  })

  it.each([409, 408])("won't adopt a different revision on a Save %i after a confirmed Apply", async (status) => {
    await show()
    await openEditor()
    await act(async () => setValue(answerField(), answer))
    client.edit.mockResolvedValueOnce(exact)
    client.read.mockResolvedValueOnce(exact).mockResolvedValueOnce({ ...applied(other), revision: 6 })
    await act(async () => button("apply").click())
    client.save.mockRejectedValueOnce(new ApiError(status === 409 ? "stale_revision" : other, status))
    await act(async () => button("save").click())
    expect(client.save).toHaveBeenCalledExactlyOnceWith("d-mine", 5, undefined)
    expect(answerField().value).toBe(answer)
    expect(button("save").disabled).toBe(true)
    expect(button("apply").disabled).toBe(true)
    expect(host.innerHTML).not.toContain(other)
    expect(host.textContent).toMatch(/copy your changes.*reload/i)
    expect(client.edit).toHaveBeenCalledTimes(1)
  })

  it("locks a stale benchmark even when the draft itself hasn't advanced", async () => {
    await show()
    await openEditor()
    client.save.mockRejectedValueOnce(new ApiError("stale_version", 409))
    await act(async () => button("save").click())
    expect(host.textContent).toContain("A newer version of this benchmark was saved")
    expect(button("save").disabled).toBe(true)
    expect(button("apply").disabled).toBe(true)
    expect(client.save).toHaveBeenCalledTimes(1)
  })

  it.each([["other", 4], [KEY, 5]] as const)("doesn't confirm an unrelated Save reply (%s, version %i)", async (benchmark_id, version) => {
    await show()
    await openEditor()
    client.save.mockResolvedValueOnce({ benchmark_id, version, question_set_ref: other, skipped: 0 })
    await act(async () => button("save").click())
    expect($("[data-testid='g1e-ws-gt-saved']")).toBeNull()
    expect(host.innerHTML).not.toContain(other)
    expect(button("apply").disabled).toBe(true)
    expect(button("save").disabled).toBe(true)
    expect(client.save).toHaveBeenCalledTimes(1)
  })

  it("accepts the idempotent Save reply for an already saved revision", async () => {
    await show()
    // api 1.227: the read says this exact revision already has a receipt, so the server replies with base_version.
    client.read.mockResolvedValue(draftOf("d-mine", { questions: [draftQuestion], revision_saved: true }))
    await openEditor()
    client.save.mockResolvedValueOnce({ benchmark_id: KEY, version: 3, question_set_ref: VERSIONS[1].dataset_ref, skipped: 0 })
    await act(async () => button("save").click())
    expect($("[data-testid='g1e-ws-gt-saved']")?.dataset.version).toBe("3")
    expect(button("save").disabled).toBe(true)
    expect(client.save).toHaveBeenCalledTimes(1)
  })

  it("doesn't confirm a base_version Save reply for a revision that isn't saved yet", async () => {
    await show()
    await openEditor()
    client.save.mockResolvedValueOnce({ benchmark_id: KEY, version: 3, question_set_ref: VERSIONS[1].dataset_ref, skipped: 0 })
    await act(async () => button("save").click())
    expect($("[data-testid='g1e-ws-gt-saved']")).toBeNull()
    expect(client.save).toHaveBeenCalledTimes(1)
  })

  it("an unchanged revision with conflicting fields cannot unlock a retry of an unacknowledged edit", async () => {
    await show()
    await openEditor()
    await act(async () => setValue(answerField(), answer))
    client.edit.mockRejectedValueOnce(new Error(other))
    client.read.mockResolvedValueOnce({ ...applied(other), revision: 4 })
    await act(async () => button("apply").click())
    expect(button("apply").disabled).toBe(true)
    expect(button("save").disabled).toBe(true)
    expect(answerField().value).toBe(answer)
    expect(host.innerHTML).not.toContain(other)
    expect(client.edit).toHaveBeenCalledTimes(1)
  })

  it("reconciles a lost acknowledgement only on the exact matching revision, with an explicit read-only retry", async () => {
    await show()
    await openEditor()
    await act(async () => setValue(answerField(), answer))
    client.edit.mockRejectedValueOnce(new Error(other))
    client.read.mockRejectedValueOnce(new Error(other)).mockResolvedValueOnce(applied(other)).mockResolvedValueOnce(exact)
    await act(async () => button("apply").click())
    expect(button("save").disabled).toBe(true)
    await act(async () => button("retry-read").click())
    expect(answerField().value).toBe(answer)
    expect(button("save").disabled).toBe(true)
    expect(button("apply").disabled).toBe(true)
    expect(host.innerHTML).not.toContain(other)
    await act(async () => button("retry-read").click())
    expect(button("save").disabled).toBe(false)
    expect($("[data-testid='g1e-ws-gt-draft'] [role='alert']")).toBeNull()
    expect(client.read).toHaveBeenCalledTimes(4)
    expect(client.edit).toHaveBeenCalledTimes(1)
    expect(client.save).not.toHaveBeenCalled()
    await act(async () => button("save").click())
    expect(client.save).toHaveBeenCalledExactlyOnceWith("d-mine", 5, undefined)
  })

  it("keeps an unacknowledged edit on a confirmed unchanged draft for a separate Apply, never a blind Save", async () => {
    await show()
    await openEditor()
    await act(async () => setValue(answerField(), answer))
    client.edit.mockRejectedValueOnce(new Error(other))
    await act(async () => button("apply").click())
    expect(answerField().value).toBe(answer)
    expect(button("save").disabled).toBe(true)
    expect(host.textContent).toMatch(/couldn't confirm.*apply/i)
    expect(host.textContent).not.toContain(other)
    expect(client.edit).toHaveBeenCalledTimes(1)
    expect(client.save).not.toHaveBeenCalled()
    client.edit.mockResolvedValueOnce(exact)
    client.read.mockResolvedValueOnce(exact)
    await act(async () => button("apply").click())
    expect(client.edit).toHaveBeenCalledTimes(2)
    expect(button("save").disabled).toBe(false)
    expect(client.save).not.toHaveBeenCalled()
  })

  it("distinguishes expected sources from the route and explains agent, tool and skill evidence", async () => {
    await show()
    client.read.mockResolvedValueOnce(draftOf("d-mine", { questions: [{ ...draftQuestion, expected_sources: [
      SOUTHWEST, { kind: "table_or_metric_view", ref: "main.demo.sales" }, { kind: "mcp_server", ref: "sales" }, { kind: "skill", ref: "lookup" },
    ] }] }))
    await openEditor()
    expect(effect()?.textContent).not.toMatch(/must cite all|where Genie One is expected to look/)
    expect(effect()?.textContent).toContain("Each source we can check needs a match.")
    expect(effect()?.textContent).toMatch(/Genie Agent.*table or metric view/)
    expect(effect()?.textContent).toMatch(/MCP server.*observed call/)
    expect(effect()?.textContent).toMatch(/can't verify skill use/)
    expect(effect()?.textContent).toContain("Changing expected sources doesn't change the expected route.")
    await act(async () => button("source-remove").click())
    expect(effect()?.textContent).not.toContain("Genie Agent")
  })

  it.each([
    ["an earlier version's calculation", {}, 2],
    ["a different run's calculation", { run_id: "another-run" }, 3],
    ["a missing answer status", { sources: null }, 3],
    ["an older reply without reference information", { reference: undefined }, 3],
  ] as const)("doesn't claim to know what scores the new version from %s", async (_, over, version) => {
    await show(over, version)
    await openEditor()
    expect(effect()?.textContent).toContain("If a calculation decides the score")
    expect(effect()?.textContent).not.toContain("The calculation still decides")
  })

  it("doesn't turn an unchecked run answer with visible SQL into a scored answer", async () => {
    await show({ sources: { ...sources, answer_status: "not_checked" }, answer_outcome: null })
    await openEditor()
    expect(effect()?.textContent).toContain("This run didn't score the answer.")
    expect(host.textContent).not.toMatch(/didn't check the answer|didn't compare the answer|answer not checked/i)
    expect(effect()?.textContent).toContain("If a calculation decides the score")
    expect(effect()?.textContent).not.toContain("The calculation still decides")
  })

  it("describes the conversation once, not the first calculation or a replacement of the turns' sources", async () => {
    await show({ ...CONVERSATION_DETAIL, run_id: RUN_ID, sources, reference })
    await openEditor()
    expect(effect()?.textContent).toContain("The conversation counts once.")
    expect(effect()?.textContent).toContain("Each turn keeps its own checks and expected sources.")
    expect(effect()?.textContent).not.toContain("The calculation still decides")
  })

  it("when the run explicitly has no calculation, distinguishes facts, text alone and no answer check", async () => {
    await show({ reference: null, ground_truth: { expected_answer: "Before", expected_facts: [] },
      checks: [turnCheck("correctness", "pass")] })
    await openEditor()
    expect(effect()?.textContent).toContain("Without facts or an expected answer, the answer won't be scored.")
    await act(async () => setValue($("[data-testid='g1e-ws-gt-answer']") as HTMLTextAreaElement, "Net sales were $4.2 million."))
    expect(effect()?.textContent).toContain("An AI judge compares the answer with your expected answer.")
    await act(async () => setValue($("[data-testid='g1e-ws-gt-facts']") as HTMLTextAreaElement, "Net sales were 4200000"))
    expect(effect()?.textContent).toContain("A missing fact makes the answer wrong. If all the facts are present, an AI judge decides.")
    expect(effect()?.textContent).not.toContain("The calculation still decides")
  })

  it("keeps the editor and correction evidence out of a redacted question", async () => {
    await show({ redaction: { reason: "cites_unreadable_asset", owner_check_incomplete: false } })
    expect($("[data-testid='g1e-ws-edit-ground-truth']")).toBeNull()
    expect(host.textContent).not.toContain(reference.sql)
    expect(client.read).not.toHaveBeenCalled()
  })
})

describe("CV1: a conversation's ground truth, what's wrong, and editing one turn", () => {
  it("says what failed in each failed turn, in plain words, under What's wrong?", async () => {
    await render(run(), CONVERSATION_DETAIL)
    const lines = [...$("[data-testid='g1e-ws-whats-wrong']")!.querySelectorAll<HTMLElement>("[data-testid='g1e-ws-wrong-line']")]
    expect(lines.map((e) => e.textContent)).toEqual([
      "Turn 1: an expected source didn't match; the AI review found a difference from the expected answer.",
      "Turn 2: the AI review found a difference from the expected answer.",
    ])
  })

  it("shows nothing under What's wrong? when no check failed", async () => {
    await render(run(), { ...CONVERSATION_DETAIL, turns: CONVERSATION_DETAIL.turns!.map((t) => ({ ...t, checks: [turnCheck("correctness", "pass")] })) })
    expect($("[data-testid='g1e-ws-whats-wrong']")).toBeNull()
  })

  it("shows each turn's own ground truth in the Ground truth block, not the item's empty one", async () => {
    await render(run(), CONVERSATION_DETAIL)
    const gt = $("[data-testid='g1e-ws-ground-truth']")!
    const answers = [...gt.querySelectorAll<HTMLElement>("[data-testid='g1e-ws-expected-answer']")]
    expect(answers.map((e) => [e.dataset.turn, e.textContent])).toEqual([["1", TURN_ONE_ANSWER], ["2", TURN_TWO_ANSWER]])
    expect([...gt.querySelectorAll<HTMLElement>("[data-testid='g1e-ws-expected-source']")].map((e) => e.dataset.turn)).toEqual(["1", "2"])
    expect($("[data-testid='g1e-ws-ground-truth-unrecorded']")).toBeNull()
  })

  it("puts Edit the ground truth in the Ground truth block's header, not below it", async () => {
    await render(run(), CONVERSATION_DETAIL)
    const button = $("[data-testid='g1e-ws-edit-ground-truth']")!
    expect($("[data-testid='g1e-ws-ground-truth']")!.contains(button)).toBe(true)
    expect($("[data-testid='g1e-ws-whats-wrong']")?.contains(button) ?? false).toBe(false)
  })

  it.each([1, 2])("only confirms an edit of turn 2 when its own fields change (reply edits turn %i)", async (editedTurn) => {
    client.read.mockImplementation(async (id: string) => ({ ...CONVERSATION_DRAFT, draft_id: id }))
    await render(run(), CONVERSATION_DETAIL)
    await openEditor()
    await act(async () => $("[data-testid='g1e-ws-gt-turn-2']")!.click())
    await settle()
    expect(($("[data-testid='g1e-ws-gt-answer']") as HTMLTextAreaElement).value).toBe(TURN_TWO_ANSWER)
    const corrected = "Southwest had 1,170,000 operated flights in 2025."
    await act(async () => setValue($("[data-testid='g1e-ws-gt-answer']") as HTMLTextAreaElement, corrected))
    const question = CONVERSATION_DRAFT.questions[0]
    const updated = { ...CONVERSATION_DRAFT, revision: 5, questions: [{ ...question,
      turns: question.turns!.map((t) => t.turn === editedTurn ? { ...t, expected_answer: corrected } : t) }] }
    client.edit.mockResolvedValueOnce(updated)
    client.read.mockResolvedValueOnce(updated)
    await act(async () => $("[data-testid='g1e-ws-gt-apply']")!.click())
    await settle()
    expect(client.edit).toHaveBeenCalledWith("d-mine", 4, [{
      op: "edit", question_id: Q, turn: 2, expected_answer: "Southwest had 1,170,000 operated flights in 2025.",
      expected_facts: [], expected_sources: [SOUTHWEST],
    }])
    expect(($("[data-testid='g1e-ws-gt-answer']") as HTMLTextAreaElement).value).toBe(corrected)
    expect(($("[data-testid='g1e-ws-gt-save']") as HTMLButtonElement).disabled).toBe(editedTurn !== 2)
    expect(($("[data-testid='g1e-ws-gt-turn-1']") as HTMLButtonElement).disabled).toBe(editedTurn !== 2)
  })
})

function setValue(el: HTMLTextAreaElement | HTMLInputElement, value: string) {
  const proto = el instanceof HTMLTextAreaElement ? HTMLTextAreaElement.prototype : HTMLInputElement.prototype
  Object.getOwnPropertyDescriptor(proto, "value")!.set!.call(el, value)
  el.dispatchEvent(new Event("input", { bubbles: true }))
}
