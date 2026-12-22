// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { ANSWER_CHECK } from "@/lib/genie-one-eval-questions"
import { findings, screenText } from "@/components/genie-one-eval/v2/quality-rules"
import type { Draft, RunDetail } from "@/types"

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getAskingGroupChoice: vi.fn<typeof import("@/lib/api").getAskingGroupChoice>(async () => ({ name: "Testers", group_id: null, source: "default" })),
  checkGenieOneEvalGroup: vi.fn(async (name: string) => ({ name, status: "ready" })),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))
// Screens' poller, stood in for: the test sets what it last read and fires its terminal callback.
const poll = vi.hoisted(() => ({ progress: null as unknown, onTerminal: null as null | ((p: unknown) => void), active: [] as boolean[] }))
vi.mock("@/hooks/useRunProgress", () => ({
  useRunProgress: (_runId: string, active: boolean, onTerminal?: (p: unknown) => void) => {
    poll.active.push(active)
    poll.onTerminal = onTerminal ?? null
    return { progress: poll.progress, failures: 0, updatedAt: null, forbidden: false, error: null }
  },
}))

import { DraftPanel, DraftView, type DraftPanelProps } from "./DraftPanel"
import { useDraft } from "./useDraft"
import type { DraftClient } from "./draft-types"
import { EXPECT_KIND_WORD, SOURCE_KIND_WORD } from "./chat-copy"
import fixture from "@/lib/g1e-citations.fixture.json"
import { loadMarkdown } from "@/components/agent-runtime/chat-ui/markdown-loader"

const DRAFT = "d0".repeat(16)
const REF = "main.demo.benchmark_finance_questions__b2"
const NEXT_REF = "main.demo.benchmark_finance_questions__b3"
const RUN = "c0ffee00-feed-4ace-8bad-decafbad0001"

function draft(over: Partial<Draft> = {}): Draft {
  return {
    draft_id: DRAFT, name: "Chat questions", owner: "alice@example.com", revision: 3, created_at: "2026-12-02T10:00:00Z",
    updated_at: "2026-12-02T10:05:00Z",
    questions: [
      { id: "q1", question: "What was revenue in October?", expected_answer: "About 4.2 million dollars.", expected_facts: [], expected_sources: [] },
      { id: "q2", question: "How many stores opened?", expected_answer: null, expected_facts: ["12"], expected_sources: [] },
    ],
    ...over,
  }
}

function refusal(status: number, detail = "x") {
  return Object.assign(new Error(detail), { status, detail })
}

function client(over: Partial<DraftClient> = {}): DraftClient & { [k: string]: ReturnType<typeof vi.fn> } {
  return {
    read: vi.fn(async () => draft()),
    edit: vi.fn(async () => draft({ revision: 4 })),
    save: vi.fn(async () => ({ benchmark_id: "finance-questions", version: 2, question_set_ref: REF, skipped: 0 })),
    startRun: vi.fn(async () => ({ run_id: RUN, job_run_id: 7 })),
    versionItems: vi.fn(async () => gradedItems(5)),
    ...over,
  } as never
}

/** A saved version's items, the first `graded` of them graded (graded_by set). */
function gradedItems(graded: number, total = 6) {
  return Array.from({ length: total }, (_, i) => ({
    question_id: `q${i + 1}`, question: `Question ${i + 1}?`, expected_answer: null, expected_facts: [], expected_sources: [],
    origin: "chat", graded_by: i < graded ? "u1" : null, verdict_trace_id: null, verdict_assessment_id: null,
  }))
}

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  poll.progress = null
  poll.onTerminal = null
  poll.active = []
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const all = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid="${id}"]`)]
const click = async (el: HTMLElement | null) => {
  expect(el).not.toBeNull()
  await act(async () => el!.click())
}

async function review(index = 0) {
  const row = all("g1e-chat-draft-question")[index]
  await click(row.querySelector("summary"))
  await act(async () => { await new Promise((resolve) => setTimeout(resolve, 0)) })
}

async function render(props: Partial<DraftPanelProps> = {}) {
  const onNote = vi.fn()
  const onRun = vi.fn()
  const onOpenRun = vi.fn()
  const c = props.client ?? client()
  await act(async () => root.render(
    <DraftPanel client={c} draftId={DRAFT} changed={0} proposals={{}} asked={null} runId={null} onNote={onNote} onRun={onRun}
      onOpenRun={onOpenRun} {...props} />))
  return { onNote, onRun, onOpenRun, c: c as ReturnType<typeof client> }
}

describe("H2: the draft question set in the panel", () => {
  it.each([true, false])("identifies only the submitted fact while pending (proposal: %s)", async (proposal) => {
    const d = draft()
    d.questions[0].needs_facts = true
    let finish!: () => void
    const c = client({ read: vi.fn(async () => d), edit: vi.fn(() => new Promise<Draft>((resolve) => {
      finish = () => resolve({ ...d, revision: 4, questions: [{ ...d.questions[0], expected_facts: ["42"] }, d.questions[1]] })
    })) })
    await render({ client: c, proposals: { q1: proposal ? ["42", "12"] : [], q2: ["7"] } })
    if (!proposal) {
      await click(q("g1e-chat-draft-add-value"))
      const field = q("g1e-chat-draft-value")!
      await act(async () => {
        Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(field, "42")
        field.dispatchEvent(new Event("input", { bubbles: true }))
      })
    }
    const trigger = q(proposal ? "g1e-chat-fact-confirm" : "g1e-chat-draft-confirm-value")!
    await act(async () => { trigger.click(); trigger.click() })
    const [first, second] = all("g1e-chat-draft-question")
    expect(trigger.getAttribute("aria-busy")).toBe("true")
    expect(first.querySelector('[role="status"]')?.textContent).toContain(proposal ? "Confirming fact…" : "Saving correction…")
    expect(second.textContent).not.toMatch(/Confirming|Saving/)
    expect(host.textContent).not.toContain("Saving benchmark…")
    expect(c.edit).toHaveBeenCalledOnce()
    await act(async () => finish())
    expect(first.querySelector('[role="status"]')?.textContent).toMatch(/updated in your draft/i)
    expect(c.save).not.toHaveBeenCalled()
  })

  it("distinguishes loading a known draft from an empty one", async () => {
    await render({ client: client({ read: vi.fn(() => new Promise<Draft>(() => {})) }) })
    expect(host.textContent).toContain("Loading draft…")
    expect(host.textContent).not.toContain("0 questions")
  })

  it("never repeats another question's refusal on the previous fact editor", async () => {
    const edit = vi.fn().mockRejectedValueOnce(refusal(422)).mockRejectedValueOnce(refusal(502))
    await render({ client: client({ edit }), proposals: { q1: ["42"], q2: ["13"] } })
    const [first, second] = all("g1e-chat-draft-question")
    await click(all("g1e-chat-fact-confirm")[0])
    expect(first.querySelector('[role="alert"]')?.textContent).toMatch(/number/)
    await click(all("g1e-chat-fact-confirm")[1])
    expect(second.querySelector('[role="alert"]')?.textContent).toMatch(/try again/i)
    expect(host.querySelectorAll('[role="alert"]')).toHaveLength(1)
  })

  it("keeps exclusions and pending confirmations visible with the expectations folded", async () => {
    const d = draft()
    d.questions[0].needs_facts = true
    const { c } = await render({ client: client({ read: vi.fn(async () => d) }), proposals: { q1: ["42"] } })
    const row = q("g1e-chat-draft-question")!
    expect(row.querySelector("details")?.open).toBe(false)
    expect(q("g1e-chat-draft-expected-answer")).toBeNull()
    expect(row.querySelector('[data-testid="g1e-chat-fact-confirm"]')?.closest("details")).toBeNull()
    expect(q("g1e-chat-draft-needs-facts")?.textContent).toMatch(/won't be saved|leaves .* out/i)
    expect(q("g1e-chat-draft-needs-facts")?.closest("details")).toBeNull()
    await review()
    expect(row.querySelector("details")?.textContent).toContain("About 4.2 million dollars.")
    await review(1)
    expect(all("g1e-chat-draft-question")[1].querySelector("details")?.textContent).toContain("12")
    await click(q("g1e-chat-fact-confirm"))
    expect(c.edit).toHaveBeenCalledWith(DRAFT, 3, [{ op: "edit", question_id: "q1", expected_facts: ["42"] }])
  })

  it("lets an excluded question take a value without another live ask or a benchmark save", async () => {
    const d = draft()
    d.questions[0].needs_facts = true
    const fixed = { ...d, revision: 4, questions: [{ ...d.questions[0], expected_facts: ["42"] }] }
    const { c } = await render({ client: client({ read: vi.fn(async () => d), edit: vi.fn(async () => fixed) }) })
    await click(q("g1e-chat-draft-add-value"))
    const input = q("g1e-chat-draft-value")!
    expect(document.activeElement).toBe(input)
    expect(host.textContent).toContain("double quotes")
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, " 42 ")
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    expect(c.edit).not.toHaveBeenCalled()
    await click(q("g1e-chat-draft-confirm-value"))
    expect(c.edit).toHaveBeenCalledWith(DRAFT, 3, [{ op: "edit", question_id: "q1", expected_facts: ["42"] }])
    expect(q("g1e-chat-draft-needs-facts")).toBeNull()
    expect(q("g1e-chat-draft-facts")?.textContent).toContain("1 fact")
    expect(c.save).not.toHaveBeenCalled()
    expect(c.startRun).not.toHaveBeenCalled()
  })

  it("doesn't turn an unknown saved grade into an editable live question", async () => {
    const c = client({ versionItems: vi.fn(async () => { throw new Error("unavailable") }) })
    const openLive = vi.fn()
    const Harness = () => {
      const actions = useDraft({ client: c, draftId: DRAFT, changed: 0, onNote: vi.fn(), onRun: vi.fn() })
      return <DraftView draftId={DRAFT} actions={actions} runId={null} proposals={{}} asked={null} openLive={openLive} />
    }
    await act(async () => root.render(<Harness />))
    await click(q("g1e-chat-draft-save"))
    expect(q("g1e-chat-draft-try-live")).toBeNull()
    expect(q("g1e-chat-draft-ask-live")).toBeNull()
    expect(openLive).not.toHaveBeenCalled()
  })

  it("reports a failed version read as unavailable; retry reads only that saved version", async () => {
    const c = client()
    vi.mocked(c.versionItems!).mockRejectedValueOnce(new Error("private"))
    await render({ client: c })
    await click(q("g1e-chat-draft-save"))
    expect(host.textContent).toMatch(/couldn't check.*version 2/i)
    expect(q("g1e-chat-draft-rerun")).toBeNull()
    expect(host.textContent).not.toContain("0 of 1")
    await click(q("g1e-chat-draft-retry-version"))
    expect(c.versionItems).toHaveBeenCalledTimes(2)
    expect(c.save).toHaveBeenCalledTimes(1)
    expect(c.startRun).not.toHaveBeenCalled()
    expect(q("g1e-chat-draft-rerun")?.textContent).toMatch(/version 2/i)
    expect(host.textContent).toContain("Testers")
    expect(host.textContent).not.toMatch(/automatically/i)
  })

  it("checks the group before the press and never carries an override into another version", async () => {
    let finish!: () => void
    api.getAskingGroupChoice.mockImplementationOnce(() => new Promise((resolve) => { finish = () => resolve(null) }))
    const { c } = await render()
    await click(q("g1e-chat-draft-save"))
    expect(host.textContent).toContain("Checking the asking group")
    expect((q("g1e-chat-draft-rerun") as HTMLButtonElement).disabled).toBe(true)
    await act(async () => finish())
    expect(host.textContent).toContain("No group yet")
    await click(q("g1e-asking-group-change"))
    const input = q("g1e-asking-group-name")!
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, "Reviewers")
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await click(q("g1e-asking-group-check"))
    expect(host.textContent).toContain("as Reviewers")
    expect(c.startRun).not.toHaveBeenCalled()
    await click(q("g1e-chat-draft-rerun"))
    expect(c.startRun).toHaveBeenCalledWith(REF, "Reviewers")
    c.read.mockResolvedValue(draft({ revision: 4, benchmark_id: "finance-questions", base_version: 2 }))
    c.save.mockResolvedValue({ benchmark_id: "finance-questions", version: 3, question_set_ref: NEXT_REF, skipped: 0 })
    await render({ client: c, changed: 1 })
    await click(q("g1e-chat-draft-save"))
    expect(host.textContent).toContain("as Testers")
    expect(host.textContent).not.toContain("Reviewers")
    await click(q("g1e-chat-draft-rerun"))
    expect(c.startRun).toHaveBeenLastCalledWith(NEXT_REF, null)
  })

  it("keeps the terminal result even if reading answers fails, then retries without another terminal note", async () => {
    const onRunEnded = vi.fn()
    api.getGenieOneEvalRun.mockResolvedValueOnce({ run: { status: "queued" }, questions: [] })
      .mockRejectedValueOnce(new Error("private"))
    await render({ runId: RUN, onRunEnded })
    expect(q("g1e-chat-draft-run-status")?.textContent).toContain("Waiting to start")
    await act(async () => poll.onTerminal!({ status: "succeeded" }))
    expect(q("g1e-chat-draft-run-status")?.textContent).toContain("Finished")
    expect(q("g1e-chat-draft-run-status")?.textContent).toContain("Couldn't load the run's answers")
    expect(poll.active.at(-1)).toBe(false)
    api.getGenieOneEvalRun.mockResolvedValueOnce({ run: { status: "succeeded" }, questions: [] })
    await click(q("g1e-chat-draft-retry-run"))
    expect(onRunEnded).toHaveBeenCalledTimes(1)
    expect(q("g1e-chat-draft-retry-run")).toBeNull()
  })

  it("separates a changed destination version from a stale draft revision", async () => {
    const c = client({ save: vi.fn(async () => { throw new ApiError("Conflict", 409, null, { detail: "stale_version" }) }) })
    await render({ client: c })
    await click(q("g1e-chat-draft-save"))
    expect(q("g1e-chat-draft-error")?.textContent).toMatch(/newer version/i)
    expect(c.save).toHaveBeenCalledTimes(1)
  })

  it("keeps one run signal and its opener without draft contents; a read failure isn't a failed job", async () => {
    api.getGenieOneEvalRun.mockRejectedValueOnce(new Error("private"))
    const { onOpenRun } = await render({ draftId: null, runId: RUN })
    expect(all("g1e-chat-draft-run-status")).toHaveLength(1)
    expect(q("g1e-chat-draft-run-status")?.textContent).toMatch(/couldn't read.*status/i)
    expect(host.textContent).not.toMatch(/failed|private/i)
    await click(q("g1e-chat-draft-open-run"))
    expect(onOpenRun).toHaveBeenCalledWith(RUN)
    api.getGenieOneEvalRun.mockResolvedValueOnce({ run: { status: "partial" }, questions: [] })
    await click(q("g1e-chat-draft-retry-run"))
    expect(q("g1e-chat-draft-run-status")?.textContent).toContain("Partial")
  })

  it("does not carry a previous run's phase, answers or job link into the next run", async () => {
    api.getGenieOneEvalRun.mockResolvedValueOnce({ run: { status: "running" }, questions: [] })
    poll.progress = { status: "running", phase: "grade", graded: 1, questions_total: 2 }
    const { c } = await render({ runId: RUN })
    expect(q("g1e-chat-draft-run-status")?.textContent).toMatch(/checking answers|grading/i)
    api.getGenieOneEvalRun.mockResolvedValueOnce({ run: { status: "cancelled" }, questions: [] })
    await render({ runId: "another", client: c })
    expect(q("g1e-chat-draft-run-status")?.textContent).toContain("Cancelled")
    expect(host.textContent).not.toContain("1 of 2")
    expect(poll.active.at(-1)).toBe(false)
  })

  it("before any question, says where they'll show", async () => {
    await render({ draftId: null })

    expect(q("g1e-chat-draft-empty")?.textContent).toContain("Questions you add in the chat show here")
  })

  it("lists the draft's questions with a chip for each one's state", async () => {
    await render()

    const rows = all("g1e-chat-draft-question")
    expect(rows.map((r) => r.dataset.questionId)).toEqual(["q1", "q2"])
    expect(rows[0].textContent).toContain("What was revenue in October?")
    // chat-3t: a question with no facts shows no facts chip; one with facts says how many.
    expect(rows[0].querySelector('[data-testid="g1e-chat-draft-facts"]')).toBeNull()
    expect(rows[1].querySelector('[data-testid="g1e-chat-draft-facts"]')?.textContent).toContain("1 fact")
  })

  it("L3-52: a kept answer shows as it read, without its markup, anchors, source block or IDs", async () => {
    const kept = fixture.answers[0]
    const d = draft({ questions: [{ id: "q1", question: "Q?", expected_answer: kept.text, expected_facts: [], expected_sources: [] }] })
    await loadMarkdown()
    await render({ client: client({ read: vi.fn(async () => d) }) })
    await review()
    await act(async () => { await loadMarkdown() })

    const shown = q("g1e-chat-draft-expected-answer")?.textContent ?? ""
    expect(shown.trim()).not.toBe("")
    for (const c of kept.citations) expect(shown).not.toContain(c.ref)
    expect(shown).not.toContain("<a")
    expect(shown).not.toContain("**")
  })

  it("re-reads the draft when the chat changes it", async () => {
    const { c } = await render()
    expect(c.read).toHaveBeenCalledTimes(1)

    await render({ client: c, changed: 1 })

    expect(c.read).toHaveBeenCalledTimes(2)
  })

  it("confirming a proposed fact adds it to the question at the revision shown, then tells the chat", async () => {
    const { c, onNote } = await render({ proposals: { q1: ["4.2 million", "\"October\""] } })

    await click(all("g1e-chat-fact-confirm")[0])

    expect(c.edit).toHaveBeenCalledWith(DRAFT, 3, [{ op: "edit", question_id: "q1", expected_facts: ["4.2 million"] }])
    expect(onNote).toHaveBeenCalledWith({ kind: "fact_confirmed", draft_id: DRAFT, question_id: "q1" })
    expect(all("g1e-chat-fact-confirm")).toHaveLength(1)
  })

  it("a fact Genie One can't check is refused by the draft, in words", async () => {
    const c = client({ edit: vi.fn(async () => { throw refusal(422, "edits[0].expected_facts[0]") }) })
    const { onNote } = await render({ client: c, proposals: { q1: ["roughly a lot"] } })

    await click(all("g1e-chat-fact-confirm")[0])

    expect(q("g1e-chat-draft-error")?.textContent).toContain("only a number or an exact value in double quotes")
    expect(onNote).not.toHaveBeenCalled()
  })

  it("a draft changed meanwhile is re-read, not overwritten", async () => {
    const c = client({ edit: vi.fn(async () => { throw refusal(409, "stale_revision") }) })
    await render({ client: c, proposals: { q1: ["4.2 million"] } })

    await click(all("g1e-chat-fact-confirm")[0])

    expect(c.read).toHaveBeenCalledTimes(2)
    expect(q("g1e-chat-draft-error")?.textContent).toContain("changed")
  })

  it("Save saves the revision shown and tells the chat what was saved", async () => {
    const { c, onNote } = await render()

    await click(q("g1e-chat-draft-save"))

    expect(c.save).toHaveBeenCalledWith(DRAFT, 3, expect.any(String))  // chat-3w: a new benchmark, with its prefilled name
    expect(onNote).toHaveBeenCalledWith({ kind: "draft_saved", draft_id: DRAFT, revision: 3, question_set_ref: REF })
    expect((q("g1e-chat-draft-saved") ?? q("g1e-chat-draft-saved-version"))?.textContent).toContain("Saved")
  })

  it("RM1: no Run while writing; a saved version with 5 graded questions offers the re-run, which runs that version", async () => {
    const { c, onNote, onRun } = await render()
    expect(q("g1e-chat-draft-run")).toBeNull()
    expect(q("g1e-chat-draft-rerun")).toBeNull()

    await click(q("g1e-chat-draft-save"))
    expect(c.versionItems).toHaveBeenCalledWith("finance-questions", 2)  // the version's own items, not its runs
    await click(q("g1e-chat-draft-rerun"))

    expect(c.startRun).toHaveBeenCalledWith(REF, null)  // ADR-118 step 4: no group checked, the server chooses
    expect(onNote).toHaveBeenLastCalledWith({ kind: "run_started", run_id: RUN })
    expect(onRun).toHaveBeenCalledWith(RUN)
  })

  // The re-run from one graded question. W7 (JUDGE-1): no judges' check line;
  // AI verdicts count and no run calibrates a judge.
  it("RM2: with no graded question there is no re-run; the panel says it waits for one, and offers no judges' check", async () => {
    const c = client({ versionItems: vi.fn(async () => gradedItems(0)) })
    await render({ client: c })

    await click(q("g1e-chat-draft-save"))

    expect(q("g1e-chat-draft-rerun")).toBeNull()
    expect(q("g1e-chat-draft-rerun-help")?.dataset.graded).toBe("0")
    expect(q("g1e-chat-draft-rerun-help")?.textContent).toMatch(/1 question with an answer kept as correct/i)
    expect(host.textContent).not.toMatch(/mark .* right|automatic/i)
    expect(q("g1e-chat-draft-judge-check")).toBeNull()
    expect(q("g1e-chat-draft-judge-ready")).toBeNull()
    expect(host.textContent).not.toMatch(/checked against your grades|check the judges|calibrat/i)
  })

  it("RM2: one graded question offers the re-run, with no judges' check line (W7)", async () => {
    const c = client({ versionItems: vi.fn(async () => gradedItems(1)) })
    await render({ client: c })

    await click(q("g1e-chat-draft-save"))

    expect(q("g1e-chat-draft-rerun")).not.toBeNull()
    expect(q("g1e-chat-draft-rerun-help")?.dataset.graded).toBe("1")
    expect(q("g1e-chat-draft-rerun-help")?.textContent).toContain("1 graded question.")
    expect(q("g1e-chat-draft-judge-check")).toBeNull()
    expect(q("g1e-chat-draft-judge-ready")).toBeNull()
  })

  it("RM2: five graded questions offer the re-run, and still no judges' check (W7)", async () => {
    await render()

    await click(q("g1e-chat-draft-save"))

    expect(q("g1e-chat-draft-rerun")).not.toBeNull()
    expect(q("g1e-chat-draft-judge-check")).toBeNull()
    expect(q("g1e-chat-draft-judge-ready")).toBeNull()
    expect(host.textContent).not.toMatch(/checked against your grades|check the judges|calibrat/i)
  })

  it("RM1: a saved question offers Ask again live, opening the face's live card for it", async () => {
    const askLive = vi.fn((question: { id: string }) => <div data-testid="live-card" data-question={question.id} />)
    const c = client({ read: vi.fn(async () => draft()), versionItems: vi.fn(async () => gradedItems(1, 1)) })
    const onNote = vi.fn()
    const Harness = () => {
      const actions = useDraft({ client: c, draftId: DRAFT, changed: 0, onNote, onRun: () => {} })
      return <DraftView draftId={DRAFT} proposals={{}} asked={null} runId={null} actions={actions} askLive={askLive} />
    }
    await act(async () => root.render(<Harness />))
    await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    await click(q("g1e-chat-draft-save"))

    const asks = all("g1e-chat-draft-ask-live")
    expect(asks).toHaveLength(1)  // only the question the saved version holds
    await click(asks[0])
    expect(q("live-card")?.dataset.question).toBe("q1")
    expect(document.activeElement).toBe(q("g1e-chat-draft-live"))  // the opened card takes the focus
  })

  it("checks membership after Save into targets an existing benchmark even before this session's first save", async () => {
    const c = client({ read: vi.fn(async () => draft({ benchmark_id: "finance-questions", base_version: 2 })),
      versionItems: vi.fn(async () => gradedItems(1, 1)) })
    const Harness = () => {
      const actions = useDraft({ client: c, draftId: DRAFT, changed: 0, onNote: () => {}, onRun: () => {} })
      return <DraftView draftId={DRAFT} proposals={{}} asked={null} runId={null} actions={actions} openLive={vi.fn()} />
    }
    await act(async () => root.render(<Harness />))
    expect(c.versionItems).toHaveBeenCalledExactlyOnceWith("finance-questions", 2)
    expect(q("g1e-chat-draft-ask-live")?.getAttribute("aria-label")).toContain("revenue")
    expect(q("g1e-chat-draft-try-live")?.getAttribute("aria-label")).toContain("stores")
    expect(c.save).not.toHaveBeenCalled()
  })

  it("a question not in a saved version offers Try live, whose card grades it (its grade isn't kept apart)", async () => {
    const askLive = vi.fn((question: { id: string }, opts: { keepGrade: boolean }) =>
      <div data-testid="live-card" data-question={question.id} data-keep={String(opts.keepGrade)} />)
    const c = client({ read: vi.fn(async () => draft()), versionItems: vi.fn(async () => gradedItems(1, 1)) })
    const Harness = () => {
      const actions = useDraft({ client: c, draftId: DRAFT, changed: 0, onNote: () => {}, onRun: () => {} })
      return <DraftView draftId={DRAFT} proposals={{}} asked={null} runId={null} actions={actions} askLive={askLive} />
    }
    await act(async () => root.render(<Harness />))
    await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

    // Before any save, every question can be tried live.
    expect(all("g1e-chat-draft-try-live")).toHaveLength(2)
    await click(all("g1e-chat-draft-try-live")[1])
    expect(q("live-card")?.dataset).toMatchObject({ question: "q2", keep: "false" })

    // Once saved, q1 (in the version) asks again live, its grade kept; q2 (not in it) still tries live.
    await click(q("g1e-chat-draft-save"))
    expect(all("g1e-chat-draft-ask-live")).toHaveLength(1)
    expect(all("g1e-chat-draft-try-live")).toHaveLength(1)
  })

  describe("a conversation in the draft", () => {
    const conversation = draft({ questions: [{
      id: "q1", question: "What was net revenue last quarter?", expected_answer: null, expected_facts: [], expected_sources: [],
      goal: "Compare two quarters",
      turns: [
        { turn: 1, question: "What was net revenue last quarter?", expected_answer: "$4.2M", expected_facts: [], expected_sources: [], graded_by: "u" },
        { turn: 2, question: "And the quarter before?", expected_answer: null, expected_facts: [], expected_sources: [], needs_facts: true },
        { turn: 3, question: "So what was the growth?", expected_answer: null, expected_facts: [], expected_sources: [] },
      ],
    }] })

    it("shows a conversation as one question with its numbered turns, each with its grade, and its goal", async () => {
      await render({ client: client({ read: vi.fn(async () => conversation) }) })

      expect(all("g1e-chat-draft-question")).toHaveLength(1)
      expect(q("g1e-chat-draft-needs-facts")?.textContent).toMatch(/won't be saved|leaves .* out/i)
      await review()
      const turns = all("g1e-chat-draft-turn")
      expect(turns.map((t) => t.dataset.turn)).toEqual(["1", "2", "3"])
      expect(turns.map((t) => t.dataset.grade)).toEqual(["right", "wrong", "none"])
      expect(turns[1].textContent).toContain("And the quarter before?")
      expect(q("g1e-chat-draft-goal")?.textContent).toContain("Compare two quarters")
    })

    it("its Ask again live opens the face's live card for the conversation, its grades kept", async () => {
      const askLive = vi.fn((question: { id: string; turns?: unknown[] }, opts: { keepGrade: boolean }) =>
        <div data-testid="live-card" data-turns={String(question.turns?.length)} data-keep={String(opts.keepGrade)} />)
      const c = client({ read: vi.fn(async () => conversation) })
      const Harness = () => {
        const actions = useDraft({ client: c, draftId: DRAFT, changed: 0, onNote: () => {}, onRun: () => {} })
        return <DraftView draftId={DRAFT} proposals={{}} asked={null} runId={null} actions={actions} askLive={askLive} />
      }
      await act(async () => root.render(<Harness />))
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      await click(q("g1e-chat-draft-ask-live"))
      expect(q("live-card")?.dataset).toMatchObject({ turns: "3", keep: "true" })
    })
  })

  describe("a new benchmark's name, and the way to it once saved", () => {
    const withSources = () => draft({ questions: [
      { id: "q1", question: "What was revenue in October across all stores?", expected_answer: null, expected_facts: [],
        expected_sources: [{ kind: "table_or_metric_view", ref: "main.sales.orders", name: "sales.orders" }] },
      { id: "q2", question: "Stores opened?", expected_answer: null, expected_facts: [],
        expected_sources: [{ kind: "table_or_metric_view", ref: "main.sales.orders", name: "sales.orders" }] },
    ] })

    it("asks for the name, prefilled from the draft, and saves with what the user typed", async () => {
      const c = client({ read: vi.fn(async () => withSources()) })
      await render({ client: c })

      const box = q("g1e-chat-draft-benchmark-name") as HTMLInputElement
      expect(box.value).toContain("sales.orders")  // a suggestion from the questions' own sources
      await act(async () => {
        Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(box, "  Q4 sales  ")
        box.dispatchEvent(new Event("input", { bubbles: true }))
      })
      await click(q("g1e-chat-draft-save"))

      expect(c.save).toHaveBeenCalledWith(DRAFT, 3, "Q4 sales")
    })

    it("a blank name is left out, so the core's own default names it", async () => {
      const c = client({ read: vi.fn(async () => withSources()) })
      await render({ client: c })
      const box = q("g1e-chat-draft-benchmark-name") as HTMLInputElement
      await act(async () => {
        Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(box, "   ")
        box.dispatchEvent(new Event("input", { bubbles: true }))
      })
      await click(q("g1e-chat-draft-save"))

      expect(c.save).toHaveBeenCalledWith(DRAFT, 3, undefined)
    })

    it("a draft whose benchmark is set asks for no name", async () => {
      await render({ client: client({ read: vi.fn(async () => draft({ benchmark_id: "finance", base_version: 2 })) }) })

      expect(q("g1e-chat-draft-benchmark-name")).toBeNull()
    })

    it("once saved, Open the benchmark opens it at the version written", async () => {
      const onOpenBenchmark = vi.fn()
      await render({ onOpenBenchmark })

      expect(q("g1e-chat-draft-open-benchmark")).toBeNull()
      await click(q("g1e-chat-draft-save"))
      await click(q("g1e-chat-draft-open-benchmark"))

      expect(onOpenBenchmark).toHaveBeenCalledWith("finance-questions", 2)
    })
  })

  it("RM1: while the re-run it started is going, a second re-run waits", async () => {
    api.getGenieOneEvalRun.mockResolvedValue({ run: { run_id: RUN, status: "running" }, error: null, questions: [] })
    const c = client()
    await render({ client: c, runId: RUN })
    await click(q("g1e-chat-draft-save"))

    expect((q("g1e-chat-draft-rerun") as HTMLButtonElement).disabled).toBe(true)
  })

  it("a change after saving says the saved version is older", async () => {
    const { c } = await render()
    await click(q("g1e-chat-draft-save"))
    c.read.mockResolvedValue(draft({ revision: 5 }))

    await render({ client: c, changed: 1 })

    expect(q("g1e-chat-draft-saved")?.textContent).toBe("The saved version doesn’t include your latest changes.")
  })

  it("an empty draft can't be saved", async () => {
    await render({ client: client({ read: vi.fn(async () => draft({ questions: [] })) }) })

    expect((q("g1e-chat-draft-save") as HTMLButtonElement | null)?.disabled ?? true).toBe(true)
  })

  it("the chat's ask for a button is shown beside it", async () => {
    await render({ asked: "save" })

    expect(q("g1e-chat-draft-asked")?.textContent).toContain("The chat suggests saving")
  })

  it("without Lakebase, says drafts need it", async () => {
    await render({ client: client({ read: vi.fn(async () => { throw refusal(503) }) }) })

    expect(q("g1e-chat-draft-error")?.textContent).toContain("Lakebase")
  })

  it("a linked run's answers show on each question, in Screens' words", async () => {
    const detail = {
      run: { run_id: RUN, status: "succeeded" },
      questions: [
        { question_id: "q1", checks: [{ check_id: ANSWER_CHECK, outcome: "pass" }], answer_outcome: "pass", repeats: [{}] },
        { question_id: "q2", checks: [{ check_id: ANSWER_CHECK, outcome: "fail" }], answer_outcome: "fail", repeats: [{}] },
      ],
    } as unknown as RunDetail
    api.getGenieOneEvalRun.mockResolvedValue(detail)

    await render({ runId: RUN })

    const rows = all("g1e-chat-draft-question")
    expect(rows[0].textContent).toContain("Right")
    expect(rows[1].textContent).toContain("Wrong")
  })

  it("while the linked run runs, says so in Screens' words and polls it; when it ends, its answers show", async () => {
    api.getGenieOneEvalRun.mockResolvedValueOnce({ run: { run_id: RUN, status: "running" }, questions: [] })
    poll.progress = { status: "running", graded: 1, questions_total: 2 }
    await render({ runId: RUN })

    expect(poll.active.at(-1)).toBe(true)
    expect(q("g1e-chat-draft-run-status")?.textContent).toContain("Running")
    expect(q("g1e-chat-draft-run-status")?.textContent).toContain("1 of 2 questions graded")

    api.getGenieOneEvalRun.mockResolvedValueOnce({
      run: { run_id: RUN, status: "succeeded" },
      questions: [{ question_id: "q1", checks: [{ check_id: ANSWER_CHECK, outcome: "pass" }], answer_outcome: "pass", repeats: [{}] }],
    })
    poll.progress = { status: "succeeded", graded: 2, questions_total: 2 }
    await act(async () => poll.onTerminal!(poll.progress))

    expect(api.getGenieOneEvalRun).toHaveBeenCalledTimes(2)
    expect(all("g1e-chat-draft-question")[0].textContent).toContain("Right")
    expect(q("g1e-chat-draft-run-status")?.textContent).toContain("Finished")
  })

  it("C3W1: when the linked run ends, the panel tells the chat that run, once", async () => {
    api.getGenieOneEvalRun.mockResolvedValue({ run: { run_id: RUN, status: "running" }, questions: [] })
    poll.progress = { status: "running", graded: 1, questions_total: 2 }
    const onRunEnded = vi.fn()
    await render({ runId: RUN, onRunEnded })
    expect(onRunEnded).not.toHaveBeenCalled()

    poll.progress = { status: "succeeded", graded: 2, questions_total: 2 }
    await act(async () => poll.onTerminal!(poll.progress))

    expect(onRunEnded).toHaveBeenCalledTimes(1)
    expect(onRunEnded).toHaveBeenCalledWith(RUN, "succeeded")
  })

  it("C3W5: the run row opens the job run, from the run's job_run_url", async () => {
    api.getGenieOneEvalRun.mockResolvedValue({ run: { run_id: RUN, status: "running" }, questions: [], job_run_url: "https://example.com/jobs/1/runs/2" })
    poll.progress = { status: "running", graded: 0, questions_total: 2, job_run_url: "https://example.com/jobs/1/runs/2" }
    await render({ runId: RUN })
    // chat-3y: the link loads lazily, with the run's progress line.
    await act(async () => { await import("@/components/genie-one-eval/v2/benchmark/GenerateBand"); await new Promise((r) => setTimeout(r, 0)) })

    const link = q("g1e-chat-draft-job-run") as HTMLAnchorElement | null
    expect(link?.getAttribute("href")).toBe("https://example.com/jobs/1/runs/2")
    expect(link?.textContent).toContain("Open the job run")
    expect(link?.getAttribute("target")).toBe("_blank")
  })

  it("C3W5: a run without a job link shows none", async () => {
    api.getGenieOneEvalRun.mockResolvedValue({ run: { run_id: RUN, status: "succeeded" }, questions: [], job_run_url: null })
    await render({ runId: RUN })

    expect(q("g1e-chat-draft-job-run")).toBeNull()
  })

  it("a linked run opens in Screens, on its own page", async () => {
    api.getGenieOneEvalRun.mockResolvedValue({ run: { run_id: RUN, status: "succeeded" }, questions: [] })
    const { onOpenRun } = await render({ runId: RUN })

    await click(q("g1e-chat-draft-open-run"))

    expect(onOpenRun).toHaveBeenCalledWith(RUN)
  })

  it("with no run linked, nothing polls", async () => {
    await render()

    expect(poll.active.every((a) => a === false)).toBe(true)
    expect(q("g1e-chat-draft-run-status")).toBeNull()
  })

  describe("each question says how it's graded, and nothing that isn't news", () => {
    it("Right-graded says so; Wrong with facts says so; ungraded with no facts shows no facts chip", async () => {
      const c = client({ read: vi.fn(async () => draft({ questions: [
        { id: "q1", question: "Revenue?", expected_answer: "4.2M", expected_facts: [], expected_sources: [], graded_by: "u1" },
        { id: "q2", question: "Stores?", expected_answer: null, expected_facts: ["12"], expected_sources: [], needs_facts: true },
        { id: "q3", question: "Regions?", expected_answer: null, expected_facts: [], expected_sources: [] },
      ] })) })

      await render({ client: c })

      const [right, wrong, none] = all("g1e-chat-draft-question")
      expect(right.querySelector('[data-testid="g1e-chat-draft-graded"]')?.getAttribute("data-grade")).toBe("right")
      expect(wrong.querySelector('[data-testid="g1e-chat-draft-graded"]')?.getAttribute("data-grade")).toBe("wrong")
      expect(none.querySelector('[data-testid="g1e-chat-draft-graded"]')).toBeNull()
      expect(none.querySelector('[data-testid="g1e-chat-draft-facts"]')).toBeNull()
      expect(wrong.querySelector('[data-testid="g1e-chat-draft-facts"]')).not.toBeNull()
    })
  })

  describe("a question's per-persona expectations, read-only", () => {
    it("shows each persona's expectation and its overrides only when the draft has them, with nothing to edit", async () => {
      const c = client({ read: vi.fn(async () => draft({ questions: [
        { id: "q1", question: "Revenue in October?", expected_answer: null, expected_facts: [], expected_sources: [],
          personas: { analyst: { expect: "answer", expected_facts: ["4.2", "October"] }, guest: { expect: "refusal" } } },
        { id: "q2", question: "Stores opened?", expected_answer: null, expected_facts: [], expected_sources: [], personas: {} },
      ] })) })

      await render({ client: c })

      const rows = all("g1e-chat-draft-question")
      await review()
      await review(1)
      const personas = [...rows[0].querySelectorAll<HTMLElement>('[data-testid="g1e-chat-draft-persona"]')]
      expect(personas.map((p) => [p.dataset.persona, p.dataset.expect])).toEqual([["analyst", "answer"], ["guest", "refusal"]])
      expect(personas[0].textContent).toContain("2 facts")
      expect(rows[1].querySelector('[data-testid="g1e-chat-draft-personas-expect"]')).toBeNull()
      expect(rows[0].querySelector('[data-testid="g1e-chat-draft-personas-expect"] button, [data-testid="g1e-chat-draft-personas-expect"] input')).toBeNull()
    })
  })

  describe("TL1: a question's expected tools", () => {
    const withTools = (tools: { name: string; kind: "mcp" | "skill" | "tool"; display_name?: string }[]) => draft({ questions: [
      { id: "q1", question: "Revenue in October?", expected_answer: null, expected_facts: [], expected_sources: [], expected_tools: tools }] })

    it("shows each on the card, outside Review expectations, by its display name with its name on hover and its kind", async () => {
      const { c } = await render({ client: client({ read: vi.fn(async () => withTools([
        { name: "sales-mcp", kind: "mcp", display_name: "Sales MCP" }, { name: "execute_sql", kind: "tool" }])) }) })

      const [mcp, sql] = all("g1e-chat-draft-tool-chip")
      expect(mcp.textContent).toBe("MCP serverSales MCP")
      expect(mcp.querySelector("[title]")?.getAttribute("title")).toBe("sales-mcp")
      expect(sql.textContent).toBe("Toolexecute_sql")
      await click(all("g1e-chat-draft-tool-remove")[1])
      expect(c.edit).toHaveBeenLastCalledWith(DRAFT, 3, [{ op: "edit", question_id: "q1",
        expected_tools: [{ name: "sales-mcp", kind: "mcp", display_name: "Sales MCP" }] }])
    })

    it("a question with none says None expected on its card", async () => {
      await render({ client: client({ read: vi.fn(async () => withTools([])) }) })
      expect(q("g1e-chat-draft-tools-none")?.textContent).toBe("None expected")
    })

    it("a conversation's card counts its turns' tools; each turn's tools are removed on that turn", async () => {
      const turn = (k: number, tools: { name: string; kind: "mcp" | "skill" | "tool" }[]) => ({ turn: k, question: `Turn ${k}?`,
        expected_answer: "x", expected_facts: [], expected_sources: [], expected_tools: tools, needs_facts: false })
      const conv = draft({ questions: [{ id: "q1", question: "Turn 1?", expected_answer: null, expected_facts: [], expected_sources: [],
        expected_tools: [], turns: [turn(1, []), turn(2, [{ name: "orders-mcp", kind: "mcp" }])] } as never] })
      const { c } = await render({ client: client({ read: vi.fn(async () => conv) }) })
      expect(q("g1e-chat-draft-turn-tools")?.textContent).toBe("Tools expected on 1 of 2 turns")
      await review()
      const rows = all("g1e-chat-draft-turn")
      expect(rows[0].querySelector('[data-testid="g1e-chat-draft-tools-none"]')).not.toBeNull()
      await click(rows[1].querySelector<HTMLElement>('[data-testid="g1e-chat-draft-tool-remove"]'))
      expect(c.edit).toHaveBeenLastCalledWith(DRAFT, 3, [{ op: "edit", question_id: "q1", turn: 2, expected_tools: [] }])
    })

  })

  describe("one picker for a question's expected sources and tools", () => {
    const AGENT = "01f1eecd" + "0".repeat(24)
    const assets = [
      { kind: "table", ref: "main.sales.orders", name: "orders" },
      { kind: "metric_view", ref: "main.sales.orders_mv", name: "orders_mv" },
      { kind: "genie_agent", ref: AGENT, name: "Orders agent" },
      { kind: "dashboard", ref: "01ef0000dash", name: "Orders dashboard" },
      { kind: "schema", ref: "main.sales", name: "sales" },  // a schema is no source: never offered
    ]
    const withExpected = (over: object = {}) => draft({ questions: [
      { id: "q1", question: "Revenue in October?", expected_answer: null, expected_facts: [], expected_sources: [], expected_tools: [], ...over }] })
    const typeInto = async (el: HTMLInputElement, text: string) => act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(el, text)
      el.dispatchEvent(new Event("input", { bubbles: true }))
    })
    const settle = () => act(async () => { await vi.advanceTimersByTimeAsync(250) })
    afterEach(() => vi.useRealTimers())
    const results = () => all("g1e-chat-draft-expect-result")
    async function opened(over: Partial<DraftClient> = {}, expected: object = {}) {
      const searchAssets = vi.fn(async () => assets as never)
      const toolsSeen = vi.fn(async () => [{ name: "lookup_orders", kind: "tool" as const }, { name: "orders-mcp", kind: "mcp" as const }])
      const c = client({ read: vi.fn(async () => withExpected(expected)), searchAssets, toolsSeen, ...over })
      await render({ client: c })
      await review()
      await click(q("g1e-chat-draft-expect-toggle"))
      vi.useFakeTimers()
      return { c, searchAssets, toolsSeen }
    }

    it("keeps the selection on a refused source edit and reports the retry in this editor only", async () => {
      let refuse!: () => void
      const edit = vi.fn().mockImplementationOnce(() => new Promise((_, reject) => {
        refuse = () => reject(refusal(502))
      })).mockResolvedValue({ ...withExpected({ expected_sources: [{ kind: "table_or_metric_view", ref: "main.sales.orders" }] }), revision: 4 })
      await opened({ edit })
      const input = q("g1e-chat-draft-expect-search") as HTMLInputElement
      const editor = q("g1e-chat-draft-expect-form")!
      const enter = () => input.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true }))
      await typeInto(input, "orders")
      await settle()
      const selected = input.getAttribute("aria-activedescendant")
      await act(async () => { enter(); enter() })
      expect(editor.querySelector('[role="status"]')?.textContent).toBe("Saving sources…")
      expect(editor.querySelector('[aria-busy="true"]')).not.toBeNull()
      expect(edit).toHaveBeenCalledOnce()
      expect(host.textContent).not.toContain("Saving benchmark…")
      await act(async () => refuse())
      expect(editor.querySelector('[role="alert"]')?.textContent).toMatch(/try again/i)
      expect(host.querySelectorAll('[role="alert"]')).toHaveLength(1)
      expect(input.value).toBe("orders")
      expect(input.getAttribute("aria-activedescendant")).toBe(selected)
      await act(async () => { enter() })
      expect(edit).toHaveBeenCalledTimes(2)
      expect(editor.textContent).toContain("Saved to the draft.")
      expect(input.value).toBe("")
      expect(document.activeElement).toBe(input)
    })

    it("keeps the keyboard selection when the list expands under a stationary pointer", async () => {
      const { c } = await opened()
      const input = q("g1e-chat-draft-expect-search") as HTMLInputElement
      await typeInto(input, "orders")
      await settle()
      await act(async () => { results()[1].dispatchEvent(new MouseEvent("mouseover", { bubbles: true })) })
      expect(input.getAttribute("aria-activedescendant")).toBe(results()[0].id)
      await act(async () => { input.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true })) })
      expect(c.edit).toHaveBeenCalledWith(DRAFT, 3, [{ op: "edit", question_id: "q1",
        expected_sources: [{ kind: "table_or_metric_view", ref: "main.sales.orders", name: "orders" }] }])
    })

    it("W4-2: a long asset name reads whole: it wraps rather than being cut, and the option names it in full", async () => {
      const long = "Southwest Airlines Maintenance and Engineering Operations Daily Readiness"
      await opened({ searchAssets: vi.fn(async () => [{ kind: "genie_agent", ref: AGENT, name: long }] as never) })
      await typeInto(q("g1e-chat-draft-expect-search") as HTMLInputElement, "south")
      await settle()

      const option = results()[0]
      const shown = [...option.querySelectorAll<HTMLElement>("span")].filter((s) => s.textContent === long)
      expect(shown.length).toBeGreaterThan(0)
      for (const s of shown) expect(s.className).not.toMatch(/\btruncate\b/)  // never clipped with no way to read it
      expect(option.getAttribute("title")).toContain(long)
    })

    it("searches the workspace's tables, metric views, Genie Agents and dashboards, and the tools and MCP servers seen, each with its kind and path", async () => {
      const { searchAssets } = await opened()
      expect(document.activeElement).toBe(q("g1e-chat-draft-expect-search"))

      await typeInto(q("g1e-chat-draft-expect-search") as HTMLInputElement, "orders")
      await settle()

      expect(searchAssets).toHaveBeenCalledWith("orders")
      // 2026-12-22: a plain tool a run called is a Tool, never relabelled a skill.
      expect(results().map((r) => r.dataset.kind)).toEqual(["table", "metric_view", "genie_agent", "dashboard", "tool", "mcp_server"])
      expect(results().map((r) => r.querySelector('[data-testid="g1e-chat-draft-expect-kind"]')?.textContent))
        .toEqual(["table", "metric_view", "genie_agent", "dashboard", "tool", "mcp_server"].map((k) => EXPECT_KIND_WORD[k]))
      expect(results()[0].textContent).toContain("main.sales.orders")  // a table's path is its Unity Catalog name
      const agent = results().find((r) => r.dataset.kind === "genie_agent")!
      expect(agent.textContent).toContain("Orders agent")
      expect(agent.textContent).not.toContain(AGENT)  // a Genie Agent's is an ID, never shown
    })

    it("picking a table sets it as an expected source; picking a plain tool sets it as an expected tool; each one edit with the whole list", async () => {
      const { c } = await opened({}, { expected_sources: [{ kind: "agent", ref: AGENT, name: "Orders agent" }] })
      await typeInto(q("g1e-chat-draft-expect-search") as HTMLInputElement, "orders")
      await settle()

      await click(results().find((r) => r.dataset.kind === "table")!)
      expect(c.edit).toHaveBeenLastCalledWith(DRAFT, 3, [{ op: "edit", question_id: "q1", expected_sources: [
        { kind: "agent", ref: AGENT, name: "Orders agent" }, { kind: "table_or_metric_view", ref: "main.sales.orders", name: "orders" }] }])

      await typeInto(q("g1e-chat-draft-expect-search") as HTMLInputElement, "orders")
      await settle()
      await click(results().find((r) => r.dataset.kind === "tool")!)
      // At the revision the first pick wrote: a stale one would be refused. The draft the mock returns for that revision
      // holds no tools, so the whole list the picker sends is the tool alone.
      expect(c.edit).toHaveBeenLastCalledWith(DRAFT, 4, [{ op: "edit", question_id: "q1", expected_tools: [
        { name: "lookup_orders", kind: "tool" }] }])
    })

    it("a name typed with no match is offered as a skill or an MCP server by that name, saved as an expected source", async () => {
      const { c } = await opened({ searchAssets: vi.fn(async () => []), toolsSeen: vi.fn(async () => []) })
      await typeInto(q("g1e-chat-draft-expect-search") as HTMLInputElement, " pricing-mcp ")
      await settle()

      expect(results().map((r) => r.dataset.kind)).toEqual(["skill", "mcp_server"])
      await click(results()[1])
      expect(c.edit).toHaveBeenLastCalledWith(DRAFT, 3, [{ op: "edit", question_id: "q1", expected_sources: [{ kind: "mcp_server", ref: "pricing-mcp" }] }])
    })

    it("keeps one list, each expectation with its kind; removing one is one edit, and the focus goes back to the search", async () => {
      const { c } = await opened({}, { expected_sources: [{ kind: "table_or_metric_view", ref: "main.sales.orders", name: "orders" }],
        expected_tools: [{ name: "orders-mcp", kind: "mcp" }] })

      const items = all("g1e-chat-draft-expect-item")
      expect(items.map((i) => i.querySelector('[data-testid="g1e-chat-draft-expect-kind"]')?.textContent))
        .toEqual([SOURCE_KIND_WORD.table_or_metric_view, EXPECT_KIND_WORD.mcp])
      await click(items[1].querySelector<HTMLElement>('[data-testid="g1e-chat-draft-expect-remove"]')!)

      expect(c.edit).toHaveBeenLastCalledWith(DRAFT, 3, [{ op: "edit", question_id: "q1", expected_tools: [] }])
      expect(document.activeElement).toBe(q("g1e-chat-draft-expect-search"))
    })
  })

  it("an expected source shows by its name, with its ref on hover; one with no name shows its ref", async () => {
    const agentId = "01f1eecd" + "0".repeat(24)
    const c = client({ read: vi.fn(async () => draft({ questions: [
      { id: "q1", question: "Revenue in October?", expected_answer: null, expected_facts: [], expected_sources: [
        { kind: "agent", ref: agentId, name: "Sales agent" }, { kind: "table_or_metric_view", ref: "main.sales.orders" }] },
    ] })) })

    await render({ client: c })

    await review()
    const [named, bare] = all("g1e-chat-draft-expected-source")
    expect(named.textContent).toBe("Sales agent")
    expect(named.getAttribute("title")).toBe(agentId)
    expect(q("g1e-chat-draft-expected")?.textContent).not.toContain(agentId)
    expect(bare.textContent).toBe("main.sales.orders")
    expect(bare.getAttribute("title")).toBeNull()
  })

  // Lane M24d (the one rule everywhere: the saved grade only marks disagreement; the chip is
  // the judges' answer verdict here, where no verdict of yours on this run is read.
  it("M24d, HG1: a run's saved grade never decides the panel's chip; the judges' answer verdict does", async () => {
    api.getGenieOneEvalRun.mockResolvedValue({
      run: { run_id: RUN, status: "succeeded" },
      questions: [{ question_id: "q1", checks: [{ check_id: ANSWER_CHECK, outcome: "pass" }], answer_outcome: "pass", repeats: [{ citations: [] }],
        saved_grade: { verdict: "wrong", graded_by_you: true }, disagrees: true }],
    })

    await render({ runId: RUN })

    const chips = all("g1e-chat-draft-question")[0].textContent ?? ""
    expect(chips).toContain("Right")
    expect(chips).not.toContain("Wrong")
  })

  it("each question shows its expected sources and, once run, the sources Genie One cited (only those naming one)", async () => {
    const c = client({ read: vi.fn(async () => draft({ questions: [
      { id: "q1", question: "Revenue in October?", expected_answer: null, expected_facts: [],
        expected_sources: [{ kind: "table_or_metric_view", ref: "main.sales.orders" }] },
      { id: "q2", question: "Stores opened?", expected_answer: null, expected_facts: [], expected_sources: [] },
    ] })) })
    api.getGenieOneEvalRun.mockResolvedValue({
      run: { run_id: RUN, status: "succeeded" },
      questions: [
        { question_id: "q1", checks: [{ check_id: ANSWER_CHECK, outcome: "pass" }], answer_outcome: "pass", repeats: [{ citations: [
          { kind: "table_or_metric_view", ref: "main.sales.orders", label: "sales.orders", url: "" },
          { kind: "query_result", ref: "r1", label: "Query result", url: "" },
        ] }, { citations: [{ kind: "table_or_metric_view", ref: "main.sales.orders", label: "sales.orders", url: "" }] }] },
        { question_id: "q2", checks: [{ check_id: ANSWER_CHECK, outcome: "fail" }], answer_outcome: "fail", repeats: [{ citations: [] }] },
      ],
    })

    await render({ client: c, runId: RUN })

    await review()
    await review(1)
    const rows = all("g1e-chat-draft-question")
    expect(rows[0].querySelector('[data-testid="g1e-chat-draft-expected"]')?.textContent).toBe("Expected sources: main.sales.orders")
    expect(rows[0].querySelector('[data-testid="g1e-chat-draft-cited"]')?.textContent).toBe("Cited: sales.orders")
    expect(rows[1].querySelector('[data-testid="g1e-chat-draft-expected"]')).toBeNull()
    expect(rows[1].querySelector('[data-testid="g1e-chat-draft-cited"]')?.textContent).toBe("Cited no sources")
  })

  it("before a run, no cited line shows", async () => {
    await render()
    await review()

    expect(q("g1e-chat-draft-cited")).toBeNull()
  })

  it("a run that also asked as personas names them; every answer shown stays the base one", async () => {
    api.getGenieOneEvalRun.mockResolvedValue({
      run: { run_id: RUN, status: "succeeded", personas: [
        { persona_id: "finance", name: "Finance analyst", role_group: "g", status: "ok" },
        { persona_id: "ops", name: "Store manager", role_group: "g", status: "ok" }] },
      questions: [{ question_id: "q1", checks: [{ check_id: ANSWER_CHECK, outcome: "pass" }], answer_outcome: "pass", repeats: [{}] }],
    })

    await render({ runId: RUN })

    expect(q("g1e-chat-draft-personas")?.textContent).toBe(
      "Also asked as Finance analyst and Store manager. Their answers are their own, and aren't shown here yet.")
    expect(all("g1e-chat-draft-question")[0].textContent).toContain("Right")
  })

  it("a run with no personas says nothing of them", async () => {
    api.getGenieOneEvalRun.mockResolvedValue({ run: { run_id: RUN, status: "succeeded" }, questions: [] })

    await render({ runId: RUN })

    expect(q("g1e-chat-draft-personas")).toBeNull()
  })

  describe("walk-readiness: an error at each step, in words", () => {
    const api409 = (body: unknown = { detail: "stale_revision" }) => new ApiError("stale_revision", 409, body as never)

    it("Save on a draft changed meanwhile re-reads it and asks to save again", async () => {
      const c = client({ save: vi.fn(async () => { throw api409() }) })
      await render({ client: c })

      await click(q("g1e-chat-draft-save"))

      expect(c.read).toHaveBeenCalledTimes(2)
      expect(q("g1e-chat-draft-error")?.textContent).toBe("The draft changed in the meantime; here's the latest. Save again.")
    })

    it("Save refused by the question-set rules says so without the field's code", async () => {
      const c = client({ save: vi.fn(async () => { throw new ApiError("questions[1].expected_facts[0]: not checkable", 422) }) })
      await render({ client: c })

      await click(q("g1e-chat-draft-save"))

      expect(q("g1e-chat-draft-error")?.textContent).toBe(
        "The draft can't be saved yet: a question doesn't meet the question-set rules. Ask the chat to check it.")
    })

    it("Save failing upstream checks the draft once without assuming a failed write or repeating it", async () => {
      const c = client({ save: vi.fn(async () => { throw new ApiError("Saving the draft failed: OSError", 502) }) })
      await render({ client: c })

      await click(q("g1e-chat-draft-save"))

      expect(q("g1e-chat-draft-error")?.textContent).toBe("We couldn’t confirm the save. It may have finished. Check the latest version before saving again.")
      expect(c.save).toHaveBeenCalledTimes(1)
      expect(c.read).toHaveBeenCalledTimes(2)
      expect(c.startRun).not.toHaveBeenCalled()
    })

    it("Run refused for missing grants points to Setup", async () => {
      const c = client({ startRun: vi.fn(async () => { throw new ApiError("Missing grants", 409, { missing_grants: ["g1"] } as never) }) })
      await render({ client: c })
      await click(q("g1e-chat-draft-save"))

      await click(q("g1e-chat-draft-rerun"))

      expect(q("g1e-chat-draft-error")?.textContent).toBe(
        "The run can't start: the asking group is missing grants. Setup in Benchmarks lists them.")
      expect(c.read).toHaveBeenCalledTimes(1)  // a refused run isn't a changed draft: nothing is re-read
    })

    it("Run failing upstream requires checking Runs, never claims no job started or repeats the submission", async () => {
      const c = client({ startRun: vi.fn(async () => { throw new ApiError("Starting the run failed", 502) }) })
      await render({ client: c })
      await click(q("g1e-chat-draft-save"))

      await click(q("g1e-chat-draft-rerun"))

      expect(q("g1e-chat-draft-error")?.textContent).toBe("We couldn’t confirm the start. Check Runs before starting another run.")
      expect(c.startRun).toHaveBeenCalledTimes(1)
      expect(c.save).toHaveBeenCalledTimes(1)
    })

    it("a run that failed says why, in Screens' words, never as stored", async () => {
      api.getGenieOneEvalRun.mockResolvedValue({ run: { run_id: RUN, status: "failed" }, error: "ask: all 6 repeats errored", questions: [] })

      await render({ runId: RUN })

      expect(q("g1e-chat-draft-run-error")?.textContent).toBe("The run stopped: every ask failed.")
    })
  })

  describe("walk-readiness: long and many questions, the keyboard, and the v2 gate's rules", () => {
    const long = "What was the net revenue for the north-east region in October, excluding returns, refunds and the one-off licence income that was booked late? ".repeat(3).trim()
    const many = Array.from({ length: 40 }, (_, i) => ({ id: `q${i + 1}`, question: i === 0 ? long : `Question ${i + 1}?`,
      expected_answer: null, expected_facts: [], expected_sources: [] }))

    it("a long question wraps, and many questions scroll in a region the keyboard can reach", async () => {
      await render({ client: client({ read: vi.fn(async () => draft({ questions: many })) }) })

      const list = q("g1e-chat-draft-list")!
      expect(list.getAttribute("tabindex")).toBe("0")
      expect(list.getAttribute("aria-label")).toBe("The draft's 40 questions")
      expect(list.className).toContain("overflow-y-auto")
      expect(all("g1e-chat-draft-question")[0].querySelector("p")!.className).toContain("break-words")
    })

    it("each Confirm names the fact and the question it is for", async () => {
      await render({ proposals: { q2: ["14"] } })

      expect(all("g1e-chat-fact-confirm")[0].getAttribute("aria-label")).toBe('Confirm the fact 14 for "How many stores opened?"')
    })

    it("every state's words pass the v2 gate's rules (the old-word rule's 'draft', the contract's noun, aside: request o)", async () => {
      api.getGenieOneEvalRun.mockResolvedValue({
        run: { run_id: RUN, status: "failed", personas: [{ persona_id: "finance", name: "Finance analyst", role_group: "g", status: "ok" }] },
        error: "ask: all 6 repeats errored",
        questions: [{ question_id: "q1", checks: [{ check_id: ANSWER_CHECK, outcome: "fail" }], answer_outcome: "fail", repeats: [{ citations: [
          { kind: "table_or_metric_view", ref: "main.sales.orders", label: "sales.orders", url: "" }] }] }],
      })
      const c = client({ save: vi.fn(async () => { throw new ApiError("questions[1].expected_facts[0]: x", 422) }) })
      await render({ client: c, runId: RUN, asked: "save", proposals: { q2: ["14"] } })
      await click(q("g1e-chat-draft-save"))

      const hits = findings(screenText(host)).filter((f) => !/^an old answer-key word: .*\bdraft\b/i.test(f))
      expect(hits).toEqual([])
    })
  })
})

describe("the draft saves into a benchmark", () => {
  it("a question waiting for facts is marked; one with facts isn't, even if it once waited", async () => {
    await render({ client: client({ read: vi.fn(async () => draft({ questions: [
      { id: "q1", question: "Wrong one?", expected_answer: null, expected_facts: [], expected_sources: [], needs_facts: true },
      { id: "q2", question: "Fixed one?", expected_answer: null, expected_facts: ["12"], expected_sources: [], needs_facts: true },
    ] })) }) })

    const rows = all("g1e-chat-draft-question")
    expect(rows[0].querySelector('[data-testid="g1e-chat-draft-needs-facts"]')).not.toBeNull()
    expect(rows[1].querySelector('[data-testid="g1e-chat-draft-needs-facts"]')).toBeNull()
  })

  it("Save's reply says the version it wrote and how many questions it left out", async () => {
    const c = client({ save: vi.fn(async () => ({ benchmark_id: "finance-questions", version: 3, question_set_ref: NEXT_REF, skipped: 2 })) })
    await render({ client: c })

    await click(q("g1e-chat-draft-save"))

    const line = q("g1e-chat-draft-saved-version")
    expect(line?.getAttribute("data-skipped")).toBe("2")
    expect(line?.textContent).toContain("3")
  })
})
