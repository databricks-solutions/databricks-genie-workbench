// @vitest-environment jsdom
/** chat-3aa: the side panel, one card with Benchmark and Fixes tabs, nothing asked up front. */
import { act, type ReactNode } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { findings, screenText } from "@/components/genie-one-eval/v2/quality-rules"
import type { Benchmark, Draft, DraftQuestion, RunSummary } from "@/types"
import { runSummary } from "../fixtures"
import { DraftView } from "./DraftPanel"
import { SidePanel, type SidePanelProps } from "./SidePanel"
import type { DraftClient } from "./draft-types"
import { useDraft, type DraftActions } from "./useDraft"
import {
  BENCHMARK_EMPTY_TEXT, PICKER_EMPTY_TEXT, PICKER_LABEL, PICKER_NEW_TEXT, PICKER_NONE_TEXT, SAVE_NEW_TEXT, draftSummaryText,
  rerunLineText, saveToText, targetChipText,
} from "./chat-copy"
import { RERUN_MIN_GRADED } from "./draft-types"

const D = "d0".repeat(16)
const R1 = "c0ffee00-feed-4ace-8bad-decafbad0001"
const R2 = "c0ffee00-feed-4ace-8bad-decafbad0002"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const flush = () => act(async () => { await new Promise((r) => setTimeout(r, 0)) })

const question = (id: string, over: Partial<DraftQuestion> = {}): DraftQuestion =>
  ({ id, question: `Question ${id}?`, expected_answer: null, expected_facts: [], expected_sources: [], ...over })
const draftOf = (questions: DraftQuestion[], over: Partial<Draft> = {}): Draft =>
  ({ draft_id: D, name: "Chat questions", owner: "a", revision: 2, created_at: "", updated_at: "", questions, ...over })
const bench = (id: string, name: string, version: number, chat = 3): Benchmark =>
  ({ benchmark_id: id, name, owner: "a", source: "authored", scope_id: null, latest_version: version, created_at: "2026-12-01T10:00:00Z",
    saved_at: "2026-12-03T10:00:00Z", origin_counts: { chat, csv: 0, generated: 0 } })

function actions(draft: Draft | null, over: Partial<DraftActions> = {}): DraftActions {
  return { draft, problem: null, busy: false, saved: null, confirmed: new Set(), canSave: true, savedItems: null, savedTarget: null,
    namesBenchmark: draft != null && !draft.benchmark_id, benchmarkName: "Q4 sales", setBenchmarkName: vi.fn(),
    confirmFact: vi.fn(), correct: vi.fn(), save: vi.fn(async () => true), run: vi.fn(), ...over } as DraftActions
}

function render(over: Partial<SidePanelProps> = {}, runs: RunSummary[] = []) {
  const client: DraftClient = over.client ?? { read: vi.fn(), edit: vi.fn(), save: vi.fn(), startRun: vi.fn(),
    benchmarks: vi.fn(async () => [bench("q4_sales", "Q4 sales", 2), bench("ops", "Store operations", 5)]),
    create: vi.fn(async () => draftOf([], { benchmark_id: "q4_sales" })), retarget: vi.fn(async () => draftOf([])) }
  const fixes = vi.fn((switcher: ReactNode) => <div data-testid="fixes-body">{switcher}</div>)
  const props: SidePanelProps = {
    client, draftId: null, actions: actions(null), draftView: <div data-testid="draft-view" />,
    name: "Chat questions", onOpened: vi.fn(), onRetargeted: vi.fn(),
    conversationRuns: [], runId: null, onSelectRun: vi.fn(),
    sets: { loading: false, error: null, sets: [], runs, groups: [], reload: vi.fn(), refresh: vi.fn() } as unknown as SidePanelProps["sets"],
    fixes, showFixes: 0, ...over,
  }
  return { props, client, fixes, go: () => act(async () => root.render(<SidePanel {...props} />)) }
}

describe("the tabs", () => {
  it("skips the tab strip until a run is in the conversation, then counts waiting fixes", async () => {
    const r = render()
    await r.go()
    expect(host.querySelector('[role="tablist"]')).toBeNull()
    expect(host.querySelector('[role="tabpanel"]')).toBeNull()
    expect(q("g1e-chat-side-panel")!.className).toContain("h-full")
    expect(q("g1e-chat-side-panel")!.className).not.toMatch(/h-\[/)
    expect(q("g1e-chat-tab-fixes")).toBeNull()

    const run = runSummary({ run_id: R1, fixes_waiting: { agent_author: 2, table_owner: 1 } })
    const r2 = render({ conversationRuns: [R1], runId: R1 }, [run])
    await r2.go()
    expect(q("g1e-chat-tab-fixes-count")?.textContent).toBe("3")
  })

  it("the collection summary counts the questions once, not also in the tab", async () => {
    const r = render({ draftId: D, actions: actions(draftOf([question("q1"), question("q2")])), runId: R1 })
    await r.go()

    expect(q("g1e-chat-tab-benchmark-count")).toBeNull()
    expect(q("g1e-chat-benchmark-summary")?.textContent).toBe("2 questions")
  })

  it("the agent reading a run's fixes opens the Fixes tab; arrows move between the tabs", async () => {
    const run = runSummary({ run_id: R1 })
    const r = render({ conversationRuns: [R1], runId: R1 }, [run])
    await r.go()
    expect(q("g1e-chat-tab-benchmark")?.getAttribute("aria-selected")).toBe("true")

    await act(async () => root.render(<SidePanel {...r.props} showFixes={1} />))
    expect(q("g1e-chat-tab-fixes")?.getAttribute("aria-selected")).toBe("true")
    expect(q("fixes-body")).not.toBeNull()

    await act(async () => q("g1e-chat-tab-fixes")!.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowLeft", bubbles: true })))
    expect(q("g1e-chat-tab-benchmark")?.getAttribute("aria-selected")).toBe("true")
  })
})

describe("the Benchmark tab", () => {
  it("keeps the review wait, save and exact receipt at the footer, once each", async () => {
    const draft = draftOf([question("q1"), question("q2", { needs_facts: true })])
    const r = render({ draftId: D })
    const open = vi.fn()
    let finishReview!: () => void
    let finishSave!: () => void
    const review = new Promise<void>((resolve) => { finishReview = resolve })
    vi.mocked(r.client.read).mockResolvedValue(draft)
    vi.mocked(r.client.save).mockImplementation(() => new Promise((resolve) => {
      finishSave = () => resolve({ benchmark_id: "q4_sales", version: 3, skipped: 1, question_set_ref: "main.demo.benchmark_q4_sales__b3" })
    }))
    function Workspace() {
      const a = useDraft({ draftId: D, client: r.client, onNote: vi.fn(), changed: 0, onRun: vi.fn() })
      return <SidePanel {...r.props} onOpenBenchmark={open} actions={a} draftView={<>
        <button onClick={() => a.trackGrade!(review)}>Review answer</button>
        <DraftView draftId={D} runId={null} actions={a} proposals={{}} asked={null} bare />
      </>} />
    }
    await act(async () => root.render(<Workspace />))
    const footer = q("g1e-chat-save-footer")!
    const status = footer.querySelector('[role="status"]')
    const save = q("g1e-chat-draft-save")!
    await act(async () => {
      host.querySelector("button")!.click()
      save.click()
      save.click()
    })
    expect(status?.textContent).toBe("Finishing reviews…")
    expect(save.getAttribute("aria-busy")).toBe("true")
    expect(r.client.save).not.toHaveBeenCalled()
    await act(async () => finishReview())
    expect(status?.textContent).toBe("Saving benchmark…")
    expect(r.client.save).toHaveBeenCalledOnce()
    expect(q("g1e-chat-draft-saved-version")).toBeNull()
    await act(async () => finishSave())
    expect(status?.textContent).toContain("Saved as version 3")
    expect(host.textContent?.match(/Saved as version/g)).toHaveLength(1)
    expect(q("g1e-chat-draft-saved-version")?.dataset.skipped).toBe("1")
    await act(async () => footer.querySelector<HTMLElement>('[data-testid="g1e-chat-draft-open-benchmark"]')!.click())
    expect(open).toHaveBeenCalledExactlyOnceWith("q4_sales", 3)
    expect(r.client.startRun).not.toHaveBeenCalled()
  })

  it("a failed list is not an empty picker; Retry reads only the list and offers only authored benchmarks", async () => {
    const openPickerRef = { current: null as (() => void) | null }
    const r = render({ openPickerRef })
    const list = vi.mocked(r.client.benchmarks!).mockRejectedValue(new Error("offline"))
    await r.go()
    await act(async () => openPickerRef.current!())

    expect(host.textContent).toContain("Couldn't load benchmarks")
    expect(host.textContent).not.toContain(PICKER_EMPTY_TEXT)
    expect(host.textContent).not.toContain("Save this one as new")
    expect(list).toHaveBeenCalledTimes(1)
    list.mockResolvedValue([bench("mine", "My questions", 1), { ...bench("scope", "Generated", 1), source: "generated" },
      { ...bench("file", "Imported", 1), source: "imported" }])
    const retry = [...host.querySelectorAll("button")].find((button) => button.textContent === "Retry")
    await act(async () => retry!.click())
    expect(list).toHaveBeenCalledTimes(2)
    expect([...host.querySelectorAll<HTMLElement>('[role="option"]')].map((o) => o.dataset.choice)).toEqual(["mine"])
    expect(r.client.create).not.toHaveBeenCalled()
    expect(r.client.retarget).not.toHaveBeenCalled()
    expect(r.client.save).not.toHaveBeenCalled()
  })

  it("one on-demand read; search survives failure and retry without stealing focus from typing", async () => {
    const r = render({ draftId: D, actions: actions(draftOf([question("q1")])) })
    let reject!: (error: unknown) => void
    const list = vi.mocked(r.client.benchmarks!).mockImplementationOnce(() => new Promise((_, fail) => { reject = fail }))
    await r.go()
    const trigger = q("g1e-chat-add-existing")!
    const view = q("draft-view")
    await act(async () => trigger.click())
    const search = q("g1e-chat-benchmark-picker-search") as HTMLInputElement
    expect(document.activeElement).toBe(search)
    expect(host.querySelector('[role="status"]')?.textContent).toContain("Reading your benchmarks")
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(search, "store")
      search.dispatchEvent(new Event("input", { bubbles: true }))
    })
    expect(list).toHaveBeenCalledTimes(1)
    await act(async () => reject(new Error("offline")))
    expect(search.value).toBe("store")
    const retry = [...host.querySelectorAll("button")].find((button) => button.textContent === "Retry")!
    retry.focus()
    await act(async () => retry.click())
    expect(list).toHaveBeenCalledTimes(2)
    expect(document.activeElement).toBe(search)
    expect(host.querySelectorAll('[role="option"]')).toHaveLength(1)
    expect(host.querySelector('[role="option"]')?.textContent).toContain("Store operations")
    const outside = document.createElement("textarea")
    host.prepend(outside)
    outside.focus()
    await r.go()
    expect(document.activeElement).toBe(outside)
    expect(list).toHaveBeenCalledTimes(2)
    search.focus()
    const escaped = vi.fn()
    host.parentElement!.addEventListener("keydown", escaped, { once: true })
    await act(async () => search.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })))
    host.parentElement!.removeEventListener("keydown", escaped)
    expect(escaped).not.toHaveBeenCalled()
    expect(document.activeElement).toBe(trigger)
    expect(q("draft-view")).toBe(view)
    expect(r.client.retarget).not.toHaveBeenCalled()
  })

  it("a refused read never offers a write or displays raw service details", async () => {
    const openPickerRef = { current: null as (() => void) | null }
    const r = render({ openPickerRef })
    vi.mocked(r.client.benchmarks!).mockRejectedValue({ status: 403, message: "raw details" })
    await r.go()
    await act(async () => openPickerRef.current!())
    expect(host.querySelector('[role="alert"]')?.textContent).toMatch(/access/i)
    expect(host.textContent).not.toContain("raw details")
    expect(host.querySelector('[role="option"]')).toBeNull()
    expect(r.client.create).not.toHaveBeenCalled()
  })

  it("does not reuse a previously resolved target list after access is refused on open", async () => {
    const r = render({ draftId: D, actions: actions(draftOf([question("q1")], { benchmark_id: "ops", base_version: 3 })) })
    await r.go()
    const list = vi.mocked(r.client.benchmarks!).mockRejectedValueOnce({ status: 403 })
    expect(list).toHaveBeenCalledTimes(1)
    await act(async () => q("g1e-chat-benchmark-target")!.click())
    expect(list).toHaveBeenCalledTimes(2)
    expect(host.querySelector('[role="alert"]')?.textContent).toMatch(/access/i)
    expect(host.querySelector('[role="option"]')).toBeNull()
    expect(host.textContent).not.toContain("Store operations")
    expect(r.client.retarget).not.toHaveBeenCalled()
  })

  it("shares the target read with the picker, ignores its late reply and refreshes after saving", async () => {
    const openPickerRef = { current: null as (() => void) | null }
    const r = render({ openPickerRef, draftId: D, actions: actions(draftOf([question("q1")], { benchmark_id: "ops" })) })
    let resolve!: (items: Benchmark[]) => void
    const list = vi.mocked(r.client.benchmarks!).mockImplementationOnce(() => new Promise((done) => { resolve = done }))
    await r.go()
    await act(async () => openPickerRef.current!())
    expect(list).toHaveBeenCalledTimes(1)
    const next = draftOf([question("q1")], { benchmark_id: "q4_sales", base_version: 2 })
    await act(async () => root.render(<SidePanel {...r.props} actions={actions(next)} />))
    expect(list).toHaveBeenCalledTimes(2)
    await act(async () => resolve([bench("q4_sales", "Obsolete name", 1)]))
    expect(q("g1e-chat-benchmark-target")?.textContent).toContain("Q4 sales")
    expect(host.textContent).not.toContain("Obsolete name")
    const saved = actions(next, { saved: { revision: 2, version: 3, ref: "ref" },
      savedTarget: { benchmarkId: "q4_sales", version: 3 }, canSave: false })
    await act(async () => root.render(<SidePanel {...r.props} actions={saved} />))
    expect(q("g1e-chat-benchmark-target")?.textContent).toContain("v3")
    expect(list).toHaveBeenCalledTimes(3)
    await act(async () => root.render(<SidePanel {...r.props} actions={{ ...saved, draft: { ...next, base_version: 3 } }} />))
    expect(list).toHaveBeenCalledTimes(3)
  })

  it("arrows highlight options, Enter picks once, and opening again while loading shares the request", async () => {
    const openPickerRef = { current: null as (() => void) | null }
    const r = render({ openPickerRef })
    let resolve!: (items: Benchmark[]) => void
    const list = vi.mocked(r.client.benchmarks!).mockImplementationOnce(() => new Promise((done) => { resolve = done }))
    await r.go()
    await act(async () => openPickerRef.current!())
    await act(async () => openPickerRef.current!())
    expect(list).toHaveBeenCalledTimes(1)
    await act(async () => resolve([bench("one", "One", 2), bench("two", "Two", 1)]))
    const search = q("g1e-chat-benchmark-picker-search")!
    const key = (key: string) => act(async () => search.dispatchEvent(new KeyboardEvent("keydown", { key, bubbles: true })))
    await key("ArrowDown")
    expect(document.getElementById(search.getAttribute("aria-activedescendant")!)?.dataset.choice).toBe("two")
    expect(r.client.create).not.toHaveBeenCalled()
    await key("Enter")
    expect(r.client.create).toHaveBeenCalledTimes(1)
    expect(r.client.create).toHaveBeenCalledWith("Chat questions", "two")
  })

  it("a draft read in progress is neither an empty draft nor a count of zero", async () => {
    const reading = actions(null)
    const r = render({ draftId: D, actions: reading, conversationRuns: [R1],
      draftView: <DraftView draftId={D} runId={null} actions={reading} proposals={{}} asked={null} bare /> })
    await r.go()
    expect(host.textContent?.match(/Loading draft…/g)).toHaveLength(1)
    expect(host.textContent).not.toContain("0 questions")
    expect(q("g1e-chat-draft-save")).toBeNull()
    expect(q("g1e-chat-benchmark-rerun-progress")).toBeNull()
    expect(r.client.benchmarks).not.toHaveBeenCalled()
    await act(async () => root.render(<SidePanel {...r.props} actions={actions(null, { problem: "Read failed" })}
      draftView={<p role="alert">Read failed</p>} />))
    expect(host.textContent).not.toContain("Loading draft…")
    expect(host.querySelectorAll('[role="alert"]')).toHaveLength(1)
  })

  it("does not adopt a delayed selection after changing drafts", async () => {
    const openPickerRef = { current: null as (() => void) | null }
    const r = render({ openPickerRef })
    let resolve!: (draft: Draft) => void
    vi.mocked(r.client.create!).mockImplementationOnce(() => new Promise((done) => { resolve = done }))
    await r.go()
    await act(async () => openPickerRef.current!())
    await act(async () => q("g1e-chat-benchmark-picker-option")!.click())
    await act(async () => root.render(<SidePanel {...r.props} draftId={D} actions={actions(draftOf([question("q1")]))} />))
    await act(async () => resolve(draftOf([], { draft_id: "f0".repeat(16) })))
    expect(r.props.onOpened).not.toHaveBeenCalled()
    expect((q("g1e-chat-draft-save") as HTMLButtonElement).disabled).toBe(false)
  })

  it("empty, it's one line and asks nothing: the ways in are the chat's own (W4), no picker, no save", async () => {
    const r = render()
    await r.go()

    expect(q("g1e-chat-benchmark-empty")?.textContent).toBe(BENCHMARK_EMPTY_TEXT)
    expect(host.querySelector('[aria-label="Ways to start"], [data-testid^="g1e-chat-panel-way"]')).toBeNull()
    expect(host.querySelector("select")).toBeNull()
    expect(r.client.benchmarks).not.toHaveBeenCalled()
    expect(q("g1e-chat-save-footer")).toBeNull()
    expect(findings(screenText(host))).toEqual([])
  })

  it("empty, the chat's Add to a benchmark opens the panel's picker, and a benchmark picked opens the draft from it", async () => {
    const openPickerRef = { current: null as (() => void) | null }
    const r = render({ openPickerRef })
    await r.go()
    await flush()

    await act(async () => openPickerRef.current!())
    await act(async () => host.querySelector<HTMLElement>('[data-testid="g1e-chat-benchmark-picker-option"][data-choice="q4_sales"]')!.click())

    expect(r.client.create).toHaveBeenCalledWith("Chat questions", "q4_sales")
    expect(r.props.onOpened).toHaveBeenCalled()
  })

  it("empty, the picker fills the panel's height: never a popover clipped by the one-line box, the search on top and the list scrolling below it", async () => {
    // The defect: the empty tab's box was sized to its one line, and the picker's popover was clipped to it, so the
    // search showed in a strip with an inner scrollbar and no list. The picker is inline in a flex column instead.
    const openPickerRef = { current: null as (() => void) | null }
    const r = render({ openPickerRef })
    await r.go()
    await flush()
    await act(async () => openPickerRef.current!())
    await flush()

    const panel = q("g1e-chat-benchmark-empty-panel")!
    const picker = q("g1e-chat-benchmark-picker")!
    expect(picker.className).not.toMatch(/\babsolute\b/)
    expect(picker.className).toContain("flex-1")
    expect(panel.className).toContain("flex-1")
    expect(panel.className).not.toMatch(/\bmax-h-|\bh-\[|\boverflow-y-auto\b/)
    const search = q("g1e-chat-benchmark-picker-search")!
    const list = picker.querySelector<HTMLElement>('[role="listbox"]')!
    expect(search.compareDocumentPosition(list) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(list.className).toContain("overflow-y-auto")
    expect(list.className).toContain("flex-1")
    // The results are there straight away, one per benchmark.
    expect(host.querySelectorAll('[data-testid="g1e-chat-benchmark-picker-option"]').length).toBe(2)
  })

  it("empty, with no benchmark to add to, the picker says so in words", async () => {
    const openPickerRef = { current: null as (() => void) | null }
    const r = render({ openPickerRef, client: { read: vi.fn(), edit: vi.fn(), save: vi.fn(), startRun: vi.fn(),
      benchmarks: vi.fn(async () => []), create: vi.fn(), retarget: vi.fn() } as unknown as DraftClient })
    await r.go()
    await flush()
    await act(async () => openPickerRef.current!())
    await flush()

    expect(host.querySelectorAll('[data-testid="g1e-chat-benchmark-picker-option"]').length).toBe(0)
    expect(host.textContent).toContain(PICKER_EMPTY_TEXT)
  })

  it("with questions, the header sums them up, and the footer saves as a new benchmark by the name typed", async () => {
    const qs = [question("q1", { graded_by: "u" }), question("q2", { graded_by: "u" }), question("q3", { needs_facts: true })]
    const r = render({ draftId: D, actions: actions(draftOf(qs)) })
    await r.go()

    expect(q("g1e-chat-benchmark-summary")?.textContent).toContain("3 questions")
    expect(r.client.benchmarks).not.toHaveBeenCalled()
    expect(q("g1e-chat-benchmark-rerun-progress")).toBeNull()
    expect(q("g1e-chat-save-footer")?.textContent).toContain("Question q3?")
    expect(q("g1e-chat-save-footer")?.textContent).toContain("won’t be saved")
    expect(q("g1e-chat-benchmark-judge-check")).toBeNull()  // W7 (JUDGE-1): no judges' check line
    expect(q("g1e-chat-draft-save")?.textContent).toBe(SAVE_NEW_TEXT)
    expect((q("g1e-chat-draft-benchmark-name") as HTMLInputElement).value).toBe("Q4 sales")
    await act(async () => q("g1e-chat-draft-save")!.click())
    expect(r.props.actions.save).toHaveBeenCalled()
  })

  it("chat-3af: a conversation counts once in the summary, graded when every turn is Right-graded (chat-3aq: as the saved version counts it), waiting when any turn waits for facts", async () => {
    const turn = (n: number, over: object) => ({ turn: n, question: `T${n}?`, expected_answer: null, expected_facts: [], expected_sources: [], ...over })
    const qs = [question("q1", { turns: [turn(1, { graded_by: "u" }), turn(2, { graded_by: "u" })] }),
      question("q2", { turns: [turn(1, { graded_by: "u" }), turn(2, { needs_facts: true })] })]
    const r = render({ draftId: D, actions: actions(draftOf(qs)) })
    await r.go()

    expect(q("g1e-chat-benchmark-summary")?.textContent).toBe(draftSummaryText(2, 1, 1))
    expect(q("g1e-chat-save-footer")?.textContent).toContain("Question q2?")
    expect(q("g1e-chat-save-footer")?.textContent).not.toContain("Question q1?")
  })

  it("the saved-version requirement appears once, beside the re-run decision, not in the summary", async () => {
    const a = actions(draftOf([question("q1")], { benchmark_id: "q4_sales", base_version: 2 }), {
      saved: { revision: 2, ref: "ref", version: 2 }, savedTarget: { benchmarkId: "q4_sales", version: 2 },
      savedItems: { questionIds: new Set(["q1"]), graded: 0 }, canSave: false,
    })
    const r = render({ draftId: D, actions: a, draftView: <DraftView draftId={D} runId={null} actions={a} proposals={{}} asked={null} bare /> })
    await r.go()
    expect(host.textContent?.split(rerunLineText(0, RERUN_MIN_GRADED, true))).toHaveLength(2)
    expect(q("g1e-chat-benchmark-rerun-progress")).toBeNull()
    expect(q("g1e-chat-draft-rerun")).toBeNull()
    expect((q("g1e-chat-draft-save") as HTMLButtonElement).disabled).toBe(true)
  })

  // Distinguish the saved grading count from a newer draft, not a second re-run prompt.
  it.each([null, 0, 1, 5])("RM2: only saved grades count for the saved version, including unknown (%s)", async (graded) => {
    const draft = draftOf([question("q1", { graded_by: "u" })], { benchmark_id: "q4_sales", base_version: 2 })
    const r = render({ draftId: D, actions: actions(draft, {
      saved: { revision: 1, ref: "ref", version: 2 }, savedTarget: { benchmarkId: "q4_sales", version: 2 },
      savedItems: graded === null ? null : { questionIds: new Set<string>(), graded },
    }) })
    await r.go()

    const progress = q("g1e-chat-benchmark-rerun-progress")?.textContent
    expect(progress).toContain("v2")
    expect(progress).toContain(graded === null ? "unknown" : `${graded} graded`)
    expect(progress).not.toMatch(/mark|automatic|ready/i)
    expect(q("g1e-chat-benchmark-target")?.getAttribute("aria-haspopup")).toBeNull()
    expect(q("g1e-chat-benchmark-judge-check")).toBeNull()
    expect(q("g1e-chat-benchmark-judge-ready")).toBeNull()
    expect(host.textContent).not.toMatch(/checked against your grades|check the judges|calibrat/i)
  })

  it("the picker shows each benchmark's version, questions and save date, and its search filters by name", async () => {
    const r = render({ draftId: D, actions: actions(draftOf([question("q1")])) })
    await r.go()
    await flush()

    await act(async () => q("g1e-chat-add-existing")!.click())
    const options = () => [...host.querySelectorAll<HTMLElement>('[data-testid="g1e-chat-benchmark-picker-option"]')]
    expect(options().map((o) => o.dataset.choice)).toEqual(["q4_sales", "ops"])
    expect(options()[0].textContent).toContain("v2")
    expect(options()[0].textContent).toContain("3 questions")
    expect(options()[0].textContent).toContain("saved 3 Dec")

    const search = q("g1e-chat-benchmark-picker-search") as HTMLInputElement
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(search, "store")
      search.dispatchEvent(new Event("input", { bubbles: true }))
    })
    expect(options().map((o) => o.dataset.choice)).toEqual(["ops"])
    await act(async () => search.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true })))
    expect(r.client.retarget).toHaveBeenCalledWith(D, 2, "ops")
    expect(r.props.onRetargeted).toHaveBeenCalledWith(expect.objectContaining({ draft_id: D }))  // the moved draft, for its note
  })

  it("a draft that targets a benchmark names it in a chip that changes it, and saves to it", async () => {
    const r = render({ draftId: D, actions: actions(draftOf([question("q1")], { benchmark_id: "q4_sales", base_version: 2 })) })
    await r.go()
    await flush()

    expect(q("g1e-chat-benchmark-target")?.textContent).toContain(targetChipText("Q4 sales", 2))
    expect(q("g1e-chat-draft-save")?.textContent).toBe(saveToText("Q4 sales"))
    await act(async () => q("g1e-chat-benchmark-target")!.click())
    const back = [...host.querySelectorAll<HTMLElement>('[data-testid="g1e-chat-benchmark-picker-option"]')].find((o) => o.textContent?.includes(PICKER_NEW_TEXT))!
    await act(async () => back.click())
    expect(r.client.retarget).toHaveBeenCalledWith(D, 2, null)
  })

  it("W23: the picker says which benchmarks it lists, and a search with no match says so too", async () => {
    const r = render({ draftId: D, actions: actions(draftOf([question("q1")])) })
    await r.go()
    await flush()

    await act(async () => q("g1e-chat-add-existing")!.click())
    expect(host.textContent).toContain(PICKER_LABEL)
    expect(host.textContent).toContain("Generated benchmarks follow their scope, so edit them there.")

    const search = q("g1e-chat-benchmark-picker-search") as HTMLInputElement
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(search, "commercial")
      search.dispatchEvent(new Event("input", { bubbles: true }))
    })
    expect(host.textContent).toContain(PICKER_NONE_TEXT)
  })

  it("W27: a saved draft's chip and save name the benchmark, with its version, never its internal ID", async () => {
    const saved = "chat_questions_28fcd3ad"
    const r = render({
      draftId: D,
      client: { read: vi.fn(), edit: vi.fn(), save: vi.fn(), startRun: vi.fn(),
        benchmarks: vi.fn(async () => [bench(saved, "Chat questions 2026-12-07", 1)]), create: vi.fn(), retarget: vi.fn() },
      actions: actions(draftOf([question("q1")], { benchmark_id: saved, base_version: 1 })),
    })
    await r.go()
    await flush()

    expect(q("g1e-chat-benchmark-target")?.textContent).toContain("→ Chat questions 2026-12-07, v1")
    expect(q("g1e-chat-draft-save")?.textContent).toBe(saveToText("Chat questions 2026-12-07"))
    expect(host.textContent).not.toContain(saved)
  })

  it("W27: until the list names the target, the chip and the save say nothing of its ID", async () => {
    const saved = "chat_questions_28fcd3ad"
    const r = render({
      draftId: D,
      client: { read: vi.fn(), edit: vi.fn(), save: vi.fn(), startRun: vi.fn(),
        benchmarks: vi.fn(async () => []), create: vi.fn(), retarget: vi.fn() },
      actions: actions(draftOf([question("q1")], { benchmark_id: saved, base_version: 1 })),
    })
    await r.go()
    await flush()

    expect(q("g1e-chat-benchmark-target")).toBeNull()
    expect(q("g1e-chat-draft-save")?.textContent).toBe("Save")
    expect(host.textContent).not.toContain(saved)
  })

  it("without the core's retarget, a draft with questions offers no picker and keeps its target", async () => {
    const r = render({ draftId: D, actions: actions(draftOf([question("q1")])), client: { read: vi.fn(), edit: vi.fn(), save: vi.fn(), startRun: vi.fn(),
      benchmarks: vi.fn(async () => []), create: vi.fn() } })
    await r.go()

    expect(q("g1e-chat-add-existing")).toBeNull()
  })
})

describe("the Fixes tab", () => {
  it("opens on the run shown and its switcher lists this conversation's runs first, newest first", async () => {
    const runs = [runSummary({ run_id: R2, question_set_name: "Other set" }), runSummary({ run_id: R1, question_set_name: "Q4 sales",
      answer_accuracy: { value: 0.82, passed: 9, evaluable: 11 } as RunSummary["answer_accuracy"] })]
    const r = render({ conversationRuns: [R1], runId: R1, showFixes: 0 }, runs)
    await r.go()
    await act(async () => q("g1e-chat-tab-fixes")!.click())

    expect(q("g1e-chat-run-switcher")?.textContent).toContain("Q4 sales")
    expect(q("g1e-chat-run-switcher-score")?.textContent).toBe("82%")
    await act(async () => q("g1e-chat-run-switcher")!.click())
    const options = [...host.querySelectorAll<HTMLElement>('[data-testid="g1e-chat-run-menu-option"]')]
    expect(options.map((o) => o.dataset.choice)).toEqual([R1, R2])
    await act(async () => options[1].click())
    expect(r.props.onSelectRun).toHaveBeenCalledWith(R2)
  })
})
