// @vitest-environment jsdom
import { act, useState, type ComponentProps } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { Draft, VerdictResponse } from "@/types"
import { AnswerEditorProvider, AnswerJudging } from "./AnswerJudging"
import type { DraftClient } from "./draft-types"
import { fakeLiveAsk } from "./live-ask-fake"
import { useDraft } from "./useDraft"

let root: Root
let host: HTMLDivElement
let stored: Draft
let drafts: DraftClient
let live: ReturnType<typeof fakeLiveAsk>
const byId = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const click = (id: string) => act(async () => byId(id)!.click())
const right = () => click("g1e-live-right")
const wrong = () => click("g1e-live-wrong")
const enter = (el: HTMLElement, text: string) => act(async () => {
  Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(el, text)
  el.dispatchEvent(new Event("input", { bubbles: true }))
})
const result = (verdict: VerdictResponse["verdict"]): VerdictResponse => ({ ref: "obs", verdict, recorded: true, trace_id: "trace" })
function deferred<T>() {
  let resolve!: (value: T) => void
  const promise = new Promise<T>((done) => { resolve = done })
  return { promise, resolve }
}

beforeEach(() => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true)
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
  live = fakeLiveAsk([])
  stored = {
    draft_id: "d", owner: "a", name: "Sales", revision: 1, created_at: "", updated_at: "",
    questions: [{ id: "q1", question: "Net sales?", expected_answer: null, expected_facts: [], expected_sources: [] }],
  }
  drafts = {
    read: vi.fn(async () => stored), save: vi.fn(), startRun: vi.fn(),
    edit: vi.fn<DraftClient["edit"]>(async (id, revision, [edit]) => {
      if (id !== stored.draft_id || revision !== stored.revision) throw new Error("Stale draft")
      const patch = edit.op === "accept_answer"
        ? { expected_answer: "$12", graded_by: "a", verdict_trace_id: "tr-1", needs_facts: false }
        : "expected_answer" in edit || "expected_sources" in edit ? { ...edit, graded_by: null, verdict_trace_id: null } : edit
      stored = { ...stored, revision: revision + 1, questions: [{ ...stored.questions[0], ...patch }] }
      return stored
    }),
  }
})
afterEach(async () => {
  await act(async () => root.unmount())
  vi.useRealTimers()
  host.remove()
  vi.unstubAllGlobals()
})

type Props = Partial<ComponentProps<typeof AnswerJudging>>
function Harness({ props, proposals }: { props: Props; proposals?: string[] }) {
  const actions = useDraft({ client: drafts, draftId: "d", changed: 0, onNote: vi.fn(), onRun: vi.fn() })
  const view = <AnswerJudging observationRef="obs" client={live} draft={actions} questionId="q1" cited={[]} gradeNext {...props} />
  return proposals
    ? <AnswerEditorProvider client={drafts} proposals={{ q1: proposals }}>{view}</AnswerEditorProvider>
    : view
}
const render = (props: Props = {}, proposals?: string[]) => act(async () => root.render(<Harness props={props} proposals={proposals} />))

describe("Chat grading", () => {
  it.each(["right", "wrong"] as const)("anchors %s through recording and separates the draft update", async (grade) => {
    const response = deferred<VerdictResponse>()
    const update = deferred<Draft>()
    live.verdict = vi.fn<typeof live.verdict>().mockReturnValue(response.promise)
    vi.mocked(drafts.edit).mockReturnValueOnce(update.promise)
    await render()
    const button = byId(`g1e-live-${grade}`)!
    const prompt = byId("g1e-live-grade-next")
    const status = byId("g1e-verdict-status")!
    const hint = Array.from(host.querySelectorAll("p")).find((el) => el.textContent?.startsWith("Right keeps"))!
    const children = byId("g1e-answer-judging")!.childElementCount
    button.focus()
    await act(async () => { button.click(); button.click() })
    expect(live.verdict).toHaveBeenCalledTimes(1)
    expect(byId("g1e-live-grade-next")).toBe(prompt)
    expect(hint.isConnected).toBe(true)
    expect(byId("g1e-answer-judging")!.childElementCount).toBe(children)
    expect(byId("g1e-live-right")!.textContent).toBe("Right")
    expect(byId("g1e-live-wrong")!.textContent).toBe("Wrong")
    expect(button.hasAttribute("aria-label")).toBe(false)
    expect(button.getAttribute("aria-pressed")).toBe("false")
    expect(button.getAttribute("aria-busy")).toBe("true")
    expect(button.getAttribute("aria-disabled")).toBe("true")
    expect(document.activeElement).toBe(button)
    expect(status.getAttribute("role")).toBe("status")
    expect(status.closest('[aria-busy="true"], .sr-only, .invisible')).toBeNull()
    expect(status.textContent).toBe(`Recording feedback: ${button.textContent}…`)
    expect(drafts.edit).not.toHaveBeenCalled()
    await act(async () => response.resolve(result(grade)))
    expect(button.getAttribute("aria-pressed")).toBe("true")
    expect(document.activeElement).toBe(button)
    expect(status.textContent).toBe(`Feedback recorded: ${button.textContent}. Updating draft…`)
    expect(byId("g1e-answer-kept")).toBeNull()
    expect(byId("g1e-answer-judging")!.childElementCount).toBe(children)
    await act(async () => update.resolve({ ...stored, revision: 2 }))
    expect(status.textContent).not.toContain("Updating draft")
    expect(button.hasAttribute("aria-busy")).toBe(false)
    if (grade === "wrong") expect(byId("g1e-live-fact-input")).not.toBeNull()
  })

  it("keeps the earlier receipt's space while recording a reversal and restores it on refusal", async () => {
    await render()
    await right()
    const receipt = byId("g1e-answer-kept")!
    let refuse!: (err: Error) => void
    live.verdict = vi.fn<typeof live.verdict>().mockReturnValue(new Promise((_, reject) => { refuse = reject }))
    await wrong()
    expect(receipt.isConnected).toBe(true)
    expect(receipt.closest(".invisible")).not.toBeNull()
    expect(byId("g1e-verdict-status")?.textContent).toBe("Recording feedback: Wrong…")
    await act(async () => refuse(Object.assign(new Error(), { status: 409 })))
    expect(byId("g1e-live-right")?.getAttribute("aria-pressed")).toBe("true")
    expect(byId("g1e-answer-kept")?.textContent).toContain("Expected answer kept")
    expect(receipt.closest(".invisible")).toBeNull()
    expect(drafts.edit).toHaveBeenCalledOnce()
  })

  it("reserves the run review status and never claims a draft write on a repeated verdict", async () => {
    const response = deferred<VerdictResponse>()
    live.verdict = vi.fn<typeof live.verdict>().mockReturnValue(response.promise)
    const onNote = vi.fn()
    await render({ compact: true, seedVerdict: "wrong", onNote })
    const status = byId("g1e-verdict-status")!
    await wrong()
    expect(status.textContent).toBe("Recording feedback: Wrong…")
    await act(async () => response.resolve({ ...result("wrong"), recorded: false }))
    expect(status.textContent).toBe("You'd already said Wrong.")
    expect(drafts.edit).not.toHaveBeenCalled()
    expect(onNote).not.toHaveBeenCalled()
  })

  it("preserves correction text but blocks Enter and proposals until a pending verdict settles", async () => {
    const response = deferred<VerdictResponse>()
    live.verdict = vi.fn<typeof live.verdict>().mockReturnValue(response.promise)
    await render({}, ["15"])
    await click("g1e-live-fix-facts")
    const input = byId("g1e-live-fact-input") as HTMLInputElement
    await wrong()
    await enter(input, "14")
    expect((byId("g1e-live-save-fact") as HTMLButtonElement).disabled).toBe(true)
    expect((byId("g1e-live-confirm-proposal") as HTMLButtonElement).disabled).toBe(true)
    await act(async () => { input.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true })) })
    expect(drafts.edit).not.toHaveBeenCalled()
    await act(async () => response.resolve(result("wrong")))
    expect(input.value).toBe("14")
    expect((byId("g1e-live-save-fact") as HTMLButtonElement).disabled).toBe(false)
  })

  it("checks ambiguous feedback before another write and offers only the missing draft step", async () => {
    const onNote = vi.fn()
    const onReviewConfirmed = vi.fn()
    live.verdict = vi.fn().mockRejectedValue(Object.assign(new Error(), { status: 408 }))
    live.current = vi.fn().mockRejectedValueOnce(new Error()).mockResolvedValueOnce({
      ref: "obs", verdict: "right", trace_id: "trace", assessment_id: "mine",
    })
    await render({ onNote, onReviewConfirmed })
    await right()
    expect(live.current).toHaveBeenCalledWith("obs")
    expect(onReviewConfirmed).not.toHaveBeenCalled()
    expect(host.querySelector('[role="alert"]')?.textContent).toContain("Couldn't confirm")
    await right()
    expect(live.verdict).toHaveBeenCalledOnce()
    await click("g1e-check-feedback")
    expect(byId("g1e-live-right")?.getAttribute("aria-pressed")).toBe("true")
    expect(onReviewConfirmed).toHaveBeenCalledExactlyOnceWith("obs", "right")
    expect(drafts.edit).not.toHaveBeenCalled()
    expect(onNote).not.toHaveBeenCalled()
    await click("g1e-answer-keep-retry")
    expect(drafts.edit).toHaveBeenCalledOnce()
    expect(live.verdict).toHaveBeenCalledOnce()
    expect(host.textContent).toContain("Expected answer kept")
  })

  it("reports the confirmed review but never applies it to a different draft", async () => {
    const response = deferred<VerdictResponse>()
    live.verdict = vi.fn<typeof live.verdict>().mockReturnValue(response.promise)
    await render({ draftId: "d" })
    await right()
    await render({ draftId: "other" })
    await act(async () => response.resolve(result("right")))
    expect(host.textContent).toContain("Feedback recorded: Right.")
    expect(byId("g1e-answer-kept")?.textContent).toContain("draft changed")
    expect(byId("g1e-answer-keep-retry")).toBeNull()
    expect(drafts.edit).not.toHaveBeenCalled()
  })

  it("explains a neutral choice and reports feedback before the draft confirms a keep", async () => {
    const pending = deferred<Draft>()
    vi.mocked(drafts.edit).mockReturnValueOnce(pending.promise)
    await render()
    expect(byId("g1e-live-grade-next")?.textContent).toBe("Is this answer right?")
    expect(host.textContent).toContain("Right keeps this as the expected answer in your draft")
    expect(byId("g1e-live-right")?.className).toBe(byId("g1e-live-wrong")?.className)
    expect(host.querySelector('[aria-pressed="true"]')).toBeNull()
    await right()
    expect(host.textContent).toContain("Feedback recorded: Right.")
    expect(host.textContent).not.toContain("Expected answer kept")
    await act(async () => pending.resolve({ ...stored, revision: 2, questions: [{ ...stored.questions[0], expected_answer: "$12", graded_by: "a" }] }))
    expect(byId("g1e-answer-kept")?.textContent).toBe("Expected answer kept in your draft.")
    expect(byId("g1e-live-grade-next")).toBeNull()
  })

  it("retries only a refused keep, without another verdict", async () => {
    vi.mocked(drafts.edit).mockRejectedValueOnce(Object.assign(new Error("verdict_not_right"), { status: 409 }))
    await render()
    await right()
    expect(host.textContent).toContain("Feedback recorded: Right.")
    expect(byId("g1e-answer-kept")?.getAttribute("role")).toBe("alert")
    await click("g1e-answer-keep-retry")
    expect(live.verdicts).toHaveLength(1)
    expect(stored.questions[0].expected_answer).toBe("$12")
    expect(host.textContent).toContain("Expected answer kept in your draft.")
  })

  it.each(["right", "wrong"] as const)("applies only the last press when %s arrives late", async (first) => {
    const late = deferred<VerdictResponse>()
    live.verdict = vi.fn<typeof live.verdict>().mockReturnValueOnce(late.promise)
      .mockResolvedValueOnce(result(first === "right" ? "wrong" : "right"))
    await render()
    await click(`g1e-live-${first}`)
    const last = first === "right" ? "wrong" : "right"
    expect(byId(`g1e-live-${last}`)?.hasAttribute("disabled")).toBe(false)
    await click(`g1e-live-${last}`)
    await act(async () => late.resolve(result(first)))
    expect(byId(`g1e-live-${last}`)?.getAttribute("aria-pressed")).toBe("true")
    expect(drafts.edit).toHaveBeenCalledTimes(1)
    const [q] = (await drafts.read("d")).questions
    expect(q.expected_answer).toBe(last === "right" ? "$12" : null)
    expect(q.needs_facts).toBe(last === "wrong")
    expect(host.textContent).toContain(last === "right" ? "Expected answer kept" : "What should the answer include?")
  })

  it("accepts a newer Wrong during a keep, waits for its revision and ignores the old receipt", async () => {
    const started = deferred<void>()
    const edit = drafts.edit
    drafts.edit = vi.fn<DraftClient["edit"]>(async (...args) => {
      if (args[2][0].op === "accept_answer") await started.promise
      return edit(...args)
    })
    await render()
    await right()
    expect(byId("g1e-live-wrong")?.hasAttribute("disabled")).toBe(false)
    await wrong()
    expect(host.textContent).toContain("Feedback recorded: Wrong.")
    await act(async () => started.resolve())
    expect(drafts.edit).toHaveBeenLastCalledWith("d", 2, [{ op: "edit", question_id: "q1", needs_facts: true, expected_answer: null }])
    expect((await drafts.read("d")).questions[0]).toMatchObject({ needs_facts: true, expected_answer: null, graded_by: null })
    expect(byId("g1e-answer-needs-facts")).not.toBeNull()
    expect(host.textContent).not.toContain("Expected answer kept")
  })

  it("reverses a keep on the same answer without dropping confirmed facts", async () => {
    stored.questions[0].expected_facts = ["14"]
    await render()
    await right()
    await wrong()
    expect(stored.questions[0]).toMatchObject({
      expected_answer: null, graded_by: null, verdict_trace_id: null, expected_facts: ["14"], needs_facts: true,
    })
    expect(byId("g1e-answer-needs-facts")).toBeNull()
  })

  it("does not remove an expected answer kept from another trace", async () => {
    const prior = { expected_answer: "$14", graded_by: "a", verdict_trace_id: "another" }
    Object.assign(stored.questions[0], prior)
    await render()
    await wrong()
    expect(stored.questions[0]).toMatchObject(prior)
  })

  it("clears the draft warning after a correction even when trace storage is unreachable", async () => {
    live.verdict = vi.fn().mockRejectedValue(Object.assign(new Error("answer_has_no_trace: store_unreachable"), { status: 409 }))
    await render()
    await wrong()
    await enter(byId("g1e-live-fact-input")!, "14")
    await click("g1e-live-save-fact")
    expect(host.textContent).not.toContain("waits for the facts")
    expect(host.textContent).toContain("Updated in your draft.")
    expect(host.textContent).toContain("trace storage")
  })

  it("explains the exclusion inline and only adds a typed value after confirmation", async () => {
    await render()
    await wrong()
    expect(host.textContent).toContain("What should the answer include?")
    expect(byId("g1e-answer-needs-facts")?.textContent).toMatch(/Save leaves this question out/)
    expect(byId("g1e-live-facts-form")?.textContent).toContain("double quotes")
    expect(byId("g1e-live-save-fact")?.textContent).toBe("Confirm")
    await enter(byId("g1e-live-fact-input")!, " 14 ")
    expect(stored.questions[0].expected_facts).toEqual([])
    await click("g1e-live-save-fact")
    expect(stored.questions[0].expected_facts).toEqual(["14"])
    expect(byId("g1e-answer-needs-facts")).toBeNull()
    expect(host.textContent).toContain("Updated in your draft")
  })

  it("dismisses the empty correction prompt after changing a Wrong to Right", async () => {
    await render()
    await wrong()
    expect(byId("g1e-live-facts-form")).not.toBeNull()
    await right()
    expect(byId("g1e-answer-needs-facts")).toBeNull()
    expect(byId("g1e-live-facts-form")).toBeNull()
    expect(host.textContent).toContain("Expected answer kept")
  })

  it("offers real pending proposals without accepting them or replacing existing facts", async () => {
    stored.questions[0].expected_facts = ["12"]
    await render({}, ["12", "14"])
    await wrong()
    expect(drafts.edit).not.toHaveBeenCalled()
    expect(byId("g1e-answer-needs-facts")).toBeNull()
    expect(host.textContent).toContain("Proposed fact: 14")
    expect(host.textContent).not.toContain("Proposed fact: 12")
    await click("g1e-live-confirm-proposal")
    expect(stored.questions[0].expected_facts).toEqual(["12", "14"])
    expect(host.textContent).not.toContain("Proposed fact:")
    expect(host.textContent).toContain("Updated in your draft")
  })

  it.each([false, true])("shows pending fact feedback and protects recovery (proposal: %s)", async (proposal) => {
    const delay = deferred<void>()
    vi.mocked(drafts.edit).mockImplementationOnce(async () => { await delay.promise; throw new Error() })
    await render({}, ["15"])
    await click("g1e-live-fix-facts")
    const input = byId("g1e-live-fact-input") as HTMLInputElement
    await enter(input, "14")
    const form = byId("g1e-live-facts-form")!
    const status = form.querySelector('[role="status"]')
    const submit = byId(proposal ? "g1e-live-confirm-proposal" : "g1e-live-save-fact")!
    await act(async () => { submit.click(); submit.click() })
    expect(submit.getAttribute("aria-busy")).toBe("true")
    expect(status?.textContent).toBe(proposal ? "Confirming fact…" : "Saving correction…")
    await click("g1e-live-facts-close")
    await click("g1e-live-fix-facts")
    expect(form.isConnected).toBe(true)
    await act(async () => delay.resolve())
    expect(form.querySelector('[role="alert"]')).not.toBeNull()
    expect(input.value).toBe("14")
    expect(drafts.edit).toHaveBeenCalledOnce()
    await act(async () => submit.click())
    expect(status?.textContent).toBe("Updated in your draft.")
    expect(stored.questions[0].expected_facts).toEqual([proposal ? "15" : "14"])
    expect(input.value).toBe(proposal ? "14" : "")
  })

  const search = async (text: string) => {
    await enter(byId("g1e-chat-draft-expect-search")!, text)
    await act(async () => { await vi.advanceTimersByTimeAsync(250) })
  }

  it("opens search directly even without citations, and stages a skill until Save sources", async () => {
    drafts.toolsSeen = vi.fn(async () => [{ name: "pricing", kind: "skill" as const }])
    await render({}, [])
    const trigger = byId("g1e-live-fix-sources")!
    expect(trigger).not.toBeNull()
    expect(trigger.textContent).toContain("Search or change sources")
    expect(trigger.closest("details")).toBeNull()
    await click("g1e-live-fix-sources")
    expect(document.activeElement).toBe(byId("g1e-chat-draft-expect-search"))
    expect(byId("g1e-chat-draft-expect-toggle")).toBeNull()
    expect(drafts.toolsSeen).not.toHaveBeenCalled()
    vi.useFakeTimers()
    await enter(byId("g1e-chat-draft-expect-search")!, "pri")
    await search("pricing")
    expect(drafts.toolsSeen).toHaveBeenCalledTimes(1)
    expect(drafts.toolsSeen).toHaveBeenCalledWith("pricing")
    await click("g1e-chat-draft-expect-result")
    expect(drafts.edit).not.toHaveBeenCalled()
    await click("g1e-live-save-sources")
    expect(stored.questions[0].expected_sources).toEqual([{ kind: "skill", ref: "pricing" }])
    expect(host.textContent).toContain("Expected sources saved to your draft. pricing")
    expect(live.verdicts).toHaveLength(0)
    expect(document.activeElement).toBe(trigger)
  })

  it("combines existing, cited and searched sources in one cancellable edit without duplicate references", async () => {
    stored.questions[0].expected_sources = [{ kind: "dashboard", name: "Old sales", ref: "old" }]
    drafts.searchAssets = vi.fn(async () => [{ kind: "table" as const, name: "Net sales", ref: "main.sales.net" }])
    await render({ cited: [
      { kind: "dashboard", label: "Old sales", ref: "old" },
      { kind: "table_or_metric_view", label: "Sales", ref: "main.sales.net" },
      { kind: "agent", label: "Sales agent", ref: "agent" },
    ] }, [])
    vi.useFakeTimers()
    const options = () => Array.from(host.querySelectorAll<HTMLInputElement>('[data-testid="g1e-live-source-option"]'))
    await click("g1e-live-fix-sources")
    expect(options().map((el) => el.checked)).toEqual([true, false, false])
    await click("g1e-live-source-option")
    await search("sales")
    await click("g1e-chat-draft-expect-result")
    expect(options().map((el) => el.checked)).toEqual([false, true, false])
    await click("g1e-live-sources-cancel")
    expect(drafts.edit).not.toHaveBeenCalled()
    await click("g1e-live-fix-sources")
    expect(options().map((el) => el.checked)).toEqual([true, false, false])
    await click("g1e-live-source-option")
    await search("net")
    await click("g1e-chat-draft-expect-result")
    await act(async () => options()[2].click())
    await click("g1e-live-save-sources")
    expect(drafts.edit).toHaveBeenCalledTimes(1)
    expect(stored.questions[0].expected_sources.map((s) => s.ref).sort()).toEqual(["agent", "main.sales.net"])
  })

  it("ignores the outer source toggle during save and keeps the selection for retry", async () => {
    const delay = deferred<void>()
    vi.mocked(drafts.edit).mockImplementationOnce(async () => { await delay.promise; throw new Error() })
    await render({ cited: [{ kind: "agent", label: "Sales", ref: "a" }] })
    const toggle = byId("g1e-live-fix-sources")!
    await act(async () => toggle.click())
    await click("g1e-live-source-option")
    const form = byId("g1e-live-sources-form")!
    await act(async () => { byId("g1e-live-save-sources")!.click(); toggle.click() })
    expect(form.isConnected).toBe(true)
    await act(async () => toggle.click())
    expect(form.isConnected).toBe(true)
    await act(async () => delay.resolve())
    expect(form.querySelector('[role="alert"]')).not.toBeNull()
    expect((byId("g1e-live-source-option") as HTMLInputElement).checked).toBe(true)
    await click("g1e-live-save-sources")
    expect(stored.questions[0].expected_sources[0].ref).toBe("a")
    expect(document.activeElement).toBe(toggle)
  })

  it("keeps a fact correction open and preserves source choices on a failed save", async () => {
    await render({ cited: [{ kind: "agent", label: "Sales", ref: "a" }] }, [])
    await wrong()
    await enter(byId("g1e-live-fact-input")!, "14")
    await click("g1e-live-fix-sources")
    await click("g1e-live-source-option")
    vi.mocked(drafts.edit).mockRejectedValueOnce(new Error("Unavailable"))
    await click("g1e-live-save-sources")
    expect(byId("g1e-live-sources-form")?.querySelector('[role="alert"]')).toBeTruthy()
    expect((byId("g1e-live-source-option") as HTMLInputElement).checked).toBe(true)
    expect((byId("g1e-live-fact-input") as HTMLInputElement).value).toBe("14")
    await click("g1e-live-save-sources")
    expect(stored.questions[0].expected_sources[0].ref).toBe("a")
  })

  it("explains a kept grade change before saving, and does not submit another verdict", async () => {
    await render({ cited: [{ kind: "agent", label: "Sales", ref: "a" }] }, [])
    await right()
    await click("g1e-live-fix-sources")
    expect((byId("g1e-live-save-sources") as HTMLButtonElement).disabled).toBe(true)
    await click("g1e-live-source-option")
    expect(host.textContent).toContain("clears its Right grade in the draft")
    await click("g1e-live-save-sources")
    expect(stored.questions[0]).toMatchObject({ graded_by: null, expected_answer: "$12" })
    expect(live.verdicts).toHaveLength(1)
  })

  it("blocks stale source replacements after a conflicting draft update", async () => {
    await render({ cited: [{ kind: "agent", label: "Sales", ref: "a" }] }, [])
    await click("g1e-live-fix-sources")
    await click("g1e-live-source-option")
    stored = { ...stored, revision: 2, questions: [{ ...stored.questions[0], expected_sources: [{ kind: "page", ref: "other" }] }] }
    vi.mocked(drafts.edit).mockRejectedValueOnce(Object.assign(new Error("Changed"), { status: 409 }))
    await click("g1e-live-save-sources")
    expect(host.textContent).toContain("Sources changed in the draft")
    expect((byId("g1e-live-save-sources") as HTMLButtonElement).disabled).toBe(true)
    await click("g1e-live-sources-cancel")
    await click("g1e-live-fix-sources")
    expect((byId("g1e-live-source-option") as HTMLInputElement).checked).toBe(true)
    expect(byId("g1e-live-sources-form")?.textContent).toContain("other")
  })

  it.each([{ keepGrade: true }, { draftId: "other" }, { question: "Different question?" }])(
    "restricts feedback to this answer for %o", async (props) => {
      await render(props)
      expect(byId("g1e-live-fix-facts")).toBeNull()
      expect(byId("g1e-live-fix-sources")).toBeNull()
      expect(host.textContent).toContain("Feedback only")
      await right()
      expect(drafts.edit).not.toHaveBeenCalled()
      expect(host.textContent).toContain("Feedback recorded: Right.")
      expect(host.textContent).not.toContain("Expected answer kept")
    },
  )

  it("attaches a held follow-up to the parent and does not claim to change the saved grade", async () => {
    await render({ keepGrade: true, questionId: "follow", attach: { questionId: "q1", turn: 2 } })
    expect(host.textContent).toContain("adds this follow-up")
    await right()
    expect(drafts.edit).toHaveBeenCalledWith("d", 1, [{ op: "add_turn", question_id: "q1", turn: 2, observation_ref: "obs" }])
    expect(host.textContent).toContain("Follow-up added to your draft")
    expect(host.textContent).not.toContain("Expected answer kept")
  })

  it("identifies a held turn awaiting a value without offering edits to its parent question", async () => {
    const first = stored.questions[0]
    first.turns = [
      { turn: 1, question: first.question, expected_answer: "$12", expected_facts: [], expected_sources: [] },
      { turn: 2, question: "Last year?", expected_answer: null, expected_facts: [], expected_sources: [], needs_facts: true },
    ]
    await render({ keepGrade: true, questionId: "follow", attach: { questionId: "q1", turn: 2 } })
    expect(host.textContent).toContain("Save leaves this conversation out")
    expect(byId("g1e-live-fix-facts")).toBeNull()
    await right()
    expect(drafts.edit).not.toHaveBeenCalled()
    expect(host.textContent).not.toContain("Follow-up added")
  })

  it("keeps a Wrong draft edit when trace storage is unreachable without claiming recorded feedback", async () => {
    live.verdict = vi.fn().mockRejectedValue(Object.assign(new Error("answer_has_no_trace: store_unreachable"), { status: 409 }))
    const setup = vi.fn()
    await render({ onOpenSetup: setup })
    await wrong()
    expect(host.textContent).not.toContain("Feedback recorded")
    expect(stored.questions[0].needs_facts).toBe(true)
    expect(host.textContent).toContain("What should the answer include?")
    await click("g1e-live-open-setup")
    expect(setup).toHaveBeenCalledOnce()
  })

  it("distinguishes a failed draft mark from a failed verdict and does not assume exclusion", async () => {
    vi.mocked(drafts.edit).mockRejectedValueOnce(new Error("Unavailable"))
    await render()
    await wrong()
    expect(host.textContent).toContain("Feedback recorded: Wrong.")
    expect(host.querySelector('[role="alert"]')?.textContent).toContain("draft")
    expect(byId("g1e-answer-needs-facts")).toBeNull()
    expect(byId("g1e-live-fact-input")).not.toBeNull()
    await enter(byId("g1e-live-fact-input")!, "14")
    await click("g1e-answer-keep-retry")
    expect(live.verdicts).toHaveLength(1)
    expect(stored.questions[0].needs_facts).toBe(true)
    expect((byId("g1e-live-fact-input") as HTMLInputElement).value).toBe("14")
    expect(byId("g1e-answer-keep-retry")).toBeNull()
  })

  it("keeps run review compact", async () => {
    await render({ gradeNext: false, compact: true, seedVerdict: "wrong" })
    expect(byId("g1e-live-grade-next")).toBeNull()
    expect(byId("g1e-live-wrong")?.getAttribute("aria-pressed")).toBe("true")
    expect(byId("g1e-live-fix-facts")).not.toBeNull()
    expect(byId("g1e-live-edit-expected")).toBeNull()
  })
})


// api 1.228: after a kept Right, the facts proposed from the answer itself are offered to confirm, edit or remove.
const PROPOSED = ["Net sales were $12.", "That is up 5% on last year."]
function ProposingHarness() {
  const [proposals, setProposals] = useState<Record<string, string[]>>({})
  const actions = useDraft({ client: drafts, draftId: "d", changed: 0, onNote: vi.fn(), onRun: vi.fn(),
    onProposals: (qid, facts) => setProposals((p) => ({ ...p, [qid]: facts })) })
  return <AnswerEditorProvider client={drafts} proposals={proposals}>
    <AnswerJudging observationRef="obs" client={live} draft={actions} questionId="q1" cited={[]} gradeNext />
  </AnswerEditorProvider>
}

describe("Facts proposed after a Right (api 1.228)", () => {
  const proposing = () => {
    const edit = drafts.edit
    drafts.edit = vi.fn<DraftClient["edit"]>(async (...args) => {
      const next = await edit(...args)
      return args[2][0].op === "accept_answer" ? { ...next, proposed_facts: { q1: PROPOSED } } : next
    })
  }
  const grade = async (verdict: "right" | "wrong") => {
    live.verdict = vi.fn<typeof live.verdict>().mockResolvedValue(result(verdict))
    await act(async () => root.render(<ProposingHarness />))
    await act(async () => byId(`g1e-live-${verdict}`)!.click())
  }

  it("offers the proposals after Right and confirms only the one chosen", async () => {
    proposing()
    await grade("right")
    expect(byId("g1e-live-facts-after-right")?.textContent).toContain("Use only these facts")
    const offered = Array.from(host.querySelectorAll('[data-testid="g1e-live-confirm-proposal"]'))
    expect(offered).toHaveLength(2)
    expect(stored.questions[0].expected_facts).toEqual([])
    await act(async () => (offered[1] as HTMLElement).click())
    const last = vi.mocked(drafts.edit).mock.calls.at(-1)![2][0]
    expect(last).toMatchObject({ op: "edit", question_id: "q1", expected_facts: [PROPOSED[1]] })
    expect(stored.questions[0].expected_facts).toEqual([PROPOSED[1]])
    expect(stored.questions[0].expected_answer).toBe("$12")
  })

  it("Cancel closes the proposals and writes nothing", async () => {
    proposing()
    await grade("right")
    const writes = vi.mocked(drafts.edit).mock.calls.length
    await act(async () => byId("g1e-live-facts-close")!.click())
    expect(byId("g1e-live-facts-after-right")).toBeNull()
    expect(vi.mocked(drafts.edit).mock.calls.length).toBe(writes)
    expect(stored.questions[0].expected_facts).toEqual([])
  })

  it("a Wrong never shows the after-Right offer", async () => {
    proposing()
    await grade("wrong")
    expect(byId("g1e-live-facts-after-right")).toBeNull()
  })
})
