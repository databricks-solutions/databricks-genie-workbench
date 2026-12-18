// @vitest-environment jsdom
/**
 * Task 6A.5: Contextual RunAssistant UI tests.
 * Covers:
 * - Zero requests when closed.
 * - Notice: "Uses saved results. Asking here won't rerun Genie One."
 * - Clicking a starter fills the composer ONLY — explicit Send submits.
 * - Immediate Send acknowledgment, verified citations, distinct saved results and guide labels,
 *   and typed destinations (answer, sources, ground_truth, suggestion) with zero mutation on click.
 * - Stop keeps "Stopping…" until cancel resolves, honoring confirmed vs "Couldn't confirm it stopped.".
 * - Escape closes and returns keyboard focus to opener; narrow Back button closes cleanly.
 * - Switching runId or benchmarkId aborts active stream and ignores late events (zero bleed!).
 * - Unavailable degrades cleanly without retries or blocking saved results.
 */
import { act, StrictMode } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { ReviewChatDestination, ReviewChatMessage, ReviewChatTurnRequest } from "@/types"
import type { ReviewChatStreamHandlers } from "@/lib/api"

const apiMock = vi.hoisted(() => ({
  streamGenieOneEvalReviewTurn: vi.fn(),
  cancelGenieOneEvalReviewTurn: vi.fn(),
  getGenieOneEvalReviewSession: vi.fn(),
}))

vi.mock("@/lib/api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/lib/api")>()),
  streamGenieOneEvalReviewTurn: apiMock.streamGenieOneEvalReviewTurn,
  cancelGenieOneEvalReviewTurn: apiMock.cancelGenieOneEvalReviewTurn,
  getGenieOneEvalReviewSession: apiMock.getGenieOneEvalReviewSession,
}))

import { RunAssistant } from "./RunAssistant"
import type { RunAssistantContext } from "./useRunAssistant"

const RUN_1 = "01234567-89ab-4def-8123-456789abcdef"
const RUN_2 = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
const PIN = { runId: RUN_1, publicationId: "pub-v1" }

let host: HTMLDivElement
let root: Root

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
  apiMock.streamGenieOneEvalReviewTurn.mockReset()
  apiMock.cancelGenieOneEvalReviewTurn.mockReset()
  apiMock.getGenieOneEvalReviewSession.mockReset()
})

afterEach(async () => {
  await act(async () => root.unmount())
  vi.unstubAllGlobals()
  vi.useRealTimers()
  host.remove()
})

const sessionId = "a".repeat(32)
const get = (name: string) => host.querySelector<HTMLButtonElement>(`[data-testid="g1e-assistant-${name}"]`)
const input = () => host.querySelector("textarea")!
const click = (name: string) => act(async () => get(name)!.click())
const type = (text: string) => act(async () => {
  Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(input(), text)
  input().dispatchEvent(new Event("input", { bubbles: true }))
})

async function panel(context: RunAssistantContext = PIN, saveReturn?: () => void) {
  const abort = vi.fn()
  const navigate = vi.fn()
  const render = (open: boolean, ctx = context) => act(async () => {
    root.render(<RunAssistant open={open} context={ctx} onClose={vi.fn()} onOpenDestination={navigate} saveReturn={saveReturn} />)
  })
  apiMock.streamGenieOneEvalReviewTurn.mockImplementation(() => abort)
  await render(true)
  const send = async () => {
    await type("Check this result")
    await click("send")
    const [body, h] = apiMock.streamGenieOneEvalReviewTurn.mock.lastCall as [ReviewChatTurnRequest, ReviewChatStreamHandlers]
    const reply: ReviewChatMessage = {
      role: "assistant", turn_id: body.turn_id, content: "Saved answer", verified: true,
      evidence_citations: [{ handle: "ev:review:q1", label: "Recorded answer" }],
      guide_citations: [], ui_elements: [{ kind: "answer", question_id: "q1", label: "Compare answer" }],
    }
    const saved = {
      session_id: sessionId, run_id: body.run_id, publication_id: context.publicationId,
      asker: body.asker, active_turn_id: null,
      messages: [{ ...reply, role: "user", content: body.message, evidence_citations: [], guide_citations: [], ui_elements: [] }, reply],
    }
    const finish = () => act(async () => {
      h.onSession?.(sessionId)
      h.onMessage(reply)
      h.onDone?.({ turn_id: body.turn_id, status: "completed" })
    })
    return { body, h, reply, saved, finish }
  }
  return { abort, render, send, navigate }
}

describe("Negotiated Advisor replies", () => {
  async function projected() {
    const save = vi.fn()
    const { send, render, navigate } = await panel(PIN, save)
    const { reply, saved, finish } = await send()
    reply.content = "This run: Partial review. Counts are unavailable.\n\nWhat to check: Compare answers."
    reply.evidence_citations = ["b", "a", "unused"].map(handle => ({ handle, label: "Flight count" }))
    reply.guide_citations.push({ section_id: "guide", citation_label: "Guide", bundle_revision: "r1" })
    const target = reply.ui_elements[0]
    reply.ui_elements.unshift({ kind: "sources", question_id: "q1", label: "Open sources" })
    reply.blocks = {
      lead: "Partial review.",
      this_run: [
        { text: "Counts are unavailable.", handles: ["a", "b"] },
        { text: "Review is needed.", handles: ["b"] },
      ],
      next: { text: "Compare answers.", binding: { handle: "b", destination: { ...target } } },
      suggested_wording: "Which **year**?", clarifying_question: "Which count?",
    }
    return { save, target, render, navigate, reply, saved, finish }
  }

  it("numbers by first use, keeps limitations visible and copies the original or the unapplied quote", async () => {
    const copy = vi.fn().mockResolvedValue(undefined)
    vi.stubGlobal("navigator", { clipboard: { writeText: copy } })
    const { reply, finish } = await projected()
    await finish()
    expect(get("verified-badge")?.textContent).toBe("From saved results · 2 sources")
    expect(get("msg-assistant")?.textContent).toContain("Partial review.")
    expect(get("msg-assistant")?.textContent).toContain("Counts are unavailable.")
    expect(get("msg-assistant")?.textContent).toContain("Which count?")
    expect(host.querySelector("blockquote")?.textContent).toBe("Which **year**?")
    expect(host.textContent).toContain("Not applied")
    expect(host.querySelectorAll('button[aria-label="Source 1: Flight count"]')).toHaveLength(0)
    expect(host.querySelectorAll('button[aria-label="Source 2: Flight count"]')).toHaveLength(2)
    expect(get("dest-answer")?.textContent).toBe("Compare answer")
    expect(get("dest-sources")?.textContent).toBe("Open sources")
    expect(get("destinations")?.querySelectorAll(".bg-elevated")).toHaveLength(1)
    expect(get("dest-answer")?.classList.contains("bg-elevated")).toBe(true)
    await click("verified-badge")
    expect(get("evidence-cites")?.children).toHaveLength(2)
    expect(get("guide-cites")?.textContent).toContain("r1")
    await click("copy-wording")
    await act(async () => host.querySelector<HTMLButtonElement>('[data-testid="chat-copy"]')!.click())
    expect(copy.mock.calls).toEqual([["Which **year**?"], [reply.content]])
    expect(apiMock.getGenieOneEvalReviewSession).not.toHaveBeenCalled()
  })

  it("shows the original and leaves the quote selectable when the clipboard refuses it", async () => {
    vi.stubGlobal("navigator", { clipboard: { writeText: vi.fn().mockRejectedValue(new Error("unavailable")) } })
    const { reply, finish } = await projected()
    await finish()
    const read = [...get("msg-assistant")!.querySelectorAll("button")].find(button => button.textContent === "Read original")!
    await act(async () => read.click())
    expect(get("msg-assistant")?.textContent).toContain(reply.content)
    await click("copy-wording")
    expect(window.getSelection()?.toString()).toBe(reply.blocks!.suggested_wording)
    expect(get("copy-wording")?.textContent).not.toContain("Copied")
    expect(apiMock.getGenieOneEvalReviewSession).not.toHaveBeenCalled()
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledOnce()
  })

  it("keeps a next-only binding actionable without activating the line's unbound handle", async () => {
    const { reply, finish, saved, navigate, target } = await projected()
    reply.blocks!.this_run = [{ text: "Review is partial.", handles: ["a"] }]
    await finish()
    const source = host.querySelector<HTMLButtonElement>('button[aria-label="Source 2: Flight count"]')!
    expect(source).toBeTruthy()
    expect(host.querySelector('button[aria-label^="Source 1:"]')).toBeNull()
    apiMock.getGenieOneEvalReviewSession.mockResolvedValueOnce(saved)
    await act(async () => source.click())
    expect(navigate).toHaveBeenCalledExactlyOnceWith(target, expect.objectContaining({ publicationId: PIN.publicationId }))
  })

  it("shows a verified reply's note apart from the facts, as the Advisor's words", async () => {
    const { reply, finish } = await projected()
    reply.note = "Both flagged questions need a closer look before anything changes."
    await finish()
    const note = get("note")!
    expect(note.textContent).toBe("In the Advisor's words: Both flagged questions need a closer look before anything changes.")
    expect(host.textContent).toContain("Partial review.")
  })

  it("never shows a note on an unverified reply", async () => {
    const { reply, finish } = await projected()
    Object.assign(reply, { verified: false, blocks: undefined, note: "Not checked." })
    await finish()
    expect(get("note")).toBeNull()
  })

  it("does not manufacture a source badge for a clarification with no visible evidence", async () => {
    const { reply, finish } = await projected()
    reply.blocks = { lead: "Please clarify.", this_run: [], next: { text: "Choose a result." }, clarifying_question: "Which result?" }
    reply.ui_elements = []
    await finish()
    expect(host.textContent).toContain("Which result?")
    expect(get("verified-badge")).toBeNull()
    expect(get("destinations")).toBeNull()
  })

  it("restores the second bound chip rather than a separate button after GET reorders citations and controls", async () => {
    const { save, target, navigate, saved, reply, finish } = await projected()
    await finish()
    await type("Keep me")
    input().setSelectionRange(1, 4)
    const chips = () => host.querySelectorAll<HTMLButtonElement>('button[aria-label="Source 2: Flight count"]')
    expect(chips()).toHaveLength(2)
    const reordered = { ...reply, evidence_citations: [...reply.evidence_citations].reverse(), ui_elements: [...reply.ui_elements].reverse() }
    apiMock.getGenieOneEvalReviewSession.mockResolvedValue({ ...saved, messages: [saved.messages[0], reordered] })
    await act(async () => chips()[1].click())
    expect(navigate).toHaveBeenCalledExactlyOnceWith(target, { publicationId: PIN.publicationId, asker: "base", retestRunId: null })
    const ticket = save.mock.calls[0][0]
    expect(JSON.stringify(ticket)).not.toContain("Counts are unavailable")
    await act(async () => root.render(
      <RunAssistant key="back" open context={PIN} initialReturn={ticket} onClose={vi.fn()} onOpenDestination={navigate} />,
    ))
    expect(document.activeElement).toBe(chips()[1])
    expect([input().value, input().selectionStart, input().selectionEnd]).toEqual(["Keep me", 1, 4])
    expect(apiMock.getGenieOneEvalReviewSession).toHaveBeenCalledTimes(2)
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledOnce()
  })

  it.each(["missing", "legacy", "swapped", "label", "destination", "coordinates", "typed button"])(
    "does not navigate or lose a still-authorized concern on a %s binding", async change => {
      const { reply, saved, finish, navigate } = await projected()
      await finish()
      const fresh = structuredClone(reply)
      const step = fresh.blocks!.next
      if (change === "missing") delete step.binding
      if (change === "legacy") delete fresh.blocks
      if (change === "swapped" || change === "typed button") step.binding!.handle = "a"
      if (change === "label") fresh.evidence_citations[0].label = "Changed"
      if (change === "destination" || change === "coordinates") {
        const dest = { ...fresh.ui_elements[1], ...(change === "destination" ? { label: "New" } : { repeat_num: 2 }) }
        step.binding!.destination = dest
        fresh.ui_elements[1] = dest
      }
      apiMock.getGenieOneEvalReviewSession.mockResolvedValueOnce({ ...saved, messages: [saved.messages[0], fresh] })
      const button = change === "typed button" ? get("dest-answer") : host.querySelector<HTMLButtonElement>('button[aria-label^="Source 2:"]')
      expect(button).toBeTruthy()
      button!.focus()
      await act(async () => button!.click())
      expect(navigate).not.toHaveBeenCalled()
      expect(get("status-notice")?.textContent).toContain("no longer available")
      expect(get("msg-assistant")?.textContent).toContain("Counts are unavailable.")
      if (change === "missing" || change === "legacy") expect(document.activeElement).toBe(input())
      expect(apiMock.getGenieOneEvalReviewSession).toHaveBeenCalledOnce()
      expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledOnce()
    },
  )

  it.each(["user", "session", "reply"])("withholds the entire GET for a malformed %s", async where => {
    const { send, render } = await panel()
    const { saved, finish } = await send()
    await finish()
    await render(false)
    const [user, reply] = saved.messages
    const bad = where === "session" ? { ...saved, extra: true } : { ...saved, messages: where === "user"
      ? [{ ...user, blocks: {} }, reply] : [user, { ...reply, blocks: { extra: true } }] }
    apiMock.getGenieOneEvalReviewSession.mockResolvedValueOnce(bad)
    await render(true)
    expect(get("msg-assistant")).toBeNull()
    expect(get("msg-user")).toBeNull()
    expect(get("restore")).toBeNull()
    expect(get("error")).not.toBeNull()
  })
})

describe("Advisor turn lifecycle", () => {
  it("restores a completed review once without resending the question", async () => {
    const { send, render } = await panel()
    expect(apiMock.getGenieOneEvalReviewSession).not.toHaveBeenCalled()
    const { finish, saved } = await send()
    await finish()
    await type("But 8 is there…")
    await render(false)
    apiMock.getGenieOneEvalReviewSession.mockResolvedValueOnce(saved)
    await render(true)
    expect(apiMock.getGenieOneEvalReviewSession).toHaveBeenCalledOnce()
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledOnce()
    expect(get("msg-assistant")?.textContent).toContain("Saved answer")
    expect(input().value).toBe("But 8 is there…")
  })

  it("restores the draft across a benchmark detour without caching replies or trusting a changed publication", async () => {
    const save = vi.fn()
    const { send, navigate } = await panel(PIN, save)
    const { finish, saved } = await send()
    await finish()
    await type("My unsent question")
    input().setSelectionRange(3, 6, "backward")
    host.querySelector<HTMLElement>('[aria-label="Saved run and review"]')!.scrollTop = 67
    apiMock.getGenieOneEvalReviewSession.mockResolvedValue(saved)
    await click("dest-answer")
    expect(navigate).toHaveBeenCalledTimes(1)
    expect(save).toHaveBeenCalledOnce()
    const returning = save.mock.calls[0][0]
    expect(JSON.stringify(returning)).not.toContain("Saved answer")
    const back = (context: RunAssistantContext) => act(async () => root.render(
      <StrictMode>
        <RunAssistant key={context.publicationId} context={context} open initialReturn={returning} onClose={vi.fn()} onOpenDestination={navigate} />
      </StrictMode>,
    ))
    await back(PIN)
    expect(input().value).toBe("My unsent question")
    expect(apiMock.getGenieOneEvalReviewSession).toHaveBeenCalledTimes(2)
    expect(get("verified-badge")).not.toBeNull()
    expect(get("restore")).toBeNull()
    expect(document.activeElement).toBe(get("dest-answer"))
    expect([input().selectionStart, input().selectionEnd, input().selectionDirection]).toEqual([3, 6, "backward"])
    expect(host.querySelector<HTMLElement>('[aria-label="Saved run and review"]')!.scrollTop).toBe(67)
    await back({ ...PIN, publicationId: "other" })
    expect(input().value).toBe("")
    expect(get("restore")).toBeNull()
    expect(apiMock.getGenieOneEvalReviewSession).toHaveBeenCalledTimes(2)
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledOnce()
  })

  it("shows the access check at the top and respects newer typing while reauthorizing", async () => {
    const { send, render } = await panel({ ...PIN, focusQuestionId: "q1", focusQuestionLabel: "Flight count" })
    const { finish, saved } = await send()
    await finish()
    await type("Unfinished")
    input().setSelectionRange(2, 4)
    const log = host.querySelector<HTMLElement>('[aria-label="Saved run and review"]')!
    log.scrollTop = 400
    let resolve!: (value: unknown) => void
    apiMock.getGenieOneEvalReviewSession.mockImplementation(() => new Promise(r => { resolve = r }))
    await click("dest-answer")
    expect(log.scrollTop).toBe(0)
    expect(host.textContent).not.toContain("Flight count")
    await render(true, PIN)
    await type("A different draft")
    input().setSelectionRange(8, 11)
    await act(async () => resolve(saved))
    expect(document.activeElement).toBe(input())
    expect([input().selectionStart, input().selectionEnd]).toEqual([8, 11])
    expect(log.scrollTop).toBe(400)
    await click("reset")
    expect(log.scrollTop).toBe(0)
    expect(input().value).toBe("A different draft")
  })

  it("returns focus to the exact action on reopen after Escape", async () => {
    const { send, render } = await panel()
    const { finish, saved } = await send()
    await finish()
    get("dest-answer")!.focus()
    await act(async () => get("dest-answer")!.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })))
    await render(false)
    apiMock.getGenieOneEvalReviewSession.mockResolvedValueOnce(saved)
    await render(true)
    expect(document.activeElement).toBe(get("dest-answer"))
    expect(apiMock.getGenieOneEvalReviewSession).toHaveBeenCalledOnce()
  })

  it("keeps the action at the same offset when its reply wraps differently on Back", async () => {
    const save = vi.fn()
    const { send, navigate } = await panel(PIN, save)
    const { finish, saved } = await send()
    await finish()
    let wrapped = false
    const rect = HTMLElement.prototype.getBoundingClientRect
    const measure = vi.spyOn(HTMLElement.prototype, "getBoundingClientRect").mockImplementation(function (this: HTMLElement) {
      const log = this.closest<HTMLElement>('[aria-label="Saved run and review"]')
      if (!log) return rect.call(this)
      Object.defineProperty(log, "clientHeight", { value: 300, configurable: true })
      const start = this.hasAttribute("data-review-control") ? wrapped ? 360 : 300 : 140
      const top = this === log ? 20 : start - log.scrollTop
      return { top, bottom: top + 300, height: 300 } as DOMRect
    })
    try {
      host.querySelector<HTMLElement>('[aria-label="Saved run and review"]')!.scrollTop = 160
      const offset = get("dest-answer")!.getBoundingClientRect().top
      apiMock.getGenieOneEvalReviewSession.mockResolvedValue(saved)
      await click("dest-answer")
      wrapped = true
      await act(async () => root.render(
        <RunAssistant key="back" open context={PIN} initialReturn={save.mock.calls[0][0]} onClose={vi.fn()} onOpenDestination={navigate} />,
      ))
      expect(get("dest-answer")!.getBoundingClientRect().top).toBe(offset)
      expect(document.activeElement).toBe(get("dest-answer"))
    } finally {
      measure.mockRestore()
    }
  })

  it.each([new TypeError("offline"), { status: 503 }])("allows only an explicit recovery after transient read failure %j", async error => {
    const { send, render } = await panel()
    const { finish, saved } = await send()
    await finish()
    await type("Next")
    await render(false)
    apiMock.getGenieOneEvalReviewSession.mockRejectedValueOnce(error).mockResolvedValueOnce(saved)
    await render(true)
    expect(get("error")?.textContent).toContain("connection")
    expect(get("msg-assistant")).toBeNull()
    expect(get("reset")).toBeNull()
    expect(get("restore")?.textContent).toBe("Restore review")
    await render(false)
    await render(true)
    expect(apiMock.getGenieOneEvalReviewSession).toHaveBeenCalledOnce()
    await click("restore")
    expect(get("msg-assistant")?.textContent).toContain("Saved answer")
    expect(input().value).toBe("Next")
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledOnce()
  })

  it.each([403, 404, 409])("forgets the return ticket after denial %s and does not auto-retry", async status => {
    const { send, render } = await panel()
    await (await send()).finish()
    await type("Next")
    await render(false)
    apiMock.getGenieOneEvalReviewSession.mockRejectedValueOnce({ status })
    await render(true)
    await render(false)
    await render(true)
    expect(apiMock.getGenieOneEvalReviewSession).toHaveBeenCalledOnce()
    expect(get("error")?.textContent).toContain("Return to results")
    expect(get("restore")).toBeNull()
    expect(get("reset")).toBeNull()
    expect(get("send")!.disabled).toBe(true)
    expect(input().value).toBe("Next")
  })

  it("discards a late automatic GET after closing and needs new authority on the next open", async () => {
    const { send, render } = await panel()
    const { finish, saved } = await send()
    await finish()
    await render(false)
    let resolve!: (value: unknown) => void
    apiMock.getGenieOneEvalReviewSession.mockImplementationOnce(() => new Promise(r => { resolve = r }))
      .mockResolvedValueOnce({ ...saved, messages: [] })
    await render(true)
    expect(get("msg-assistant")).toBeNull()
    expect(get("verified-badge")).toBeNull()
    await render(false)
    await act(async () => resolve(saved))
    await render(true)
    expect(get("msg-assistant")).toBeNull()
    expect(get("restore")).toBeNull()
    expect(get("error")).not.toBeNull()
    expect(apiMock.getGenieOneEvalReviewSession).toHaveBeenCalledTimes(2)
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledOnce()
  })

  it("protects a draft from starters and requires explicit consent to retarget it", async () => {
    const { render } = await panel()
    await type("Keep this")
    await click("starter")
    expect(input().value).toBe("Keep this")
    await render(true, { ...PIN, focusQuestionId: "bound", focusQuestionLabel: "First year", focusRepeat: 2 })
    expect(get("send")!.disabled).toBe(true)
    expect(get("context")?.textContent).toContain("First year · Attempt 2")
    await click("use-focus")
    expect(apiMock.streamGenieOneEvalReviewTurn).not.toHaveBeenCalled()
    await click("send")
    expect(apiMock.streamGenieOneEvalReviewTurn.mock.calls[0][0]).toMatchObject({
      focus_question_id: "bound", focus_repeat_num: 2, message: "Keep this",
    })
  })

  it("allows a fresh Send again only on a confirmed refusal; protects newer text and changed focus", async () => {
    const { send, render } = await panel()
    const { h, body } = await send()
    await type("A different question")
    await act(async () => h.onDrop({ status: 429, message: "PRIVATE" }))
    expect(get("retry")?.textContent).toBe("Send again")
    await click("retry")
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledTimes(2)
    const [retry, next] = apiMock.streamGenieOneEvalReviewTurn.mock.lastCall!
    expect(retry).toEqual({ ...body, turn_id: expect.any(String) })
    expect(retry.turn_id).not.toBe(body.turn_id)
    expect(input().value).toBe("A different question")
    await act(async () => next.onDrop({ status: 429 }))
    await render(true, { ...PIN, focusQuestionId: "q2" })
    expect(get("retry")).toBeNull()
  })

  it("advances only on real progress, coalesces repeats and doesn't expose unchecked activity", async () => {
    const { send } = await panel()
    const { h } = await send()
    await act(async () => h.onSession?.(sessionId))
    for (const label of ["Reviewing evidence...", "Verifying explanation..."]) {
      await act(async () => h.onActivity?.(label))
      expect(get("activity")?.textContent).toBe(label)
      await act(async () => {
        h.onActivity?.(label)
        h.onActivity?.("Checking saved results...")
        h.onActivity?.("PRIVATE")
      })
      expect(get("activity")?.textContent).toBe(label)
    }
  })

  it("keeps unbound sources inert, counts distinct saved handles only and copies verbatim", async () => {
    const copy = vi.fn().mockResolvedValue(undefined)
    vi.stubGlobal("navigator", { clipboard: { writeText: copy } })
    const { send, navigate } = await panel()
    const { reply, finish } = await send()
    reply.content = "What to check: **plain text**\n\nNo paraphrase."
    reply.evidence_citations.push({ handle: "other", label: "Recorded answer" })
    reply.guide_citations.push({ citation_label: "Guide: Tests", bundle_revision: "rev1", section_id: "test" })
    await finish()
    expect(get("verified-badge")?.textContent).toBe("From saved results · 2 sources")
    expect(get("verified-badge")?.tagName).toBe("SUMMARY")
    await click("verified-badge")
    expect(get("evidence-cites")?.querySelector("button,a")).toBeNull()
    await click("evidence-cites")
    expect(get("guide-cites")?.textContent).toContain("rev1")
    await act(async () => host.querySelector<HTMLButtonElement>('[data-testid="chat-copy"]')!.click())
    expect(copy).toHaveBeenCalledExactlyOnceWith(reply.content)
    expect(apiMock.getGenieOneEvalReviewSession).not.toHaveBeenCalled()
    expect(navigate).not.toHaveBeenCalled()
  })

  it("does not invent a View evidence action or second statement for a destination-free fallback", async () => {
    const { send } = await panel()
    const { reply, finish } = await send()
    reply.content = "I can show the recorded finding, but couldn't verify that explanation."
    reply.verified = false
    reply.ui_elements = []
    await finish()
    expect(get("msg-assistant")?.textContent).toBe(reply.content)
    expect(get("msg-assistant")?.querySelector("button, a, summary")).toBeNull()
  })

  it("resizes by keyboard and changes between dock and sheet without replacing the input", async () => {
    vi.stubGlobal("innerWidth", 1350)
    await panel()
    await type("Stay")
    const field = input()
    const separator = host.querySelector<HTMLElement>('[role="separator"]')!
    expect(host.querySelector('[role="complementary"]')).not.toBeNull()
    expect(separator.getAttribute("aria-valuemin")).toBe("22")
    await act(async () => separator.dispatchEvent(new KeyboardEvent("keydown", { key: "End", bubbles: true })))
    expect(separator.getAttribute("aria-valuenow")).toBe("36")
    await click("reset-width")
    vi.stubGlobal("innerWidth", 680)
    await act(async () => window.dispatchEvent(new Event("resize")))
    expect(host.querySelector('[role="dialog"]')).not.toBeNull()
    expect(input()).toBe(field)
    expect(field.value).toBe("Stay")
    expect(apiMock.streamGenieOneEvalReviewTurn).not.toHaveBeenCalled()
  })
  it.each([
    { publicationId: null },
    { publicationId: "" },
    { publicationId: "x".repeat(129) },
    { asker: "persona:other" },
    { focusQuestionId: "q1", focusRepeat: 0 },
    { focusTurn: 2 },
    { focusQuestionId: "q1", focusRecommendationId: "a".repeat(64), retestRunId: RUN_2 },
    { focusQuestionId: "q1", focusRepeat: 1, focusRecommendationId: "a".repeat(64) },
    { focusQuestionId: "q1", asker: "persona:other", focusRecommendationId: "a".repeat(64) },
    { retestRunId: RUN_2 },
  ])("does not offer a live composer for an unbound selection %j", async (patch) => {
    await panel({ ...PIN, ...patch })
    expect(get("send")).toBeNull()
    expect(get("starter")).toBeNull()
    expect(apiMock.streamGenieOneEvalReviewTurn).not.toHaveBeenCalled()
  })

  it("sends one precise proposal and retest, even if two submit events arrive together", async () => {
    const focusRecommendationId = "e".repeat(64)
    await panel({ ...PIN, focusRecommendationId, retestRunId: RUN_2 })
    await type("What changed?")
    await act(async () => {
      const form = host.querySelector("form")!
      for (let i = 0; i < 2; i++) form.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }))
    })
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledExactlyOnceWith({
      run_id: RUN_1, publication_id: PIN.publicationId, message: "What changed?", session_id: null,
      turn_id: expect.stringMatching(/^[\w-]{1,64}$/), asker: "base",
      benchmark_id: null, benchmark_version: null, focus_retest_run_id: RUN_2,
      focus_recommendation_id: focusRecommendationId, focus_question_id: null,
      focus_repeat_num: null, focus_turn_num: null,
    }, expect.any(Object))
  })

  it("preserves the proposal and retest through the real stream and reauthorized navigation", async () => {
    const fix = "e".repeat(64)
    const context = { ...PIN, focusRecommendationId: fix, retestRunId: RUN_2 }
    const { navigate, render } = await panel(context)
    const api = await vi.importActual<typeof import("@/lib/api")>("@/lib/api")
    apiMock.streamGenieOneEvalReviewTurn.mockImplementation(api.streamGenieOneEvalReviewTurn)
    apiMock.getGenieOneEvalReviewSession.mockImplementation(api.getGenieOneEvalReviewSession)
    const destination = {
      kind: "suggestion", label: "Open suggested fix", question_id: null, recommendation_id: fix, repeat_num: null, turn_num: null,
    }
    const fetch = vi.fn().mockImplementationOnce((_path: string, init: RequestInit) => {
      const body = JSON.parse(String(init.body))
      const user = {
        role: "user", turn_id: body.turn_id, content: body.message, verified: true,
        evidence_citations: [], guide_citations: [], ui_elements: [],
      }
      const answer = {
        ...user, role: "assistant", content: "This run: see the selected proposal.",
        evidence_citations: [{ handle: `ev:fix:${fix}`, label: "Saved proposal" }], ui_elements: [destination],
      }
      fetch.mockResolvedValueOnce(Response.json({
        session_id: sessionId, run_id: RUN_1, publication_id: PIN.publicationId, asker: "base",
        active_turn_id: null, messages: [user, answer],
      }))
      const wire = [
        ["session", { session_id: sessionId }],
        ["activity", { label: "Checking saved results..." }],
        ["message", answer],
        ["done", { turn_id: body.turn_id, status: "completed", needs_continuation: false }],
      ].map(([event, data]) => `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`).join("")
      return Promise.resolve(new Response(wire, { headers: { "Content-Type": "text/event-stream" } }))
    })
    vi.stubGlobal("fetch", fetch)
    expect(get("context")?.textContent).toContain("retest")
    expect(get("context")?.textContent).not.toMatch(/eeeeeeee|aaaaaaaa/)
    await type("What was checked?")
    await click("send")
    expect(JSON.parse(fetch.mock.calls[0][1].body)).toMatchObject({
      focus_question_id: null, focus_recommendation_id: fix, focus_retest_run_id: RUN_2,
    })
    expect(get("verified-badge")).not.toBeNull()
    // A later selection in this thread must not relabel the original reply's link.
    await render(true, { ...context, retestRunId: RUN_2.replace("aaaa", "bbbb") })
    await click("dest-suggestion")
    expect(fetch.mock.calls.map(args => [args[1].method, args[0]])).toEqual([
      ["POST", "/api/genie-one-eval/chat/review/turn"],
      ["GET", `/api/genie-one-eval/chat/review/sessions/${sessionId}`],
    ])
    expect(navigate).toHaveBeenCalledExactlyOnceWith(destination, expect.objectContaining({
      publicationId: PIN.publicationId, retestRunId: RUN_2,
    }))
  })

  it("doesn't submit with Enter or IME; keeps a usable keyboard loop in the compact panel", async () => {
    vi.stubGlobal("innerWidth", 683)
    vi.stubGlobal("innerHeight", 340)
    const { render } = await panel()
    await type("draft")
    expect(document.activeElement).toBe(input())
    await act(async () => {
      for (const isComposing of [true, false]) input().dispatchEvent(new KeyboardEvent("keydown", {
        key: "Enter", bubbles: true, cancelable: true, isComposing,
      }))
    })
    expect(apiMock.streamGenieOneEvalReviewTurn).not.toHaveBeenCalled()
    const aside = host.querySelector("aside")!
    expect(aside.className).toContain("inset-0")
    expect(aside.getAttribute("aria-modal")).toBe("true")
    expect(get("back")!.getAttribute("aria-label")).toBe("Back to results")
    const tab = (shiftKey: boolean) => document.activeElement!.dispatchEvent(
      new KeyboardEvent("keydown", { key: "Tab", shiftKey, bubbles: true, cancelable: true }),
    )
    get("send")!.focus()
    tab(false)
    expect(document.activeElement).toBe(get("back"))
    tab(true)
    expect(document.activeElement).toBe(get("send"))
    expect(host.querySelector("textarea")!.maxLength).toBe(4000)
    expect(host.querySelector("[aria-live]")?.contains(get("starter"))).toBe(false)
    await render(false)
    expect(document.querySelector("[inert]")).toBeNull()
  })

  it("waits for the first session after Stop and cancels exactly that turn, ignoring late output", async () => {
    const { send, abort } = await panel()
    const { h, body, reply } = await send()
    await click("stop")
    expect(get("activity")?.textContent).toBe("Stopping…")
    expect(abort).not.toHaveBeenCalled()
    expect(apiMock.cancelGenieOneEvalReviewTurn).not.toHaveBeenCalled()
    apiMock.cancelGenieOneEvalReviewTurn.mockResolvedValue({
      session_id: sessionId, turn_id: body.turn_id, status: "cancelled", confirmed: true, message: "PRIVATE",
    })
    await act(async () => {
      h.onSession?.(sessionId)
      h.onMessage(reply)
      h.onDone?.({ turn_id: body.turn_id, status: "completed" })
    })
    expect(apiMock.cancelGenieOneEvalReviewTurn).toHaveBeenCalledExactlyOnceWith(sessionId, body.turn_id)
    expect(get("status-notice")?.textContent).toBe("Stopped.")
    expect(input().value).toBe(body.message)
    expect(host.textContent).not.toMatch(/PRIVATE|Saved answer/)
  })

  it.each([
    { turn_id: "wrong", status: "cancelled", confirmed: true },
    { session_id: "b".repeat(32), status: "cancelled", confirmed: true },
    { status: "cancelled", confirmed: "true" },
    { status: "already_finished", confirmed: true },
  ])("does not claim a stop for %j", async (patch) => {
    const { send } = await panel()
    const { h, body } = await send()
    await act(async () => h.onSession?.(sessionId))
    apiMock.cancelGenieOneEvalReviewTurn.mockResolvedValue({
      session_id: sessionId, turn_id: body.turn_id, message: "PRIVATE", ...patch,
    })
    await click("stop")
    expect(host.textContent).not.toMatch(/PRIVATE|Stopped\./)
    expect(get("restore")).not.toBeNull()
    expect(get("send")?.disabled).not.toBe(false)
  })

  it("never replays a dropped POST or replaces a newer draft; restores only via GET", async () => {
    const { send } = await panel()
    const { h, saved, body } = await send()
    await type("My next question")
    await act(async () => {
      h.onSession?.(sessionId)
      h.onDrop()
    })
    expect(input().value).toBe("My next question")
    expect(get("send")?.disabled).not.toBe(false)
    expect(apiMock.getGenieOneEvalReviewSession).not.toHaveBeenCalled()
    apiMock.getGenieOneEvalReviewSession.mockResolvedValueOnce({ ...saved, active_turn_id: body.turn_id, messages: [] })
      .mockResolvedValueOnce(saved)
    await click("restore")
    expect(host.textContent).not.toContain("Saved answer")
    expect(get("send")?.disabled).not.toBe(false)
    await click("restore")
    expect(host.textContent).toContain("Saved answer")
    expect(input().value).toBe("My next question")
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledTimes(1)
    await click("send")
    const next = apiMock.streamGenieOneEvalReviewTurn.mock.lastCall![0]
    expect(next.turn_id).not.toBe(body.turn_id)
    expect(next.session_id).toBe(sessionId)
  })

  it("reuses the reauthorized Workbench session across focus changes, then GETs the whole ordered thread once", async () => {
    const { render, send } = await panel({ ...PIN, focusQuestionId: "q1", focusQuestionLabel: "Flight count" })
    const first = await send()
    await first.finish()
    await render(true, PIN)
    const second = await send()
    expect(second.body).toMatchObject({ session_id: sessionId, focus_question_id: null })
    expect(second.body.turn_id).not.toBe(first.body.turn_id)
    await second.finish()
    await render(false, PIN)
    const messages = [...first.saved.messages, ...second.saved.messages]
    apiMock.getGenieOneEvalReviewSession.mockResolvedValue({ ...second.saved, messages })
    await render(true, PIN)
    expect(apiMock.getGenieOneEvalReviewSession).toHaveBeenCalledExactlyOnceWith(sessionId)
    expect(host.querySelectorAll("[data-testid=g1e-assistant-msg-assistant]")).toHaveLength(2)
    expect(get("turn-focus")?.textContent).toContain("Flight count")
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledTimes(2)
  })

  it.each(["partial", "reordered", "duplicated"])("withholds all messages on %s history", async fault => {
    const { render, send } = await panel()
    const first = await send()
    await first.finish()
    const second = await send()
    await second.finish()
    await render(false)
    const messages = fault === "partial" ? first.saved.messages
      : [...(fault === "reordered" ? second : first).saved.messages, ...first.saved.messages]
    apiMock.getGenieOneEvalReviewSession.mockResolvedValue({ ...first.saved, messages })
    await render(true)
    expect(get("msg-user")).toBeNull()
    expect(get("msg-assistant")).toBeNull()
    expect(get("error")).not.toBeNull()
  })

  it("offers an explicit fresh review at the server history limit, preserving the draft without posting", async () => {
    const { send } = await panel()
    for (let i = 0; i < 12; i++) {
      await (await send()).finish()
      if (i < 9) expect(get("turn-count")).toBeNull()
      else expect(get("turn-count")?.textContent).toContain(`${i + 1} of 12`)
    }
    await type("draft")
    expect(get("send")?.disabled).not.toBe(false)
    await click("reset")
    expect(input().value).toBe("draft")
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledTimes(12)
    await click("send")
    expect(apiMock.streamGenieOneEvalReviewTurn.mock.lastCall![0].session_id).toBeNull()
  })

  it("retains uncertainty across close before session; no retry or reset bypass", async () => {
    const { send, render, abort } = await panel()
    const { finish } = await send()
    await render(false)
    expect(abort).toHaveBeenCalledOnce()
    await finish()
    await render(true)
    expect(get("msg-assistant")).toBeNull()
    expect(input().value).toBe("Check this result")
    expect(get("send")?.disabled).not.toBe(false)
    expect(get("reset")).toBeNull()
    expect(get("restore")).toBeNull()
    expect(host.textContent).toMatch(/couldn't confirm/i)
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledTimes(1)
  })

  it.each([401, 403, 404, 409, 422, 429, 500, 503])("retains the draft and never relays or retries a %s", async status => {
    const { send } = await panel()
    const { h, body } = await send()
    await act(async () => h.onDrop({ status, message: "PRIVATE" }))
    expect(host.textContent).not.toContain("PRIVATE")
    expect(input().value).toBe(body.message)
    expect(get("send")?.disabled === false).toBe(status === 429)
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledOnce()
    expect(apiMock.getGenieOneEvalReviewSession).not.toHaveBeenCalled()
  })

  it("restores focus to the opener on compact Back and keeps the independent input", async () => {
    vi.stubGlobal("innerWidth", 683)
    const opener = document.createElement("button")
    host.before(opener)
    try {
      const render = (open: boolean) => root.render(
        <RunAssistant open={open} context={PIN} onClose={() => render(false)} onOpenDestination={vi.fn()} />,
      )
      opener.focus()
      await act(async () => render(true))
      await type("unsent")
      await click("back")
      expect(document.activeElement).toBe(opener)
      await act(async () => render(true))
      expect(input().value).toBe("unsent")
      expect(apiMock.streamGenieOneEvalReviewTurn).not.toHaveBeenCalled()
    } finally {
      opener.remove()
    }
  })

  it("bounds an early Stop when no session arrives, ignoring a late session", async () => {
    vi.useFakeTimers()
    const { send, abort } = await panel()
    const { h } = await send()
    await click("stop")
    await act(async () => vi.advanceTimersByTime(15_001))
    expect(abort).toHaveBeenCalledOnce()
    expect(get("status-notice")?.textContent).toBe("Couldn't confirm it stopped.")
    await act(async () => h.onSession?.(sessionId))
    expect(apiMock.cancelGenieOneEvalReviewTurn).not.toHaveBeenCalled()
    expect(input().value).toBe("Check this result")
  })

  it("ignores late cancellation acknowledgments after the review closes", async () => {
    const { send, render } = await panel()
    const { body, h } = await send()
    let resolve!: (value: unknown) => void
    apiMock.cancelGenieOneEvalReviewTurn.mockImplementation(() => new Promise(r => { resolve = r }))
    await act(async () => h.onSession?.(sessionId))
    await click("stop")
    await render(false)
    await act(async () => resolve({ confirmed: true, status: "cancelled", turn_id: body.turn_id, session_id: sessionId }))
    await render(true)
    expect(host.textContent).not.toContain("Stopped.")
    expect(get("restore")).not.toBeNull()
    expect(input().value).toBe("Check this result")
  })

  it("withholds a destination from the wrong attempt even when the stream is otherwise valid", async () => {
    const { send } = await panel({ ...PIN, focusQuestionId: "q1", focusRepeat: 2 })
    const { finish } = await send()
    await finish()
    expect(get("msg-assistant")).toBeNull()
    expect(get("dest-answer")).toBeNull()
    expect(get("restore")).not.toBeNull()
  })

  it("does not paint a provisional message; discards it when the terminal event crosses turns", async () => {
    const { send } = await panel()
    const { h, reply } = await send()
    await act(async () => {
      h.onSession?.(sessionId)
      h.onMessage(reply)
    })
    expect(get("msg-assistant")).toBeNull()
    await act(async () => h.onDone?.({ turn_id: "wrong", status: "completed" }))
    expect(get("msg-assistant")).toBeNull()
    expect(get("restore")).not.toBeNull()
  })

  it("checks history again on reopen, preserving the draft and the original turn label", async () => {
    const { send, render } = await panel({ ...PIN, focusQuestionId: "q1", focusQuestionLabel: "Flight count" })
    const { finish, saved } = await send()
    await finish()
    await type("second draft")
    await render(false)
    let resolve!: (value: unknown) => void
    apiMock.getGenieOneEvalReviewSession.mockImplementation(() => new Promise(r => { resolve = r }))
    await render(true, PIN)
    expect(get("msg-assistant")).toBeNull()
    expect(get("msg-user")).toBeNull()
    expect(host.textContent).not.toContain("Flight count")
    expect(input().value).toBe("second draft")
    expect(apiMock.getGenieOneEvalReviewSession).toHaveBeenCalledOnce()
    expect(get("turn-count")).toBeNull()
    await act(async () => resolve(saved))
    expect(get("msg-assistant")?.textContent).toContain("Saved answer")
    expect(get("turn-focus")?.textContent).toContain("Flight count")
    expect(get("context")?.textContent).toContain("Whole run")
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledOnce()
  })

  it("shows only the refreshed legacy finding when its evidence destination disappears", async () => {
    const { send, navigate } = await panel()
    const { finish, saved, reply } = await send()
    await finish()
    await type("draft")
    const fresh = {
      ...reply, content: "Counts are unavailable.", ui_elements: [],
      evidence_citations: [{ handle: "ev:review:q1", label: "Saved limitation" }],
    }
    apiMock.getGenieOneEvalReviewSession.mockResolvedValueOnce({ ...saved, messages: [saved.messages[0], fresh] })
    get("dest-answer")!.focus()
    await click("dest-answer")
    expect(navigate).not.toHaveBeenCalled()
    expect(get("msg-assistant")?.textContent).toContain(fresh.content)
    expect(get("evidence-cites")?.textContent).toContain("Saved limitation")
    expect(host.textContent).not.toMatch(/Saved answer|Recorded answer|Compare answer/)
    expect(get("destinations")).toBeNull()
    expect(get("status-notice")?.textContent).toBe("That evidence link is no longer available. The saved review has been refreshed.")
    expect(get("error")).toBeNull()
    expect(document.activeElement).toBe(input())
    expect(input().value).toBe("draft")
    expect(get("send")?.disabled).toBe(false)
    expect(apiMock.getGenieOneEvalReviewSession).toHaveBeenCalledExactlyOnceWith(sessionId)
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledOnce()
  })

  it.each(["run", "session", "publication", "asker", "turn", "missing", "verified", "user", "evidence", "destination", "active"])(
    "discards prior output on a %s mismatch during link reauthorization", async (fault) => {
      const { send, navigate } = await panel()
      const { finish, saved, reply } = await send()
      await finish()
      await type("draft")
      const changed = {
        run: { run_id: RUN_2 }, session: { session_id: "f".repeat(32) }, publication: { publication_id: "pub-v2" },
        asker: { asker: "persona:other" }, turn: { messages: [saved.messages[0], { ...reply, turn_id: "other" }] },
        missing: { messages: [] }, verified: { messages: [saved.messages[0], { ...reply, verified: "true" }] },
        user: { messages: [{ ...saved.messages[0], verified: "true" }, reply] },
        evidence: { messages: [saved.messages[0], { ...reply, evidence_citations: [] }] },
        destination: { messages: [saved.messages[0], { ...reply, ui_elements: [{ ...reply.ui_elements[0], kind: "unknown" }] }] },
        active: { active_turn_id: "other" },
      }[fault]
      apiMock.getGenieOneEvalReviewSession.mockResolvedValue({ ...saved, ...changed })
      await click("dest-answer")
      expect(navigate).not.toHaveBeenCalled()
      expect(host.textContent).not.toContain("Saved answer")
      expect(get("msg-assistant")).toBeNull()
      expect(get("destinations")).toBeNull()
      expect(input().value).toBe("draft")
      expect(get("error")).not.toBeNull()
      expect(get("send")?.disabled).not.toBe(false)
      expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledOnce()
    },
  )

  it.each([
    { publicationId: "pub-v2" }, { askingGroupName: "Other group" }, { benchmarkVersion: 2 },
    { asker: "persona:other", focusQuestionId: "q1" },
  ])(
    "ignores late GET and isolates the draft after scope change %j", async (change) => {
      const { send, render, navigate } = await panel()
      const { finish, saved } = await send()
      await finish()
      await type("draft")
      let resolve!: (value: unknown) => void
      apiMock.getGenieOneEvalReviewSession.mockImplementation(() => new Promise((r) => { resolve = r }))
      await click("dest-answer")
      await render(true, { ...PIN, ...change })
      expect(input().value).toBe("")
      expect(navigate).not.toHaveBeenCalled()
      await act(async () => resolve(saved))
      expect(navigate).not.toHaveBeenCalled()
      expect(get("msg-assistant")).toBeNull()
    },
  )

  it("does not navigate if the user moved focus while evidence access was checked", async () => {
    const { send, render, navigate } = await panel()
    const { finish, saved } = await send()
    await finish()
    let resolve!: (value: unknown) => void
    apiMock.getGenieOneEvalReviewSession.mockImplementation(() => new Promise(r => { resolve = r }))
    await click("dest-answer")
    await render(true, { ...PIN, focusQuestionId: "another" })
    await act(async () => resolve(saved))
    expect(navigate).not.toHaveBeenCalled()
    expect(get("context")?.textContent).toContain("Selected question")
    expect(get("context")?.textContent).not.toContain("another")
    expect(get("activity")).toBeNull()
  })
})

describe("Task 6A.5 RunAssistant", () => {
  it("makes zero requests while closed", async () => {
    await act(async () => {
      root.render(
        <RunAssistant
          open={false}
          context={{ ...PIN, hasFixes: false, hasReviewItems: true }}
          onClose={() => {}}
          onOpenDestination={() => {}}
        />,
      )
    })
    expect(host.querySelector("[data-testid='g1e-run-assistant']")).toBeNull()
    expect(apiMock.streamGenieOneEvalReviewTurn).not.toHaveBeenCalled()
    expect(apiMock.cancelGenieOneEvalReviewTurn).not.toHaveBeenCalled()
  })

  it("fills composer on starter click without sending, then streams verified message + typed destinations on Send", async () => {
    let capturedHandlers: ReviewChatStreamHandlers | null = null
    let capturedBody: ReviewChatTurnRequest | null = null
    apiMock.streamGenieOneEvalReviewTurn.mockImplementation((body: ReviewChatTurnRequest, handlers: ReviewChatStreamHandlers) => {
      capturedBody = body
      capturedHandlers = handlers
      return () => {}
    })
    const openedDestinations: ReviewChatDestination[] = []

    await act(async () => {
      root.render(
        <RunAssistant
          open={true}
          context={{ ...PIN, hasFixes: false, hasReviewItems: true }}
          onClose={() => {}}
          onOpenDestination={(d) => openedDestinations.push(d)}
        />,
      )
    })

    expect(host.querySelector("[data-testid='g1e-assistant-notice']")?.textContent).toContain(
      "Uses saved results. Asking here won't rerun Genie One.",
    )

    // Clicking a starter fills input ONLY — zero upstream request!
    const starterBtn = host.querySelector("[data-testid='g1e-assistant-starter']") as HTMLButtonElement
    expect(starterBtn).not.toBeNull()
    await act(async () => starterBtn.click())
    expect(apiMock.streamGenieOneEvalReviewTurn).not.toHaveBeenCalled()
    const textarea = host.querySelector("[data-testid='g1e-assistant-input']") as HTMLTextAreaElement
    expect(textarea.value).toBe(starterBtn.textContent)

    // Explicit Send submits with immediate acknowledgment
    const sendBtn = host.querySelector("[data-testid='g1e-assistant-send']") as HTMLButtonElement
    await act(async () => sendBtn.click())
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledTimes(1)
    expect(host.querySelector("[data-testid='g1e-assistant-activity']")?.textContent).toBe("Checking saved results...")
    expect(host.querySelector("[data-testid='g1e-assistant-msg-user']")?.textContent).toBe(starterBtn.textContent)

    // Receive verified reply with separate Saved Result & Guide citations + typed destinations
    const reply: ReviewChatMessage = {
      role: "assistant",
      turn_id: capturedBody!.turn_id,
      content: "No Genie fix was suggested because two questions still need review.",
      verified: true,
      evidence_citations: [{ handle: "ev:review:q_y1", label: "Saved review finding for q_y1" }],
      guide_citations: [{ section_id: "cause-to-fix", citation_label: "Guide: Supported remedies", bundle_revision: "guide-v1" }],
      ui_elements: [
        { kind: "ground_truth", label: "Open ground truth for q_y1", question_id: "q_y1" },
        { kind: "sources", label: "Compare sources for q_y1", question_id: "q_y1" },
        { kind: "answer", label: "View answer evidence for q_y1", question_id: "q_y1" },
      ],
    }

    await act(async () => {
      capturedHandlers?.onSession?.("a".repeat(32))
      capturedHandlers?.onMessage(reply)
      capturedHandlers?.onDone?.({ turn_id: reply.turn_id, status: "completed" })
    })

    expect(host.querySelector("[data-testid='g1e-assistant-msg-assistant']")?.textContent).toContain(reply.content)
    expect(host.querySelector("[data-testid='g1e-assistant-evidence-cites']")?.textContent).toContain("Saved result: Saved review finding for q_y1")
    expect(host.querySelector("[data-testid='g1e-assistant-guide-cites']")?.textContent).toContain("Guide: Supported remedies (guide-v1)")

    // The saved destination must still be authorized on click.
    apiMock.getGenieOneEvalReviewSession.mockResolvedValue({
      session_id: "a".repeat(32), run_id: RUN_1, publication_id: PIN.publicationId,
      asker: "base", active_turn_id: null,
      messages: [
        { ...reply, role: "user", content: capturedBody!.message, evidence_citations: [], guide_citations: [], ui_elements: [] },
        reply,
      ],
    })
    const gtBtn = host.querySelector("[data-testid='g1e-assistant-dest-ground_truth']") as HTMLButtonElement
    await act(async () => gtBtn.click())
    expect(apiMock.getGenieOneEvalReviewSession).toHaveBeenCalledTimes(1)
    expect(openedDestinations).toEqual([{ kind: "ground_truth", label: "Open ground truth for q_y1", question_id: "q_y1" }])
  })

  it("keeps 'Stopping…' until server cancel responds and shows honest unconfirmed message when cancel fails", async () => {
    let capturedHandlers: ReviewChatStreamHandlers | null = null
    const abortSpy = vi.fn()
    apiMock.streamGenieOneEvalReviewTurn.mockImplementation((_body: ReviewChatTurnRequest, handlers: ReviewChatStreamHandlers) => {
      capturedHandlers = handlers
      return abortSpy
    })

    let resolveCancel!: (val: { session_id: string; turn_id: string; status: "cancel_unconfirmed"; confirmed: false; message: string }) => void
    apiMock.cancelGenieOneEvalReviewTurn.mockImplementation(
      () => new Promise((resolve) => { resolveCancel = resolve }),
    )

    await act(async () => {
      root.render(
        <RunAssistant open={true} context={PIN} onClose={() => {}} onOpenDestination={() => {}} />,
      )
    })

    const starterBtn = host.querySelector("[data-testid='g1e-assistant-starter']") as HTMLButtonElement
    await act(async () => starterBtn.click())
    const sendBtn = host.querySelector("[data-testid='g1e-assistant-send']") as HTMLButtonElement
    await act(async () => sendBtn.click())
    await act(async () => capturedHandlers?.onSession?.("b".repeat(32)))

    const stopBtn = host.querySelector("[data-testid='g1e-assistant-stop']") as HTMLButtonElement
    await act(async () => stopBtn.click())

    // Must keep "Stopping…" while awaiting explicit server confirmation!
    expect(abortSpy).toHaveBeenCalledTimes(1)
    expect(host.querySelector("[data-testid='g1e-assistant-activity']")?.textContent).toBe("Stopping…")
    expect(stopBtn.textContent).toContain("Stopping…")

    await act(async () => {
      resolveCancel({
        session_id: "b".repeat(32),
        turn_id: "t1",
        status: "cancel_unconfirmed",
        confirmed: false,
        message: "Couldn't confirm it stopped.",
      })
    })
    expect(host.querySelector("[data-testid='g1e-assistant-status-notice']")?.textContent).toBe("Couldn't confirm it stopped.")
  })

  it("isolates conversations across run changes, discards late events, and restores focus on Escape", async () => {
    let run1Handlers: ReviewChatStreamHandlers | null = null
    const abortSpy = vi.fn()
    apiMock.streamGenieOneEvalReviewTurn.mockImplementation((_body: ReviewChatTurnRequest, handlers: ReviewChatStreamHandlers) => {
      run1Handlers = handlers
      return abortSpy
    })

    const opener = document.createElement("button")
    opener.textContent = "Ask about this run"
    document.body.appendChild(opener)
    const onClose = vi.fn()

    await act(async () => {
      root.render(
        <RunAssistant
          open={true}
          context={{ ...PIN, benchmarkId: "b1" }}
          returnFocusTo={opener}
          onClose={onClose}
          onOpenDestination={() => {}}
        />,
      )
    })

    const starter = host.querySelector("[data-testid='g1e-assistant-starter']") as HTMLButtonElement
    await act(async () => starter.click())
    await act(async () => (host.querySelector("[data-testid='g1e-assistant-send']") as HTMLButtonElement).click())

    // Switch to RUN_2 while RUN_1 stream is still open!
    await act(async () => {
      root.render(
        <RunAssistant
          open={true}
          context={{ ...PIN, runId: RUN_2, benchmarkId: "b2" }}
          returnFocusTo={opener}
          onClose={onClose}
          onOpenDestination={() => {}}
        />,
      )
    })
    expect(abortSpy).toHaveBeenCalledTimes(1)

    // Late event arriving from RUN_1 MUST NOT bleed into RUN_2!
    await act(async () => {
      run1Handlers?.onMessage({
        role: "assistant",
        turn_id: "late-turn",
        content: "RUN 1 SECRET MUST NOT BLEED",
        verified: true,
        evidence_citations: [],
        guide_citations: [],
        ui_elements: [],
      })
    })
    expect(host.textContent).not.toContain("RUN 1 SECRET MUST NOT BLEED")

    // Escape closes and returns focus to opener button
    const aside = host.querySelector("[data-testid='g1e-run-assistant']") as HTMLElement
    await act(async () => {
      aside.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true }))
    })
    expect(onClose).toHaveBeenCalledTimes(1)
    expect(document.activeElement).toBe(opener)
    opener.remove()
  })

  it("degrades cleanly when Advisor returns 503 unavailable", async () => {
    apiMock.streamGenieOneEvalReviewTurn.mockImplementation((_body: ReviewChatTurnRequest, handlers: ReviewChatStreamHandlers) => {
      queueMicrotask(() => handlers.onDrop({ status: 503, message: "Not configured" }))
      return () => {}
    })

    await act(async () => {
      root.render(
        <RunAssistant open={true} context={PIN} onClose={() => {}} onOpenDestination={() => {}} />,
      )
    })

    await act(async () => (host.querySelector("[data-testid='g1e-assistant-starter']") as HTMLButtonElement).click())
    await act(async () => (host.querySelector("[data-testid='g1e-assistant-send']") as HTMLButtonElement).click())

    expect(host.querySelector("[data-testid='g1e-assistant-error']")?.textContent).toContain(
      "The review assistant is unavailable",
    )
    expect((host.querySelector("[data-testid='g1e-assistant-send']") as HTMLButtonElement).disabled).toBe(true)
    // Typed text retained on failure and zero automatic retries!
    expect((host.querySelector("[data-testid='g1e-assistant-input']") as HTMLTextAreaElement).value).toBeTruthy()
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledTimes(1)
  })

  it("never displays a verified badge for an unverified reply, retains typed text on stream error, and shows full context + Back to whole run", async () => {
    let capturedHandlers: ReviewChatStreamHandlers | null = null
    let capturedBody: ReviewChatTurnRequest | null = null
    apiMock.streamGenieOneEvalReviewTurn.mockImplementation((body: ReviewChatTurnRequest, handlers: ReviewChatStreamHandlers) => {
      capturedBody = body
      capturedHandlers = handlers
      return () => {}
    })
    const onClearFocus = vi.fn()

    await act(async () => {
      root.render(
        <RunAssistant
          open={true}
          context={{
            ...PIN,
            benchmarkId: "b_flights",
            benchmarkName: "Flights benchmark",
            benchmarkVersion: 3,
            runLabel: "Run of 14 Dec, 10:00",
            askingGroupName: "Flights Analysts",
            asker: "persona:opaque-reference",
            personaName: "finance",
            isPartial: true,
            focusQuestionId: "q_y1",
            focusQuestionLabel: "How many flights departed in Year 1?",
            focusRepeat: 2,
            focusTurn: 1,
          }}
          onClearFocus={onClearFocus}
          onClose={() => {}}
          onOpenDestination={() => {}}
        />,
      )
    })

    // Full metadata header, pre-use Advisor notice, partial-run warning, and Back to whole run
    const meta = host.querySelector("[data-testid='g1e-assistant-meta']")?.textContent ?? ""
    expect(meta).toContain("Flights benchmark")
    expect(meta).toContain("v3")
    expect(meta).toContain("Run of 14 Dec, 10:00")
    expect(meta).toContain("As Flights Analysts")
    expect(meta).toContain("Persona: finance")
    expect(meta).not.toContain("opaque-reference")
    expect(host.querySelector("[data-testid='g1e-assistant-context']")?.textContent).toContain(
      "How many flights departed in Year 1? · Attempt 2 · Turn 1",
    )
    expect(host.querySelector("[data-testid='g1e-assistant-notice']")?.textContent).toContain(
      "Questions are sent to the Eval Advisor.",
    )
    expect(host.querySelector("[data-testid='g1e-assistant-partial-notice']")?.textContent).toContain(
      "partial run",
    )

    // Send a turn while focused on q_y1, receive an UNVERIFIED fallback reply
    const starterBtn = host.querySelector("[data-testid='g1e-assistant-starter']") as HTMLButtonElement
    await act(async () => starterBtn.click())
    await act(async () => (host.querySelector("[data-testid='g1e-assistant-send']") as HTMLButtonElement).click())
    expect(capturedBody).toMatchObject({
      publication_id: PIN.publicationId, benchmark_id: "b_flights", benchmark_version: 3,
      focus_question_id: "q_y1", focus_repeat_num: 2, focus_turn_num: 1,
      focus_recommendation_id: null, focus_retest_run_id: null, asker: "persona:opaque-reference",
    })

    await act(async () => {
      capturedHandlers?.onSession?.("a".repeat(32))
      capturedHandlers?.onMessage({
        role: "assistant",
        turn_id: capturedBody!.turn_id,
        content: "I can show the recorded finding, but couldn't verify that explanation.",
        verified: false,
        evidence_citations: [{ handle: "ev:review:q_y1", label: "Saved finding" }],
        guide_citations: [],
        ui_elements: [{ kind: "answer", label: "View evidence", question_id: "q_y1", repeat_num: 2, turn_num: 1 }],
      })
      capturedHandlers?.onDone?.({ turn_id: capturedBody!.turn_id, status: "completed" })
    })

    // NEVER display verified badge for an unverified reply!
    expect(host.querySelector("[data-testid='g1e-assistant-verified-badge']")).toBeNull()
    const fallback = "I can show the recorded finding, but couldn't verify that explanation."
    expect(get("unverified-note")?.textContent).toBe(fallback)
    expect(host.textContent?.split(fallback)).toHaveLength(2)
    expect(get("evidence-cites")).toBeNull()
    expect(get("dest-answer")?.textContent).toBe("View evidence")

    // Clicking Back to whole run invokes onClearFocus; prior turn keeps its original focus label!
    const backWhole = host.querySelector("[data-testid='g1e-assistant-back-whole-run']") as HTMLButtonElement
    expect(backWhole).not.toBeNull()
    await act(async () => backWhole.click())
    expect(onClearFocus).toHaveBeenCalledTimes(1)
    expect(host.querySelector("[data-testid='g1e-assistant-turn-focus']")?.textContent).toContain(
      "How many flights departed in Year 1?",
    )

    // Stream error retains typed text and NEVER auto-retries
    const textarea = host.querySelector("[data-testid='g1e-assistant-input']") as HTMLTextAreaElement
    await act(async () => {
      const setter = Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!
      setter.call(textarea, "Check why citation failed")
      textarea.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await act(async () => (host.querySelector("[data-testid='g1e-assistant-send']") as HTMLButtonElement).click())
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledTimes(2)
    await act(async () => {
      capturedHandlers?.onSession?.(sessionId)
      capturedHandlers?.onError({ code: "upstream_failed", message: "Upstream timed out." })
      capturedHandlers?.onDone?.({ turn_id: capturedBody!.turn_id, status: "failed" })
    })
    expect(textarea.value).toBe("Check why citation failed")
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledTimes(2)
  })
})
