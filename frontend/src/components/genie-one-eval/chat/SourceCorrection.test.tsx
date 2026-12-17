// @vitest-environment jsdom
import { act } from "react"
import { createRoot } from "react-dom/client"
import { expect, it, vi } from "vitest"
import { SourceCorrection } from "./SourceCorrection"
import type { DraftActions } from "./useDraft"

it("keeps a submitted selection open, distinguishes other work, and closes only after confirmation", async () => {
  const host = document.createElement("div")
  const root = createRoot(host)
  const close = vi.fn()
  let finish!: (ok: boolean) => void
  const correct = vi.fn(() => new Promise<boolean>((resolve) => { finish = resolve }))
  const question = { id: "q1", question: "Sales?", expected_answer: "42", graded_by: "a",
    expected_facts: [], expected_sources: [{ kind: "page" as const, ref: "sales" }] }
  const draft: DraftActions = { busy: false, draft: null, correct, confirmFact: vi.fn(), save: vi.fn(), run: vi.fn(),
    canSave: false, saved: null, confirmed: new Set(), problem: null }
  const render = (pending: boolean) => act(async () => root.render(
    <SourceCorrection id="edit" question={question} cited={[]} draft={draft} pending={pending} onClose={close} />,
  ))
  try {
    await render(true)
    expect(host.textContent).not.toContain("Saving sources…")
    await render(false)
    const option = host.querySelector("input")!
    const [save, cancel] = host.querySelectorAll("button")
    await act(async () => option.click())
    expect(host.textContent).toMatch(/clears its Right grade/)
    await act(async () => { save.click(); save.click() })
    expect(host.querySelector('[role="status"]')?.textContent).toBe("Saving sources…")
    expect(save.getAttribute("aria-busy")).toBe("true")
    expect(correct).toHaveBeenCalledOnce()
    await act(async () => {
      cancel.click()
      save.dispatchEvent(new KeyboardEvent("keydown", { bubbles: true, key: "Escape" }))
    })
    expect(close).not.toHaveBeenCalled()
    await act(async () => finish(false))
    expect(host.querySelector('[role="alert"]')?.textContent).toMatch(/try again/i)
    expect(option.checked).toBe(false)
    expect(save.disabled).toBe(false)
    await act(async () => save.click())
    await act(async () => finish(true))
    expect(close).toHaveBeenCalledExactlyOnceWith(true)
  } finally {
    await act(async () => root.unmount())
  }
})
