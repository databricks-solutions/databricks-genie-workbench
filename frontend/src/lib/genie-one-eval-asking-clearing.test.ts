import { describe, expect, it } from "vitest"
import { askingClearingWords, askingRunWords } from "@/lib/genie-one-eval-asking"
import { HISTORY_ERROR_TEXT } from "@/lib/genie-one-eval"
import type { AskingRun } from "@/types"

describe("FD-7b an asking run's clearing in words", () => {
  it("a cleared asking run counts its earlier chats, as the Clear history stage does", () => {
    expect(askingClearingWords({ status: "cleared", reason: null, deleted: 3, failed: 0 })).toBe("Cleared 3 earlier chats")
    expect(askingClearingWords({ status: "cleared", reason: null, deleted: 1, failed: 0 })).toBe("Cleared 1 earlier chat")
    expect(askingClearingWords({ status: "cleared", reason: null, deleted: 0, failed: 0 })).toBe("Cleared, nothing to delete")
    expect(askingClearingWords({ status: "cleared", reason: null, deleted: null, failed: null })).toBe("Cleared")
  })

  it("a stop reads its reason in the run's own words", () => {
    expect(askingClearingWords({ status: "not_cleared", reason: "delete_failed", deleted: 1, failed: 2 }))
      .toBe(`Couldn't clear: ${HISTORY_ERROR_TEXT.delete_failed}`)
    expect(askingClearingWords({ status: "not_cleared", reason: null, deleted: null, failed: null })).toBe("Couldn't clear")
  })

  it("nothing shows when the asking run never reached its clearing", () => {
    expect(askingClearingWords(null)).toBeNull()
    expect(askingClearingWords(undefined)).toBeNull()
  })

  it("the asking run's words carry its clearing", () => {
    const run: AskingRun = { group_name: "Finance Analysts", asking_run_id: "r-1", status: "SUCCESS",
      history: { status: "cleared", reason: null, deleted: 2, failed: 0 } }
    expect(askingRunWords(run).clearing).toBe("Cleared 2 earlier chats")
  })
})
