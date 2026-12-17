/** W4d: a run clears the asking group's earlier Genie One chats; the role's chats are no longer the words. */
import { describe, expect, it } from "vitest"
import { RUN_CLEARS_HISTORY_TEXT } from "./run-benchmark"
import { HISTORY_TEXT } from "./RunSettings"

describe("W4d the clearing copy names the asking group", () => {
  it("the Run step says the asking group's chats are cleared first", () => {
    expect(RUN_CLEARS_HISTORY_TEXT).toBe("Each run first clears the asking group's earlier Genie One chats.")
    expect(RUN_CLEARS_HISTORY_TEXT).not.toMatch(/role/)
  })

  it("the Settings history line names the asking group too", () => {
    expect(HISTORY_TEXT).toBe("Cleared before each run: the asking group's earlier Genie One chats are deleted, so they can't shape new answers.")
    expect(HISTORY_TEXT).not.toMatch(/role/)
  })
})
