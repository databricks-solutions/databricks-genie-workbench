/** Which button a step of the agent's offers in its message, read only from the tool's own result. */
import { describe, expect, it } from "vitest"
import type { ChatItem } from "@/components/agent-runtime/rounds"
import { messageActionOf } from "./message-actions"

const RUN = "c0ffee00-feed-4ace-8bad-decafbad0001"
const step = (tool: string, result: unknown, open = false): ChatItem => ({ id: "i1", role: "tool", text: tool, tool, result, open })

describe("messageActionOf", () => {
  it("chat-3ac: reads a removal's and a bulk add's confirm as the person's card; the agent's own add still offers its live card", () => {
    const D = "d0".repeat(16)
    expect(messageActionOf(step("remove_question", { confirm: { action: "remove_question", draft_id: D, question_id: "q2", question: "Revenue?" } })))
      .toEqual({ action: "remove_question", draftId: D, questionId: "q2", question: "Revenue?" })
    expect(messageActionOf(step("add_questions", { confirm: { action: "add_questions", draft_id: D,
      questions: [{ question: "A?" }, { question: "B?", expected_answer: "b" }] } })))
      .toEqual({ action: "add_questions", draftId: D, questions: [{ question: "A?" }, { question: "B?", expected_answer: "b" }] })
    expect(messageActionOf(step("remove_question", { error: "no_such_question" }))).toBeNull()
    expect(messageActionOf(step("add_questions", { offered: { action: "try_question", draft_id: D, question_id: "q1", question: "A?" } }))?.action)
      .toBe("try_question")
  })

  it("reads Save and Run from ask_to_save's and ask_to_run's confirm, Run with the version the agent named", () => {
    expect(messageActionOf(step("ask_to_save", { confirm: { action: "save", question_set_ref: null } }))).toEqual({ action: "save" })
    expect(messageActionOf(step("ask_to_run", { confirm: { action: "run", question_set_ref: "/v/r2.yaml" } })))
      .toEqual({ action: "run", questionSetRef: "/v/r2.yaml" })
  })

  it("reads Open in Screens, Mark applied and Retest from offer_action's offered", () => {
    expect(messageActionOf(step("offer_action", { offered: { action: "open_run", run_id: RUN } }))).toEqual({ action: "open_run", runId: RUN })
    expect(messageActionOf(step("offer_action", { offered: { action: "mark_applied", run_id: RUN, fix_id: "f1" } })))
      .toEqual({ action: "mark_applied", runId: RUN, fixId: "f1" })
    expect(messageActionOf(step("offer_action", { offered: { action: "retest", run_id: RUN, fix_id: "f1" } })))
      .toEqual({ action: "retest", runId: RUN, fixId: "f1" })
  })

  it("chat-3t: reads the live card add_questions offered for the first new question, and nothing from a refused add", () => {
    const offered = { action: "try_question", draft_id: "d1", question_id: "q2", question: "Revenue last quarter?" }
    expect(messageActionOf(step("add_questions", { changed: { draft_id: "d1", revision: 2 }, offered })))
      .toEqual({ action: "try_question", draftId: "d1", questionId: "q2", question: "Revenue last quarter?" })
    expect(messageActionOf(step("add_questions", { changed: { draft_id: "d1", revision: 2 } }))).toBeNull()
    expect(messageActionOf(step("add_questions", { error: "nothing_to_add", message: "x" }))).toBeNull()
  })

  it("reads the live card for a draft question from offer_try, and nothing from a try missing its question", () => {
    const offered = { action: "try_question", draft_id: "d1", question_id: "q1", question: "Revenue?" }
    expect(messageActionOf(step("offer_try", { offered })))
      .toEqual({ action: "try_question", draftId: "d1", questionId: "q1", question: "Revenue?" })
    expect(messageActionOf(step("offer_try", { offered: { ...offered, question_id: "" } }))).toBeNull()
    expect(messageActionOf(step("offer_try", { error: "no_such_question", message: "x" }))).toBeNull()
    expect(messageActionOf(step("offer_try", { offered }, true))).toBeNull()
  })

  it("C3W6: reads a finished run's answers from run_results, for the one question it named or all of them", () => {
    const done = { run_id: RUN, status: "succeeded", questions: [] }
    expect(messageActionOf(step("run_results", done))).toEqual({ action: "run_answers", runId: RUN, questionId: null })
    expect(messageActionOf({ ...step("run_results", done), args: { run_id: RUN, question_id: "q2" } }))
      .toEqual({ action: "run_answers", runId: RUN, questionId: "q2" })
    expect(messageActionOf(step("run_results", { ...done, status: "running" }))).toBeNull()
    expect(messageActionOf(step("run_results", { error: "upstream", message: "x" }))).toBeNull()
  })

  it("offers nothing for a refusal, a step still running, a fix button without its fix, or another tool's result", () => {
    expect(messageActionOf(step("ask_to_save", { error: "empty", message: "x" }))).toBeNull()
    expect(messageActionOf(step("ask_to_save", { confirm: { action: "run" } }))).toBeNull()
    expect(messageActionOf(step("offer_action", { offered: { action: "open_run", run_id: RUN } }, true))).toBeNull()
    expect(messageActionOf(step("offer_action", { offered: { action: "mark_applied", run_id: RUN } }))).toBeNull()
    expect(messageActionOf(step("offer_action", { offered: { action: "save", run_id: RUN } }))).toBeNull()
    expect(messageActionOf(step("offer_action", { offered: { action: "open_run" } }))).toBeNull()
    expect(messageActionOf(step("run_fixes", { offered: { action: "open_run", run_id: RUN } }))).toBeNull()
    expect(messageActionOf({ id: "i2", role: "assistant", text: "x", open: false })).toBeNull()
  })
})
