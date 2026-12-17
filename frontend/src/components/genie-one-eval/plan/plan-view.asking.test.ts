import { describe, expect, it } from "vitest"
import { actionFailureOf } from "@/components/genie-one-eval/plan/plan-view"
import { startRefusalWords } from "@/lib/genie-one-eval-asking"

const refusal = (code: string, detail: string) => ({ status: 409, body: { code, detail, missing_grants: [] } })

describe("FD-7c a generate refused for its asking group reads the run start's words", () => {
  it("no_asking_group is the run start's words, with its code, not the generic fallback", () => {
    const err = refusal("no_asking_group", "Name one, or ask an admin to set the default role.")
    const failure = actionFailureOf(err, "Generate fell back", "startGenerate")
    expect(failure).toMatchObject({ kind: "text", code: "no_asking_group", text: startRefusalWords(err.body as never) })
  })

  it("act_as_missing reads the same way", () => {
    const err = refusal("act_as_missing", "Genie One Eval can't act as the group. Ask its manager.")
    expect(actionFailureOf(err, "Generate fell back", "startGenerate")).toMatchObject({ kind: "text", code: "act_as_missing" })
  })

  it("any other generate refusal keeps the generic fallback path", () => {
    const err = { status: 409, body: { code: "generate_running", detail: "x", missing_grants: [] } }
    const failure = actionFailureOf(err, "Generate fell back", "startGenerate")
    expect(failure.kind).toBe("text")
    expect(failure.kind === "text" && failure.code !== "no_asking_group" && failure.code !== "act_as_missing").toBe(true)
  })
})
