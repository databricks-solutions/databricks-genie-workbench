// A scripted conversation's two session judges show in words, never as their check IDs. Behaviour
// only: each has its own label, unlike any other check's, so a reader can tell them apart.
import { describe, expect, it } from "vitest"
import { DRAWER_CHECK_LABEL, checkLabel } from "./genie-one-eval"

describe("lane M10 the session judges' labels", () => {
  it("names each session judge in words, apart from each other and from every other check", () => {
    const judges = ["knowledge_retention", "conversation_completeness"]
    const labels = judges.map(checkLabel)
    labels.forEach((label, i) => {
      expect(label).not.toBe(judges[i])
      expect(label).not.toMatch(/_/)
    })
    expect(new Set(labels).size).toBe(judges.length)
    const others = Object.entries(DRAWER_CHECK_LABEL).filter(([id]) => !judges.includes(id)).map(([, l]) => l)
    labels.forEach((label) => expect(others).not.toContain(label))
  })
})
