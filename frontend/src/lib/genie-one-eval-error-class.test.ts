// Lanes Q9 and Q10 (one helper): a route's 502 detail ('<what> failed: <ErrorClass>') reaches a person without the exception's class name.
// Behaviour only.
import { describe, expect, it } from "vitest"
import { ApiError } from "./api"
import { plainErrorWords } from "./genie-one-eval"

describe("lane Q9: an upstream failure's detail", () => {
  it("drops a trailing exception class and keeps the words", () => {
    const words = plainErrorWords(new ApiError("Reading the question failed: RuntimeError", 502), "")
    expect(words).not.toMatch(/RuntimeError/)
    expect(words).toContain("Reading the question failed")
  })

  it("leaves a detail with no class as it is", () => {
    expect(plainErrorWords(new ApiError("Reading the stored answer failed", 502), "")).toBe("Reading the stored answer failed")
  })

  it("keeps a colon that isn't a class name", () => {
    expect(plainErrorWords(new ApiError("The warehouse said: try later", 502), "")).toContain("try later")
  })
})
