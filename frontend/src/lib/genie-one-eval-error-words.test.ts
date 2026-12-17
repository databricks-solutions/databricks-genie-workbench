/**
 * an error a screen shows is in plain words, from the shared ApiError words, and
 * never names a URL or an API path.
 */
import { describe, expect, it } from "vitest"
import { ApiError } from "./api"
import { plainErrorWords } from "./genie-one-eval"

const URLISH = /https?:\/\/|\/api\//

describe("lane M7 plainErrorWords", () => {
  it("lane M7 shows the backend's own detail when it reads clean", () => {
    const words = plainErrorWords(new ApiError("The warehouse didn't answer.", 500, null, { detail: "The warehouse didn't answer." }), "")
    expect(words).toContain("The warehouse didn't answer.")
  })

  it("lane M7 never shows a URL or an API path, from a detail or from a raw error", () => {
    for (const error of [
      new ApiError("Not found: /api/genie-one-eval/runs/r-1/recommendations", 404, null, { detail: "Not found: /api/genie-one-eval/runs/r-1/recommendations" }),
      new ApiError("GET https://workspace.example.com/api/2.0/genie/one failed", 502),
      new Error("GET /api/genie-one-eval/runs/r-1/map failed: 500"),
      new TypeError("Failed to fetch https://workspace.example.com/api/genie-one-eval/runs/r-1/map"),
    ]) {
      const words = plainErrorWords(error, "")
      expect(words.trim(), String(error)).not.toBe("")
      expect(words, String(error)).not.toMatch(URLISH)
    }
  })

  it("lane Q10 drops a trailing exception class from a route's detail and keeps its words", () => {
    const words = plainErrorWords(new ApiError("Reading the question failed: RuntimeError", 502), "")
    expect(words).not.toMatch(/RuntimeError/)
    expect(words).toContain("Reading the question failed")
  })

  it("lane Q10 keeps a colon that names no class", () => {
    expect(plainErrorWords(new ApiError("The warehouse said: try later", 502), "")).toContain("try later")
  })

  it("lane Q10 reads a detail that is only a class name by its status in words", () => {
    const words = plainErrorWords(new ApiError("RuntimeError", 502), "")
    expect(words).not.toMatch(/RuntimeError/)
    expect(words.trim()).not.toBe("")
  })

  it("lane Q10 always says something: a fixed sentence when nothing else can be shown", () => {
    for (const thrown of [undefined, null, "boom", 42]) {
      expect(plainErrorWords(thrown, "").trim(), String(thrown)).not.toBe("")
    }
  })

  it("lane M7 says different things for a refusal, a missing thing and a server failure", () => {
    const of = (status: number) => plainErrorWords(new ApiError("/api/x", status), "")
    expect(new Set([of(403), of(404), of(500)]).size).toBe(3)
  })
})
