// @vitest-environment jsdom
import { act, createElement, useEffect } from "react"
import { readdirSync, readFileSync } from "node:fs"
import { join, relative } from "node:path"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { render, setUp, tearDown } from "@/components/genie-one-eval/scope/test-dom"
import { useCopiedFlag } from "./useCopiedFlag"

let latest: { copied: boolean; markCopied: () => void } | null = null
function Probe() {
  const [copied, markCopied] = useCopiedFlag()
  useEffect(() => { latest = { copied, markCopied } })
  return null
}
const flag = (): { copied: boolean; markCopied: () => void } => {
  if (latest === null) throw new Error("Probe has not rendered")
  return latest
}
const mark = () => act(() => flag().markCopied())
const advance = (ms: number) => act(() => vi.advanceTimersByTime(ms))

beforeEach(() => {
  vi.useFakeTimers()
  latest = null
  setUp()
})

afterEach(async () => {
  await tearDown()
  vi.useRealTimers()
  vi.restoreAllMocks()
})

describe("useCopiedFlag", () => {
  it("is true after a copy and false again after 2 s", async () => {
    await render(createElement(Probe))
    expect(flag().copied).toBe(false)

    mark()
    expect(flag().copied).toBe(true)

    advance(1999)
    expect(flag().copied).toBe(true)

    advance(1)
    expect(flag().copied).toBe(false)
  })

  it("a second copy restarts the 2 s", async () => {
    await render(createElement(Probe))
    mark()
    advance(1500)
    mark()

    advance(1500)
    expect(flag().copied).toBe(true)

    advance(500)
    expect(flag().copied).toBe(false)
  })

  it("unmounting before 2 s clears the timer, so no state update fires and nothing throws", async () => {
    const consoleError = vi.spyOn(console, "error").mockImplementation(() => {})
    await render(createElement(Probe))
    mark()
    advance(1000)

    await tearDown()
    setUp()
    expect(vi.getTimerCount()).toBe(0)

    expect(() => advance(2000)).not.toThrow()
    expect(consoleError).not.toHaveBeenCalled()
  })
})

describe("copy flag guard", () => {
  it("no component under src/ keeps the setTimeout(() => setCopied(false) copy flag", () => {
    const needle = "setTimeout(() => setCopied(false)"
    const srcDir = join(process.cwd(), "src")
    const walk = (dir: string): string[] =>
      readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
        const path = join(dir, entry.name)
        if (entry.isDirectory()) return walk(path)
        return /\.tsx?$/.test(entry.name) && !/\.test\.tsx?$/.test(entry.name) ? [path] : []
      })
    const files = walk(srcDir)
    expect(files.length).toBeGreaterThan(100)
    const hits = files.filter((file) => readFileSync(file, "utf8").includes(needle))
    expect(hits.map((file) => relative(srcDir, file))).toEqual([])
  })
})
