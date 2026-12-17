import { describe, expect, it } from "vitest"
import fixture from "./g1e-known.fixture.json"
import { countOf, known, knownValue, shownCount, total, unknown } from "./g1e-known"
import type { Count } from "./g1e-known"

const wire = (count: Count) => (count.kind === "known" ? { known: count.value } : { unknown: count.reason })

describe("rules_known the port reproduces genie_one_eval.rules.known (ADR-059 AD-5)", () => {
  it.each(fixture.count_of.map((c) => [JSON.stringify(c.wire), c] as const))("rules_known count_of(%s)", (_, c) => {
    const count = countOf(c.wire)
    expect(wire(count)).toEqual(c.count)
    expect(shownCount(count, fixture.unknown_text)).toBe(c.shown)
    expect(knownValue(count)).toBe(c.value)
  })

  it.each(fixture.total.map((t) => [JSON.stringify(t.wire), t] as const))("rules_known total(%s)", (_, t) => {
    expect(wire(total(t.wire.map((v) => countOf(v))))).toEqual(t.total)
  })
})

describe("rules_known a count is never a number", () => {
  const counts: Count[] = [known(0), known(7), unknown("not_counted")]

  it.each(counts.map((c) => [wire(c), c] as const))("rules_known %o refuses to format, add, compare or serialize", (_, count) => {
    const anyCount = count as unknown as number
    expect(() => `${count}`).toThrow(TypeError)
    expect(() => String(count)).toThrow(TypeError)
    expect(() => anyCount + 1).toThrow(TypeError)
    expect(() => anyCount < 1).toThrow(TypeError)
    expect(() => anyCount == 0).toThrow(TypeError)
    expect(() => JSON.stringify(count)).toThrow(TypeError)
    expect(Object.isFrozen(count)).toBe(true)
  })

  it("rules_known builds only a finite number or a reason code", () => {
    for (const bad of [Number.NaN, Number.POSITIVE_INFINITY, "3" as unknown as number, true as unknown as number]) {
      expect(() => known(bad)).toThrow(TypeError)
    }
    for (const bad of ["", "Not counted", "not-counted", "0"]) expect(() => unknown(bad)).toThrow(TypeError)
    expect(countOf(null, "no_estimate")).toEqual(unknown("no_estimate"))
    expect(countOf(Number.MAX_SAFE_INTEGER)).toEqual(known(Number.MAX_SAFE_INTEGER))
    expect(countOf(Number.MAX_SAFE_INTEGER + 1)).toEqual(unknown("not_counted"))
  })

  it("rules_known total of no parts is the caller's decision; a rate isn't shown as a count", () => {
    expect(() => total([])).toThrow(RangeError)
    expect(() => shownCount(known(0.5), "Not counted")).toThrow(TypeError)
  })
})
