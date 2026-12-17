// WI-L3 (api 1.197), revised by L2c (api 1.201): Setup's trace row says what is readable and what the newest run's grade
// saw arrive, in plain words, with no environment variable name in what the admin reads.
import { describe, expect, it } from "vitest"

import { traceArrivalWords } from "./trace-table-copy"

describe("traceArrivalWords (api 1.201, L2c: the newest run's record)", () => {
  it("says the newest run saw a span of the engine's asks, and no Genie One turn among them", () => {
    const text = traceArrivalWords("trace_no_turn_arrived", "2026-12-09T23:10:00Z")
    expect(text).toContain("Readable.")
    expect(text).toContain("The newest run saw the last span of the engine's asks at 2026-12-09 23:10 UTC")
    expect(text).toContain("but no Genie One turn for them")
    expect(text).toContain("Genie One's tool calls come from the system tables, which fill in a run or two later.")
  })

  it("says a turn arrived, with when the last span did", () => {
    const text = traceArrivalWords("trace_turn_arrived", "2026-12-09T23:10:00Z")
    expect(text).toContain("The newest run saw the last span of the engine's asks at 2026-12-09 23:10 UTC")
    expect(text).toContain("and Genie One turns for them in the view")
  })

  it("says the newest run saw no span of the engine's asks", () => {
    expect(traceArrivalWords("trace_no_span_arrived", null)).toBe(
      "Readable. The newest run saw no span of the engine's asks in the view.",
    )
  })

  it("says it isn't checked yet before any run has recorded what arrived, and that the next grade will", () => {
    const text = traceArrivalWords("trace_arrival_not_checked", null)
    expect(text).toContain("Not checked yet")
    expect(text).toContain("The next run's grade reads the view and records it here.")
  })

  it("keeps the row readable when the newest record can't be read", () => {
    expect(traceArrivalWords("trace_arrival_unread", null)).toContain("can't be read just now")
  })

  it("names no environment variable in any of its words", () => {
    for (const reason of [
      "trace_turn_arrived", "trace_no_turn_arrived", "trace_no_span_arrived", "trace_arrival_not_checked", "trace_arrival_unread",
    ]) {
      expect(traceArrivalWords(reason, "2026-12-09T23:10:00Z")).not.toMatch(/G1E_/)
    }
  })
})
