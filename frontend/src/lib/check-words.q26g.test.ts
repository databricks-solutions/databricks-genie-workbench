/**
 * Lane Q26g (3 L3-19): a check and its reason are shown in plain words from one map, never as codes.
 * Every check_ids entry of package/diagnosis.yaml has a label; the codes the walk saw read as words; freshness's
 * no_citations says nothing cited has a time, never that the answer cites nothing (it may cite a Genie Agent).
 */
import { describe, expect, it } from "vitest"
import { loadContract } from "../../test-support/g1e-contract"
import { checkLabel, checkReasonText, reasonText } from "./genie-one-eval"

const diagnosis = loadContract<{ check_ids: { id: string }[] }>("package/diagnosis.yaml")
const CHECK_IDS = (diagnosis?.check_ids ?? []).map((c) => c.id).filter((id) => /^[a-z_]+$/.test(id))

describe("L3-19 plain words for checks and reasons", () => {
  it("every check of package/diagnosis.yaml has a label, never its ID", () => {
    expect(CHECK_IDS.length).toBeGreaterThan(10)
    for (const id of CHECK_IDS) expect(checkLabel(id), id).not.toBe(id)
  })

  it.each(["deprecated_cited", "no_certified_source", "off_route", "expected_source_not_cited", "route_differs", "stale"])(
    "the reason %s reads in words", (code) => {
      const words = reasonText(code)
      expect(words).not.toBe(code)
      expect(words).not.toMatch(/_/)
    })
})

describe("L3-45 a check's own words for a shared reason", () => {
  it("freshness's no_citations says nothing cited has an update time, never that the answer cites no source", () => {
    const words = checkReasonText("freshness", "no_citations")
    expect(words).not.toMatch(/cites no source/)
    expect(words).toMatch(/update time/)
  })

  it("the sources check keeps its own words for no_citations", () => {
    expect(checkReasonText("citation_match", "no_citations")).toBe(reasonText("no_citations"))
  })
})
