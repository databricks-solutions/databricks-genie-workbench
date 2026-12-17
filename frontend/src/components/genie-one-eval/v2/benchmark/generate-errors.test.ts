// A generate run's failures reach a person as words, never codes (benchmark 1.37 store_refusals, 1.38 and 1.40
// route_error:<ErrorClass>, uc 1.46 '<phase>: phase_error <ErrorClass> <refusal>'). Behaviour only: no code leaks, and
// different failures read differently. Synthetic codes from the contract.
import { describe, expect, it } from "vitest"
import { setAsideReasonText } from "@/components/genie-one-eval/plan/plan-view"
import { stoppedText } from "./generate-view"

/** A code's shape: snake_case, a CamelCase class, or a code joined by colons. */
const CODE = /\b[a-z]+_[a-z0-9_]+\b|\b[A-Z][a-z]+[A-Z][A-Za-z]*\b|\w:\w/
const failed = (error: string) => stoppedText({ status: "failed", error, progress: null })

const STORE_REFUSALS = ["bad_input", "listed_twice", "items_unreadable", "recommendations_unreadable", "decisions_unreadable",
  "version_written_once", "version_out_of_order", "carried_changed", "version_holds_other_rows", "dataset_unreadable",
  "dataset_differs", "items_write_failed", "changed_under_write", "dataset_write_failed", "empty_version"]
const CLASSES = ["PhraseError:completer_error:Exhausted:NoText", "Exhausted:Truncated", "Exhausted:Refused", "NoText",
  "GenerateCallError:exhausted", "RateLimitError", "APITimeoutError", "SqlError", "OutsideSchemaError", "JSONDecodeError",
  "PermissionDenied", "ClientUnavailable", "PhraseError:unparseable_output", "PhraseError:key_value_in_question", "other",
  "SomethingNewError"]

describe("lane Q9: generate's failures in words", () => {
  it("a phase that failed on a model call reads as words, naming what went wrong", () => {
    const text = failed("phrase: phase_error PhraseError:completer_error:Exhausted:NoText")
    expect(text).not.toMatch(CODE)
    expect(text).not.toBe(failed("phrase: phase_error other"))
  })

  it("each store refusal reads as words of its own", () => {
    const texts = STORE_REFUSALS.map((code) => failed(`store: phase_error StoreError ${code}`))
    for (const t of texts) expect(t).not.toMatch(CODE)
    expect(new Set(texts).size).toBe(texts.length)
  })

  it("every named error class reads as words in a failed run, and an unknown one still does", () => {
    for (const cls of CLASSES) expect(failed(`route: phase_error ${cls}`)).not.toMatch(CODE)
  })

  it("a question set aside for a route error says why in words", () => {
    const why = setAsideReasonText("route_error:PhraseError:completer_error:Exhausted:NoText")
    expect(why).not.toMatch(CODE)
    expect(why).not.toBe(setAsideReasonText("route_error:SqlError"))
    for (const cls of CLASSES) expect(setAsideReasonText(`route_error:${cls}`)).not.toMatch(CODE)
  })

  it("the phase that failed is named in words", () => {
    expect(failed("store: phase_error StoreError listed_twice")).not.toBe(failed("phrase: phase_error StoreError listed_twice"))
  })
})
