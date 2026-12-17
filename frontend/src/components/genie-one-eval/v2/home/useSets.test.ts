import { describe, expect, it, vi } from "vitest"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { CONFIG_EXAMPLE } from "@/components/genie-one-eval/fixtures"
import { runBlockedText } from "./useSets"

const access = (overrides: Partial<GenieOneEvalAccess>): GenieOneEvalAccess => ({
  state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}), ...overrides,
})

describe("W2 runBlockedText while /config loads", () => {
  it("W2 a ready tab with no checklist yet says it's checking, never that the app isn't set up", () => {
    expect(runBlockedText(access({ config: null }))).toBe("Checking setup…")
  })

  it("W2 a failed checklist read says it couldn't be checked", () => {
    expect(runBlockedText(access({ config: null, error: "boom" }))).toBe("Setup couldn't be checked.")
  })
})
