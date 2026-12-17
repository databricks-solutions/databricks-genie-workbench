/** The Run line says where the group came from: the group this scope last asked as, or the shared default group. */
import { describe, expect, it } from "vitest"
import { askingLineWords } from "./genie-one-eval-asking"

describe("W37 the asking line follows the chooser's source", () => {
  it("chosen reads as the group this scope last asked as", () => {
    expect(askingLineWords({ name: "finance-analysts", source: "chosen" }, null))
      .toBe("This run will ask Genie One as finance-analysts, the group this scope last asked as.")
  })

  it("default reads as the shared default group, never as the scope's last run", () => {
    const words = askingLineWords({ name: "default-role", source: "default" }, null)
    expect(words).toBe("This run will ask Genie One as default-role, the shared default group.")
    expect(words).not.toMatch(/last/)
  })

  it("a group the person picked reads as picked, whatever the server's choice was", () => {
    expect(askingLineWords({ name: "x", source: "default" }, "finance-analysts"))
      .toBe("This run will ask Genie One as finance-analysts.")
  })
})
