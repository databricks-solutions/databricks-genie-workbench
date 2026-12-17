// @vitest-environment jsdom
/**
 * AnswerSources says what the sources rule and the answer rule returned (the API's
 * outcome and answer_status, rules/answer.py), never deciding either itself; and it has a compact size for Chat.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { QuestionSources } from "@/types"
import { TYPE } from "../shell/visual-tokens"
import { AnswerSources } from "./AnswerSources"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const item = { kind: "table_or_metric_view" as const, ref: "main.sales.orders", label: "orders" }
const sources = (over: Partial<QuestionSources> = {}) => ({
  outcome: "pass" as const, answer_status: "checked" as const, missing: [], cited: [item], extra: [], ...over,
})
const id = (suffix: string) => host.querySelector(`[data-testid="g1e-answer-sources-${suffix}"]`)
const STATUSES = ["checked", "not_checked", "uncalibrated"] as const

async function draw(props: Parameters<typeof AnswerSources>[0]) {
  await act(async () => root.render(<AnswerSources {...props} />))
}

describe("lane M7 AnswerSources", () => {
  it.each([true, false])("only claims no expected sources with an explicit empty list (lists=%s)", async (lists) => {
    const unchecked = sources({ outcome: "not_evaluable" })
    await draw({ sources: { ...unchecked, expected: [item] }, lists })
    expect(id("none")?.textContent).toBe("We couldn't verify all expected sources.")
    expect(id("missing")).toBeNull()
    if (lists) expect(id("cited")?.textContent).toContain("orders")
    await draw({ sources: unchecked, lists })
    expect(id("none")?.textContent).toBe("We couldn't check the sources.")
    await draw({ sources: { ...unchecked, expected: [] }, lists })
    expect(id("none")?.textContent).toBe("No expected sources to check.")
  })

  it("distinguishes an observed read from missing evidence of a read", async () => {
    const missing = [item, { ...item, ref: "main.sales.other", label: "other" }]
    await draw({ sources: sources({ outcome: "fail", missing, cited: [] }),
      path: [{ seq: 1, at: null, kind: "sql_table", ref: `table:${item.ref}`, label: "orders" }] })
    expect(id("missing")?.textContent).toContain("orders · Read, not cited")
    expect(id("missing")?.textContent).toContain("other · No read observed")
    expect(id("missing")?.textContent).not.toContain("Not used")
  })

  it("lane M7 states the answer rule's status, only the one the API returned", async () => {
    const words = new Set<string>()
    for (const status of STATUSES) {
      await draw({ sources: sources({ answer_status: status }) })
      for (const other of STATUSES) {
        const shown = id(`answer-${other.replace("_", "-")}`)
        if (other === status) {
          expect(shown, status).not.toBeNull()
          words.add(shown!.textContent ?? "")
        } else {
          expect(shown, `${status} shows ${other}`).toBeNull()
        }
      }
    }
    // Uncalibrated is no longer returned; an older reply's reads as checked, never "uncalibrated judge".
    expect(words.size).toBe(2)
    await draw({ sources: sources({ answer_status: "uncalibrated" }) })
    expect(id("answer-uncalibrated")?.textContent).not.toMatch(/uncalibrated/i)
  })

  it("lane M7 describes an unscored answer without denying incidental checks or assuming absent ground truth", async () => {
    await draw({ sources: sources({ answer_status: "not_checked" }) })
    expect(id("answer-not-checked")?.textContent).toMatch(/expected answer/i)
    expect(id("answer-not-checked")?.textContent).toBe("This run didn't score the answer. Checks against a calculation, facts or an expected answer don't count here.")
  })

  it("lane M7 states the sources rule's outcome as the API returned it", async () => {
    await draw({ sources: sources({ outcome: "pass" }) })
    const pass = id("outcome")?.textContent
    await draw({ sources: sources({ outcome: "fail", missing: [item] }) })
    const fail = id("outcome")?.textContent
    expect(pass).toBeTruthy()
    expect(fail).toBeTruthy()
    expect(pass).not.toBe(fail)
    expect(id("outcome")?.getAttribute("data-outcome")).toBe("fail")
  })

  it("lane Q10 states a pass once even when an agent matches its table and an MCP server matches a call", async () => {
    const expected = [{ kind: "agent" as const, ref: "sales", label: null }, { kind: "mcp_server" as const, ref: "lookup", label: null }]
    for (const compact of [true, false]) {
      await draw({ sources: sources({ outcome: "pass", expected }), compact })
      const said = (host.textContent ?? "").match(/source check passed/gi) ?? []
      expect(said, `compact ${compact}`).toHaveLength(1)
      expect(host.textContent).not.toContain("every expected source is cited")
      expect(id("missing"), `compact ${compact}`).not.toBeNull()
    }
  })

  it("doesn't describe a missing MCP call as a missing citation", async () => {
    const expected = [{ kind: "mcp_server" as const, ref: "lookup", label: null }]
    for (const lists of [false, true]) {
      await draw({ sources: sources({ outcome: "fail", expected, missing: expected, cited: [] }), lists })
      expect(id("outcome")?.textContent).toBe("Sources: 1 expected source missing.")
      if (lists) expect(id("missing")?.textContent).toMatch(/^Missing.*MCP/)
      expect(host.textContent).not.toContain("expected, not cited")
    }
  })

  it("lane M7 a repeat's lists with no answer status say nothing about the answer", async () => {
    await draw({ sources: { outcome: "pass", missing: [], cited: [item], extra: [] } })
    for (const status of STATUSES) expect(id(`answer-${status.replace("_", "-")}`)).toBeNull()
  })

  it("lane B7a shows each source by the name the server joined, else its citation's label, never the ID", async () => {
    const AGENT = "01f1eecd315e18bca33a4cfa22b29593"
    await draw({ sources: sources({ outcome: "fail", cited: [{ ...item, name: "Orders" }],
      missing: [{ kind: "agent", ref: AGENT, label: null, name: "Finance agent" }] }) })
    expect(id("missing")?.textContent).toContain("Finance agent")
    expect(id("missing")?.textContent).not.toContain(AGENT)
    expect(id("cited")?.textContent).toContain("Orders")
    await draw({ sources: sources() })
    expect(id("cited")?.textContent).toContain("orders")
  })

  it("lane M7 compact sets the shared small type on the whole section; the default doesn't", async () => {
    const small = TYPE.small.split(" ")[0]
    await draw({ sources: sources(), compact: true })
    expect(host.querySelector("[data-testid='g1e-answer-sources']")?.className).toContain(small)
    await draw({ sources: sources() })
    expect(host.querySelector("[data-testid='g1e-answer-sources']")?.className ?? "").not.toContain(small)
  })
})
