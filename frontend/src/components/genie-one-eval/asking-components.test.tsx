// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"

import type { ActAsRow, AskingRun, GroupCheck } from "@/types"
import { ActAsRows } from "./ActAsRows"
import { AskingGroupPicker } from "./AskingGroupPicker"
import { AskingRuns } from "./AskingRuns"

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

const q = (id: string) => host.querySelector(`[data-testid="${id}"]`) as HTMLElement | null

const ROW: ActAsRow = {
  group_name: "finance-analysts",
  group_id: "1234",
  app_can_act: "missing",
  you_can_act: "ok",
  fix: "manager_request",
  manager_request: {
    to: "the manager of `finance-analysts`, or an account admin",
    subject: "Please let Genie One Eval act as finance-analysts",
    what: "what", why: "why", permissions_url: "https://workspace.example.com/groups/1234",
    app_name: "Genie One Eval", person_name: "Me", one_command: "databricks api get",
  },
}

describe("AskingGroupPicker", () => {
  it("checks the named group and says the result in words", async () => {
    const answer: GroupCheck = {
      name: "finance-analysts", group_id: "1234", status: "ready", member: true,
      you_can_act: "ok", app_can_act: "ok", manager_request: null,
    }
    const check = vi.fn(async () => answer)
    const onChecked = vi.fn()
    await act(async () => root.render(<AskingGroupPicker check={check} onChecked={onChecked} />))
    expect(q("g1e-asking-group-learn-more")?.getAttribute("href")).toContain("docs.databricks.com")

    const input = q("g1e-asking-group-name") as HTMLInputElement
    await act(async () => {
      const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")?.set
      setter?.call(input, "finance-analysts")
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await act(async () => (q("g1e-asking-group-check") as HTMLButtonElement).click())

    expect(check).toHaveBeenCalledWith("finance-analysts")
    expect(onChecked).toHaveBeenCalledWith(answer)
    expect(q("g1e-asking-group-result")?.textContent).toBe("Ready: you're a member of finance-analysts, and Genie One Eval can act as it.")
  })

  it("editing the name after a check tells the parent, so the checked group no longer stands", async () => {
    const onEdit = vi.fn()
    await act(async () => root.render(<AskingGroupPicker check={vi.fn()} onEdit={onEdit} defaultName="a" />))
    const input = q("g1e-asking-group-name") as HTMLInputElement
    await act(async () => {
      const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")?.set
      setter?.call(input, "ab")
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    expect(onEdit).toHaveBeenCalled()
  })

  it("says the check couldn't be made when the read fails", async () => {
    const check = vi.fn(async () => { throw new Error("down") })
    await act(async () => root.render(<AskingGroupPicker check={check} defaultName="finance-analysts" />))
    await act(async () => (q("g1e-asking-group-check") as HTMLButtonElement).click())
    expect(q("g1e-asking-group-failed")?.textContent).toContain("couldn't be checked")
  })
})

describe("ActAsRows", () => {
  it("shows two rows per group and the manager request as the Fix on the side that isn't ok", async () => {
    await act(async () => root.render(<ActAsRows rows={[ROW]} />))
    expect(q("g1e-act-as-app-finance-analysts")?.dataset.state).toBe("missing")
    expect(q("g1e-act-as-you-finance-analysts")?.dataset.state).toBe("ok")
    expect(q("g1e-act-as-app-finance-analysts-fix")).not.toBeNull()
    expect(q("g1e-act-as-you-finance-analysts-fix")).toBeNull()
  })

  it("copying the request acknowledges it for this session: Waiting for its manager", async () => {
    const writeText = vi.fn(async () => undefined)
    Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true })
    await act(async () => root.render(<ActAsRows rows={[ROW]} />))
    await act(async () => (q("g1e-act-as-app-finance-analysts-fix") as HTMLButtonElement).click())
    await act(async () => (q("g1e-act-as-app-finance-analysts-copy") as HTMLButtonElement).click())
    expect(writeText).toHaveBeenCalled()
    expect(q("g1e-act-as-app-finance-analysts-waiting")?.textContent).toBe("Waiting for its manager")
  })
})

describe("GenieOneLink carries the asking group as aid", () => {
  it("adds aid to the link's href when a group is given, and leaves it alone when none is", async () => {
    const { GenieOneLink } = await import("./QuestionTable")
    const href = "https://workspace.example.com/one/chat/threads/abc?o=9"
    await act(async () => root.render(
      <>
        <GenieOneLink href={href} state="live" testId="with" groupId="1234" />
        <GenieOneLink href={href} state="live" testId="without" />
      </>))
    expect(new URL(q("with")?.getAttribute("href") ?? "").searchParams.get("aid")).toBe("1234")
    expect(new URL(q("with")?.getAttribute("href") ?? "").searchParams.get("o")).toBe("9")
    expect(new URL(q("without")?.getAttribute("href") ?? "").searchParams.has("aid")).toBe(false)
  })
})

describe("AskingGroupLine: which group the run will ask as, before it starts", () => {
  it("says the server's choice in words: the group the scope last asked as, or the shared default group", async () => {
    const { AskingGroupLine } = await import("./AskingGroupLine")
    const read = vi.fn(async () => ({ name: "finance-analysts", group_id: "1234", source: "chosen" as const }))
    await act(async () => root.render(<AskingGroupLine questionSetRef="main.genie_one_eval.benchmark_finance__b1" read={read} />))
    expect(read).toHaveBeenCalledWith("main.genie_one_eval.benchmark_finance__b1")
    expect(q("g1e-asking-group-line-words")?.textContent)
      .toBe("This run will ask Genie One as finance-analysts, the group this scope last asked as.")
  })

  it("says no group yet, when the server has none", async () => {
    const { AskingGroupLine } = await import("./AskingGroupLine")
    const { ASKING_LINE_NONE } = await import("@/lib/genie-one-eval-asking")
    await act(async () => root.render(<AskingGroupLine questionSetRef="ref" read={async () => null} />))
    await act(async () => Promise.resolve())
    expect(q("g1e-asking-group-line-words")?.textContent).toBe(ASKING_LINE_NONE)
  })

  it("reads nothing without a question set, and renders nothing", async () => {
    const { AskingGroupLine } = await import("./AskingGroupLine")
    const read = vi.fn(async () => null)
    await act(async () => root.render(<AskingGroupLine questionSetRef={null} read={read} />))
    expect(read).not.toHaveBeenCalled()
    expect(q("g1e-asking-group-line")).toBeNull()
  })

  it("a checked group replaces the line and goes up; editing the name lets the server choose again", async () => {
    const { AskingGroupLine } = await import("./AskingGroupLine")
    const onAskingGroup = vi.fn()
    const read = vi.fn(async () => ({ name: "default-role", group_id: "9", source: "default" as const }))
    await act(async () => root.render(<AskingGroupLine questionSetRef="ref" read={read} onAskingGroup={onAskingGroup} />))
    await act(async () => (q("g1e-asking-group-change") as HTMLButtonElement).click())
    const input = host.querySelector('[data-testid="g1e-asking-group-name"]') as HTMLInputElement
    await act(async () => {
      const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")?.set
      setter?.call(input, "ops-team")
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    expect(onAskingGroup).toHaveBeenLastCalledWith(null)
    expect(q("g1e-asking-group-line-words")?.textContent)
      .toBe("This run will ask Genie One as default-role, the shared default group.")
  })
})

describe("AskingRuns", () => {
  it("lists each asking run with its page link, its error in words, and the Genie One link with aid", async () => {
    const runs: AskingRun[] = [
      { group_name: "finance-analysts", group_id: "1234", asking_run_id: "77",
        run_page_url: "https://workspace.example.com/jobs/runs/77", status: "failed", error: "asking run 77 failed: no access" },
    ]
    await act(async () => root.render(<AskingRuns runs={runs} openUrl="https://workspace.example.com/one/chat/threads/abc?o=9" />))
    expect(q("g1e-asking-run-link")?.getAttribute("href")).toBe("https://workspace.example.com/jobs/runs/77")
    // CV1 F: the asking run is its group's own job run, labelled inside this block (not a second "Job run" link).
    expect(q("g1e-asking-run-link")?.textContent).toBe("Asked as finance-analysts (its own job run)")
    expect(q("g1e-asking-run-error")?.textContent).toBe("asking run 77 failed: no access")
    const genieOne = q("g1e-asking-run-genie-one")?.getAttribute("href") ?? ""
    expect(new URL(genieOne).searchParams.get("aid")).toBe("1234")
  })

  it("W78 (F-120 10.3, Lighthouse heading-order): its heading is an h2, a section of the run page under its h1", async () => {
    const runs: AskingRun[] = [{ group_name: "finance-analysts", group_id: "1234", asking_run_id: "77", run_page_url: null,
      status: "succeeded", error: null }]
    await act(async () => root.render(<AskingRuns runs={runs} />))
    expect(q("g1e-asking-runs")?.querySelector("h2")?.textContent).toBe("Asking runs")
    expect(q("g1e-asking-runs")?.querySelector("h3")).toBeNull()
  })

  it("renders nothing with no asking runs", async () => {
    await act(async () => root.render(<AskingRuns runs={[]} />))
    expect(q("g1e-asking-runs")).toBeNull()
  })
})
