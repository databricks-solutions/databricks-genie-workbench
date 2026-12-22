// @vitest-environment jsdom
/**
 * 2026-12-22 (api 1.231): the person chooses an asking group from their own groups (GET /groups/mine), the default
 * marked; choosing one checks it. Typing a name stays for a failed or empty list and any other group. Synthetic names only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { GroupCheck, MyGroups } from "@/types"

const api = vi.hoisted(() => ({
  getAskingGroupChoice: vi.fn(),
  listMyGroups: vi.fn(),
  checkGenieOneEvalGroup: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { AskingGroupPicker, DEFAULT_MARK, TYPE_OTHER_TEXT } from "./AskingGroupPicker"
import { RunLaunchPanel } from "./RunLaunchPanel"
import { ASKING_LINE_NONE } from "@/lib/genie-one-eval-asking"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const MINE: MyGroups = { groups: [{ name: "eval-readers", group_id: "22" }, { name: "Finance-Analysts", group_id: "11" }], default: "Finance-Analysts" }
const ready = (name: string): GroupCheck => ({ name, group_id: "11", status: "ready", member: true, you_can_act: "ok", app_can_act: "ok" })
const q = <T extends HTMLElement = HTMLElement>(id: string) => host.querySelector<T>(`[data-testid="${id}"]`)
const flush = () => act(async () => { await new Promise((r) => setTimeout(r, 0)) })
async function choose(value: string) {
  const select = q<HTMLSelectElement>("g1e-asking-group-select")!
  await act(async () => {
    select.value = value
    select.dispatchEvent(new Event("change", { bubbles: true }))
  })
  await flush()
}

describe("the picker lists the person's own groups", () => {
  it("lists them with the default marked and chosen; choosing one checks it", async () => {
    const check = vi.fn(async (name: string) => ready(name))
    const onChecked = vi.fn()
    await act(async () => root.render(<AskingGroupPicker check={check} listGroups={async () => MINE} onChecked={onChecked} />))
    await flush()
    const select = q<HTMLSelectElement>("g1e-asking-group-select")!
    expect([...select.options].map((o) => o.textContent)).toEqual(
      ["Choose a group", "eval-readers", `Finance-Analysts${DEFAULT_MARK}`, TYPE_OTHER_TEXT])
    expect(select.value).toBe("Finance-Analysts")
    expect(q("g1e-asking-group-name")).toBeNull()
    expect(check).not.toHaveBeenCalled()  // the default is shown, not checked until asked

    await choose("eval-readers")
    expect(check).toHaveBeenCalledWith("eval-readers")
    expect(onChecked).toHaveBeenCalledWith(expect.objectContaining({ name: "eval-readers" }))
    expect(q("g1e-asking-group-result")).not.toBeNull()
  })

  it("the group the run already uses is the one chosen", async () => {
    await act(async () => root.render(<AskingGroupPicker check={vi.fn()} listGroups={async () => MINE} defaultName="eval-readers" />))
    await flush()
    expect(q<HTMLSelectElement>("g1e-asking-group-select")!.value).toBe("eval-readers")
  })

  it("another group can be typed, and the list chosen from again", async () => {
    await act(async () => root.render(<AskingGroupPicker check={vi.fn()} listGroups={async () => MINE} />))
    await flush()
    await choose("\u0000type")
    expect(q("g1e-asking-group-select")).toBeNull()
    expect(q<HTMLInputElement>("g1e-asking-group-name")!.value).toBe("")
    await act(async () => q("g1e-asking-group-from-list")!.click())
    expect(q("g1e-asking-group-select")).not.toBeNull()
  })

  it.each([
    ["fails", () => Promise.reject(new Error("down"))],
    ["is empty", async () => ({ groups: [], default: null })],
  ])("when the list %s, the person types a name, as before", async (_case, listGroups) => {
    await act(async () => root.render(<AskingGroupPicker check={vi.fn()} listGroups={listGroups as () => Promise<MyGroups>} />))
    await flush()
    expect(q("g1e-asking-group-select")).toBeNull()
    expect(q("g1e-asking-group-name")).not.toBeNull()
  })

  it("a group the run uses that isn't in the list stays typed", async () => {
    await act(async () => root.render(<AskingGroupPicker check={vi.fn()} listGroups={async () => MINE} defaultName="other-team" />))
    await flush()
    expect(q<HTMLInputElement>("g1e-asking-group-name")!.value).toBe("other-team")
    expect(q("g1e-asking-group-from-list")).not.toBeNull()
  })
})

describe("Start run waits for a group when the server has none", () => {
  const SET = { ref: "main.demo.finance__b1", name: "finance v1", scope: null, kind: null, question_count: 1, version: null, error: null }
  const panel = () => (
    <RunLaunchPanel questionSets={[SET]} loading={false} loadError={null} canStart starting={false} startError={null}
      startErrorText={null} onRetry={() => {}} onStart={() => {}} />
  )

  it("with no group, Start run is off and says why; choosing one turns it on", async () => {
    api.getAskingGroupChoice.mockResolvedValue(null)
    api.listMyGroups.mockResolvedValue({ groups: [{ name: "eval-readers", group_id: "22" }], default: null })
    api.checkGenieOneEvalGroup.mockImplementation(async (name: string) => ready(name))
    await act(async () => root.render(panel()))
    await flush()
    expect(q("g1e-launch-asking-line")?.textContent).toBe(ASKING_LINE_NONE)
    expect(q<HTMLButtonElement>("g1e-runs-start")!.disabled).toBe(true)

    await choose("eval-readers")
    expect(q<HTMLButtonElement>("g1e-runs-start")!.disabled).toBe(false)
    expect(q("g1e-launch-asking-line")?.textContent).toBe("This run will ask Genie One as eval-readers.")
  })

  it("with the server's default group, Start run is on and the group is shown chosen", async () => {
    api.getAskingGroupChoice.mockResolvedValue({ name: "eval-readers", group_id: "22", source: "default" })
    api.listMyGroups.mockResolvedValue({ groups: [{ name: "eval-readers", group_id: "22" }], default: "eval-readers" })
    await act(async () => root.render(panel()))
    await flush()
    expect(q<HTMLButtonElement>("g1e-runs-start")!.disabled).toBe(false)
    expect(q<HTMLSelectElement>("g1e-asking-group-select")!.value).toBe("eval-readers")
  })

  it("when the server's choice can't be read, the start decides, as before", async () => {
    api.getAskingGroupChoice.mockRejectedValue(new Error("down"))
    api.listMyGroups.mockRejectedValue(new Error("down"))
    await act(async () => root.render(panel()))
    await flush()
    expect(q("g1e-launch-asking-line")).toBeNull()
    expect(q<HTMLButtonElement>("g1e-runs-start")!.disabled).toBe(false)
  })
})
