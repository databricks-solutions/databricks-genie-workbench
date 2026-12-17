// @vitest-environment jsdom
/**
 * SU-1 (b) (api 1.206): Setup shows the default asking group, its source and a field to change
 * it, beside the Act as block. An admin saves a name (only the new value is sent); the save's check says what is missing,
 * in words (steps, never SQL). A non-admin reads it only. Synthetic names only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { DefaultAskingGroupSetting } from "@/types"

const api = vi.hoisted(() => ({
  getGenieOneEvalDefaultAskingGroup: vi.fn(),
  saveGenieOneEvalDefaultAskingGroup: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { DefaultAskingGroupField } from "./DefaultAskingGroupField"
import { DEFAULT_GROUP_SOURCE_WORDS, DEFAULT_GROUP_NONE_TEXT } from "./default-asking-group-copy"

const SET_HERE: DefaultAskingGroupSetting = {
  group_name: "Synthetic Analysts", source: "app", set_by: "admin@corp.example", set_at: "2026-12-10T10:00:00Z",
  act_as: null, steps: [],
}
const FROM_YAML: DefaultAskingGroupSetting = { ...SET_HERE, source: "app_yaml", set_by: "app.yaml" }
const NONE: DefaultAskingGroupSetting = { group_name: null, source: "app", set_by: "admin@corp.example", set_at: null, act_as: null, steps: [] }
const STEP = "Genie One Eval's service principal can't act as Synthetic Analysts yet. In the account console, open the group and give the app's service principal Act as on it. The app can't do this step for you."

let host: HTMLDivElement
let root: Root
const byId = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const flush = () => act(async () => { await Promise.resolve(); await Promise.resolve() })

async function mount(admin: boolean) {
  await act(async () => { root.render(<DefaultAskingGroupField admin={admin} />) })
  await flush()
}

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
  Object.values(api).forEach((f) => f.mockReset())
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

describe("SU-1 (b): the default asking group, its source and a field to change it", () => {
  it("shows the current default and where it came from, in words", async () => {
    api.getGenieOneEvalDefaultAskingGroup.mockResolvedValue(SET_HERE)
    await mount(true)
    expect(byId("g1e-default-group-name")?.textContent).toBe("Synthetic Analysts")
    expect(byId("g1e-default-group-source")?.textContent).toBe("Set here by admin@corp.example")
    expect(DEFAULT_GROUP_SOURCE_WORDS.app_yaml).toBe("From app.yaml at install")
  })

  it("names the installer's starting value as such", async () => {
    api.getGenieOneEvalDefaultAskingGroup.mockResolvedValue(FROM_YAML)
    await mount(false)
    expect(byId("g1e-default-group-source")?.textContent).toBe(DEFAULT_GROUP_SOURCE_WORDS.app_yaml)
  })

  it("says so when no default is set", async () => {
    api.getGenieOneEvalDefaultAskingGroup.mockResolvedValue(NONE)
    await mount(true)
    expect(byId("g1e-default-group-name")?.textContent).toBe(DEFAULT_GROUP_NONE_TEXT)
  })

  it("an admin changes it: only the new name is sent, and the save's steps show in words", async () => {
    api.getGenieOneEvalDefaultAskingGroup.mockResolvedValue(SET_HERE)
    api.saveGenieOneEvalDefaultAskingGroup.mockResolvedValue({
      ...SET_HERE, group_name: "Synthetic Reviewers", act_as: { group_name: "Synthetic Reviewers", group_id: "1", app_can_act: "missing", you_can_act: "ok", fix: "manager_request", manager_request: null },
      steps: [STEP],
    })
    await mount(true)
    const input = byId("g1e-default-group-input") as HTMLInputElement
    const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!
    act(() => { setter.call(input, "Synthetic Reviewers"); input.dispatchEvent(new Event("input", { bubbles: true })) })
    await act(async () => { byId("g1e-default-group-save")!.click() })
    await flush()
    expect(api.saveGenieOneEvalDefaultAskingGroup).toHaveBeenCalledWith("Synthetic Reviewers")  // only the new name
    expect(byId("g1e-default-group-steps")?.textContent).toBe(STEP)
    expect(byId("g1e-default-group-steps")?.textContent).not.toMatch(/\b(GRANT|CREATE|SELECT)\b/)
  })

  it("a non-admin reads it and has no field", async () => {
    api.getGenieOneEvalDefaultAskingGroup.mockResolvedValue(SET_HERE)
    await mount(false)
    expect(byId("g1e-default-group-input")).toBeNull()
    expect(byId("g1e-default-group-save")).toBeNull()
    expect(byId("g1e-default-group-name")?.textContent).toBe("Synthetic Analysts")
  })
})
