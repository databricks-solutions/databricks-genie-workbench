// @vitest-environment jsdom
/**
 * one persona setup, embeddable.
 * - Optional setup opens on request. Only a confirmed empty registry means the asking group alone.
 * - Per persona, a guided checklist in setup order, each step with its live status, its reason in plain words (api 1.129
 *   reason codes) and Check again, which reads the setup again.
 * - Suggestions that can't be made say why and how to add a persona by hand.
 * - Why a run can't ask as the person, in words.
 * Behaviour only; the fixtures are the contract's shapes with synthetic names.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, expect, it, vi } from "vitest"
import type { PersonaSetupStatus } from "@/types"
import { SCOPE_EXAMPLE, SCOPE_ID } from "../fixtures-m3"
import { PERSONA_SUGGESTIONS, persona, registry, suggestionsEmpty } from "./fixtures-personas"
import { PERSONAS_LOAD_FAILED_TEXT } from "./personas-copy"

const api = vi.hoisted(() => ({
  getGenieOneEvalScope: vi.fn(),
  listGenieOneEvalScopePersonas: vi.fn(),
  listGenieOneEvalPersonaSuggestions: vi.fn(),
  upsertGenieOneEvalScopePersona: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { PersonaSetup } from "./PersonaSetup"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE_EXAMPLE })
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry() })
  api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: true, data: PERSONA_SUGGESTIONS })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const settle = async () => { for (let i = 0; i < 6; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) }) }
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const text = () => host.textContent ?? ""
async function render() {
  await act(async () => root.render(<PersonaSetup scopeId={SCOPE_ID} canEdit onForbidden={() => {}} />))
  await settle()
}
async function click(testId: string) {
  await act(async () => (q(testId) as HTMLElement).click())
  await settle()
}

const walked: PersonaSetupStatus = {  // the human's walk, after lane M22's backend: the members unread, the grant checked
  status: "unknown", probed_at: "2026-12-05T09:00:00Z",
  steps: [
    { step: "group", status: "ok", sql: null, reason: "members_unread" },
    { step: "assume", status: "unknown", sql: null, reason: "not_checked_yet" },
    { step: "data_grant", status: "ok", sql: null },
  ],
}

it("explains the effect of saving a persona in two lines before any save", async () => {
  await render()
  expect(q("g1e-personas-why")).toBeNull()
  await click("g1e-personas-choice-setup")
  const why = q("g1e-personas-why")
  expect(why?.querySelectorAll("p, li").length).toBe(2)
  expect(why?.textContent).toContain("Each saved persona adds its account group to every run")
  expect(why?.textContent).toContain("You must be a member of each group. The app needs Act as on each one.")
  expect(why!.compareDocumentPosition(q("g1e-personas-save-finance")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
})

it("with no persona saved, runs use only the asking group; opening setup doesn't change that", async () => {
  await render()
  expect(q("g1e-personas-choice-eval-only")).toBeNull()
  expect(q("g1e-personas-choice-setup")?.getAttribute("aria-expanded")).toBe("false")
  expect(q("g1e-personas-eval-only-state")?.textContent).toContain("Runs use the asking group only.")
  expect(host.querySelector('[role="alert"]')).toBeNull()
  expect(q("g1e-personas-suggestions")).toBeNull()
  expect(api.listGenieOneEvalPersonaSuggestions).not.toHaveBeenCalled()
  await click("g1e-personas-choice-setup")
  expect(q("g1e-personas-choice-setup")?.getAttribute("aria-expanded")).toBe("true")
  expect(api.upsertGenieOneEvalScopePersona).not.toHaveBeenCalled()
  expect(q("g1e-personas-suggestions")).not.toBeNull()
})

it("each persona's checklist runs in setup order, every step says why it couldn't be decided, and none says couldn't check for the group's sake", async () => {
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({ setup: walked })) })
  await render()
  const steps = [...host.querySelectorAll('[data-testid="g1e-personas-step"]')]
  expect(steps.map((s) => s.getAttribute("data-step"))).toEqual(["group", "data_grant", "assume"])
  expect(steps[0].textContent).toMatch(/members couldn't be read/)
  expect(steps[0].textContent).not.toContain("each run checks that")
  expect(steps[1].textContent).toContain("The group can read all checked data.")
  expect(steps[1].textContent).not.toMatch(/Couldn't check/)
  expect(q("g1e-personas-group-substeps-finance")?.querySelectorAll("li").length).toBe(2)  // create, then assign
})

it.each([
  ["lookup_refused", /can't list workspace groups\. Ask a workspace admin to check this group/],
  ["lookup_timeout", /took too long/],
  ["ambiguous", /More than one group/],
])("a group step undecided for %s says so in words", async (reason, words) => {
  const setup: PersonaSetupStatus = { ...walked, steps: [{ step: "group", status: "unknown", sql: null, reason }, ...walked.steps.slice(1)] }
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({ setup })) })
  await render()
  expect(q("g1e-personas-step-text-finance-group")?.textContent).toMatch(words)
  expect(q("g1e-personas-step-status-finance-group")?.textContent).toBe("Couldn't check")  // tried, never "not checked"
})

// an account group read as one, a workspace-local one as not, and an unread kind as
// couldn't check, with why. Never "isn't an account group" for a kind that wasn't read.
it.each([
  ["an account group", { status: "ok", reason: null }, "In place", /^The role group exists\.$/, null],
  ["a workspace-local group", { status: "missing", reason: "workspace_local" }, "Missing", /isn't an account group/, null],
  ["a kind not read", { status: "unknown", reason: "kind_unread" }, "Couldn't check", /Databricks didn't return the group type\. Ask an admin to verify it's an account group/, /isn't an account group/],
  ["a kind not known", { status: "unknown", reason: "unknown_kind" }, "Couldn't check", /Unrecognized group type\. Ask an admin to verify it's an account group/, /isn't an account group/],
  ["a refused lookup", { status: "unknown", reason: "lookup_refused" }, "Couldn't check", /can't list workspace groups\. Ask a workspace admin to check this group/, /isn't an account group/],
] as const)("the group step for %s", async (_name, group, word, words, never) => {
  const setup: PersonaSetupStatus = {
    ...walked, steps: [{ step: "group", sql: null, ...group } as PersonaSetupStatus["steps"][number], ...walked.steps.slice(1)] }
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({ setup })) })
  await render()
  expect(q("g1e-personas-step-status-finance-group")?.textContent).toBe(word)
  const text = q("g1e-personas-step-text-finance-group")?.textContent ?? ""
  expect(text).toMatch(words)
  if (never) expect(text).not.toMatch(never)
})

// a data grant the check read and found the role can't read is a step not done yet,
// never "Couldn't check"; a probe that failed still is.
it.each([
  ["missing", { status: "missing", sql: null, reason: null }, "Not done yet", /^The group lacks read access to at least one asset\. Ask the data owner for access\.$/],
  ["only the first 20 probed", { status: "unknown", sql: "unexpected SQL", reason: "too_many_assets" }, "Partly checked", /^Only the first 20 assets were checked\. Ask the data owners to verify the rest\.$/],
  ["a refused probe", { status: "unknown", sql: null, reason: "lookup_refused" }, "Couldn't check", /^Couldn't check what the role can read/],
  ["a future status", { status: "other", sql: "unexpected SQL", reason: null }, "Not checked", /^Couldn't check what the role can read\. Check again\.$/],
] as const)("the data grant step when %s", async (_name, data, word, words) => {
  const setup: PersonaSetupStatus = {
    ...walked,
    steps: walked.steps.map((s) => (s.step === "data_grant" ? { step: "data_grant", ...data } as PersonaSetupStatus["steps"][number] : s)),
  }
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({ setup })) })
  await render()
  expect(q("g1e-personas-step-status-finance-data_grant")?.textContent).toBe(word)
  expect(q("g1e-personas-step-text-finance-data_grant")?.textContent).toMatch(words)
  expect(q("g1e-personas-sql-finance-data_grant")).toBeNull()
  expect(text()).not.toContain("unexpected SQL")
})

it("L3-33 a persona shows one checked time: the Assume step's own, never also the read's \"just now\" (walk 3)", async () => {
  const setup: PersonaSetupStatus = {
    ...walked, probed_at: new Date().toISOString(),
    steps: walked.steps.map((s) => (s.step === "assume"
      ? { ...s, status: "ok", reason: undefined, checked_at: new Date(Date.now() - 7 * 60_000).toISOString() } as PersonaSetupStatus["steps"][number]
      : s)),
  }
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({ setup })) })
  await render()
  const item = q("g1e-personas-saved-finance")!
  expect((item.textContent?.match(/Checked /g) ?? []).length).toBe(1)
  expect(item.textContent).not.toMatch(/Checked just now/)
})

it("Check again reads the setup again, live", async () => {
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({ setup: walked })) })
  await render()
  const before = api.listGenieOneEvalScopePersonas.mock.calls.length
  await click("g1e-personas-check-again-finance")
  expect(api.listGenieOneEvalScopePersonas.mock.calls.length).toBe(before + 1)
})

it("suggestions that can't be made say why and how to add one by hand", async () => {
  api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: true, data: suggestionsEmpty("domains_unreadable") })
  await render()
  await click("g1e-personas-choice-setup")
  expect(q("g1e-personas-suggestions-reason")?.textContent).toMatch(/Domains list/)
  expect(q("g1e-personas-add-by-hand")?.textContent).toMatch(/Add a persona/)
})

it("says why a run can't ask as the person, and where they can", async () => {
  await render()
  expect(q("g1e-personas-as-me")?.textContent).toContain("Runs use group access")
  expect(q("g1e-personas-as-me")?.textContent).toMatch(/Chat/)
  expect(q("g1e-personas-as-me")?.textContent).toContain("clear each group's Genie One history")
  expect(text()).not.toMatch(/undefined|null/)
})

it("S6 a failed read of the saved personas says it failed, with Try again, and never claims there are none", async () => {
  api.listGenieOneEvalScopePersonas.mockRejectedValueOnce(new Error("boom"))
  await render()
  expect(text()).toContain(PERSONAS_LOAD_FAILED_TEXT)
  expect(q("g1e-personas-eval-only-state")).toBeNull()
  expect(q("g1e-personas-choice-setup")).toBeNull()
  expect(q("g1e-personas-add")).toBeNull()
  expect(api.listGenieOneEvalPersonaSuggestions).not.toHaveBeenCalled()
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona()) })
  await click("g1e-personas-saved-retry")
  expect(q("g1e-personas-saved-finance")?.textContent).toContain(persona().role_group)
  expect(q("g1e-personas-eval-only-state")).toBeNull()
})

it("S6 while the saved personas load, no choice is shown as made", async () => {
  api.listGenieOneEvalScopePersonas.mockReturnValue(new Promise(() => {}))
  await render()
  expect(q("g1e-personas-saved-loading")).not.toBeNull()
  expect(q("g1e-personas-eval-only-state")).toBeNull()
  expect(q("g1e-personas-choice-setup")).toBeNull()
  expect(api.listGenieOneEvalPersonaSuggestions).not.toHaveBeenCalled()
})

it.each([
  ["not built", { built: false }, "not-built"],
  ["empty payload", { built: true, data: null }, "error"],
  ["no list", { built: true, data: { scope_id: SCOPE_ID } }, "error"],
  ["wrong registry", { built: true, data: { ...registry(), scope_id: "elsewhere" } }, "error"],
  ["wrong persona", { built: true, data: registry(persona({ scope_id: "elsewhere" })) }, "error"],
] as const)("a %s registry is never the empty state and offers no edits", async (_name, result, state) => {
  api.listGenieOneEvalScopePersonas.mockResolvedValue(result)
  await render()
  expect(q(`g1e-personas-saved-${state}`)).not.toBeNull()
  expect(q("g1e-personas-eval-only-state")).toBeNull()
  expect(q("g1e-personas-choice-setup")).toBeNull()
  expect(q("g1e-personas-saved-finance")).toBeNull()
  expect(q("g1e-personas-add")).toBeNull()
  expect(api.listGenieOneEvalPersonaSuggestions).not.toHaveBeenCalled()
})

it("keeps a suggestion failure and retry visible without losing saved checks or the open editor", async () => {
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona()) })
  api.listGenieOneEvalPersonaSuggestions.mockRejectedValueOnce(new Error("details"))
  await render()
  await click("g1e-personas-edit-finance")
  expect(q("g1e-personas-suggestions-error")?.getAttribute("role")).toBe("alert")
  expect(q("g1e-personas-state-finance")?.textContent).toBe("Steps missing")
  await click("g1e-personas-suggestions-retry")
  expect(q("g1e-personas-suggestion-role-group")).not.toBeNull()
  expect((q("g1e-personas-form-name") as HTMLInputElement).value).toBe("Finance")
  expect(api.upsertGenieOneEvalScopePersona).not.toHaveBeenCalled()
})

it("a failed scope read keeps saved checks visible but no editing, and retries without another registry read", async () => {
  api.getGenieOneEvalScope.mockRejectedValueOnce(new Error("details"))
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona()) })
  await render()
  expect(q("g1e-personas-scope-error")?.textContent).toContain("Couldn't load the scope.")
  expect(q("g1e-personas-state-finance")?.textContent).toBe("Steps missing")
  expect(q("g1e-personas-edit-finance")).toBeNull()
  expect(q("g1e-personas-add")).toBeNull()
  await click("g1e-personas-scope-retry")
  expect(q("g1e-personas-edit-finance")).not.toBeNull()
  expect(api.listGenieOneEvalScopePersonas).toHaveBeenCalledTimes(1)
})

it("never lets an admin save another scope's suggestions", async () => {
  api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: true, data: { ...PERSONA_SUGGESTIONS, scope_id: "elsewhere" } })
  await render()
  await click("g1e-personas-choice-setup")
  expect(q("g1e-personas-suggestions-error")?.textContent).toContain("Couldn't load the suggested personas.")
  expect(q("g1e-personas-save-exec")).toBeNull()
  expect(q("g1e-personas-add")).not.toBeNull()
  expect(api.upsertGenieOneEvalScopePersona).not.toHaveBeenCalled()
})
