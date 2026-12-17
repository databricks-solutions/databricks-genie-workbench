// @vitest-environment jsdom
/**
 * F-098, slice 5's increment 5.1: the Setup page's Personas section. AC-WI-M3-21.3's "is shown" is this
 * section: the scope's suggestions, its saved personas, and each one's setup status, step by
 * step, with the SQL to copy for a missing step. Assume reads unknown until a run checks it (AC-WI-M3-21.4 restated).
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { displayProblems } from "@/lib/genie-one-eval-display"
import { SCOPE_EXAMPLE, SCOPE_ID, SCOPE_SUMMARY_EXAMPLE } from "../fixtures-m3"
import { findings, primaries, screenText } from "../v2/quality-rules"
import {
  GRANT_SQL, OLD_CREATE_GROUP_SQL, PERSONA_SUGGESTIONS, SETUP_MISSING, SETUP_SHARED, SETUP_WORKSPACE_LOCAL, assumeChecked,
  persona, registry, suggestionsEmpty,
} from "./fixtures-personas"
import {
  ADMIN_ONLY_TEXT, DOMAIN_OUTSIDE_SCOPE_TEXT, NON_ADMIN_TEXT, SQL_NEVER_RUN_TEXT, SUGGESTIONS_REASON_TEXT,
} from "./personas-copy"

const api = vi.hoisted(() => ({
  listGenieOneEvalScopes: vi.fn(),
  getGenieOneEvalScope: vi.fn(),
  listGenieOneEvalScopePersonas: vi.fn(),
  listGenieOneEvalPersonaSuggestions: vi.fn(),
  upsertGenieOneEvalScopePersona: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { PersonasSection } from "./PersonasSection"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [SCOPE_SUMMARY_EXAMPLE, { ...SCOPE_SUMMARY_EXAMPLE, scope_id: "sales-pipeline" }] })
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE_EXAMPLE })
  api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry() })
  api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: true, data: PERSONA_SUGGESTIONS })
  api.upsertGenieOneEvalScopePersona.mockImplementation(async (_scope: string, id: string) => ({ built: true, data: persona({ persona_id: id }) }))
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const settle = async () => { for (let i = 0; i < 6; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) }) }
async function render(admin: boolean | undefined = true, onForbidden = () => {}, now?: number) {
  await act(async () => root.render(<PersonasSection admin={admin} onForbidden={onForbidden} now={now} />))
  await settle()
  await choosePersonas()
}
/** Setup is optional for a scope with no saved personas. */
async function choosePersonas() {
  const setup = host.querySelector<HTMLButtonElement>('[data-testid="g1e-personas-choice-setup"]')
  if (setup?.getAttribute("aria-expanded") === "false") {
    await act(async () => setup.click())
    await settle()
  }
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const qa = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)]
const textOf = (testId: string) => q(testId)?.textContent ?? null
async function click(testId: string) {
  await act(async () => (q(testId) as HTMLButtonElement).click())
  await settle()
}
async function type(testId: string, value: string) {
  const input = q(testId) as HTMLInputElement
  const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!
  await act(async () => {
    setter.call(input, value)
    input.dispatchEvent(new Event("input", { bubbles: true }))
  })
}
/** Every text node, one per line, code included (the gate's readAloud). */
function readAloud(el: HTMLElement): string {
  const parts: string[] = []
  const walker = document.createTreeWalker(el, NodeFilter.SHOW_TEXT)
  for (let n = walker.nextNode(); n; n = walker.nextNode()) if (n.textContent?.trim()) parts.push(n.textContent.trim())
  return parts.join("\n")
}
/** What a person reads: the gate's two rules, over the section as rendered. */
const problems = () => [...findings(screenText(host)), ...displayProblems(readAloud(host))]

describe("wi_m3_21 the Setup page's Personas section (F-098)", () => {
  it("wi_m3_21 the scope chooser lists the scopes and reads the chosen scope's personas", async () => {
    api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [
      { ...SCOPE_SUMMARY_EXAMPLE, name: "Finance revenue" },
      { ...SCOPE_SUMMARY_EXAMPLE, scope_id: "sales-pipeline", name: "Sales pipeline" },
    ] })
    await render()
    const select = q("g1e-personas-scope") as HTMLSelectElement
    expect([...select.options].map((o) => o.value)).toEqual([SCOPE_ID, "sales-pipeline"])
    expect([...select.options].map((o) => o.textContent)).toEqual(["Finance revenue", "Sales pipeline"])
    expect(api.listGenieOneEvalScopePersonas).toHaveBeenLastCalledWith(SCOPE_ID)
    expect(api.listGenieOneEvalPersonaSuggestions).toHaveBeenLastCalledWith(SCOPE_ID)
    const scope_id = "sales-pipeline"
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: {
      ...SCOPE_EXAMPLE, scope_id, definition: { ...SCOPE_EXAMPLE.definition, scope_id, name: "Sales pipeline" },
      resolution: null, readiness: null, plan: null,
    } })
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: { ...registry(), scope_id } })
    api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: true, data: { ...suggestionsEmpty("no_domains"), scope_id } })
    await act(async () => {
      select.value = "sales-pipeline"
      select.dispatchEvent(new Event("change", { bubbles: true }))
    })
    await settle()
    expect(api.listGenieOneEvalPersonaSuggestions).toHaveBeenCalledTimes(1)
    expect(q("g1e-personas-suggestion")).toBeNull()
    await choosePersonas()  // each scope's own choice
    expect(api.listGenieOneEvalScopePersonas).toHaveBeenLastCalledWith("sales-pipeline")
    expect(api.listGenieOneEvalPersonaSuggestions).toHaveBeenLastCalledWith("sales-pipeline")
  })

  it("wi_m3_21 no scope yet says so in words, with nothing to choose", async () => {
    api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [] })
    await render()
    expect(q("g1e-personas-scope")).toBeNull()
    expect(textOf("g1e-personas-no-scopes")).toBe("No scope yet. Create a scope, then set up its personas here.")
  })

  it("wi_m3_21 each suggestion shows its kind and its proposed role group (AC-WI-M3-21.1)", async () => {
    await render()
    const rows = qa("g1e-personas-suggestion")
    expect(rows.map((r) => r.getAttribute("data-kind"))).toEqual(["domain", "exec", "outsider"])
    expect(rows.map((r) => r.querySelector("[data-testid='g1e-personas-suggestion-kind']")?.textContent)).toEqual([
      // A domain by its tag key (the fixtures' "finance"), never the scope's stored name.
      "One domain: finance", "Exec: spans every suggested domain", "Outsider: no domain, no grants",
    ])
    expect(rows.map((r) => r.querySelector("[data-testid='g1e-personas-suggestion-role-group']")?.textContent)).toEqual(
      PERSONA_SUGGESTIONS.suggestions.map((s) => `Proposed role group ${s.proposed_role_group}`))
  })

  it("wi_m3_21 an admin saves a suggestion through upsertScopePersona, and the saved list is read again", async () => {
    await render()
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona()) })
    await click("g1e-personas-save-exec")
    expect(api.upsertGenieOneEvalScopePersona).toHaveBeenCalledWith(SCOPE_ID, "exec", {
      name: "Executive", role_group: "genie-eval-finance-revenue-exec", description: null, domains: ["finance"],
    })
    expect(api.listGenieOneEvalScopePersonas).toHaveBeenCalledTimes(2)
    expect(q("g1e-personas-saved-finance")).not.toBeNull()
    // A suggestion already saved reads Saved, not a second save.
    expect(q("g1e-personas-save-finance")).toBeNull()
    expect(textOf("g1e-personas-suggestion-saved-finance")).toBe("Saved")
  })

  it("wi_m3_21 a non-admin's 403 on save shows the contract's words and leaves the page as it is (AC-WI-M3-21.5)", async () => {
    const onForbidden = vi.fn()
    api.upsertGenieOneEvalScopePersona.mockRejectedValue(new ApiError("Only a workspace admin can edit personas.", 403))
    await render(undefined, onForbidden)
    await click("g1e-personas-save-finance")
    expect(textOf("g1e-personas-suggestion-error-finance")).toBe(ADMIN_ONLY_TEXT)
    expect(ADMIN_ONLY_TEXT).toBe("Only a workspace admin can edit personas.")
    expect(onForbidden).not.toHaveBeenCalled()
  })

  it("wi_m3_21 a known non-admin reads the personas without save or add, and says who edits them", async () => {
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona()) })
    await render(false)
    expect(textOf("g1e-personas-non-admin")).toBe(NON_ADMIN_TEXT)
    expect(q("g1e-personas-save-exec")).toBeNull()
    expect(q("g1e-personas-add")).toBeNull()
    expect(q("g1e-personas-edit-finance")).toBeNull()
    expect(q("g1e-personas-saved-finance")).not.toBeNull()
  })

  for (const reason of ["domains_unreadable", "no_domains"] as const) {
    it(`wi_m3_21 ${reason}: one plain sentence, and a persona can still be added by hand (AC-WI-M3-21.2)`, async () => {
      api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: true, data: suggestionsEmpty(reason) })
      await render()
      expect(qa("g1e-personas-suggestion")).toHaveLength(0)
      expect(textOf("g1e-personas-suggestions-reason")).toBe(SUGGESTIONS_REASON_TEXT[reason])
      expect(host.textContent).not.toContain(reason)
      expect(q("g1e-personas-add")).not.toBeNull()
      expect(problems()).toEqual([])
    })
  }

  it("wi_m3_21 a persona whose role group is missing shows each step's state, the data grant's SQL to copy, which the app never runs (AC-WI-M3-21.3)", async () => {
    const writeText = vi.fn(async () => {})
    Object.assign(navigator, { clipboard: { writeText } })
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona()) })
    await render()
    expect(textOf("g1e-personas-state-finance")).toBe("Steps missing")
    const steps = qa("g1e-personas-step").filter((s) => s.closest("[data-testid='g1e-personas-saved-finance']"))
    expect(steps.map((s) => [s.getAttribute("data-step"), s.getAttribute("data-status")])).toEqual([
      ["group", "missing"], ["data_grant", "missing"], ["assume", "unknown"],
    ])
    expect(q("g1e-personas-sql-finance-data_grant")?.textContent).toContain(GRANT_SQL)
    expect(q("g1e-personas-sql-finance-assume")).toBeNull()
    expect(textOf("g1e-personas-never-run-finance")).toBe(SQL_NEVER_RUN_TEXT)
    expect(SQL_NEVER_RUN_TEXT).toContain("Copy only")
    expect(SQL_NEVER_RUN_TEXT).toContain("every group member read access to the whole schema")
    await act(async () => (q("g1e-personas-sql-finance-data_grant")!.querySelector("button") as HTMLButtonElement).click())
    expect(writeText).toHaveBeenCalledWith(GRANT_SQL)
    // Copying is all the app does with it: no other call is made.
    expect(api.upsertGenieOneEvalScopePersona).not.toHaveBeenCalled()
  })

  // api 1.79: a persona's role is an account group, made in the account console;
  // CREATE GROUP makes a workspace-local group, which Unity Catalog can't grant to. The group step never shows SQL.
  it("wi_m3_21 a missing role group says to create an account group in the account console, with no SQL", async () => {
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona()) })
    await render()
    expect(textOf("g1e-personas-step-status-finance-group")).toBe("Missing")
    expect(textOf("g1e-personas-step-text-finance-group")).toBe(
      "No group with this name was found in this workspace. Ask an admin to check the account group.")
    expect([...q("g1e-personas-group-substeps-finance")!.querySelectorAll("li")].map((el) => el.textContent)).toEqual([
      "In the account console, under User management → Groups, find or create an account group with this exact name.",
      "Under Workspaces → Permissions, assign it to this workspace.",
    ])
    expect(host.textContent).not.toContain("no members")
    expect(host.textContent).toContain("You must be a member of each group.")
    expect(q("g1e-personas-sql-finance-group")).toBeNull()
    expect(host.textContent).not.toContain("CREATE GROUP")
    expect(problems()).toEqual([])
  })

  it("wi_m3_21 a workspace-local group requires an account group; never suggest deleting the existing one", async () => {
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({ setup: SETUP_WORKSPACE_LOCAL })) })
    await render()
    expect(textOf("g1e-personas-state-finance")).toBe("Steps missing")
    expect(textOf("g1e-personas-step-status-finance-group")).toBe("Missing")
    expect(textOf("g1e-personas-step-text-finance-group")).toBe(
      "This group exists only in this workspace. It isn't an account group, so Unity Catalog can't grant it access. Ask an admin to use an account group.")
    expect(textOf("g1e-personas-group-substeps-finance")).toContain("find or create an account group with this exact name")
    expect(host.textContent).not.toMatch(/delete it|no members/i)
    expect(q("g1e-personas-sql-finance-group")).toBeNull()
    expect(host.textContent).not.toContain("workspace_local")
    expect(host.textContent).not.toContain("CREATE GROUP")
    expect(problems()).toEqual([])
  })

  it("wi_m3_21 a group step that carries SQL, as an older backend sent, never shows it", async () => {
    for (const reason of [undefined, "workspace_local"]) {
      const setup = { ...SETUP_MISSING, steps: SETUP_MISSING.steps.map((s) => s.step === "group" ? { ...s, sql: OLD_CREATE_GROUP_SQL, reason } : s) }
      api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({ setup })) })
      await act(async () => root.unmount())
      root = createRoot(host)
      await render()
      expect(q("g1e-personas-sql-finance-group")).toBeNull()
      expect(textOf("g1e-personas-group-substeps-finance")).toContain("create an account group")
      expect(host.textContent).not.toContain("CREATE GROUP")
    }
  })

  it("wi_m3_21 Assume reads not checked; a run needs Act as but an absent result doesn't prove it's missing", async () => {
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona()) })
    await render()
    expect(textOf("g1e-personas-step-status-finance-assume")).toBe("Not checked")
    expect(textOf("g1e-personas-step-text-finance-assume"))
      .toBe("No result recorded here. To run, the app must be able to act as this group.")
    expect(q("g1e-personas-step-checked-finance-assume")).toBeNull()  // no run has checked it: no time shown
  })

  // AC-WI-M3-21.4 restated (Q-01, api 1.76): the evaluation job's last check, with when it ran.
  const NOW = Date.parse("2026-11-24T09:00:00Z")  // 30 min after the fixtures' checked_at

  it("wi_m3_21 Assume checked by a run reads in place, with when it was checked", async () => {
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({ setup: assumeChecked({ status: "ok" }) })) })
    await render(true, () => {}, NOW)
    expect(textOf("g1e-personas-state-finance")).toBe("Checks passed")
    expect(textOf("g1e-personas-step-status-finance-assume")).toBe("Passed last check")
    expect(textOf("g1e-personas-step-text-finance-assume")).toBe("The app could act as this group at the last check.")
    expect(textOf("g1e-personas-step-checked-finance-assume")).toBe("Checked 30 min ago")
    expect(problems()).toEqual([])
  })

  it("wi_m3_21 a refused Assume says to grant it on the group, with no SQL", async () => {
    // Even if a backend sent SQL with it, Assume is granted in the account console: no SQL is shown for it.
    const setup = assumeChecked({ status: "missing", reason: "assume_refused", sql: "GRANT ASSUME ON GROUP x" })
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({ setup })) })
    await render(true, () => {}, NOW)
    expect(textOf("g1e-personas-state-finance")).toBe("Steps missing")
    expect(textOf("g1e-personas-step-status-finance-assume")).toBe("Missing")
    expect(textOf("g1e-personas-step-text-finance-assume")).toBe(
      "The app couldn't act as this group at the last check. Ask the group manager to verify access.")
    expect(textOf("g1e-personas-step-checked-finance-assume")).toBe("Checked 30 min ago")
    expect(q("g1e-personas-sql-finance-assume")).toBeNull()
    expect(q("g1e-personas-never-run-finance")).toBeNull()
    expect(host.textContent).not.toContain("assume_refused")
    expect(host.textContent).not.toContain("GRANT ASSUME")
    expect(problems()).toEqual([])
  })

  it("wi_m3_21 a check that couldn't run says so, never not checked or in place", async () => {
    const setup = assumeChecked({ status: "unknown", reason: "check_failed:OSError" })
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({ setup })) })
    await render(true, () => {}, NOW)
    expect(textOf("g1e-personas-state-finance")).toBe("Not fully checked")
    expect(textOf("g1e-personas-step-status-finance-assume")).toBe("Couldn't check")
    expect(textOf("g1e-personas-step-text-finance-assume")).toBe(
      "The last check failed. Ask the group manager to verify whether the app can act as this group.")
    expect(textOf("g1e-personas-step-checked-finance-assume")).toBe("Checked 30 min ago")
    expect(host.textContent).not.toContain("check_failed")
    expect(host.textContent).not.toContain("OSError")
    expect(problems()).toEqual([])
  })

  // The app acts as the group. The asking group is not the grantee.
  const flowOf = (personaId: string) => qa(`g1e-personas-assume-flow-step-${personaId}`).map((li) => li.textContent)
  const FLOW_NAMED = [
    "In Workspace settings, open Identity and access → Groups, then the role group.",
    "Open Permissions, then Grant access.",
    "Choose the app's service principal.",
    "Pick Assume, then Save.",
    "Allow a few minutes for access to take effect.",
  ]

  it("wi_m3_21 a refused Assume names the app as the recipient and who can grant it", async () => {
    const setup = assumeChecked({ status: "missing", reason: "assume_refused" })
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({ setup })) })
    await render(true, () => {}, NOW)
    expect(flowOf("finance")).toEqual(FLOW_NAMED)
    expect(host.textContent).not.toContain("Choose the asking group.")
    expect(q("g1e-personas-assume-flow-finance")?.tagName).toBe("OL")
    expect(textOf("g1e-personas-assume-console-finance")).toBe(
      "Or do the same in the account console, under User management → Groups.")
    expect(textOf("g1e-personas-assume-who-finance")).toBe(
      "Only the group's managers or an account admin can grant it.")
    expect(q("g1e-personas-sql-finance-assume")).toBeNull()
    expect(host.textContent).not.toMatch(/GRANT|SELECT|CREATE/)
    expect(problems()).toEqual([])
    expect(primaries(host)).toEqual([])
  })

  it("wi_m3_21 the grant flow shows whenever Assume isn't in place, never when it is", async () => {
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(
      persona({ setup: assumeChecked({ status: "ok" }) }),
      persona({ persona_id: "failed", setup: assumeChecked({ status: "unknown", reason: "check_failed:OSError" }) }),
      persona({ persona_id: "unchecked", setup: SETUP_MISSING })) })
    await render(true, () => {}, NOW)
    expect(q("g1e-personas-assume-flow-finance")).toBeNull()
    expect(q("g1e-personas-assume-who-finance")).toBeNull()
    expect(flowOf("failed")).toEqual(FLOW_NAMED)
    expect(flowOf("unchecked")).toEqual(FLOW_NAMED)
    expect(problems()).toEqual([])
    expect(primaries(host)).toEqual([])
  })

  it("wi_m3_21 a shared role warns not to run until an admin confirms it, without promising an automatic stop", async () => {
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({ setup: SETUP_SHARED })) })
    await render()
    expect(textOf("g1e-personas-state-finance")).toBe("Shared role")
    expect(textOf("g1e-personas-shared-finance")).toContain("Do not run until a workspace admin confirms this group is for evaluation only.")
    expect(textOf("g1e-personas-shared-finance")).toContain("whole group's Genie One history")
    expect(q("g1e-personas-shared-finance")?.closest("details")).toBeNull()
    expect(q("g1e-personas-never-run-finance")).toBeNull()
  })

  it("wi_m3_21 a persona not checked yet, or a step status a newer backend sends, never reads as in place", async () => {
    const odd = { ...SETUP_SHARED, status: "ok" as const, steps: [{ step: "group" as const, status: "later" as never, sql: null }] }
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona({ setup: null }), persona({ persona_id: "odd", setup: odd })) })
    await render()
    expect(textOf("g1e-personas-not-checked-finance")).toBe("Setup hasn't been checked yet.")
    expect(textOf("g1e-personas-step-status-odd-group")).toBe("Not checked")
    expect(textOf("g1e-personas-state-odd")).toBe("Not fully checked")
  })

  it("wi_m3_21 a persona is added by hand, its ID made from its name and its domains from the scope", async () => {
    await render()
    await click("g1e-personas-add")
    await type("g1e-personas-form-name", "Finance analyst")
    await type("g1e-personas-form-role-group", "g1e-persona-finance-analyst")
    await click("g1e-personas-form-domain-finance")
    await click("g1e-personas-form-save")
    expect(api.upsertGenieOneEvalScopePersona).toHaveBeenCalledWith(SCOPE_ID, "finance-analyst", {
      name: "Finance analyst", role_group: "g1e-persona-finance-analyst", description: null, domains: ["finance"],
    })
    expect(q("g1e-personas-form")).toBeNull()
  })

  it("wi_m3_21 the hand form refuses a bad role group and a name already saved before any call", async () => {
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona()) })
    await render()
    await click("g1e-personas-add")
    await type("g1e-personas-form-name", "Finance")
    await type("g1e-personas-form-role-group", "ok-group")
    await click("g1e-personas-form-save")
    expect(textOf("g1e-personas-form-error")).toBe("A persona with this name is already saved. Edit it instead.")
    await type("g1e-personas-form-name", "Analyst")
    await type("g1e-personas-form-role-group", "`; DROP")
    await click("g1e-personas-form-save")
    expect(textOf("g1e-personas-form-error")).toContain("A role group is letters, digits")
    expect(api.upsertGenieOneEvalScopePersona).not.toHaveBeenCalled()
  })

  it("wi_m3_21 editing a saved persona keeps its ID; a domain outside the scope reads plain words (AC-WI-M3-21.5)", async () => {
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona()) })
    api.upsertGenieOneEvalScopePersona.mockRejectedValue(new ApiError("domains[0]: domain_outside_scope: not one of the scope's domains", 422, null,
      { detail: "domains[0]: domain_outside_scope: not one of the scope's domains", code: "domain_outside_scope", field: "domains[0]" }))
    await render()
    await click("g1e-personas-edit-finance")
    expect((q("g1e-personas-form-name") as HTMLInputElement).value).toBe("Finance")
    await type("g1e-personas-form-name", "Finance team")
    await click("g1e-personas-form-save")
    expect(api.upsertGenieOneEvalScopePersona).toHaveBeenCalledWith(SCOPE_ID, "finance", expect.objectContaining({ name: "Finance team" }))
    expect(textOf("g1e-personas-form-error")).toBe(DOMAIN_OUTSIDE_SCOPE_TEXT)
    expect(host.textContent).not.toContain("domain_outside_scope")
  })

  it("wi_m3_21 a failed read says so with Try again, and a 501 says not in this version", async () => {
    api.listGenieOneEvalScopePersonas.mockRejectedValueOnce(new ApiError("Reading the personas failed: TimeoutError", 502))
    api.listGenieOneEvalPersonaSuggestions.mockResolvedValue({ built: false, detail: "Not built yet" })
    await render()
    expect(textOf("g1e-personas-saved-error")).toContain("Couldn't load the saved personas.")
    expect(host.textContent).not.toContain("TimeoutError")
    expect(api.listGenieOneEvalPersonaSuggestions).not.toHaveBeenCalled()
    expect(q("g1e-personas-add")).toBeNull()
    await click("g1e-personas-saved-retry")
    expect(q("g1e-personas-saved-error")).toBeNull()
    await choosePersonas()
    expect(textOf("g1e-personas-suggestions-not-built")).toBe("The app can't set up personas yet.") // review 2, S10
  })

  it("wi_m3_21 the section shows no raw ID, API word or path, and adds no primary action to Setup", async () => {
    api.listGenieOneEvalScopePersonas.mockResolvedValue({ built: true, data: registry(persona(), persona({ persona_id: "exec", name: "Executive", setup: SETUP_SHARED }),
      persona({ persona_id: "local", name: "Local", setup: SETUP_WORKSPACE_LOCAL })) })
    await render()
    // The states under the scan rendered: suggestions, a missing persona's SQL, a shared role, a workspace-local group.
    expect(qa("g1e-personas-suggestion")).toHaveLength(3)
    expect(q("g1e-personas-sql-finance-data_grant")).not.toBeNull()
    expect(q("g1e-personas-shared-exec")).not.toBeNull()
    expect(textOf("g1e-personas-step-text-local-group")).toContain("exists only in this workspace")
    expect(problems()).toEqual([])
    expect(primaries(host)).toEqual([])
  })
})
