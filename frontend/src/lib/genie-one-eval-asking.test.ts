import { beforeEach, describe, expect, it } from "vitest"

import {
  acknowledgeManagerRequest,
  actAsPairs,
  askingRefusal,
  askingRunWords,
  clearManagerRequestAcknowledgements,
  groupCheckWords,
  isManagerRequestAcknowledged,
  managerRequestText,
  primaryAskingGroupId,
  startRefusalWords,
  withAssumeId,
} from "@/lib/genie-one-eval-asking"
import type { ActAsRow, AskingRun, GroupCheck, ManagerRequest, MissingGrantsError } from "@/types"

const REQUEST: ManagerRequest = {
  to: "the manager of `finance-analysts`, or an account admin",
  subject: "Please let Genie One Eval act as finance-analysts",
  what: "Please add Genie One Eval (the app's service principal, Genie One Eval, application ID app-1) and me.",
  why: "So Genie One Eval can check how Genie One answers people in finance-analysts.",
  permissions_url: "https://workspace.example.com/settings/workspace/identity-and-access/groups/1234",
  app_name: "Genie One Eval",
  person_name: "Me",
  one_command: "databricks api get /api/2.0/preview/accounts/access-control/rule-sets",
}

const ROW: ActAsRow = {
  group_name: "finance-analysts",
  group_id: "1234",
  app_can_act: "missing",
  you_can_act: "ok",
  fix: "manager_request",
  manager_request: REQUEST,
}

beforeEach(() => clearManagerRequestAcknowledgements())

describe("Setup rows: two per group, in plain words", () => {
  it("names each row and gives the Fix only when that side isn't ok", () => {
    const [app, you] = actAsPairs(ROW)
    expect(app.headline).toBe("Genie One Eval can't act as finance-analysts yet.")
    expect(app.state).toBe("missing")
    expect(app.fix).toBe(REQUEST)
    expect(you.headline).toBe("You're a member of finance-analysts.")
    expect(you.state).toBe("ok")
    expect(you.fix).toBeNull()
  })

  it("FD-8 (W2): the headline and the detail follow the state, so a row never says it can and then that it can't", () => {
    const ok = actAsPairs({ ...ROW, you_can_act: "ok", app_can_act: "ok", manager_request: null })
    expect(ok.map((p) => p.headline)).toEqual(["Genie One Eval can act as finance-analysts.", "You're a member of finance-analysts."])
    const missing = actAsPairs({ ...ROW, you_can_act: "missing" })[1]
    expect(missing.headline).toBe("You're not a member of finance-analysts.")
    expect(missing.detail).toBe("Ask its manager to add you: the request is below.")
    const unknown = actAsPairs({ ...ROW, app_can_act: "unknown", manager_request: null })[0]
    expect(unknown.headline).toBe("Genie One Eval's Act-as on finance-analysts is checked when the next run starts.")
    expect(unknown.detail).toBe("")
    expect(unknown.headline).not.toMatch(/can act/)
  })

  it("FD-8: a membership request has no command and no Assume step", () => {
    const text = managerRequestText({ ...REQUEST, one_command: "", what: "Please add me (me@example.com) as a member of finance-analysts." })
    expect(text).not.toContain("terminal")
    expect(text).toContain("Then: add me to the group's members, and Save.")
    expect(text).not.toContain("Assume")
  })

  it("AR-1: a request with both lines has the membership step and the app's Assume step, one request", () => {
    const text = managerRequestText({ ...REQUEST, one_command: "databricks api get /x", what: "Please add me (me@example.com) as a member of finance-analysts. Please add Genie One Eval (the app's service principal) as someone who can act as finance-analysts: the group's Assume permission, which the run's submit needs." })
    expect(text).toContain("Then: add me to the group's members, and Save.")
    expect(text).toContain("Then, for Genie One Eval: Grant access, choose the app, choose Assume, and Save.")
    expect(text.indexOf("Then: add me")).toBeLessThan(text.indexOf("Then, for Genie One Eval"))
  })

  it("a row with no manager request has no Fix", () => {
    const [app] = actAsPairs({ ...ROW, manager_request: null })
    expect(app.fix).toBeNull()
  })
})

describe("the picker's words", () => {
  const base: GroupCheck = {
    name: "finance-analysts", group_id: "1234", status: "ready", member: true,
    you_can_act: "ok", app_can_act: "ok", manager_request: null,
  }

  it("says ready, waiting, cannot act, not found and not eligible in words", () => {
    expect(groupCheckWords(base)).toBe("Ready: you're a member of finance-analysts, and Genie One Eval can act as it.")
    expect(groupCheckWords({ ...base, status: "cannot_act", you_can_act: "missing" })).toContain("You're not a member of")
    expect(groupCheckWords({ ...base, status: "cannot_act", you_can_act: "ok", app_can_act: "missing" }))
      .toContain("Genie One Eval can't act as")
    expect(groupCheckWords({ ...base, status: "not_found", group_id: null })).toContain("No group named")
    expect(groupCheckWords({ ...base, status: "waiting_for_manager" })).toContain("Waiting for its manager")
  })

  it("names a built-in group as not an asking group, and a non-member in membership words", () => {
    expect(groupCheckWords({ ...base, name: "admins", status: "not_eligible", member: false }))
      .toBe("admins can't be an asking group. Name a group of its own.")
    expect(groupCheckWords({ ...base, status: "not_eligible", member: false }))
      .toContain("You're not a member of")
  })
})

describe("a refused start, in words", () => {
  it("shows the server's own detail, which names the reason and the fix", () => {
    const error: MissingGrantsError = { detail: "Name one, or ask an admin.", missing_grants: [], code: "no_asking_group" }
    expect(startRefusalWords(error)).toBe("Name one, or ask an admin.")
  })

  it("falls back per code when the detail is empty", () => {
    expect(startRefusalWords({ detail: "", missing_grants: [], code: "run_going" })).toContain("already asking")
    expect(startRefusalWords({ detail: "", missing_grants: [], code: "act_as_missing" })).toContain("Ask its manager")
  })
})

describe("aid on every Genie One link", () => {
  it("adds the group's ID as aid and keeps the rest of the link", () => {
    const href = "https://workspace.example.com/one/chat/threads/abc?o=99&utm_source=x"
    const out = new URL(withAssumeId(href, "1234"))
    expect(out.searchParams.get("aid")).toBe("1234")
    expect(out.searchParams.get("o")).toBe("99")
    expect(out.searchParams.get("utm_source")).toBe("x")
  })

  it("returns the link unchanged with no group, or an unparseable link", () => {
    expect(withAssumeId("https://workspace.example.com/one/chat/threads/abc", null))
      .toBe("https://workspace.example.com/one/chat/threads/abc")
    expect(withAssumeId("not a url", "1234")).toBe("not a url")
  })

  it("takes the first asking run's group ID", () => {
    const runs: AskingRun[] = [
      { group_name: "a", group_id: null, asking_run_id: null },
      { group_name: "b", group_id: "42", asking_run_id: "7" },
    ]
    expect(primaryAskingGroupId(runs)).toBe("42")
    expect(primaryAskingGroupId([])).toBeNull()
  })
})

describe("an asking run in words", () => {
  it("says it's not submitted when the submit was refused, and shows its error", () => {
    const words = askingRunWords({ group_name: "finance-analysts", group_id: "1234", asking_run_id: null, error: "no access" })
    expect(words.status).toContain("Not submitted")
    expect(words.error).toBe("no access")
  })

  it("says running with no status yet, and finished with the status", () => {
    expect(askingRunWords({ group_name: "g", asking_run_id: "9" }).status).toBe("Running.")
    expect(askingRunWords({ group_name: "g", asking_run_id: "9", status: "failed" }).status).toBe("Finished: failed.")
  })
})

describe("a start's asking refusal, from the 409 body", () => {
  it("reads the server's words for the asking refusals only", () => {
    const refused = { body: { detail: "Name one, or ask an admin.", missing_grants: [], code: "no_asking_group" } }
    expect(askingRefusal(refused)).toBe("Name one, or ask an admin.")
    expect(askingRefusal({ body: { detail: "A", missing_grants: ["x"], code: "clear_history_not_declared" } })).toBeNull()
    expect(askingRefusal(new Error("network"))).toBeNull()
    expect(askingRefusal(null)).toBeNull()
  })

  it("NIGHT-1 item 2a: a group that can't read its scope reads the server's words, which name the grant", () => {
    const detail = "The asking group g can't read main.demo.orders, so this run's answers would fail. Ask an admin to run: GRANT USE CATALOG ON CATALOG `main` TO `g`;"
    expect(askingRefusal({ body: { detail, missing_grants: [], code: "asking_group_cannot_read" } })).toBe(detail)
    expect(startRefusalWords({ detail: "", missing_grants: [], code: "asking_group_cannot_read" }))
      .toBe("The group this run asks as can't read some of its scope's data. Grant it access, then try again.")
  })

  it("a workspace-local group is named as a workspace group, not as a sign-in limit", () => {
    const check: GroupCheck = {
      name: "ops-local", group_id: "77", status: "not_eligible", member: false,
      you_can_act: "unknown", app_can_act: "unknown", manager_request: null,
    }
    expect(groupCheckWords(check)).toBe("ops-local is a workspace group, which can't be an asking group. Name an account group.")
  })
})

describe("the manager request, as text", () => {
  it("holds the to, the subject, the what, the why, the page, and the one command", () => {
    const text = managerRequestText(REQUEST)
    expect(text).toContain("To: the manager of `finance-analysts`, or an account admin")
    expect(text).toContain("Subject: Please let Genie One Eval act as finance-analysts")
    expect(text).toContain("Group's permissions page: https://workspace.example.com/")
    expect(text).toContain("For a manager at a terminal: databricks api get")
  })

  it("the session acknowledgement is for this session only and changes no status", () => {
    expect(isManagerRequestAcknowledged("Finance-Analysts")).toBe(false)
    acknowledgeManagerRequest("finance-analysts")
    expect(isManagerRequestAcknowledged("Finance-Analysts")).toBe(true)
    clearManagerRequestAcknowledgements()
    expect(isManagerRequestAcknowledged("finance-analysts")).toBe(false)
  })
})
