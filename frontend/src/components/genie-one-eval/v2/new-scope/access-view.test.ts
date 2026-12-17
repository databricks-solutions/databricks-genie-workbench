/**
 * UX-v2-11 Access (mock `.harness/human/ux/mocks/access.html`): the view model behind step 2. Synthetic names only.
 */
import { describe, expect, it } from "vitest"
import { COULDNT_CHECK_PREFIX } from "@/lib/genie-one-eval-setup"
import type { AssetAccess, ScopeAccess } from "@/types"
import { SCOPE_EXAMPLE } from "../../fixtures-m3"
import {
  COULDNT_CHECK_LABEL, COULDNT_CHECK_TEXT, MAX_ROWS_PER_OWNER, NOT_CONFIRMED_TEXT, OWNER_NOT_KNOWN_TEXT,
  SERVICE_PRINCIPAL_TEXT, accessViewOf, appUnreadText, breakdownText, countText, definitionReadsOf, grantsLineText, recheckOutcome, sentText, unresolvedText,
} from "./access-view"
import { NOT_CONFIRMED_RECORD_TEXT, SHARE_AGENT_TEXT } from "../../scope/scope-copy"

const OWNER = "dana.lee@corp.example"
const grant = (table: string) => `GRANT SELECT ON TABLE \`main\`.\`${table.split(".")[1]}\`.\`${table.split(".")[2]}\` TO \`eval-identity\`;`
const asset = (over: Partial<AssetAccess>): AssetAccess => ({
  kind: "table", ref: "main.finance.t", owner: OWNER, owner_kind: "user", status: "missing",
  missing: ["SELECT"], grant_sql: [], app_read: null, ...over,
})
const missing = (ref: string, over: Partial<AssetAccess> = {}) => asset({ ref, grant_sql: [grant(ref)], ...over })
const view = (assets: AssetAccess[], over: Partial<ScopeAccess> = {}) =>
  accessViewOf({ scope_id: "s", scope_version: 1, identity: "observed", checked_at: "", assets, ...over }, { resolution: null })

describe("wi_ux2_11 Access view: the summary", () => {
  it("counts readable, need grants, and couldn't check; they add up to the total", () => {
    const v = view([
      asset({ ref: "main.finance.ok", status: "readable", missing: [] }),
      missing("main.finance.a"),
      asset({ ref: "main.finance.b", status: "cant_tell", missing: ["SELECT"] }),
    ])
    expect(v).toMatchObject({ readable: 1, total: 3, need: 1, couldnt: 1 })
    expect(countText(v)).toBe("1 of 3 assets")
    expect(breakdownText(v)).toBe("1 asset needs grants from 1 owner · 1 couldn't be checked")
  })

  it("counts assets and owners independently, with a noun and an agreeing verb", () => {
    expect(breakdownText(view([missing("main.finance.a"), missing("main.finance.b")]))).toBe("2 assets need grants from 1 owner")
  })

  it("treats a missing access read as unknown even without a list of expected rows", () => {
    const result = accessViewOf(null, null)
    expect(result.incomplete).toBe(true)
    expect(countText(result)).toBe("Unknown")
    expect(result.groups).toEqual([])
  })

  it("cannot certify duplicate resolution keys even if the group returned the expected row count", () => {
    const scope = SCOPE_EXAMPLE.resolution!
    const resolution = { ...scope, assets: [scope.assets[0], scope.assets[0]] }
    const result = accessViewOf({ scope_id: "s", scope_version: 2, identity: "observed", checked_at: "", assets: [
      asset({ kind: "metric_view", ref: scope.assets[0].ref, status: "readable", missing: [] }),
      asset({ ref: scope.assets[1].ref, status: "readable", missing: [] }),
    ] }, { resolution })
    expect(result.incomplete).toBe(true)
    expect(definitionReadsOf(resolution).unknown).toBeGreaterThan(0)
  })

  it.each(["readable", "missing"] as const)("doesn’t certify duplicate %s rows or offer a grant from contradictory rows", (status) => {
    const before: ScopeAccess = { scope_id: "s", scope_version: 1, identity: "observed", checked_at: "",
      assets: [missing("main.finance.a")] }
    const ok = asset({ ref: "main.finance.a", status: "readable", missing: [] })
    const other = status === "missing" ? before.assets[0] : ok
    for (const assets of [[ok, other], [other, ok]]) {
      const result = view(assets)
      expect(result.incomplete).toBe(true)
      expect(result.total).toBeLessThanOrEqual(1)
      expect(countText(result)).toBe("Unknown")
      expect(result).toMatchObject({ need: 0, statements: [], sendTo: [], runnable: [] })
      expect(recheckOutcome(before, { ...before, assets })).toBe("unknown")
    }
  })

  it("reads plain when everything is readable", () => {
    const v = view([asset({ ref: "main.finance.ok", status: "readable", missing: [] })])
    expect(v.need).toBe(0)
    expect(v.couldnt).toBe(0)
    expect(v.groups).toEqual([])
    expect(countText(v)).toBe("1 of 1 asset")
    expect(breakdownText(v)).toBe("")
  })

  it("doesn't turn an empty or wholly inconclusive probe into a zero, or a pending row into an owner's grant", () => {
    const pending = missing("main.finance.a", { status: "not_confirmed", grant_statements: [{
      id: "placeholder", privilege: "SELECT", grantee: "unknown", asset_ref: "main.finance.a",
      securable_type: "TABLE", securable: "main.finance.a", sql: grant("main.finance.a"),
    }] })
    const v = view([pending, missing("main.finance.b", { status: "cant_tell" })])
    expect(v).toMatchObject({ need: 0, notConfirmed: 1, couldnt: 1, owners: 0, grantable: 0, copyOnly: 0,
      statements: [], runnable: [], sendTo: [] })
    expect(v.groups[0]).toMatchObject({ owner: OWNER, runnable: [], statements: [] })
    expect(countText(view([]))).toBe("Unknown")
    expect(countText(v)).toBe("Unknown")
    expect(breakdownText(v)).toBe("1 unconfirmed · 1 couldn't be checked")
    const mixed = view([pending, missing("main.finance.b")])
    expect(mixed.groups[0].statements).toEqual([grant("main.finance.b")])
    expect(mixed).toMatchObject({ need: 1, notConfirmed: 1, grantable: 1, owners: 1, runnable: [] })
  })

  it("keeps application snapshots out of the asking group's data count, including a positive snapshot", () => {
    const v = view([
      missing("main.finance.t"),
      asset({ kind: "genie_agent", ref: "a", status: "readable", app_read: "ok" }),
      asset({ kind: "genie_agent", ref: "b", status: "missing", app_read: "share_needed" }),
      asset({ kind: "genie_agent", ref: "c", status: "not_confirmed" }),
    ])
    expect(v).toMatchObject({ total: 1, readable: 0, need: 1, notConfirmed: 0, grantable: 1 })
    expect(countText(v)).toBe("0 of 1 asset")
    expect(v.groups.flatMap((g) => g.rows.map((r) => r.ref))).toEqual(["main.finance.t", "b", "c"])
  })
})

describe("wi_ux2_11 Access view: rows grouped under each owner", () => {
  it("names each owner once, with that owner's rows and only that owner's GRANT statements", () => {
    const v = view([
      missing("main.finance.a"),
      missing("main.finance.b"),
      missing("main.gold.c", { owner: "priya.nair@corp.example" }),
    ])
    expect(v.groups.map((g) => [g.owner, g.rows.length, g.statements.length])).toEqual([
      [OWNER, 2, 2],
      ["priya.nair@corp.example", 1, 1],
    ])
    expect(v.groups[0].statements).toEqual([grant("main.finance.a"), grant("main.finance.b")])
    expect(v.statements).toHaveLength(3)
    expect(v.owners).toBe(2)
  })

  it("shows the schema the owner's assets are in when there is one, and the owner's count", () => {
    const v = view([missing("main.finance.a"), missing("main.finance.b")])
    expect(v.groups[0].schemas).toEqual(["finance"])
    expect(v.groups[0].rows.map((r) => r.name)).toEqual(["a", "b"])
  })

  it("keeps the rows past the first few for the owner's 'Show more' (the view keeps all; the step shows MAX_ROWS_PER_OWNER)", () => {
    expect(MAX_ROWS_PER_OWNER).toBe(3)
    const v = view(Array.from({ length: 5 }, (_, i) => missing(`main.finance.t${i}`)))
    expect(v.groups[0].rows).toHaveLength(5)
  })

  it("groups a group, a service principal and a row with no known owner apart, each with its own wording", () => {
    const v = view([
      missing("main.finance.a", { owner: "finance-owners", owner_kind: "group" }),
      missing("main.finance.b", { owner: "svc-loader", owner_kind: "service_principal" }),
      missing("main.finance.c", { owner: null, owner_kind: null }),
    ])
    expect(v.groups.map((g) => g.owner)).toEqual(["finance-owners (group)", SERVICE_PRINCIPAL_TEXT, OWNER_NOT_KNOWN_TEXT])
    expect(v.groups.map((g) => g.copyOnly)).toEqual([true, true, true])
    expect(v.owners).toBe(2)
    expect(v.sendTo).toEqual([])
  })

  it("a Genie Agent that isn't confirmed yet has no grant statements, so no owner's SQL", () => {
    const v = view([asset({ kind: "genie_agent", ref: "agent-1", owner: null, owner_kind: null, status: "not_confirmed", app_read: "share_needed" })])
    expect(v).toMatchObject({ total: 0, need: 0, grantable: 0 })
    expect(v.statements).toEqual([])
    expect(v.groups[0].statements).toEqual([])
    expect(v.groups[0].rows[0].why).toContain(NOT_CONFIRMED_TEXT)
    expect(v.groups[0].rows[0].why).toContain(SHARE_AGENT_TEXT)
  })
})

describe("wi_f104 Access: a Genie Agent's record, its age, and the share hint", () => {
  const NOW = Date.parse("2026-11-22T09:00:00Z")
  const agent = (over: Partial<AssetAccess>) => asset({ kind: "genie_agent", ref: "agent-1", owner: null, owner_kind: null, app_read: "ok", missing: [], ...over })
  const agentView = (a: AssetAccess) =>
    accessViewOf({ scope_id: "s", scope_version: 1, identity: "observed", checked_at: "", assets: [a] }, { resolution: null }, NOW)

  it("a missing agent names the app's snapshot, not an evaluation role, with the record's age and the share hint", () => {
    const v = agentView(agent({ status: "missing", recorded_at: "2026-11-22T07:00:00Z" }))
    expect(v.groups[0].rows[0].why).toContain("as of 2 h ago")
    expect(v.groups[0].rows[0].why).toContain(SHARE_AGENT_TEXT)
    expect(v.groups[0].rows[0].why).toContain("Can Manage")
    expect(v.groups[0].rows[0].why).not.toMatch(/evaluation role|asking group|Can edit/i)
    expect(v.groups[0].rows[0].why).not.toContain(NOT_CONFIRMED_TEXT)
  })

  it("an agent with no record or definition read has no age or inferred sharing status", () => {
    const v = agentView(agent({ status: "not_confirmed", recorded_at: null, app_read: null }))
    expect(v.groups[0].rows[0].why).toContain(NOT_CONFIRMED_TEXT)
    expect(v.groups[0].rows[0].why).toContain(NOT_CONFIRMED_RECORD_TEXT)
    expect(v.groups[0].rows[0].why).not.toMatch(/as of|can read|Can Manage|Can edit/)
  })

  it("a missing agent with no age still gives the share hint, never a made-up age", () => {
    const v = agentView(agent({ status: "missing", recorded_at: null }))
    expect(v.groups[0].rows[0].why).toContain(SHARE_AGENT_TEXT)
    expect(v.groups[0].rows[0].why).not.toContain("as of")
  })
})

describe("wi_ux2_11 Access view: couldn't check is never a missing grant", () => {
  it("puts a cant_tell asset in its own group, worded as Setup words it, with no statements", () => {
    const v = view([asset({ ref: "main.finance.b", status: "cant_tell", missing: ["SELECT"], grant_sql: [grant("main.finance.b")] })])
    expect(v.groups).toEqual([])
    expect(v.couldntRows.map((r) => [r.name, r.why])).toEqual([["b", COULDNT_CHECK_TEXT]])
    expect(v.statements).toEqual([])
    expect(v.grantable).toBe(0)
  })

  it("takes its wording from the one Setup prefix, so the two screens can't drift", () => {
    expect(COULDNT_CHECK_PREFIX).toBe("? Couldn't check: ")
    expect(COULDNT_CHECK_LABEL).toBe("Couldn't check")
    expect(COULDNT_CHECK_TEXT.startsWith(`${COULDNT_CHECK_LABEL}: `)).toBe(true)
  })
})

describe("wi_ux2_11 Access view: the grant line and the sent line", () => {
  it("counts each GRANT once across owners", () => {
    const shared = "GRANT USE CATALOG ON CATALOG `main` TO `eval-identity`;"
    const v = view([
      asset({ ref: "main.finance.a", status: "missing", missing: ["USE_CATALOG", "SELECT"], grant_sql: [shared, grant("main.finance.a")] }),
      asset({ ref: "main.finance.b", status: "missing", missing: ["USE_CATALOG", "SELECT"], grant_sql: [shared, grant("main.finance.b")] }),
    ])
    expect(v.statements).toHaveLength(3)
    expect(grantsLineText(v)).toBe("3 grant statements for 1 owner")
  })

  it("names the draft's recipients without claiming an email was sent or access granted", () => {
    expect(sentText([])).toBe("Send the email to the owners. Continue checks access again.")
    expect(sentText([OWNER])).toBe(`Send the email to ${OWNER}. Continue checks access again.`)
    expect(sentText([OWNER, "Revenue owners"])).toBe(`Send the email to ${OWNER} and Revenue owners. Continue checks access again.`)
    expect(sentText([OWNER, "Revenue owners", "Finance"])).toBe(`Send the email to ${OWNER}, Revenue owners and Finance. Continue checks access again.`)
  })

  it("L3-49 assets the resolve couldn't read are their own line, never in the identity's read (walk 3, dev scope)", () => {
    // Dev: 50 assets, all readable, and 27 dashboards excluded no_metadata_access at resolve read "50 of 77". The
    // identity was never checked on those 27: the resolve couldn't read them, as the person resolving (on behalf).
    const scoped = { resolution: { ...SCOPE_EXAMPLE.resolution!, excluded: [
      { kind: "dashboard" as const, ref: "01f0d0aaaabbbbccccddddeeee000001", reason: "no_metadata_access" as const },
      { kind: "dashboard" as const, ref: "01f0d0aaaabbbbccccddddeeee000002", reason: "no_metadata_access" as const },
      { kind: "schema" as const, ref: "main.other", reason: "excluded_by_user" as const },
    ] } }
    const v = accessViewOf({ scope_id: "s", scope_version: 1, identity: "observed", checked_at: "",
      assets: [asset({ ref: "main.finance.ok", status: "readable", missing: [] })] }, scoped)
    expect([v.readable, v.total, v.need]).toEqual([1, 1, 0])
    expect(countText(v)).toBe("1 of 1 asset")
    expect(v.groups).toEqual([])
    expect(v.unresolved.map((r) => r.ref)).toEqual(["01f0d0aaaabbbbccccddddeeee000001", "01f0d0aaaabbbbccccddddeeee000002"])
    expect(unresolvedText(v)).toBe("2 dashboards couldn't be read when the scope was resolved")
    expect(unresolvedText(accessViewOf({ scope_id: "s", scope_version: 1, identity: "observed", checked_at: "", assets: [] }, {
      resolution: { ...SCOPE_EXAMPLE.resolution!, excluded: [{ kind: "schema" as const, ref: "main.hidden", reason: "no_metadata_access" as const },
        { kind: "dashboard" as const, ref: "01f0d0aaaabbbbccccddddeeee000001", reason: "no_metadata_access" as const }] } }))).toBe(
      "2 assets couldn't be read when the scope was resolved")
    expect(unresolvedText(view([]))).toBeNull()
    void OWNER_NOT_KNOWN_TEXT
  })
})

describe("lane TIDY (P2-18): the asking group's figure is the group's read, and what the app can't read is labelled on its own", () => {
  // SCOPE_EXAMPLE's resolution lists main.demo.mv_revenue ok and main.demo.orders no_metadata_access (the app can't look
  // it up, so it is never planned); the group's grants were read on both.
  const resolution = SCOPE_EXAMPLE.resolution!
  const groupRead = (orders: AssetAccess["status"]) => accessViewOf({ scope_id: "s", scope_version: 2, identity: "observed", checked_at: "",
    assets: [asset({ kind: "metric_view", ref: "main.demo.mv_revenue", status: "readable", missing: [] }),
      asset({ ref: "main.demo.orders", status: orders, missing: orders === "readable" ? [] : ["SELECT"] })] }, { resolution })

  it("the group reading an asset the app can't is counted as the group's read, and said as the app's on its own", () => {
    const v = groupRead("readable")
    expect([v.readable, v.total, v.appUnread]).toEqual([2, 2, 1])
    expect(countText(v)).toBe("2 of 2 assets")
    expect(appUnreadText(v)).toBe("1 the app can't read")
    expect(breakdownText(v)).toBe("1 the app can't read")
  })

  it("the label is the same when the group can't read it either, and its grant row stays", () => {
    const v = groupRead("missing")
    expect([v.readable, v.total, v.need, v.appUnread]).toEqual([1, 2, 1, 1])
    expect(breakdownText(v)).toBe("1 asset needs grants · 1 the app can't read")
    expect(v.groups.flatMap((g) => g.rows.map((r) => r.ref))).toEqual(["main.demo.orders"])
  })

  it("with no resolution row the app can't read, nothing is added", () => {
    const v = view([asset({ ref: "main.finance.ok", status: "readable", missing: [] })])
    expect(v.appUnread).toBe(0)
    expect(appUnreadText(v)).toBeNull()
    expect(breakdownText(v)).not.toContain("the app can't read")
  })
})
