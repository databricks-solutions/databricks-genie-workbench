import { describe, expect, it } from "vitest"
import type { AccessBlock, RunGrant } from "@/types"
import {
  blockedByOf,
  blockedCount,
  blockedText,
  combinedBlockLines,
  listFilterCounts,
  matchesListFilter,
  refusalBlockLines,
  runGrantAfterwards,
  runGrantSqlLines,
  runItemsOf,
  shareLineText,
  shareStepLines,
} from "./access-view"

const AGENT = "a".repeat(32)
const APP_ID = "00000000-0000-4000-8000-000000000a01" // synthetic application ID
const SQL_CATALOG: RunGrant = {
  id: "1111111111111111", kind: "sql", asset: "main", grantee: "finance-askers",
  sql: "GRANT USE CATALOG ON CATALOG `main` TO `finance-askers`;",
}
const SQL_TABLE: RunGrant = {
  id: "2222222222222222", kind: "sql", asset: "main.demo.mv_revenue", grantee: "finance-askers",
  sql: "GRANT SELECT ON TABLE `main`.`demo`.`mv_revenue` TO `finance-askers`;",
}
const SHARE: RunGrant = {
  id: "3333333333333333", kind: "genie_agent_share", asset: AGENT, grantee: APP_ID, agent_id: AGENT,
  agent_name: "Walk agent", grantee_name: "genie-workbench-sp", permission: "CAN_MANAGE",
}
const SHARE_STEPS = [
  "-- Manual step, not run by the app: Share Walk agent with genie-workbench-sp: Can Manage",
  "-- Where: open Walk agent, then Share, and give genie-workbench-sp Can Manage.",
  `databricks permissions update genie ${AGENT} --json '{"access_control_list":[{"service_principal_name":"${APP_ID}","permission_level":"CAN_MANAGE"}]}'`,
]

describe("SH-1 (api 1.201): the combined block shows each share as a manual step", () => {
  it("lists the SQL GRANTs in the list's order, then each share as its three manual lines", () => {
    expect(combinedBlockLines([SQL_CATALOG, SQL_TABLE, SHARE])).toEqual([SQL_CATALOG.sql, SQL_TABLE.sql, ...SHARE_STEPS])
  })

  it("a share's steps name the agent and the app by name, and the CLI command by the app's ID", () => {
    expect(shareStepLines(SHARE)).toEqual(SHARE_STEPS)
  })

  it("with no names read, the steps name the agent by its ID and the app by its role, and the ID stays a placeholder", () => {
    const [headline, , command] = shareStepLines({ asset: AGENT, agent_id: AGENT, grantee: "app service principal" })
    expect(headline).toBe(`-- Manual step, not run by the app: Share the Genie Agent ${AGENT} with the app's service principal: Can Manage`)
    expect(command).toContain(`genie ${AGENT} --json`)
    expect(command).toContain('"service_principal_name":"<app application ID>"')
  })

  it("the Run these grants as me SQL is only the SQL lines, never a share's", () => {
    expect(runGrantSqlLines([SQL_CATALOG, SHARE, SQL_TABLE])).toEqual([SQL_CATALOG.sql, SQL_TABLE.sql])
  })

  it("an absent or empty list is no lines", () => {
    expect(combinedBlockLines(undefined)).toEqual([])
    expect(combinedBlockLines([])).toEqual([])
    expect(runGrantSqlLines(undefined)).toEqual([])
  })

  it("the headline is the share in words: the agent, the app, Can Manage", () => {
    expect(shareLineText({ asset: "x", agent_id: "agent-1", agent_name: "Sales", grantee_name: "app-sp" }))
      .toBe("Share Sales with app-sp: Can Manage")
    expect(shareLineText({ asset: "agent-2" })).toBe("Share the Genie Agent agent-2 with the app's service principal: Can Manage")
  })
})

describe("L2b (api 1.199): the Blocked label and its count", () => {
  const block: AccessBlock = { asset: "main.demo.mv_revenue", missing: ["SELECT"], grant_sql: [SQL_TABLE.sql ?? ""] }

  it("reads Blocked: <group> can't read <asset>", () => {
    expect(blockedText("finance-askers", block)).toBe("Blocked: finance-askers can't read main.demo.mv_revenue")
    expect(blockedText("finance-askers", { asset: null })).toBe("Blocked: finance-askers can't read a data asset")
  })

  it("counts only the questions carrying an access block", () => {
    expect(blockedCount([{ access_blocked: block }, { access_blocked: null }, {}])).toBe(1)
    expect(blockedCount([])).toBe(0)
  })
})

describe("SH-1: a start refusal shows the whole unreadable list in the same block", () => {
  it("SQL blocks give their GRANTs; a share block gives its manual steps", () => {
    const unreadable: AccessBlock[] = [
      { asset: "main", missing: ["USE_CATALOG"], grant_sql: [SQL_CATALOG.sql ?? ""] },
      { asset: AGENT, missing: [], grant_sql: [], kind: "genie_agent_share", agent_id: AGENT, permission: "CAN_MANAGE" },
    ]
    const [, headline, where, command] = refusalBlockLines(unreadable)
    expect([headline, where]).toEqual([
      `-- Manual step, not run by the app: Share the Genie Agent ${AGENT} with the app's service principal: Can Manage`,
      `-- Where: open the Genie Agent ${AGENT}, then Share, and give the app's service principal Can Manage.`,
    ])
    expect(command).toContain(`genie ${AGENT} --json`)
    expect(refusalBlockLines(undefined)).toEqual([])
  })
})

describe("L2b (api 1.199, SH-1): the run block's items are the SQL lines only", () => {
  it("a SQL line runs as its words and SQL; a share is never a run item", () => {
    expect(runItemsOf([SQL_TABLE, SHARE])).toEqual([
      { id: SQL_TABLE.id, words: "Let finance-askers read main.demo.mv_revenue", sql: SQL_TABLE.sql },
    ])
    expect(runItemsOf([SHARE])).toEqual([])
  })

  it("afterwards says what each group gets, and nothing about a share the app doesn't run", () => {
    expect(runGrantAfterwards([SQL_TABLE, SHARE])).toEqual([
      "After these run, finance-askers will be able to read main.demo.mv_revenue. Nothing else changes, and no access is taken away.",
    ])
  })

  it("an absent list is no items and no afterwards", () => {
    expect(runItemsOf(undefined)).toEqual([])
    expect(runGrantAfterwards(undefined)).toEqual([])
  })
})

describe("L2b (step 3): the Blocked label names the group that can't read", () => {
  const PERSONAS = [{ persona_id: "ops", role_group: "ops-team" }]

  it("a base question names the run's group; a persona's question names that persona's role group", () => {
    expect(blockedByOf("finance-askers", PERSONAS, null)).toBe("finance-askers")
    expect(blockedByOf("finance-askers", PERSONAS, "base")).toBe("finance-askers")
    expect(blockedByOf("finance-askers", PERSONAS, "ops")).toBe("ops-team")
    expect(blockedByOf("finance-askers", PERSONAS, "gone")).toBe("the persona's group")
    expect(blockedByOf(null, [], null)).toBe("the asking group")
  })
})

describe("L2b (step 5): the Questions list's Blocked filter is counted apart from Not evaluable", () => {
  const BLOCK: AccessBlock = { asset: "main.demo.mv_revenue", missing: ["SELECT"], grant_sql: [] }
  const rows = [
    { state: "not_evaluable", access_blocked: BLOCK },
    { state: "not_evaluable", access_blocked: null },
    { state: "wrong", access_blocked: null },
    { state: "right", access_blocked: null },
  ]

  it("counts each filter; a blocked question is not in Not evaluable", () => {
    expect(listFilterCounts(rows)).toEqual({ all: 4, wrong: 1, right: 1, not_evaluable: 1, blocked: 1 })
  })

  it("matches a filter by its own rule", () => {
    const matched = (filter: "blocked" | "not_evaluable") => rows.filter((r) => matchesListFilter(filter, r.state, r.access_blocked)).length
    expect(matched("blocked")).toBe(1)
    expect(matched("not_evaluable")).toBe(1)
  })
})
