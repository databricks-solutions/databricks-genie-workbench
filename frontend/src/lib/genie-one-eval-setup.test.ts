import { describe, expect, it } from "vitest"
import { CONFIG_EXAMPLE, GENIE_ONE_API_PREVIEW_ROW, MISSING_REQUIRED_GRANT, config } from "@/components/genie-one-eval/fixtures"
import type { GenieOneEvalConfig, GrantStatus } from "@/types"
import { UNKNOWN_GRANT_TEXT } from "./genie-one-eval"
import { setupIndicatorOf } from "./genie-one-eval-v2"
import {
  GRANT_WAIT_TEXT,
  NOT_CHECKED_YET_TEXT,
  attentionCount,
  couldntCheckOf,
  isNotCheckedYet,
  groupNeedsAttention,
  grantLetsText,
  grantObjectWords,
  notUsedText,
  requestAccessSql,
  setupGroups,
} from "./genie-one-eval-setup"
import { assetDisplayName, displayProblems } from "./genie-one-eval-display"

const row = (over: Partial<GrantStatus>): GrantStatus => ({ ...MISSING_REQUIRED_GRANT, ...over })
const OPTIONAL_MISSING = CONFIG_EXAMPLE.grants[1]
const MCP_BEFORE_RUN = CONFIG_EXAMPLE.grants[2]

describe("wi_ux2_09 Setup's three groups (AC-WI-UX2-09.6, ux-spec Screen 11)", () => {
  it("wi_ux2_09 Needed to run holds the required rows, Improves results the optional ones, Not used the install's unused rows", () => {
    const notUsed = [{ id: "app_sp.domains_api.read", needed_for: ["domain descriptions"], why: "m2_not_installed" as const }]
    const g = setupGroups(config({ not_used: notUsed }))
    expect(g.needed.map((r) => r.id)).toEqual(["eval_identity.genie_one_mcp.access", "app_sp.catalog.use_catalog"])
    expect(g.improves.map((r) => r.id)).toEqual(["app_sp.system_catalog.use_catalog"])
    expect(g.notUsed).toEqual(notUsed)
    expect(setupGroups(config()).notUsed).toEqual([])
  })

  it("wi_ux2_09 a group opens only when it needs attention", () => {
    const ok = config({ grants: [CONFIG_EXAMPLE.grants[0], MCP_BEFORE_RUN] })
    expect(["needed", "improves", "not_used"].map((id) => groupNeedsAttention(ok, id as never))).toEqual([false, false, false])
    // Pending checks only a run settles don't open Needed to run (AC-WI-M1-24.2's "Ready · 1 check runs with the first run").
    expect(groupNeedsAttention(config(), "needed")).toBe(false)
    expect(groupNeedsAttention(config(), "improves")).toBe(true)
    expect(groupNeedsAttention(config({ grants: [MISSING_REQUIRED_GRANT], can_start: false }), "needed")).toBe(true)
    expect(groupNeedsAttention(config({ grants: [], configured: false, can_start: false }), "needed")).toBe(true)
    expect(groupNeedsAttention(config({ grants: [row({ status: "unknown" })] }), "needed")).toBe(true)
    expect(groupNeedsAttention(config({ grants: [row({ required: false, status: "unknown" })] }), "improves")).toBe(true)
    expect(groupNeedsAttention(config({ grants: [row({ status: "missing", source: "run", recorded_run_id: "r", recorded_at: null })] }), "needed")).toBe(true)
    expect(groupNeedsAttention(config({ not_used: [{ id: "x", needed_for: [], why: "m2_not_installed" }] }), "not_used")).toBe(false)
    expect(groupNeedsAttention(config({ not_used: [{ id: "x", needed_for: [], why: "install_unknown" }] }), "not_used")).toBe(true)
  })

  it("wi_ux2_09 a group's count to look at matches the header indicator's (AC-WI-UX2-01.7)", () => {
    const cfg = config({ grants: [MISSING_REQUIRED_GRANT, row({ id: "b", status: "unknown" }), OPTIONAL_MISSING, row({ id: "c", required: false, status: "unknown" })], can_start: false })
    expect(attentionCount(cfg, "needed")).toBe(2)
    expect(attentionCount(cfg, "improves")).toBe(2)
    expect(attentionCount(config({ grants: [], configured: false, can_start: false }), "needed")).toBe(1)
    expect(attentionCount(config({ grants: [CONFIG_EXAMPLE.grants[0]], can_start: false }), "needed")).toBe(1)
    expect(attentionCount(config({ grants: [CONFIG_EXAMPLE.grants[0]] }), "needed")).toBe(0)
    const indicator = setupIndicatorOf(config({ grants: [MISSING_REQUIRED_GRANT, CONFIG_EXAMPLE.grants[0]], can_start: false }))
    expect(indicator).toEqual({ kind: "required", count: attentionCount(config({ grants: [MISSING_REQUIRED_GRANT, CONFIG_EXAMPLE.grants[0]], can_start: false }), "needed") })
  })

  it("wi_ux2_09 each row says what it lets you do, from what needs it", () => {
    expect(grantLetsText(row({ needed_for: ["every run"] }))).toBe("Every run")
    expect(grantLetsText(row({ needed_for: ["writing run tables", "reading results"] }))).toBe("Writing run tables and reading results")
    expect(grantLetsText(row({ needed_for: ["reference SQL", "Delta writes", "reading results"] }))).toBe("Reference SQL, Delta writes and reading results")
    expect(grantLetsText(row({ needed_for: ['telling "hidden from this identity" from "missing"'] }))).toBe('Telling "hidden from this identity" from "missing"')
    expect(grantLetsText(row({ needed_for: [] }))).toBe("USE SCHEMA, CREATE TABLE, SELECT, MODIFY on main.genie_one_eval")
  })
})

describe("wi_ux2_09 a check that couldn't run says why and what would let it run, never ✓ or ✕ (AC-WI-UX2-09.6)", () => {
  it("wi_ux2_09 only an unknown row couldn't be checked", () => {
    for (const status of ["ok", "missing", "not_yet_observed"] as const) expect(couldntCheckOf(row({ status }))).toBeNull()
    expect(couldntCheckOf(row({ status: "brand_new" as never }))).not.toBeNull()
  })

  it("wi_ux2_09 a required row the app probes: no answer, and the first run checks it (AC-WI-M1-17.5's text)", () => {
    expect(couldntCheckOf(row({ status: "unknown" }))).toEqual({ reason: "the app's check didn't give an answer", next: UNKNOWN_GRANT_TEXT, run: false })
    expect(couldntCheckOf(row({ status: "unknown", required: false }))).toEqual({ reason: "the app's check didn't give an answer", next: "It doesn't block a run. Check again to retry.", run: false })
  })

  it("wi_ux2_09 the two rows with no asset to probe say so (x-probe: unknown on GET /config)", () => {
    for (const id of ["app_sp.scope_catalog.browse", "app_sp.effective_permissions.read_metadata"]) {
      expect(couldntCheckOf(row({ id, status: "unknown", required: false }))).toEqual({ reason: "there's no asset here to check it against", next: "It doesn't block a run.", run: false })
    }
  })

  it("wi_ux2_09 a run-recorded row: before any run, or the run that couldn't check it", () => {
    // Before any run, a run-proven row isn't a check that couldn't run: it's not checked yet.
    expect(couldntCheckOf(MCP_BEFORE_RUN)).toBeNull()
    expect(isNotCheckedYet(MCP_BEFORE_RUN)).toBe(true)
    expect(NOT_CHECKED_YET_TEXT).toBe("Not checked yet: your first run checks it")
    const recorded = { source: "run" as const, recorded_run_id: "r1", recorded_at: "2026-10-29T10:00:00Z", status: "unknown" as const }
    expect(couldntCheckOf({ ...GENIE_ONE_API_PREVIEW_ROW, ...recorded })).toEqual({ reason: "the last run couldn't check the Genie One API preview", next: "The next run checks it again before asking anything.", run: true })
    expect(couldntCheckOf({ ...MCP_BEFORE_RUN, ...recorded })).toEqual({ reason: "the last run couldn't check Genie One", next: "The next run checks it again before asking anything.", run: true })
    expect(couldntCheckOf(row({ ...recorded, identity: "asking_group" }))).toEqual({ reason: "the last run didn't check this", next: "The next run checks it again.", run: true })
    expect(isNotCheckedYet({ ...MCP_BEFORE_RUN, ...recorded })).toBe(false)
  })

  it("lane Q26 a run-proven optional row before any run isn't one to look at", () => {
    const waiting = row({ id: "asking_group.optional.run_only",source: "run", status: "unknown", required: false, recorded_run_id: null, needed_for: ["a run-only check"] })
    expect(isNotCheckedYet(waiting)).toBe(true)
    expect(attentionCount(config({ grants: [CONFIG_EXAMPLE.grants[0], waiting] }), "improves")).toBe(0)
  })
})

describe("wi_ux2_10 an optional check with no asset to check against is Not used, never to look at (AC-WI-UX2-10.10, 10.11)", () => {
  const NO_ASSET = "app_sp.scope_catalog.browse"
  const noAsset = row({ id: NO_ASSET, status: "unknown", required: false, needed_for: ["browsing the catalog for scopes"] })
  const indicatorCount = (cfg: GenieOneEvalConfig) => {
    const indicator = setupIndicatorOf(cfg)
    return indicator.kind === "optional" ? indicator.count : 0
  }

  it("wi_ux2_10 an optional row with no asset lists under Not used by this install, not Improves results", () => {
    const g = setupGroups(config({ grants: [CONFIG_EXAMPLE.grants[0], noAsset] }))
    expect(g.improves).toEqual([])
    expect(g.notUsed).toEqual([{ id: NO_ASSET, needed_for: ["browsing the catalog for scopes"], why: "no_asset" }])
  })

  it("wi_ux2_10 that row is not to look at: not in Improves results' count, the group stays closed, the header stays ✓", () => {
    const cfg = config({ grants: [CONFIG_EXAMPLE.grants[0], noAsset] })
    expect(attentionCount(cfg, "improves")).toBe(0)
    expect(groupNeedsAttention(cfg, "improves")).toBe(false)
    expect(attentionCount(cfg, "not_used")).toBe(0)
    expect(setupIndicatorOf(cfg)).toEqual({ kind: "ready" })
  })

  it("wi_ux2_10 the header's optional count is the Improves results to-look-at count, with and without no-asset rows", () => {
    const cases = [
      config({ grants: [OPTIONAL_MISSING, noAsset] }),
      config({ grants: [OPTIONAL_MISSING, row({ id: "b", required: false, status: "unknown" }), noAsset] }),
      config({ grants: [CONFIG_EXAMPLE.grants[0], noAsset, row({ id: "c", required: false, status: "missing" })] }),
    ]
    for (const cfg of cases) expect(indicatorCount(cfg)).toBe(attentionCount(cfg, "improves"))
    expect(indicatorCount(cases[0])).toBe(1)
    expect(indicatorCount(cases[2])).toBe(1)
  })
})

describe("wi_ux2_09 Not used, Request access and the wait after a grant (AC-WI-UX2-09.6)", () => {
  it("wi_ux2_09 a row this install doesn't use says why; one whose need is unknown couldn't be checked", () => {
    expect(notUsedText("m2_not_installed")).toBe("Not part of this install: the run job has no M2 settings.")
    expect(notUsedText("install_unknown")).toBe("? Couldn't check: the app couldn't read the run job, so whether this is needed is unknown.")
    expect(notUsedText("brand_new" as never)).toBe("? Couldn't check: why this isn't used is unknown.")
  })

  it("wi_ux2_09 Request access holds the GRANT statements of every missing row the app probes, filled in, required first", () => {
    const cfg = config({ grants: [OPTIONAL_MISSING, CONFIG_EXAMPLE.grants[0], MISSING_REQUIRED_GRANT, { ...GENIE_ONE_API_PREVIEW_ROW, status: "missing" }] })
    expect(requestAccessSql(cfg)).toBe(`${MISSING_REQUIRED_GRANT.grant_sql}\n${OPTIONAL_MISSING.grant_sql}`)
    expect(requestAccessSql(config({ grants: [CONFIG_EXAMPLE.grants[0]] }))).toBe("")
  })

  it("wi_ux2_09 the wait is the spec's copy", () => {
    expect(GRANT_WAIT_TEXT).toBe("Grants can take a few minutes to apply. Check again in 5 min")
  })
})

describe("the display guard (M21): a grant's object in words on the row, the exact GRANT only where it is copied", () => {
  it("names a system table in words", () => {
    expect(grantObjectWords("system.ai_gateway.usage")).toBe("the AI Gateway usage table")
    expect(grantLetsText(row({ needed_for: [], privilege: "USE SCHEMA, SELECT", object: "system.ai_gateway.usage" })))
      .toBe("USE SCHEMA, SELECT on the AI Gateway usage table")
  })

  it("every system table the grant list names reads as words, with no path", () => {
    const named = [
      "system.access.audit", "system.ai_gateway.usage", "system.query.history", "system.billing.usage, system.billing.list_prices",
      "system.access.table_lineage", "system.information_schema.table_tags",
    ]
    for (const object of named) expect(displayProblems(grantObjectWords(object))).toEqual([])
  })

  it("any other three-part path reads as its table name, by the display lib's rule", () => {
    expect(grantObjectWords("main.genie_one_eval.runs")).toBe(assetDisplayName("main.genie_one_eval.runs", "table"))
    expect(grantObjectWords("main.genie_one_eval.runs")).toBe("runs")
  })

  it("m21 a row naming several tables names each in words, never their paths (round 2 re-review P1)", () => {
    // The reference-data row sends its objects joined with ", " (genie_one_eval_grants.py).
    expect(grantObjectWords("main.sales.orders, main.sales.items")).toBe("orders and items")
    expect(grantObjectWords("main.sales.orders, main.sales.items, main.sales.returns")).toBe("orders, items and returns")
    expect(displayProblems(grantObjectWords("main.sales.orders, main.sales.items"))).toEqual([])
    expect(grantLetsText(row({ needed_for: [], privilege: "SELECT", object: "main.sales.orders, main.sales.items" })))
      .toBe("SELECT on orders and items")
    // the billing pair is one named row, as before
    expect(grantObjectWords("system.billing.usage, system.billing.list_prices")).toBe("the billing usage and list prices tables")
  })

  it("two-part and plain objects are left as the backend sent them", () => {
    expect(grantObjectWords("main.genie_one_eval")).toBe("main.genie_one_eval")
    expect(grantObjectWords("SQL warehouse")).toBe("SQL warehouse")
  })

  it("m21 a row whose object isn't a table is named by its grant: the experiment folder, never its path (parity P1 4)", () => {
    const path = "/Users/c-feedfacecafe00a1/genie-one-eval"
    expect(grantObjectWords(path, "app_sp.experiment_folder.can_manage")).toBe("the evaluation's MLflow experiment folder")
    expect(grantObjectWords("<experiment-folder>", "app_sp.experiment_folder.can_manage")).toBe("the evaluation's MLflow experiment folder")
    expect(displayProblems(grantObjectWords(path, "app_sp.experiment_folder.can_manage"))).toEqual([])
    expect(grantLetsText({ id: "app_sp.experiment_folder.can_manage", needed_for: [], privilege: "CAN_MANAGE", object: path }))
      .toBe("CAN_MANAGE on the evaluation's MLflow experiment folder")
  })
})
