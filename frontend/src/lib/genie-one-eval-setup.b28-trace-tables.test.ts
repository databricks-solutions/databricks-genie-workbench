// MLflow's trace tables in the engine schema. A missing row says why
// in words, and its GRANT text goes to Request access (a GRANT fixes it, unlike the trace store's egress row).
// Synthetic data only.
import { describe, expect, it } from "vitest"
import { CONFIG_EXAMPLE, config } from "@/components/genie-one-eval/fixtures"
import type { GrantStatus } from "@/types"
import { grantReasonText, isNoGrantRow, requestAccessSql } from "./genie-one-eval-setup"

const SQL = "GRANT MODIFY, SELECT ON TABLE `main`.`genie_one_eval`.`g1e_trace_otel_spans` TO `app-sp`;"
const ROW = (over: Partial<GrantStatus> = {}): GrantStatus => ({
  id: "app_sp.trace_tables.read_write", identity: "app_sp", object: "main.genie_one_eval.g1e_trace_otel_*",
  privilege: "MODIFY, SELECT", status: "missing", required: false, grant_sql: SQL,
  needed_for: ["answer traces can be written to and read from the trace tables"], source: "config",
  reason: "trace_tables_no_grant", ...over,
})

describe("lane B28 UT-1a: the trace tables rows", () => {
  it("each missing reason reads in words", () => {
    expect(grantReasonText(ROW())).toMatch(/MODIFY or SELECT granted on the table itself/)
    expect(grantReasonText(ROW({ reason: "trace_tables_not_created" }))).toMatch(/hasn't created the trace tables/)
    expect(grantReasonText(ROW({ status: "ok", reason: null }))).toBeNull()
  })

  it("a missing row is a GRANT, so its text goes to Request access", () => {
    expect(isNoGrantRow(ROW())).toBe(false)
    const cfg = config({ grants: [...CONFIG_EXAMPLE.grants, ROW()] })
    expect(requestAccessSql(cfg)).toContain(SQL)
  })
})
