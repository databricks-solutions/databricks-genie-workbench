import { readFileSync } from "node:fs"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import { describe, expect, it } from "vitest"
import {
  givenAgentNames,
  diagnosisLabel,
  downloadText,
  missingFactValues,
  openAssetText,
  ownerText,
  recommendationLabel,
  recommendationTitle,
  agentNamesOf,
  assetsText,
  accuracyText,
  estimateRun,
  estimateText,
  formatRelative,
  isLostContact,
  isTerminalStatus,
  isUpstream,
  missingGrantsFrom,
  parseRepeats,
  REASON_TEXT,
  reasonText,
  missingGrantOf,
  nextPollDelay,
  partialBannerText,
  READY_TO_RUN_TEXT,
  setupPendingText,
  setupState,
  sortGrants,
  sortRunsNewestFirst,
  citationText,
  clearHistoryRefusedText,
  deepLinksState,
  earlierConversationText,
  historyErrorText,
} from "./genie-one-eval"
import { ApiError } from "./api"
import type { CheckOutcome, GrantStatus } from "@/types"
import { AI_GATEWAY_GRANT, AI_GATEWAY_REASON, CONFIG_EXAMPLE, MISSING_REQUIRED_GRANT, RUN_DETAIL_EXAMPLE, config, runSummary } from "@/components/genie-one-eval/fixtures"
import { buildAppRouteUrl, parseAppRoute, routesEqual } from "./navigation"

describe("wi_m1_18 launch estimate (WI-M1-18)", () => {
  it("wi_m1_18 calls are questions × repeats and time is calls ÷ 7.6 minutes", () => {
    expect(estimateRun(50, 2)).toEqual({ calls: 100, minutes: 13 })
    expect(estimateRun(42, 2)).toEqual({ calls: 84, minutes: 11 })
    expect(estimateRun(5, 2)).toEqual({ calls: 10, minutes: 1 })
    expect(estimateRun(0, 2)).toEqual({ calls: 0, minutes: 0 })
  })

  it("wi_m1_18 the estimate text names calls and minutes before grading", () => {
    expect(estimateText(42, 2)).toBe("84 calls, about 11 min before grading")
  })

  it("wi_m1_18 runs sort newest first by started_at", () => {
    const older = runSummary({ run_id: "a", started_at: "2026-10-27T10:00:00Z" })
    const newer = runSummary({ run_id: "b", started_at: "2026-10-29T10:00:00Z" })
    expect(sortRunsNewestFirst([older, newer]).map((r) => r.run_id)).toEqual(["b", "a"])
  })


  it("wi_m1_18 repeats accept only a whole integer of at least 1", () => {
    expect(parseRepeats("2")).toBe(2)
    expect(parseRepeats(" 10 ")).toBe(10)
    for (const bad of ["1.5", "1e1", "", " ", "0", "-1", "2abc", "0x2"]) expect(parseRepeats(bad)).toBeNull()
  })

  it("wi_m1_18 a 502 is the Upstream state; other statuses are not", () => {
    expect(isUpstream(new ApiError("Couldn't list the volume.", 502))).toBe(true)
    expect(isUpstream(new ApiError("Boom", 500))).toBe(false)
    expect(isUpstream(new Error("network"))).toBe(false)
  })

  it("wi_m1_18 dates are relative", () => {
    const now = Date.parse("2026-10-29T12:00:00Z")
    expect(formatRelative("2026-10-29T10:00:00Z", now)).toBe("2 h ago")
    expect(formatRelative("2026-10-28T12:00:00Z", now)).toBe("yesterday")
    expect(formatRelative("2026-10-26T12:00:00Z", now)).toBe("3 days ago")
  })
})

describe("wi_m1_15 polling rules (WI-M1-15)", () => {
  it("wi_m1_15 polls every 5 s and backs off 10, 20, 40, then 60 s on errors", () => {
    expect([0, 1, 2, 3, 4, 9].map(nextPollDelay)).toEqual([5000, 10000, 20000, 40000, 60000, 60000])
  })

  it("wi_m1_15 shows lost contact from the second failure", () => {
    expect(isLostContact(1)).toBe(false)
    expect(isLostContact(2)).toBe(true)
  })

  it("wi_m1_15 succeeded, failed, cancelled and partial are terminal; queued and running are not", () => {
    expect(["succeeded", "failed", "cancelled", "partial"].every((s) => isTerminalStatus(s as never))).toBe(true)
    expect(isTerminalStatus("queued")).toBe(false)
    expect(isTerminalStatus("running")).toBe(false)
  })

  it("wi_m1_15 the partial banner counts errored repeats over all repeats", () => {
    expect(partialBannerText(RUN_DETAIL_EXAMPLE)).toBe("1 of 10 repeats errored. Measures use the rest.")
  })

  it("wi_m1_15 ?view=genie-one-eval opens the view and carries run and tab", () => {
    expect(parseAppRoute("?view=genie-one-eval")).toEqual({ view: "genie-one-eval" })
    // From WI-M2-14 an unknown tab opens Overview.
    expect(parseAppRoute("?view=genie-one-eval&run=r1&tab=bogus")).toEqual({ view: "genie-one-eval", runId: "r1", evalTab: "overview" })
    const route = { view: "genie-one-eval" as const, runId: "r1", evalTab: "questions" as const }
    const url = buildAppRouteUrl(route, "https://app.example.com/?view=list")
    expect(url).toBe("/?view=genie-one-eval&run=r1&tab=questions")
    expect(routesEqual(parseAppRoute(url.slice(1)), route)).toBe(true)
  })

  it.each(["overview", "questions", "recommendations", "report"] as const)(
    "wi_m2_14 the route carries the %s tab both ways (AC-08)",
    (evalTab) => {
      const route = { view: "genie-one-eval" as const, runId: "r1", evalTab }
      const url = buildAppRouteUrl(route, "https://app.example.com/?view=list")
      expect(url).toBe(`/?view=genie-one-eval&run=r1&tab=${evalTab}`)
      expect(parseAppRoute(url.slice(1))).toEqual(route)
    },
  )

  it("wi_m2_14 a run with no tab, or an unknown one, opens Overview (AC-08)", () => {
    expect(parseAppRoute("?view=genie-one-eval&run=r1")).toEqual({ view: "genie-one-eval", runId: "r1", evalTab: "overview" })
    expect(parseAppRoute("?view=genie-one-eval&run=r1&tab=scorecard")).toEqual({ view: "genie-one-eval", runId: "r1", evalTab: "overview" })
    expect(buildAppRouteUrl({ view: "genie-one-eval", runId: "r1" }, "https://app.example.com/")).toBe("/?view=genie-one-eval&run=r1&tab=overview")
  })
})

describe("wi_m1_15 reason codes (WI-M1-15, ADR-107)", () => {
  const ADR_107_CODES = [
    "no_sql", "no_reference_sql", "reference_failed", "no_result", "no_expected_sources",
    "column_count", "row_count", "rows_differ", "projection_too_large", "reference_no_access", "no_answer_sql",
  ]

  it("wi_m1_15 every ADR-107 code has plain words, never the raw code", () => {
    for (const code of ADR_107_CODES) {
      const text = reasonText(code)
      expect(text, code).toBeTruthy()
      expect(text, code).not.toBe(code)
      expect(text, code).not.toContain("_")
    }
  })

  it("wi_m1_15 the wording says what happened", () => {
    expect(reasonText("no_sql")).toBe("No SQL in the answer or a hand-off, where the reference returns rows")
    expect(reasonText("no_answer_sql")).toBe("The answer has no SQL to set against the reference, so the reference isn't in question")
    expect(reasonText("no_reference_sql")).toBe("The question has no reference query")
    expect(reasonText("reference_failed")).toBe("The reference query failed")
    expect(reasonText("no_result")).toBe("The answer has SQL, but no result rows were recorded")
    expect(reasonText("no_expected_sources")).toBe("The question has no expected sources to compare citations with")
    expect(reasonText("row_count")).toBe("Different number of rows from the reference")
    expect(reasonText("repeat_error")).toBe("The repeat errored before the check could run")
  })

  it("wi_m1_22 the row check's codes say what projection matching found (ADR-034)", () => {
    expect(reasonText("column_count")).toBe("Fewer columns than the reference, or a different number where the question asks for an exact match")
    expect(reasonText("rows_differ")).toBe("No set of the answer's columns reproduces the reference rows")
    expect(reasonText("projection_too_large")).toBe(
      "The answer has more rows than its 200-row sample and a different number of columns from the reference, so its rows can't be matched",
    )
  })

  it("wi_m1_22 extra answer columns are never named as the problem", () => {
    // Under projection, more answer columns than the reference is allowed.
    for (const code of ["column_count", "rows_differ"]) {
      expect(reasonText(code), code).not.toMatch(/different number of columns|same columns/i)
    }
  })

  it.each([
    ["handoff_unread", "The answer cites a Genie Agent, but no completed hand-off has been read, so the agent's rows are unknown"],
    ["handoff_result_incomplete", "The Genie Agent's query is known, but its result isn't shown to be complete"],
    ["repeat_not_completed", "A repeat didn't finish, so there's no full answer to compare"],
    ["no_answer_evidence", "A repeat has no headline value, so agreement can't be shown"],
    ["page_time_unknown", "A cited or expected Page has no recorded change, so its update time is unknown"],
    ["result_set_incomplete", "Genie One's query results aren't shown to be complete, so the rows can't be checked"],
  ])("wi_m1_15 the shown-complete code %s has plain words (§6.4)", (code, words) => {
    expect(reasonText(code)).toBe(words)
  })

  it.each([
    ["handoff_no_sql", "Genie One handed the question to a Genie Agent, which asked back or answered without a query, so there are no rows to compare"],
    ["no_sql_reference_empty", "No SQL in the answer or a hand-off, and the reference returns no rows, so rows can't show whether the answer is right"],
  ])("wi_m1_06 diagnosis 1.9's not-evaluable code %s has plain words", (code, words) => {
    expect(reasonText(code)).toBe(words)
  })

  it("wi_m1_15 the wording uses no outcome synonyms and no reasoning language", () => {
    for (const text of Object.values(REASON_TEXT)) {
      expect(text).not.toMatch(/\b(passed|failure|success|wrong|correct|incorrect|n\/e|reasoning|thought)\b/i)
    }
  })

  it("wi_m3a_02 the judge and Prompt Registry reasons have their own sentence, the registry's naming its grant row", () => {
    for (const code of ["no_trace", "prompt_registry_unavailable", "prompt_mismatch"]) {
      expect(reasonText(code)).not.toBe(code)
    }
    expect(reasonText("prompt_registry_unavailable")).toContain("app_sp.engine_schema.prompt_registry")
  })

  it.each([
    ["handoff_ambiguous", "The answer cites a Genie Agent, but which of the agent's conversations answered can't be told, so the agent's rows are unknown"],
    ["rows_matched", "The rows match the reference, so the reference isn't in question"],
    ["single_repeat", "The run asked each question once, so there's no second answer to compare"],
    ["no_baseline", "There's no earlier run to compare with"],
    ["not_built", "This check isn't built yet"],
    ["quick_verdict_m3", "This check needs a quick verdict, which isn't available yet"],
    ["leakage", "The proposed text would have carried benchmark content, so no fix was proposed"],
  ])("wi_m1_15 the documented code %s has plain words, never the code (§6.4)", (code, words) => {
    expect(reasonText(code)).toBe(words)
  })

  it("wi_m1_15 an unknown code falls back to the raw code; null and empty show nothing", () => {
    expect(reasonText("a_code_from_a_newer_engine")).toBe("a_code_from_a_newer_engine")
    expect(reasonText("no_access:app_sp.system_catalog.use_catalog")).toBe("no_access:app_sp.system_catalog.use_catalog")
    expect(reasonText(null)).toBeNull()
    expect(reasonText("")).toBeNull()
  })

  it("W75 a stored hand-off refusal's retired eval_sp grant finds the app service principal's Setup row (api X.next)", () => {
    const row = { ...AI_GATEWAY_GRANT, id: "app_sp.genie_agents.can_manage" }
    expect(missingGrantOf("no_access:eval_sp.genie_agents.can_view", [AI_GATEWAY_GRANT, row])).toBe(row)
    expect(missingGrantOf("no_access:app_sp.genie_agents.can_manage", [row])).toBe(row)
    expect(missingGrantOf("no_access:eval_sp.genie_agents.can_view", [AI_GATEWAY_GRANT])).toBeNull()
  })

  it("wi_m2_22 a no_access:<grant id> reason finds its grant row by exact id, and nothing else does (ux-spec missing-grant reasons)", () => {
    expect(missingGrantOf(AI_GATEWAY_REASON, [CONFIG_EXAMPLE.grants[0], AI_GATEWAY_GRANT])).toBe(AI_GATEWAY_GRANT)
    expect(missingGrantOf(`no_access:${AI_GATEWAY_GRANT.id}.extra`, [AI_GATEWAY_GRANT])).toBeNull()
    expect(missingGrantOf("no_access:app_sp.system_ai_gateway", [AI_GATEWAY_GRANT])).toBeNull()
    expect(missingGrantOf(AI_GATEWAY_GRANT.id, [AI_GATEWAY_GRANT])).toBeNull()
    expect(missingGrantOf("no_access:", [AI_GATEWAY_GRANT])).toBeNull()
    expect(missingGrantOf(AI_GATEWAY_REASON, [])).toBeNull()
    expect(missingGrantOf(null, [AI_GATEWAY_GRANT])).toBeNull()
  })

  it.each(["constructor", "__proto__", "toString", "hasOwnProperty", "valueOf", "isPrototypeOf", "__defineGetter__"])(
    "wi_m1_15 the reserved name %j falls back to the raw code, a string",
    (code) => {
      const text = reasonText(code)
      expect(typeof text).toBe("string")
      expect(text).toBe(code)
    },
  )
})

describe("wi_m1_17 checklist ordering (WI-M1-17)", () => {
  it("wi_m1_17 lists missing items first, required before optional", () => {
    const sorted = sortGrants([...CONFIG_EXAMPLE.grants, MISSING_REQUIRED_GRANT])
    expect(sorted.map((g) => g.id)).toEqual([
      "app_sp.engine_schema.read_write",
      "app_sp.system_catalog.use_catalog",
      "eval_identity.genie_one_mcp.access",
      "app_sp.catalog.use_catalog",
    ])
  })

  it("wi_m1_17 reads the missing IDs from a 409 body", () => {
    const body = { detail: "Required grants are missing", missing_grants: ["app_sp.engine_schema.read_write"] }
    expect(missingGrantsFrom(new ApiError(body.detail, 409, null, body))).toEqual(["app_sp.engine_schema.read_write"])
    expect(missingGrantsFrom(new ApiError("nope", 500))).toBeNull()
  })
})

describe("wi_m1_19 accuracy reads answer_accuracy (WI-M1-19, ADR-030)", () => {
  it("wi_m1_19 the figure is answer_accuracy with its coverage", () => {
    expect(accuracyText(runSummary())).toBe("75% (3 of 4 evaluable)")
    expect(accuracyText(runSummary({ answer_accuracy: { value: 1, evaluable: 2, total: 5 } }))).toBe("100% (2 of 2 evaluable)")
  })

  it("wi_m1_19 zero evaluable says so and shows no percentage", () => {
    expect(accuracyText(runSummary({ answer_accuracy: { value: null, evaluable: 0, total: 5 } }))).toBe("No evaluable questions")
    expect(accuracyText(runSummary({ answer_accuracy: { value: 0, evaluable: 0, total: 5 } }))).toBe("No evaluable questions")
  })

  it("wi_m1_19 questions_passed and questions_evaluable never set the figure (run eea48140)", () => {
    // Every question passed on the citation check alone; no row check was evaluable.
    const run = runSummary({ questions_passed: 5, questions_evaluable: 5, answer_accuracy: { value: null, evaluable: 0, total: 5 } })
    expect(accuracyText(run)).toBe("No evaluable questions")
    expect(accuracyText(runSummary({ questions_passed: 0, questions_evaluable: 0 }))).toBe("75% (3 of 4 evaluable)")
  })

  it("wi_m1_19 not graded yet, or a backend that doesn't send it, shows -", () => {
    expect(accuracyText(runSummary({ answer_accuracy: null }))).toBe("-")
    expect(accuracyText(runSummary({ answer_accuracy: undefined }))).toBe("-")
    expect(accuracyText(runSummary({ answer_accuracy: { value: null, evaluable: 4, total: 5 } }))).toBe("-")
  })
})

describe("wi_m1_20 reference data access reason (WI-M1-20, ADR-032)", () => {
  it("wi_m1_20 names the identity, the object and the grants (AC-WI-M1-20.3)", () => {
    const check: CheckOutcome = { check_id: "rows_match", outcome: "not_evaluable", reason: "reference_no_access", object: "main.finance.revenue" }
    expect(reasonText(check.reason, check)).toBe(
      "The reference query can't run as the app service principal: it can't read main.finance.revenue. Grant it USE CATALOG, USE SCHEMA and SELECT on that object, or fix the query.",
    )
  })

  it("wi_m1_20 without an object it says the reference data, and still names the identity and the grants", () => {
    for (const evidence of [null, {}, { object: null }, { object: "" }]) {
      expect(reasonText("reference_no_access", evidence)).toBe(
        "The reference query can't run as the app service principal: it can't read the reference data. Grant it USE CATALOG, USE SCHEMA and SELECT on the objects the query reads, or fix the query.",
      )
    }
  })

  it("wi_m1_20 an object on any other reason adds nothing", () => {
    expect(reasonText("no_sql", { object: "main.finance.revenue" })).toBe("No SQL in the answer or a hand-off, where the reference returns rows")
  })

  it("wi_m1_20 the raw code never shows, and other reference failures keep their words", () => {
    expect(reasonText("reference_no_access")).not.toContain("reference_no_access")
    expect(reasonText("reference_failed", { object: "main.sales.orders" })).toBe("The reference query failed")
  })
})

describe("wi_m1_24 checklist readiness (WI-M1-24, ADR-035)", () => {
  const ok = (grant: GrantStatus): GrantStatus => ({ ...grant, status: "ok" })
  const [catalog, system, genieOne] = CONFIG_EXAMPLE.grants

  it("wi_m1_24 only required grants unknown: ready, with the count", () => {
    const setup = setupState(config({ grants: [catalog, ok(system), genieOne] }))
    expect(setup.ready).toBe(true)
    expect(setup.pending.map((g) => g.id)).toEqual(["eval_identity.genie_one_mcp.access"])
    expect(setupPendingText(setup.pending.length)).toBe("1 check runs with the first run")
    expect(setupPendingText(2)).toBe("2 checks run with the first run")
    expect(setupPendingText(0)).toBeNull()
  })

  it("wi_m1_24 every grant ok, the recorded probe included: plain Ready to run", () => {
    const setup = setupState(config({ grants: [catalog, ok(system), ok(genieOne)] }))
    expect(setup).toEqual({ ready: true, pending: [] })
    expect(READY_TO_RUN_TEXT).toBe("Ready to run")
  })

  it("wi_m1_24 a required grant missing, or no start: setup needed", () => {
    expect(setupState(config({ grants: [catalog, ok(system), { ...genieOne, status: "missing" }] })).ready).toBe(false)
    expect(setupState(config({ grants: [catalog, ok(system), genieOne], can_start: false })).ready).toBe(false)
    expect(setupState(config({ grants: [catalog, ok(system), genieOne], configured: false })).ready).toBe(false)
  })
})

describe("wi_ux2_10 the Setup verdict reads required checks only (AC-WI-UX2-10.8; the human, 2026-11-19)", () => {
  const ok = (grant: GrantStatus): GrantStatus => ({ ...grant, status: "ok" })
  const [catalog, system, genieOne] = CONFIG_EXAMPLE.grants

  it("wi_ux2_10 an optional check that is missing or unknown never makes Setup needed", () => {
    expect(setupState(config({ grants: [catalog, { ...system, status: "missing" }, ok(genieOne)] })).ready).toBe(true)
    expect(setupState(config({ grants: [catalog, { ...system, status: "unknown" }, ok(genieOne)] })).ready).toBe(true)
    // The example's own optional row is missing: still Ready to run.
    expect(setupState(config()).ready).toBe(true)
  })
})

describe("wi_m2_22 M2 copy helpers (WI-M2-22)", () => {
  it("wi_m2_22 the M2 checks' reason codes read plain words, never the code (AC-08, ai-engineer's request)", () => {
    const codes: Record<string, string> = {
      no_llm_endpoint: "No AI grader is set up for this run, so this check didn't run",
      grader_error: "The AI grader didn't give a usable answer, so this check didn't run",
      no_key_terms: "The question has no key terms to look for",
      no_citations: "The answer cites no source, so there's nothing to check it against",
      no_citation_for_defined_term: "The answer cites nothing for the question's key terms",
      hidden_from_identity: "The defining source exists, but the asking group can't read it",
      missing_context: "No source defines what the question needs",
    }
    for (const [code, text] of Object.entries(codes)) expect(reasonText(code)).toBe(text)
  })

  it("wi_m2_18 source_exists's not-evaluable reasons read §6.4's plain words, which fit every check that emits them", () => {
    expect(reasonText("no_metadata_access")).toBe("The metadata reader can't look the asset up")
    expect(reasonText("source_text_unreadable")).toBe(
      "The cited source's text can't be read (for example a Page, until a Pages read API exists)")
  })

  it("wi_m2_18 source_exists's undecided fail reads plain words, never the code", () => {
    expect(reasonText("hidden_or_missing_undecided")).toBe(
      "A source is missing, and whether the question's term is hidden from this identity can't be told until a Page can be read")
  })

  it("wi_m2_22 the facts check's four reasons read the ux-spec text (AC-WI-M2-22.6)", () => {
    expect(reasonText("expected_value_missing")).toBe("The answer doesn't state a value the expected facts name.")
    // Lane M24d (the the Correctness judge's verdict counts directly on human facts.
    expect(reasonText("values_found")).toBe("Every expected value appears in the answer. That alone doesn't show the facts are right, so the Correctness judge decides.")
    expect(reasonText("no_expected_values")).toBe("The expected facts name no number or quoted text to look for, so the answer isn't checked against them.")
    expect(reasonText("no_expected_facts")).toBe("The question has no expected facts to check against.")
  })

  it("wi_m2_22 missing fact values come only from a list of strings in evidence.missing_values (A-06)", () => {
    expect(missingFactValues({ missing_values: ["3.9M", "", 4, "Q3"] })).toEqual(["3.9M", "Q3"])
    expect(missingFactValues({ missing_values: "3.9M" })).toEqual([])
    expect(missingFactValues({ missing: ["3.9M"] })).toEqual([])
    expect(missingFactValues(null)).toEqual([])
  })

  it("wi_m2_22 a diagnosis is Likely only from an exact check, never for an unsupported claim (design §6.5)", () => {
    expect(diagnosisLabel({ confidence: "exact", category: "conflicting_definitions" })).toBe("Likely")
    expect(diagnosisLabel({ confidence: "ai", category: "conflicting_definitions" })).toBe("Possible")
    expect(diagnosisLabel({ confidence: "exact", category: "unsupported_claim" })).toBe("Possible")
    expect(diagnosisLabel({ confidence: "decision" as "exact", category: "missing_context" })).toBe("Possible")
  })

  it("wi_m2_22 a recommendation's label is Likely, Possible or nothing (ux-spec copy rules)", () => {
    expect([recommendationLabel("Likely"), recommendationLabel("Possible")]).toEqual(["Likely", "Possible"])
    for (const other of ["Verified", "likely", "No effect", "", null, undefined]) expect(recommendationLabel(other)).toBeNull()
  })

  it("wi_m2_22 a hidden card's title names the asset and never says create, whatever the action (ADR-022)", () => {
    for (const action of ["grant_access", "confirm_intent", "create_page", "create_subdomain"]) {
      const title = recommendationTitle({ category: "hidden_from_identity", action, target_ref: "metric_view:main.finance.mv_churn" })
      expect(title).toBe("Hidden from this identity: main.finance.mv_churn")
    }
    expect(recommendationTitle({ category: "missing_context", action: "create_page", target_ref: "table:main.finance.revenue" })).toBe("Create a Page for main.finance.revenue")
  })

  it("wi_ux2_10 a Page is named as Genie One cites it, never by its ID (AC-WI-UX2-10.1)", () => {
    const page = (ref: string, label: string) => ({ kind: "page" as const, ref, label, url: `https://h/pages/${ref}` })
    const detail = { questions: [{ repeats: [{ citations: [page("p-1", "Revenue"), page("p-1", "Revenue"), page("p-2", " p-2 ")] }] }] }
    const names = agentNamesOf(detail as unknown as Parameters<typeof agentNamesOf>[0])
    expect([...names]).toEqual([["p-1", "Revenue"]])
    const update = { category: "missing_context", action: "update_page", target_ref: "page:p-1" }
    expect(recommendationTitle(update, names)).toBe("Update the Page Revenue")
    expect(recommendationTitle({ ...update, target_ref: "page:p-2" }, names)).toBe("Update this Page")
    expect(recommendationTitle({ ...update, action: "consolidate_pages", target_ref: "page:p-2" }, names)).toBe("Consolidate the Pages behind this Page")
    expect(recommendationTitle({ ...update, category: "hidden_from_identity", action: "confirm_intent", target_ref: "page:p-2" })).toBe("Hidden from this identity: this Page")
    expect(assetsText(["page:p-1", "page:p-2", "page:p-3"], names)).toBe("Revenue and 2 more Pages")
    expect(assetsText(["page:p-2"], names)).toBe("this Page")
    expect(assetsText(["agent:01x", "page:p-2", "page:p-3"])).toBe("this agent and these 2 Pages")
    expect(assetsText(["page:p-1", "agent:01x", "page:p-2"], names)).toBe("Revenue, one more agent and one more Page")
  })

  it("wi_ux2_10 an agent is named as Genie One cites it, never by its space ID (AC-WI-UX2-10.1)", () => {
    const cite = (ref: string, label: string) => ({ kind: "agent" as const, ref, label, url: `https://h/genie/rooms/${ref}` })
    const detail = {
      questions: [
        { repeats: [{ citations: [cite("01aa", "Fleet Ops"), cite("01bb", "Revenue agent"), { kind: "table_or_metric_view" as const, ref: "main.t", label: "t", url: "u" }] }] },
        { repeats: [{ citations: [cite("01aa", "Fleet Ops agent")] }, { citations: [cite("01aa", "Fleet Ops agent"), cite("01cc", " 01cc "), cite("01dd", "  ")] }] },
      ],
    }
    const names = agentNamesOf(detail as unknown as Parameters<typeof agentNamesOf>[0])
    expect([...names]).toEqual([["01aa", "Fleet Ops agent"], ["01bb", "Revenue agent"]])
    expect(agentNamesOf(null).size).toBe(0)
    const seed = { category: "missing_context", action: "seed_benchmark", target_ref: "agent:01aa" }
    expect(recommendationTitle(seed, names)).toBe("Seed Auto-Optimize benchmarks for Fleet Ops agent")
    expect(recommendationTitle(seed)).toBe("Seed Auto-Optimize benchmarks for this agent")
    expect(recommendationTitle({ ...seed, target_ref: "agent:01cc" }, names)).toBe("Seed Auto-Optimize benchmarks for this agent")
    expect(recommendationTitle({ ...seed, category: "hidden_from_identity", target_ref: "agent:01bb" }, names)).toBe("Hidden from this identity: Revenue agent")
    expect(recommendationTitle({ category: "missing_context", action: "add_comment", target_ref: "table:main.finance.t" }, names)).toBe("Add a comment to main.finance.t")
    expect(assetsText(["agent:01aa", "table:main.t", "agent:01aa"], names)).toBe("Fleet Ops agent and main.t")
    expect(assetsText(["agent:01aa", "agent:01x", "agent:01y"], names)).toBe("Fleet Ops agent and 2 more agents")
    expect(assetsText(["agent:01x"], names)).toBe("this agent")
    expect(assetsText(["agent:01x", "agent:01y", "agent:01z"])).toBe("these 3 agents")
    expect(assetsText(["agent:01aa", "agent:01x"], names)).toBe("Fleet Ops agent and one more agent")
  })

  // The backend's results.agent_names holds the same cases (api 1.29).
  const shared = JSON.parse(readFileSync(join(dirname(fileURLToPath(import.meta.url)), "../../../backend/tests/fixtures/agent_names_cases.json"), "utf8")) as {
    cases: { name: string; questions: [string, string, string][][][]; names: [string, string][] }[]
  }
  it.each(shared.cases)("wi_ux2_10 agent names as the backend gives them: $name", ({ questions, names }) => {
    const detail = { questions: questions.map((repeats) => ({ repeats: repeats.map((cites) => ({ citations: cites.map(([kind, ref, label]) => ({ kind, ref, label, url: "u" })) })) })) }
    expect([...agentNamesOf(detail as unknown as Parameters<typeof agentNamesOf>[0])]).toEqual(names)
  })

  it("wi_ux2_10 the recommendations' names are given or not, never guessed (api 1.29)", () => {
    expect(givenAgentNames({ agent_names: undefined })).toBeNull()
    expect(givenAgentNames({ agent_names: {} })?.size).toBe(0)
    expect([...givenAgentNames({ agent_names: { "01aa": "Fleet Ops agent" } })!]).toEqual([["01aa", "Fleet Ops agent"]])
  })

  it("wi_m2_22 owner, download and open-asset text", () => {
    expect(ownerText("curator", "finance-curators")).toBe("Curator · finance-curators")
    expect(ownerText("platform_admin", "platform_admin:no_domain")).toBe("Platform admin (no owner found: the asset has no domain)")
    expect(downloadText({ filename: "comment-1a2b3c4d5e6f.sql", media_type: "application/sql" })).toBe("Download .sql")
    expect(downloadText({ filename: "artifact", media_type: "application/json" })).toBe("Download .json")
    expect(openAssetText("metric_view:main.finance.mv_churn")).toBe("Open metric view (new tab)")
    expect(openAssetText("question:q-07")).toBe("Open asset (new tab)")
  })
})

describe("wi_m2_32 history-clearing helpers (openapi 1.9)", () => {
  const refused = (detail: string) => new ApiError(detail || "Conflict", 409, null, { detail, missing_grants: [], code: "clear_history_not_declared" })

  it("wi_m2_32 the clearing 409 is not a missing-grants 409, and gives its detail", () => {
    expect(missingGrantsFrom(refused("Leave the box checked."))).toBeNull()
    expect(clearHistoryRefusedText(refused("Leave the box checked."))).toBe("Leave the box checked.")
    expect(clearHistoryRefusedText(refused(""))).toBe(
      "This deployment can't start a run without clearing history yet. Leave the box checked, or ask an admin to deploy the update.",
    )
  })

  it("wi_m2_32 a 409 without code, or another status, is no clearing refusal", () => {
    expect(clearHistoryRefusedText(new ApiError("x", 409, null, { detail: "x", missing_grants: ["a"] }))).toBeNull()
    expect(missingGrantsFrom(new ApiError("x", 409, null, { detail: "x", missing_grants: ["a"] }))).toEqual(["a"])
    expect(clearHistoryRefusedText(new ApiError("x", 400, null, { detail: "x", code: "clear_history_not_declared" }))).toBeNull()
    expect(clearHistoryRefusedText(new Error("x"))).toBeNull()
  })

  it("wi_m2_32 a conversation citation reads Earlier conversation", () => {
    expect(citationText({ kind: "conversation", ref: "t1", label: "t1", url: "u" })).toBe("Earlier conversation")
    expect(citationText({ kind: "web", ref: "w", label: "Docs", url: "u" })).toBe("Docs")
  })

  it("wi_m2_32 the earlier-conversation count line, singular, plural and none", () => {
    expect(earlierConversationText(undefined)).toBeNull()
    expect(earlierConversationText(0)).toBeNull()
    expect(earlierConversationText(1)).toBe("1 answer cites an earlier Genie One conversation of this identity, so earlier answers may have shaped it.")
    expect(earlierConversationText(2)).toBe("2 answers cite an earlier Genie One conversation of this identity, so earlier answers may have shaped them.")
  })

  it("wi_m2_32 history errors map by reason; anything else is null", () => {
    expect(historyErrorText("prepare: genie_one_history preview_off")).toContain("the Genie One API preview is off")
    expect(historyErrorText("prepare: genie_one_history run_in_progress")).toContain("another run on the same identity")
    for (const reason of ["forbidden", "error"]) {
      expect(historyErrorText(`prepare: genie_one_history ${reason}`)).toBe(
        "The run stopped before asking anything: it couldn't clear the asking group's Genie One history. Nothing was asked.",
      )
    }
    // What happened and what to do
    expect(historyErrorText("prepare: genie_one_history delete_failed")).toBe(
      "The run deletes the asking group's earlier Genie One chats before it asks, and asks only once Genie One no longer lists them. After 10 minutes Genie One still listed some (it can take several minutes to remove them), or a delete failed. Run again in a few minutes; if it stops the same way again, open the job run.",
    )
    for (const other of [null, "", "prepare: genie_one_history constructor", "prepare: genie_one_history preview_off extra", "grade: genie_one_history error"]) {
      expect(historyErrorText(other)).toBeNull()
    }
  })

  it("wi_m2_32 deep_links: live and expired as sent; absent or any other value is unknown (openapi 1.10)", () => {
    expect(deepLinksState("live")).toBe("live")
    expect(deepLinksState("expired")).toBe("expired")
    for (const other of ["unknown", undefined, null, "", "LIVE", true, false, "constructor"]) {
      expect(deepLinksState(other)).toBe("unknown")
    }
  })

  it("wi_m2_32 earlier_conversation_cited reads its ux-spec text", () => {
    expect(reasonText("earlier_conversation_cited")).toBe(
      "This answer cites an earlier Genie One conversation of this identity, so earlier answers may have shaped it.",
    )
  })
})
