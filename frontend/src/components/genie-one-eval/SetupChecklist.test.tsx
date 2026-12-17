// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { GRANT_WAIT_TEXT, requestAccessSql } from "@/lib/genie-one-eval-setup"
import { READ_ONLY_TEXT, SetupChecklist } from "./SetupChecklist"
import { AI_GATEWAY_GRANT, CONFIG_EXAMPLE, GENIE_ONE_API_PREVIEW_ROW, MISSING_REQUIRED_GRANT, RUN_ID, config } from "./fixtures"
import { displayProblems } from "@/lib/genie-one-eval-display"
import type { GenieOneEvalConfig, GrantStatus } from "@/types"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

async function render(cfg: GenieOneEvalConfig | null, opts: { loading?: boolean; error?: string | null; onRecheck?: () => void; focusGrantId?: string } = {}) {
  await act(async () => root.render(
    <SetupChecklist config={cfg} loading={opts.loading ?? false} error={opts.error ?? null} onRecheck={opts.onRecheck ?? (() => {})} focusGrantId={opts.focusGrantId} />,
  ))
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const text = () => host.textContent ?? ""
const click = async (testId: string) => act(async () => (q(testId) as HTMLButtonElement).click())
/** Opens every closed group (Needed to run, Improves results, Not used). */
async function openAll() {
  for (const t of [...host.querySelectorAll<HTMLButtonElement>("[data-testid$='-toggle'][aria-expanded='false']")]) {
    await act(async () => t.click())
  }
}
const groupOpen = (id: string) => q(`g1e-setup-group-${id}`)?.getAttribute("data-open")
const admin = (cfg: GenieOneEvalConfig): GenieOneEvalConfig => ({ ...cfg, caller_is_admin: true })

describe("wi_m1_17 setup checklist (WI-M1-17)", () => {
  it("wi_m1_17 renders each grant item in all 3 statuses: ok, missing, unknown", async () => {
    await render(CONFIG_EXAMPLE)
    await openAll()
    expect(q("g1e-setup-grant-app_sp.catalog.use_catalog")?.getAttribute("data-status")).toBe("ok")
    expect(q("g1e-setup-grant-app_sp.system_catalog.use_catalog")?.getAttribute("data-status")).toBe("missing")
    expect(q("g1e-setup-grant-eval_identity.genie_one_mcp.access")?.getAttribute("data-status")).toBe("unknown")
    // The optional missing row never makes Setup needed; the required unknown one is checked by the first run.
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("ready")
  })

  it("wi_m1_17 a missing required item shows copyable SQL, listed first", async () => {
    const writeText = vi.fn(async () => {})
    Object.assign(navigator, { clipboard: { writeText } })
    await render(admin(config({ can_start: false, grants: [...CONFIG_EXAMPLE.grants, MISSING_REQUIRED_GRANT] })))
    const items = [...host.querySelectorAll("[data-testid^='g1e-setup-grant-']")]
    expect(items[0].getAttribute("data-testid")).toBe(`g1e-setup-grant-${MISSING_REQUIRED_GRANT.id}`)
    await click(`g1e-setup-show-sql-${MISSING_REQUIRED_GRANT.id}`)
    const block = q(`g1e-setup-sql-${MISSING_REQUIRED_GRANT.id}`)!
    expect(block.textContent).toContain(MISSING_REQUIRED_GRANT.grant_sql)
    expect(text()).toContain("Run this as an admin:")
    await act(async () => (block.querySelector("button") as HTMLButtonElement).click())
    expect(writeText).toHaveBeenCalledWith(MISSING_REQUIRED_GRANT.grant_sql)
  })

  it("wi_m1_17 a missing required item that /config probes (source config) shows its SQL, as an absent source does (AC-WI-M1-17.2)", async () => {
    await render(admin(config({ can_start: false, grants: [{ ...MISSING_REQUIRED_GRANT, source: "config", recorded_run_id: null, recorded_at: null }] })))
    await click(`g1e-setup-show-sql-${MISSING_REQUIRED_GRANT.id}`)
    expect(q(`g1e-setup-sql-${MISSING_REQUIRED_GRANT.id}`)?.textContent).toContain(MISSING_REQUIRED_GRANT.grant_sql)
    expect(q(`g1e-setup-recorded-${MISSING_REQUIRED_GRANT.id}`)).toBeNull()
  })

  it("wi_m1_17 a missing optional item names what will be not evaluable", async () => {
    await render(CONFIG_EXAMPLE)
    const item = q("g1e-setup-grant-app_sp.system_catalog.use_catalog")!
    expect(q("g1e-setup-group-improves")?.contains(item)).toBe(true)
    expect(item.textContent).toContain("these are not evaluable: system table joins")
  })

  it("wi_m1_24 a required unknown item says the first run checks it, never ok", async () => {
    await render(admin(CONFIG_EXAMPLE))
    await openAll()
    const item = q("g1e-setup-grant-eval_identity.genie_one_mcp.access")!
    // Not checked yet, with a neutral mark; never "? Couldn't check" or its "?" mark.
    expect(q("g1e-setup-not-checked-eval_identity.genie_one_mcp.access")?.textContent).toBe("Not checked yet: your first run checks it")
    expect(q("g1e-setup-status-eval_identity.genie_one_mcp.access")?.textContent).toBe("Not checked yet")
    expect(item.getAttribute("data-not-checked-yet")).toBe("true")
    expect(item.querySelector("[data-testid='g1e-setup-mark-not-yet']")).not.toBeNull()
    expect(q("g1e-setup-couldnt-eval_identity.genie_one_mcp.access")).toBeNull()
    expect(item.textContent).not.toContain("Couldn't check")
    expect(item.querySelector("[data-testid^='g1e-setup-show-sql-']")).toBeNull()
    expect(item.querySelector(".text-success")).toBeNull()
    expect(item.textContent).not.toMatch(/\bok\b|In place/)
  })

  it("wi_m1_17 Check again calls the recheck and is disabled while loading", async () => {
    const onRecheck = vi.fn()
    await render(CONFIG_EXAMPLE, { onRecheck })
    await act(async () => (q("g1e-setup-recheck") as HTMLButtonElement).click())
    expect(onRecheck).toHaveBeenCalledTimes(1)
    await render(CONFIG_EXAMPLE, { loading: true, onRecheck })
    expect((q("g1e-setup-recheck") as HTMLButtonElement).disabled).toBe(true)
  })

  it("wi_m1_17 every grant ok collapses to Setup: Ready, expandable", async () => {
    const ok = config({ grants: CONFIG_EXAMPLE.grants.map((g) => ({ ...g, status: "ok" as const })) })
    await render(ok)
    expect(q("g1e-setup-summary")?.textContent).toBe("Ready to run")
    expect(host.querySelectorAll("[data-testid^='g1e-setup-grant-']")).toHaveLength(0)
    await click("g1e-setup-group-needed-toggle")
    expect(host.querySelectorAll("[data-testid^='g1e-setup-grant-']")).toHaveLength(2)
    await click("g1e-setup-group-improves-toggle")
    expect(host.querySelectorAll("[data-testid^='g1e-setup-grant-']")).toHaveLength(3)
  })

  it("wi_m1_17 loading shows a skeleton list with Check again disabled", async () => {
    await render(null, { loading: true })
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("loading")
    expect((q("g1e-setup-recheck") as HTMLButtonElement).disabled).toBe(true)
  })

  it("wi_m1_17 a failed check says Couldn't check setup. with Try again", async () => {
    const onRecheck = vi.fn()
    await render(null, { error: "Request timed out. Please try again.", onRecheck })
    expect(text()).toContain("Couldn't check setup.")
    await act(async () => (q("g1e-setup-retry") as HTMLButtonElement).click())
    expect(onRecheck).toHaveBeenCalled()
  })

  it("wi_m1_17 not configured shows the job and schema settings", async () => {
    await render(config({ configured: false, can_start: false, job_id: null }))
    expect(text()).toContain("isn't configured")
    expect(text()).toContain("Job is deployed")
    expect(text()).toContain("Schema main.genie_one_eval is set")
    expect(groupOpen("needed")).toBe("true")
  })
})

describe("wi_ux2_10 in-place rows are compact chips, rows to look at are full rows (AC-WI-UX2-10.9)", () => {
  it("wi_ux2_10 an open group shows in-place rows as chips and its rows to look at as full rows", async () => {
    await render(config({ grants: [...okGrants().slice(0, 1), CONFIG_EXAMPLE.grants[1], AI_GATEWAY_GRANT, CONFIG_EXAMPLE.grants[2]] }))
    await openAll()
    expect(q("g1e-setup-grant-app_sp.catalog.use_catalog")?.getAttribute("data-form")).toBe("chip")
    expect(q(`g1e-setup-grant-${AI_GATEWAY_GRANT.id}`)?.getAttribute("data-form")).toBe("chip")
    expect(q("g1e-setup-grant-app_sp.system_catalog.use_catalog")?.getAttribute("data-form")).toBe("row")
    expect(q("g1e-setup-grant-eval_identity.genie_one_mcp.access")?.getAttribute("data-form")).toBe("row")
  })

  it("wi_ux2_10 a chip carries what the check lets you do, and none of the row's status words or controls", async () => {
    await render(admin(config({ grants: [...okGrants().slice(0, 1), CONFIG_EXAMPLE.grants[1]] })))
    await openAll()
    const chip = q("g1e-setup-grant-app_sp.catalog.use_catalog")!
    expect(chip.textContent).toBe("Every run")
    expect(chip.querySelector("[data-testid^='g1e-setup-show-sql-']")).toBeNull()
    expect(chip.textContent).not.toContain("In place")
    expect(q("g1e-setup-status-app_sp.catalog.use_catalog")).toBeNull()
    expect(q("g1e-setup-chips")?.contains(chip)).toBe(true)
  })

  it("wi_ux2_10 an in-place row with a control (an admin's principal) stays a full row, so its Show SQL is reachable", async () => {
    await render(admin(config({ grants: [...okGrants(), evalRow({ status: "ok", principal: EVAL_APP_ID, recorded_run_id: RUN_ID, recorded_at: "2026-11-03T10:00:00Z" })] })))
    await openAll()
    expect(q(`g1e-setup-grant-${CAN_VIEW}`)?.getAttribute("data-form")).toBe("row")
    expect(q(`g1e-setup-show-sql-${CAN_VIEW}`)).not.toBeNull()
  })
})

describe("wi_m1_24 the recorded Genie One probe (WI-M1-24, ADR-035)", () => {
  const GENIE_ONE = "eval_identity.genie_one_mcp.access"
  const withStatus = (genieOne: GrantStatus["status"], others: GrantStatus["status"] = "ok") => config({
    grants: CONFIG_EXAMPLE.grants.map((g) => ({ ...g, status: g.id === GENIE_ONE ? genieOne : others })),
  })

  it("wi_m1_24 before any run, only the Genie One row unknown: Ready with 1 check pending, collapsed", async () => {
    await render(withStatus("unknown"))
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("ready")
    expect(q("g1e-setup-summary")?.textContent).toBe("Ready to run")
    expect(text()).not.toContain("Setup needed")
    expect(host.querySelectorAll("[data-testid^='g1e-setup-grant-']")).toHaveLength(0)
    await openAll()
    expect(q(`g1e-setup-grant-${GENIE_ONE}`)?.textContent).toContain("Not checked yet: your first run checks it")
  })

  it("wi_m1_24 a recorded ok probe: plain Ready", async () => {
    await render(withStatus("ok"))
    expect(q("g1e-setup-summary")?.textContent).toBe("Ready to run")
    await openAll()
    expect(q(`g1e-setup-grant-${GENIE_ONE}`)?.getAttribute("data-status")).toBe("ok")
  })

  it("wi_m1_24 a recorded missing probe: Setup needed, expanded", async () => {
    await render(config({ ...withStatus("missing"), can_start: false }))
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("needed")
    expect(text()).toContain("Setup needed")
    expect(q(`g1e-setup-grant-${GENIE_ONE}`)?.getAttribute("data-status")).toBe("missing")
  })

  const NOW = Date.parse("2026-10-30T12:00:00Z")
  const recorded = (status: GrantStatus["status"]) => config({
    grants: CONFIG_EXAMPLE.grants.map((g) => g.id === GENIE_ONE
      ? { ...g, status, recorded_run_id: RUN_ID, recorded_at: "2026-10-30T10:00:00Z" }
      : { ...g, status: "ok" as const }),
  })

  it("wi_m1_24 a run-recorded missing probe: Setup needed, the fix-and-start text with its run and time, no SQL (AC-WI-M1-24.3)", async () => {
    const onOpenRun = vi.fn()
    await act(async () => root.render(
      <SetupChecklist config={admin(recorded("missing"))} loading={false} error={null} onRecheck={() => {}} onOpenRun={onOpenRun} now={NOW} />,
    ))
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("needed")
    expect(q(`g1e-setup-recorded-${GENIE_ONE}`)?.textContent).toBe(
      "The last run couldn't reach Genie One (run started 2 h ago). Fix access, then start a run: it checks again before asking anything.",
    )
    expect(q(`g1e-setup-show-sql-${GENIE_ONE}`)).toBeNull()
    expect(q(`g1e-setup-grant-${GENIE_ONE}`)?.textContent).not.toContain("Run this as an admin")
    await act(async () => (q(`g1e-setup-run-${GENIE_ONE}`) as HTMLButtonElement).click())
    expect(onOpenRun).toHaveBeenCalledWith(RUN_ID)
  })

  it("wi_m1_24 a run-recorded ok probe stays a full row and says which run checked it (M25: a chip would drop its evidence)", async () => {
    await act(async () => root.render(
      <SetupChecklist config={recorded("ok")} loading={false} error={null} onRecheck={() => {}} now={NOW} />,
    ))
    await openAll()
    expect(q(`g1e-setup-grant-${GENIE_ONE}`)?.getAttribute("data-form")).toBe("row")
    expect(q(`g1e-setup-recorded-${GENIE_ONE}`)?.textContent).toBe("Checked by the run started 2 h ago")
    expect(q(`g1e-setup-run-${GENIE_ONE}`)).toBeNull()
  })

  it("wi_m1_24 a run-recorded unknown (probe timed out) stays unknown and names its run and time (review r3 P1)", async () => {
    const onOpenRun = vi.fn()
    await act(async () => root.render(
      <SetupChecklist config={recorded("unknown")} loading={false} error={null} onRecheck={() => {}} onOpenRun={onOpenRun} now={NOW} />,
    ))
    await openAll()
    const row = q(`g1e-setup-grant-${GENIE_ONE}`)!
    expect(row.getAttribute("data-status")).toBe("unknown")
    expect(q(`g1e-setup-couldnt-${GENIE_ONE}`)?.textContent).toBe("? Couldn't check: the last run couldn't check Genie One (run started 2 h ago)")
    expect(q(`g1e-setup-next-${GENIE_ONE}`)?.textContent).toBe("The next run checks it again before asking anything.")
    expect(row.textContent).not.toContain("Can't verify yet; the first run checks it")
    await act(async () => (q(`g1e-setup-run-${GENIE_ONE}`) as HTMLButtonElement).click())
    expect(onOpenRun).toHaveBeenCalledWith(RUN_ID)
  })

  it("wi_m1_24 a run-sourced unknown with no record is before any run", async () => {
    await render(config({
      grants: CONFIG_EXAMPLE.grants.map((g) => g.id === GENIE_ONE ? g : { ...g, status: "ok" as const }),
    }))
    await openAll()
    expect(q(`g1e-setup-grant-${GENIE_ONE}`)?.textContent).toContain("Not checked yet: your first run checks it")
    expect(q(`g1e-setup-recorded-${GENIE_ONE}`)).toBeNull()
  })

  it("wi_m1_24 a run-recorded row without a time names the last run", async () => {
    const cfg = recorded("missing")
    cfg.grants = cfg.grants.map((g) => g.id === GENIE_ONE ? { ...g, recorded_at: null } : g)
    await render(cfg)
    expect(q(`g1e-setup-recorded-${GENIE_ONE}`)?.textContent).toBe(
      "The last run couldn't reach Genie One. Fix access, then start a run: it checks again before asking anything.",
    )
  })

  it("wi_ux2_10 an optional unknown grant is Ready to run, listed under Improves results (AC-WI-UX2-10.8; was 'still means Setup needed')", async () => {
    await render(config({
      grants: CONFIG_EXAMPLE.grants.map((g) => ({ ...g, status: g.required ? "ok" as const : "unknown" as const })),
    }))
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("ready")
    expect(text()).not.toContain("Setup needed")
    expect(q("g1e-setup-group-improves-summary")?.textContent).toBe("1 to look at")
  })
})

describe("wi_ux2_10 the Setup verdict (AC-WI-UX2-10.7, 10.8; the prototype's screen 11)", () => {
  it("wi_ux2_10 an optional check missing and another unknown: Ready to run, never Setup needed", async () => {
    const optionalMissing = { ...MISSING_REQUIRED_GRANT, id: "app_sp.optional.missing", required: false, status: "missing" as const }
    const optionalUnknown = { ...MISSING_REQUIRED_GRANT, id: "app_sp.optional.unknown", required: false, status: "unknown" as const }
    await render(config({ grants: [...okGrants(), optionalMissing, optionalUnknown] }))
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("ready")
    expect(q("g1e-setup-summary")?.textContent).toBe("Ready to run")
    expect(text()).not.toContain("Setup needed")
  })

  it("wi_ux2_10 every required check in place: the collapsed verdict reads Ready to run, Everything a run needs is in place, and N items", async () => {
    await render(config({ grants: okGrants() }))
    expect(q("g1e-setup-summary")?.textContent).toBe("Ready to run")
    expect(q("g1e-setup-group-needed-summary")?.textContent).toBe("Everything a run needs is in place.")
    expect(q("g1e-setup-group-needed-toggle")?.getAttribute("aria-expanded")).toBe("false")
    expect(q("g1e-setup-group-needed-toggle")?.textContent).toContain("2 items")
  })

  it("wi_ux2_10 a check only the first run settles is named under the verdict, with its count", async () => {
    await render(config())
    expect(q("g1e-setup-summary")?.textContent).toBe("Ready to run")
    expect(q("g1e-setup-pending")?.textContent).toBe("1 check runs with the first run")
  })
})

describe("wi_ux2_10 the first install's banner (AC-WI-UX2-10.13)", () => {
  // Home's first steps, one list (lib/genie-one-eval-first-run)
  const THREE_STEPS = "Your first run: check setup (this page), add a question set, then run."

  it("wi_ux2_10 with no run yet, an info banner names the three steps to the first run", async () => {
    await act(async () => root.render(
      <SetupChecklist config={CONFIG_EXAMPLE} loading={false} error={null} onRecheck={() => {}} firstRun />,
    ))
    expect(q("g1e-setup-first-run")?.textContent).toBe(THREE_STEPS)
    expect(q("g1e-setup-first-run")?.getAttribute("role")).toBe("note")
  })

  it("wi_ux2_10 once a run exists, or before it is known, no banner", async () => {
    await act(async () => root.render(
      <SetupChecklist config={CONFIG_EXAMPLE} loading={false} error={null} onRecheck={() => {}} firstRun={false} />,
    ))
    expect(q("g1e-setup-first-run")).toBeNull()
    expect(text()).not.toContain("Three steps")
  })
})

describe("wi_ux2_10 the experiment folder row shows no user ID (AC-WI-UX2-10.14; the backend sends the path as the contract's object, the screen names it in words, the path stays in grant_sql)", () => {
  // A synthetic folder under a synthetic user's home: no 10-digit run, no UUID shape.
  const FOLDER = "app_sp.experiment_folder.can_manage"
  const PATH = "/Workspace/Users/900000001/genie-one-eval/experiments"
  const folderRow: GrantStatus = {
    id: FOLDER, identity: "app_sp", object: PATH, privilege: "CAN_MANAGE", status: "missing",
    required: false, grant_sql: `GRANT CAN_MANAGE ON DIRECTORY '${PATH}' TO \`<app-sp-application-id>\`;`, needed_for: ["recording each run in MLflow"],
  }
  const userId = "900000001"

  it("wi_ux2_10 the row names the folder in words and shows no path or user ID, for a non-admin", async () => {
    await render(config({ grants: [...okGrants(), folderRow] }))
    await openAll()
    const row = q(`g1e-setup-grant-${FOLDER}`)!
    expect(row.textContent).toContain("the evaluation's MLflow experiment folder")
    expect(row.textContent).not.toContain(userId)
    expect(row.textContent).not.toContain("/Workspace/")
    expect(q(`g1e-setup-show-sql-${FOLDER}`)).toBeNull()
    expect(host.textContent).not.toContain(userId)
    expect(host.textContent).not.toContain("/Workspace/")
  })

  it("wi_ux2_10 for an admin the path is only in the copyable SQL behind Show SQL, not on the row", async () => {
    await render(admin(config({ grants: [...okGrants(), folderRow] })))
    await openAll()
    expect(host.textContent).not.toContain(userId)
    await click(`g1e-setup-show-sql-${FOLDER}`)
    const sql = q(`g1e-setup-sql-${FOLDER}`)!
    expect(sql.textContent).toContain(PATH)
    // The row's own text, outside its SQL reveal, names no path: only the copyable SQL carries it.
    const row = q(`g1e-setup-grant-${FOLDER}`)!
    const reveal = q(`g1e-setup-reveal-${FOLDER}`)!
    expect(reveal.contains(sql)).toBe(true)
    expect((row.textContent ?? "").replace(reveal.textContent ?? "", "")).not.toContain(PATH)
    expect(host.textContent.split(PATH).length - 1).toBe(1)
  })
})

describe("wi_m2_32 the Genie One API preview row (AC-WI-M2-32.1)", () => {
  const PREVIEW = GENIE_ONE_API_PREVIEW_ROW.id
  const NOW = Date.parse("2026-10-29T12:00:00Z")
  const withPreview = (overrides: Partial<GrantStatus>) => config({
    grants: [...CONFIG_EXAMPLE.grants.map((g) => ({ ...g, status: "ok" as const })), { ...GENIE_ONE_API_PREVIEW_ROW, ...overrides }],
  })
  async function renderAt(cfg: GenieOneEvalConfig, onOpenRun = vi.fn()) {
    await act(async () => root.render(
      <SetupChecklist config={cfg} loading={false} error={null} onRecheck={() => {}} onOpenRun={onOpenRun} now={NOW} />,
    ))
    return onOpenRun
  }

  it("wi_m2_32 a missing preview reads the ux-spec text with its run and time, no SQL", async () => {
    const onOpenRun = await renderAt(admin(withPreview({ status: "missing" })))
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("needed")
    expect(q(`g1e-setup-recorded-${PREVIEW}`)?.textContent).toBe(
      "The last run couldn't use the Genie One API (run started 2 h ago), so it couldn't clear the asking group's history. A workspace admin turns on the preview \"Genie One API\" under Previews; the next run checks again.",
    )
    expect(q(`g1e-setup-show-sql-${PREVIEW}`)).toBeNull()
    expect(q(`g1e-setup-grant-${PREVIEW}`)?.textContent).not.toContain("Run this as an admin")
    await act(async () => (q(`g1e-setup-run-${PREVIEW}`) as HTMLButtonElement).click())
    expect(onOpenRun).toHaveBeenCalledWith(GENIE_ONE_API_PREVIEW_ROW.recorded_run_id)
  })

  it("wi_m2_32 the MCP row's missing text is unchanged next to a missing preview", async () => {
    await renderAt(config({
      grants: CONFIG_EXAMPLE.grants.map((g) => g.id === "eval_identity.genie_one_mcp.access"
        ? { ...g, status: "missing" as const, recorded_run_id: RUN_ID, recorded_at: "2026-10-29T10:00:00Z" }
        : { ...g, status: "ok" as const }).concat({ ...GENIE_ONE_API_PREVIEW_ROW, status: "missing" }),
    }))
    expect(q("g1e-setup-recorded-eval_identity.genie_one_mcp.access")?.textContent).toBe(
      "The last run couldn't reach Genie One (run started 2 h ago). Fix access, then start a run: it checks again before asking anything.",
    )
  })

  it("wi_m2_32 an ok preview says which run checked it, as a full row (M25)", async () => {
    await renderAt(withPreview({ status: "ok" }))
    await openAll()
    expect(q(`g1e-setup-grant-${PREVIEW}`)?.getAttribute("data-form")).toBe("row")
    expect(q(`g1e-setup-recorded-${PREVIEW}`)?.textContent).toBe("Checked by the run started 2 h ago")
  })

  it("wi_m2_32 an unknown preview with a record names the preview and its run", async () => {
    await renderAt(withPreview({ status: "unknown" }))
    await openAll()
    expect(q(`g1e-setup-couldnt-${PREVIEW}`)?.textContent).toBe("? Couldn't check: the last run couldn't check the Genie One API preview (run started 2 h ago)")
    expect(q(`g1e-setup-next-${PREVIEW}`)?.textContent).toBe("The next run checks it again before asking anything.")
  })

  it("wi_m2_32 an unknown preview before any run reads the first-run text", async () => {
    await renderAt(withPreview({ status: "unknown", recorded_run_id: null, recorded_at: null }))
    await openAll()
    expect(q(`g1e-setup-grant-${PREVIEW}`)?.textContent).toContain("Not checked yet: your first run checks it")
    expect(q(`g1e-setup-recorded-${PREVIEW}`)).toBeNull()
  })
})

// api 1.12's rows, as the asking group's rows: the group's ID is the row's principal.
const EVAL_APP_ID = "e7a1e7a1-1c2d-4e3f-9a0b-1c2d3e4f5a6b"
const CAN_VIEW = "asking_group.genie_agents.can_view"
const evalRow = (overrides: Partial<GrantStatus> = {}): GrantStatus => ({
  id: CAN_VIEW, identity: "asking_group", object: "Genie Agents the scope asks", privilege: "CAN_RUN", status: "not_yet_observed",
  required: true, grant_sql: "Share each Genie Agent with the asking group (CAN_RUN).", needed_for: ["asking Genie One"],
  source: "run", recorded_run_id: null, recorded_at: null, principal: null, ...overrides,
})
const okGrants = () => CONFIG_EXAMPLE.grants.map((g) => ({ ...g, status: "ok" as const }))

describe("wi_m2_35 the M2 rows on the checklist (AC-WI-M2-35.3, 35.4)", () => {
  it("wi_m2_35 not_yet_observed shows the first-run text and keeps Setup ready", async () => {
    await render(config({ grants: [...okGrants(), evalRow()] }))
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("ready")
    expect(q("g1e-setup-summary")?.textContent).toBe("Ready to run")
    await openAll()
    const row = q(`g1e-setup-grant-${CAN_VIEW}`)!
    expect(row.getAttribute("data-status")).toBe("not_yet_observed")
    expect(q(`g1e-setup-not-yet-${CAN_VIEW}`)?.textContent).toBe("Not yet observed: the first run as the group records its identity")
    expect(q(`g1e-setup-status-${CAN_VIEW}`)?.textContent).toBe("Not yet observed")
    expect(row.textContent).not.toMatch(/missing|Not set up/)
    expect(row.querySelector(".text-success, .text-warning")).toBeNull()
    expect(q(`g1e-setup-show-sql-${CAN_VIEW}`)).toBeNull()
    expect(q(`g1e-setup-recorded-${CAN_VIEW}`)).toBeNull()
  })

  it("wi_m2_35 an optional not_yet_observed row doesn't make Setup needed either", async () => {
    await render(config({ grants: [...okGrants(), evalRow({ required: false })] }))
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("ready")
  })

  it("wi_m2_35 not_yet_observed sorts after unknown and before ok", async () => {
    const unknown = { ...MISSING_REQUIRED_GRANT, id: "app_sp.x.unknown", status: "unknown" as const }
    await render(config({ grants: [evalRow(), ...okGrants(), unknown, MISSING_REQUIRED_GRANT] }))
    await openAll()
    const ids = [...host.querySelectorAll("[data-testid^='g1e-setup-grant-']")].map((el) => el.getAttribute("data-status"))
    expect(ids).toEqual(["missing", "unknown", "not_yet_observed", "ok", "ok", "ok"])
  })

  it("wi_m2_35 an unknown status renders as unknown, never ok", async () => {
    const future = { ...okGrants()[0], status: "deferred" } as unknown as GrantStatus
    await render(config({ grants: [...okGrants().slice(1), future] }))
    // Read as a required unknown: it counts toward the first run, as unknown does.
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("ready")
    expect(q("g1e-setup-summary")?.textContent).toBe("Ready to run")
    await openAll()
    const row = q(`g1e-setup-grant-${future.id}`)!
    expect(row.getAttribute("data-status")).toBe("unknown")
    expect(row.textContent).toContain("Can't verify yet; the first run checks it")
    expect(row.querySelector(".text-success")).toBeNull()
  })

  it("wi_m2_35 an asking group's principal is shown as sent, behind an admin's Show SQL", async () => {
    await render(admin(config({ grants: [...okGrants(), evalRow({ status: "ok", principal: EVAL_APP_ID, recorded_run_id: RUN_ID, recorded_at: "2026-11-03T10:00:00Z" })] })))
    await openAll()
    expect(host.textContent).not.toContain(EVAL_APP_ID)
    await click(`g1e-setup-show-sql-${CAN_VIEW}`)
    expect(q(`g1e-setup-principal-${CAN_VIEW}`)?.textContent).toBe(EVAL_APP_ID)
  })

  it.each([["absent", undefined], ["null", null], ["empty", ""]])("wi_m2_35 no principal (%s) shows the identity without an ID", async (_label, principal) => {
    const row = evalRow()
    if (principal === undefined) delete row.principal
    else row.principal = principal
    await render(admin(config({ grants: [...okGrants(), row] })))
    await openAll()
    expect(q(`g1e-setup-show-sql-${CAN_VIEW}`)).toBeNull()
    expect(q(`g1e-setup-principal-${CAN_VIEW}`)).toBeNull()
    expect(q(`g1e-setup-grant-${CAN_VIEW}`)?.textContent).toContain("As the asking group")
  })

  it("wi_m2_35 an app_sp row never shows a principal", async () => {
    const appRow = { ...okGrants()[0], principal: EVAL_APP_ID }
    await render(admin(config({ grants: [appRow] })))
    await openAll()
    expect(q(`g1e-setup-show-sql-${appRow.id}`)).toBeNull()
    expect(q(`g1e-setup-principal-${appRow.id}`)).toBeNull()
    expect(host.textContent).not.toContain(EVAL_APP_ID)
  })

  it("wi_m2_35 renders only the M2 rows the backend sends", async () => {
    await render(config({ grants: okGrants() }))
    await openAll()
    expect(host.querySelectorAll("[data-testid^='g1e-setup-grant-']")).toHaveLength(CONFIG_EXAMPLE.grants.length)
    expect(host.textContent).not.toContain("Not yet observed")
  })

  it("wi_m2_35 Check again replaces not_yet_observed with the recorded row", async () => {
    await render(admin(config({ grants: [...okGrants(), evalRow()] })))
    await render(admin(config({ grants: [...okGrants(), evalRow({ status: "ok", principal: EVAL_APP_ID, recorded_run_id: RUN_ID, recorded_at: "2026-11-03T10:00:00Z" })] })))
    await openAll()
    expect(q(`g1e-setup-grant-${CAN_VIEW}`)?.getAttribute("data-status")).toBe("ok")
    expect(q(`g1e-setup-not-yet-${CAN_VIEW}`)).toBeNull()
    await click(`g1e-setup-show-sql-${CAN_VIEW}`)
    expect(q(`g1e-setup-principal-${CAN_VIEW}`)?.textContent).toBe(EVAL_APP_ID)
  })

  it("wi_m2_35 a failed recheck keeps the not-yet-observed row as it was", async () => {
    await render(config({ grants: [...okGrants(), evalRow()] }), { error: "Network error" })
    await openAll()
    expect(q(`g1e-setup-not-yet-${CAN_VIEW}`)).not.toBeNull()
    expect(host.textContent).toContain("Couldn't check setup. Showing the last result.")
  })

  // a run-recorded asking-group row never gets the Genie One MCP row's copy.
  const recorded = { recorded_run_id: RUN_ID, recorded_at: "2026-11-03T08:00:00Z", principal: EVAL_APP_ID }

  it("wi_m2_35 a run-recorded eval_sp row that is missing gets neutral copy, not Genie One's", async () => {
    await render(config({ grants: [...okGrants(), evalRow({ status: "missing", required: false, ...recorded })] }))
    const text = q(`g1e-setup-recorded-${CAN_VIEW}`)?.textContent ?? ""
    expect(text).toMatch(/^The last run found this missing \(run started .+\)\. Fix access; the next run checks it again\.$/)
    expect(text).not.toContain("Genie One")
  })

  it("wi_m2_35 a run-recorded eval_sp row that is unknown after a run gets neutral copy, not Genie One's", async () => {
    await render(config({ grants: [...okGrants(), evalRow({ status: "unknown", required: false, ...recorded })] }))
    const text = `${q(`g1e-setup-couldnt-${CAN_VIEW}`)?.textContent} ${q(`g1e-setup-next-${CAN_VIEW}`)?.textContent}`
    expect(text).toMatch(/^\? Couldn't check: the last run didn't check this \(run started .+\) The next run checks it again\.$/)
    expect(text).not.toContain("Genie One")
  })

  it("wi_m2_35 the Genie One MCP row keeps its own copy next to asking-group rows", async () => {
    const mcp = { ...CONFIG_EXAMPLE.grants[2], status: "missing" as const, recorded_run_id: RUN_ID, recorded_at: "2026-11-03T08:00:00Z" }
    await render(config({ grants: [...okGrants().slice(0, 2), mcp, evalRow({ status: "missing", required: false, ...recorded })] }))
    expect(q(`g1e-setup-recorded-${mcp.id}`)?.textContent).toMatch(/^The last run couldn't reach Genie One \(run started .+\)\. Fix access, then start a run/)
    expect(q(`g1e-setup-recorded-${CAN_VIEW}`)?.textContent).toMatch(/^The last run found this missing/)
  })

})

describe("wi_ux2_09 Setup and access, grouped (AC-WI-UX2-09.6, ux-spec Screen 11)", () => {
  const OPTIONAL = "app_sp.system_catalog.use_catalog"
  const withNotUsed = (why: "m2_not_installed" | "install_unknown") =>
    config({ not_used: [{ id: "app_sp.domains_api.read", needed_for: ["domain descriptions in recommendations and the maps"], why }] })

  it("wi_ux2_09 three groups, each open only when it needs attention", async () => {
    await render(withNotUsed("m2_not_installed"))
    const groups = [...host.querySelectorAll("[data-testid^='g1e-setup-group-']:not([data-testid$='-toggle']):not([data-testid$='-summary'])")]
    expect(groups.map((g) => g.getAttribute("data-testid"))).toEqual(["g1e-setup-group-needed", "g1e-setup-group-improves", "g1e-setup-group-not_used"])
    expect(groups.map((g) => g.querySelector("button span.font-semibold")?.textContent)).toEqual(["Ready to run", "Improves results", "Not used by this install"])
    expect([groupOpen("needed"), groupOpen("improves"), groupOpen("not_used")]).toEqual(["false", "true", "false"])
    expect(q("g1e-setup-group-needed-summary")?.textContent).toBe("Everything a run needs is in place.")
    expect(q("g1e-setup-group-improves-summary")?.textContent).toBe("1 to look at")
    await click("g1e-setup-group-improves-toggle")
    expect(groupOpen("improves")).toBe("false")
    await click("g1e-setup-group-not_used-toggle")
    expect(q("g1e-setup-not-used-app_sp.domains_api.read")?.textContent).toBe(
      "Domain descriptions in recommendations and the mapsNot part of this install: the run job has no M2 settings.")
  })

  it("wi_ux2_09 Not used opens when whether a row is needed couldn't be checked, and says so", async () => {
    await render(withNotUsed("install_unknown"))
    expect(groupOpen("not_used")).toBe("true")
    expect(q("g1e-setup-not-used-app_sp.domains_api.read")?.textContent).toContain(
      "? Couldn't check: the app couldn't read the run job, so whether this is needed is unknown.")
  })

  it("wi_ux2_09 Needed to run opens on a missing required row, with its count", async () => {
    await render(config({ can_start: false, grants: [...CONFIG_EXAMPLE.grants, MISSING_REQUIRED_GRANT] }))
    expect(groupOpen("needed")).toBe("true")
    expect(q("g1e-setup-group-needed-summary")?.textContent).toBe("1 to look at")
    expect(q("g1e-setup-summary")?.textContent).toBe("Setup needed")
  })

  it("wi_ux2_09 each row leads with what it lets you do", async () => {
    await render(CONFIG_EXAMPLE)
    await openAll()
    expect(CONFIG_EXAMPLE.grants.map((g) => q(`g1e-setup-lets-${g.id}`)?.textContent)).toEqual(["Every run", "System table joins", "Asking Genie One"])
    expect(q(`g1e-setup-status-${OPTIONAL}`)?.textContent).toBe("Not set up")
    // An in-place row is a compact chip: it has no status word.
    expect(q("g1e-setup-grant-app_sp.catalog.use_catalog")?.getAttribute("data-form")).toBe("chip")
    expect(q("g1e-setup-status-app_sp.catalog.use_catalog")).toBeNull()
  })

  it("wi_ux2_10 an optional check with no asset is listed under Not used by this install, never counted to look at (AC-WI-UX2-10.10)", async () => {
    const probeless = { ...MISSING_REQUIRED_GRANT, id: "app_sp.scope_catalog.browse", status: "unknown" as const, required: false, needed_for: ["browsing the catalog"] }
    await render(config({ grants: [...okGrants(), probeless] }))
    expect(q(`g1e-setup-grant-${probeless.id}`)).toBeNull()
    expect(q("g1e-setup-group-improves-summary")?.textContent).toBe("All in place.")
    expect(q("g1e-setup-group-not_used-summary")?.textContent).toBe("Nothing is checked for these.")
    expect(q("g1e-setup-group-not_used")?.getAttribute("data-open")).toBe("false")
    expect(q("g1e-setup-summary")?.textContent).toBe("Ready to run")
    await click("g1e-setup-group-not_used-toggle")
    const row = q(`g1e-setup-not-used-${probeless.id}`)!
    expect(row.textContent).toContain("Browsing the catalog")
    expect(row.textContent).toContain("Not used: there's no asset here to check it against.")
    expect(row.textContent).not.toMatch(/[✓✕?]/)
  })


  it("wi_ux2_09 Show SQL is for admins only: an admin's missing row shows it behind Show SQL", async () => {
    await render(admin(CONFIG_EXAMPLE))
    expect(q("g1e-setup-viewer")?.textContent).toBe("As a workspace admin")
    expect(q(`g1e-setup-sql-${OPTIONAL}`)).toBeNull()
    expect(q(`g1e-setup-show-sql-${OPTIONAL}`)?.getAttribute("aria-expanded")).toBe("false")
    await click(`g1e-setup-show-sql-${OPTIONAL}`)
    expect(q(`g1e-setup-sql-${OPTIONAL}`)?.textContent).toContain(CONFIG_EXAMPLE.grants[1].grant_sql)
    expect(q(`g1e-setup-show-sql-${OPTIONAL}`)?.textContent).toBe("Hide SQL")
    expect(q("g1e-setup-request")).toBeNull()
  })

  it("wi_ux2_10 Setup says when it last checked, with the viewer's role (AC-WI-UX2-10.12)", async () => {
    vi.useFakeTimers({ toFake: ["Date"] })
    vi.setSystemTime(new Date("2026-11-19T10:02:00Z"))
    try {
      await render(admin({ ...CONFIG_EXAMPLE, checked_at: "2026-11-19T10:00:00Z" }))
      expect(q("g1e-setup-viewer")?.textContent).toBe("Last checked 2 min ago · as workspace admin")
      await render(config({ checked_at: "2026-11-19T10:00:00Z" }))
      expect(q("g1e-setup-viewer")?.textContent).toBe(`Last checked 2 min ago · ${READ_ONLY_TEXT}`)
    } finally {
      vi.useRealTimers()
    }
  })

  it("wi_ux2_10 with no probe time (a pre-1.54 backend, or null) Setup names no time", async () => {
    await render(admin({ ...CONFIG_EXAMPLE, checked_at: null }))
    expect(q("g1e-setup-viewer")?.textContent).toBe("As a workspace admin")
    await render(admin(CONFIG_EXAMPLE))
    expect(q("g1e-setup-viewer")?.textContent).toBe("As a workspace admin")
  })

  it("wi_ux2_09 a non-admin sees a read-only view: no Show SQL, no principal, whether they can run", async () => {
    await render(config({ grants: [...CONFIG_EXAMPLE.grants, evalRow({ status: "ok", principal: EVAL_APP_ID, recorded_run_id: RUN_ID, recorded_at: "2026-11-03T10:00:00Z" })] }))
    await openAll()
    expect(q("g1e-setup-viewer")?.textContent).toBe(READ_ONLY_TEXT)
    expect(q("g1e-setup-can-run")?.textContent).toBe("You can start a run.")
    expect(host.querySelectorAll("[data-testid^='g1e-setup-show-sql-'], [data-testid^='g1e-setup-sql-']")).toHaveLength(0)
    expect(host.textContent).not.toContain(EVAL_APP_ID)
    expect(host.textContent).not.toContain("Run this as an admin")
    await render(config({ can_start: false, grants: [MISSING_REQUIRED_GRANT] }))
    expect(q("g1e-setup-can-run")?.textContent).toBe("Runs can't start until a workspace admin fixes what's under Needed to run.")
  })

  it("wi_ux2_09 Request access shows the GRANT statements, filled in, to send to an admin", async () => {
    const writeText = vi.fn(async () => {})
    Object.assign(navigator, { clipboard: { writeText } })
    const cfg = config({ can_start: false, grants: [...CONFIG_EXAMPLE.grants, MISSING_REQUIRED_GRANT] })
    await render(cfg)
    expect(q("g1e-setup-request-sql")).toBeNull()
    await click("g1e-setup-request-access")
    expect(q("g1e-setup-request-access")?.getAttribute("aria-expanded")).toBe("true")
    expect(q("g1e-setup-request-sql")?.querySelector("pre")?.textContent).toBe(requestAccessSql(cfg))
    expect(requestAccessSql(cfg)).toBe(`${MISSING_REQUIRED_GRANT.grant_sql}\n${CONFIG_EXAMPLE.grants[1].grant_sql}`)
    await act(async () => (q("g1e-setup-request-sql")!.querySelector("button") as HTMLButtonElement).click())
    expect(writeText).toHaveBeenCalledWith(requestAccessSql(cfg))
  })

  it("wi_ux2_09 no Request access when nothing a grant fixes is missing", async () => {
    await render(config({ grants: okGrants() }))
    expect(q("g1e-setup-request")).toBeNull()
  })

  it("wi_ux2_09 a grant just made shows Check again in 5 min, until Check again finds it in place", async () => {
    Object.assign(navigator, { clipboard: { writeText: vi.fn(async () => {}) } })
    const missing = admin(config({ can_start: false, grants: [...okGrants(), MISSING_REQUIRED_GRANT] }))
    await render(missing)
    expect(q("g1e-setup-wait")).toBeNull()
    await click(`g1e-setup-show-sql-${MISSING_REQUIRED_GRANT.id}`)
    await act(async () => (q(`g1e-setup-sql-${MISSING_REQUIRED_GRANT.id}`)!.querySelector("button") as HTMLButtonElement).click())
    expect(q("g1e-setup-wait")?.textContent).toBe(GRANT_WAIT_TEXT)
    await render(missing)
    expect(q("g1e-setup-wait")?.textContent).toBe(GRANT_WAIT_TEXT)
    await render(admin(config({ grants: [...okGrants(), { ...MISSING_REQUIRED_GRANT, status: "ok" }] })))
    expect(q("g1e-setup-wait")).toBeNull()
  })

  it("wi_ux2_09 a non-admin's copied request shows the wait too", async () => {
    Object.assign(navigator, { clipboard: { writeText: vi.fn(async () => {}) } })
    await render(config({ can_start: false, grants: [MISSING_REQUIRED_GRANT] }))
    await click("g1e-setup-request-access")
    await act(async () => (q("g1e-setup-request-sql")!.querySelector("button") as HTMLButtonElement).click())
    expect(q("g1e-setup-wait")?.textContent).toBe(GRANT_WAIT_TEXT)
  })

  it("wi_ux2_09 a followed grant opens its group though it needs no attention", async () => {
    await render(config({ grants: okGrants() }), { focusGrantId: "app_sp.catalog.use_catalog" })
    expect([groupOpen("needed"), groupOpen("improves")]).toEqual(["true", "false"])
    expect(document.activeElement?.getAttribute("data-testid")).toBe("g1e-setup-grant-app_sp.catalog.use_catalog")
    // The page clears the followed grant once its row has focus; the group stays open.
    await render(config({ grants: okGrants() }))
    expect(groupOpen("needed")).toBe("true")
  })
})

const DOMAINS_ROW = "app_sp.domains_api.read"
const domainsRow = (overrides: Partial<GrantStatus> = {}): GrantStatus => ({
  id: DOMAINS_ROW, identity: "app_sp", object: "the Domains API", privilege: "MANAGE DISCOVER", status: "ok",
  required: false, grant_sql: "Give the app service principal MANAGE DISCOVER.", needed_for: ["domain names"],
  source: "config", ...overrides,
})
const domainsLine = () => q(`g1e-setup-domains-${DOMAINS_ROW}`)

describe("wi_m3g_22 the Domains row's count (AC-WI-M3G-22.9, api 1.51)", () => {
  it.each([[1, "Some domains (1)"], [7, "Some domains (7)"], [0, "Granted, no domain readable"]])(
    "wi_m3g_22 ok with %s domains listed reads %s", async (n, words) => {
      await render(config({ grants: [...okGrants(), domainsRow({ domains_readable: n })] }))
      await openAll()
      expect(domainsLine()?.textContent).toBe(words)
      expect(host.textContent).not.toMatch(/every domain|all domains/i)
    })

  it.each([["missing"], ["unknown"]] as const)("wi_m3g_22 a %s row shows no count, even if one is sent", async (status) => {
    await render(config({ grants: [...okGrants(), domainsRow({ status, domains_readable: 3 })] }))
    await openAll()
    expect(domainsLine()).toBeNull()
  })

  it.each([["absent", undefined], ["null", null], ["negative", -1], ["fractional", 1.5], ["text", "3"]])(
    "wi_m3g_22 an ok row whose count is %s shows no line", async (_label, n) => {
      const row = domainsRow()
      if (n !== undefined) (row as { domains_readable?: unknown }).domains_readable = n
      await render(config({ grants: [...okGrants(), row] }))
      await openAll()
      expect(domainsLine()).toBeNull()
    })

  it("wi_m3g_22 no other row shows a count", async () => {
    const other = { ...okGrants()[0], domains_readable: 4 }
    await render(config({ grants: [other, ...okGrants().slice(1)] }))
    await openAll()
    expect(host.querySelector("[data-testid^='g1e-setup-domains-']")).toBeNull()
    expect(host.textContent).not.toContain("Some domains")
  })
})

describe("wi_m3g_22 the Domains row's status words (AC-WI-M3G-22.5)", () => {
  it.each([
    ["ok", "granted"],
    ["missing", "refused"],
    ["unknown", "not checked"],
  ] as const)("wi_m3g_22 a %s Domains row reads %s", async (status, words) => {
    await render(config({ grants: [...okGrants(), domainsRow({ status })] }))
    await openAll()
    expect(q(`g1e-setup-status-${DOMAINS_ROW}`)?.textContent).toBe(words)
  })

  it("wi_m3g_22 an ok Domains row with no answered count reads granted, never a guessed domain count", async () => {
    await render(config({ grants: [...okGrants(), domainsRow()] }))
    await openAll()
    expect(q(`g1e-setup-status-${DOMAINS_ROW}`)?.textContent).toBe("granted")
    expect(domainsLine()).toBeNull()
  })

  it("wi_m3g_22 the other rows keep their own status words", async () => {
    const other = { ...okGrants()[0], id: "other.row.for.words", status: "missing" as const, required: true }
    await render(config({ grants: [...okGrants(), domainsRow({ status: "missing" }), other] }))
    await openAll()
    expect(q(`g1e-setup-status-other.row.for.words`)?.textContent).toBe("Not set up")
    expect(q(`g1e-setup-status-${DOMAINS_ROW}`)?.textContent).toBe("refused")
  })
})

describe("the display guard (M21): a missing grant's object is named in words; the exact GRANT is copied, never read as text", () => {
  const MISSING_AI_GATEWAY: GrantStatus = { ...AI_GATEWAY_GRANT, status: "missing", needed_for: [] }

  it("an admin's row names the table in words, and the exact GRANT sits behind Show SQL", async () => {
    await render(admin(config({ grants: [...CONFIG_EXAMPLE.grants, MISSING_AI_GATEWAY] })))
    await openAll()
    const rowText = q(`g1e-setup-grant-${MISSING_AI_GATEWAY.id}`)?.textContent ?? ""
    expect(rowText).toContain("the AI Gateway usage table")
    expect(displayProblems(rowText)).toEqual([])
    await click(`g1e-setup-show-sql-${MISSING_AI_GATEWAY.id}`)
    expect(q(`g1e-setup-sql-${MISSING_AI_GATEWAY.id}`)?.textContent).toContain(MISSING_AI_GATEWAY.grant_sql)
  })

  it("a non-admin's Request access copies the exact GRANT statement, and the row names the table in words", async () => {
    await render({ ...config({ grants: [...CONFIG_EXAMPLE.grants, MISSING_AI_GATEWAY] }), caller_is_admin: false })
    await openAll()
    expect(displayProblems(q(`g1e-setup-grant-${MISSING_AI_GATEWAY.id}`)?.textContent ?? "")).toEqual([])
    await click("g1e-setup-request-access")
    expect(q("g1e-setup-request-sql")?.textContent).toContain(MISSING_AI_GATEWAY.grant_sql)
  })
})

// a domain has no SQL GRANT, so the Domains row's
// instruction is the Discover steps, shown as a numbered list naming the app, never as SQL in a code block.
describe("GR3 the Domains row's steps", () => {
  const APP = "11111111-2222-4333-8444-555555555555" // synthetic
  const STEPS = [
    "No SQL grant exists for domains: an account or workspace admin grants it in Discover.",
    "1. Open Discover, open its ⋮ menu and choose Manage Domains.",
    "2. Open the Permissions tab and click Grant Permissions.",
    `3. Choose the principal ${APP} and grant MANAGE DISCOVER.`,
    `For chosen domains only, instead: open each domain in Discover, and grant ${APP} MANAGE DOMAIN.`,
  ].join("\n")

  it("GR3 a missing Domains row shows its steps as a numbered list, with no SQL block and no Request access SQL", async () => {
    await render(admin(config({ grants: [...okGrants(), domainsRow({ status: "missing", grant_sql: STEPS })] })))
    await openAll()
    const row = q(`g1e-setup-grant-${DOMAINS_ROW}`) as HTMLElement
    const items = [...row.querySelectorAll("ol > li")].map((li) => li.textContent)
    expect(items).toEqual([
      "Open Discover, open its ⋮ menu and choose Manage Domains.",
      "Open the Permissions tab and click Grant Permissions.",
      `Choose the principal ${APP} and grant MANAGE DISCOVER.`,
    ])
    expect(row.textContent).toContain(`and grant ${APP} MANAGE DOMAIN.`)
    expect(row.querySelector("pre, [data-code]")).toBeNull()
    expect(q(`g1e-setup-sql-${DOMAINS_ROW}`)).toBeNull()
    expect(requestAccessSql(config({ grants: [...okGrants(), domainsRow({ status: "missing", grant_sql: STEPS })] })))
      .not.toContain("Discover")
  })
})
