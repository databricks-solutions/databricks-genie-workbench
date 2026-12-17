// F-092 browser check against the api 1.16 Prism mock through vite.
// Every state of AC-05 to AC-13 in one call: the theme and width come from the
// page (pw set-color-scheme, pw resize). Scope routes are answered here, shaped
// like api 1.16's examples, with only the fields under test changed; every other
// route is Prism's. For each state it returns the screen's aria snapshot and a
// fit check: nothing in the screen root ends right of it, and the page has no
// horizontal scroll. BASE is the app's origin (a plant run uses another port).
//
// Run by capture-f092.sh through the Playwright CLI's run-code. The "stale-"
// states are F-092 P1-6's (a ruling): a refused reply at each versioned
// boundary reports unconfirmed scope details with Load the latest
// and the kept changes, and every write stays closed. `writes` records every
// non-GET a state sends, so a write between a refusal and the reload shows up.
async page => {
  const BASE = "http://localhost:5173"
  const APP = `${BASE}/?view=genie-one-eval`
  const USER = "<user>"
  const AGENT = "0123456789abcdef0123456789abcdef"
  const LONG = (prefix, n) => prefix + "x".repeat(n)
  const LONG_REF = LONG("main.demo.", 400)
  const LONG_NAME = LONG("Revenue_", 300)
  const LONG_BRIEF = LONG("brief_", 3000)

  // ----- bodies, shaped like api 1.16's examples -----
  const definition = (id, version, overrides = {}) => ({
    schema_version: 1, scope_id: id, version, name: "Finance revenue",
    domains: [{ domain_id: null, tag_key: "finance", name: "Finance" }],
    assets: [{ kind: "genie_agent", ref: AGENT }, { kind: "metric_view", ref: "main.demo.mv_revenue" }],
    personas: [], owners: [], rubric_items: [], user_timezone: "Europe/London", asset_cap: 500,
    cost_cap: { asks: 2000, model_calls: 5000 }, created_by: USER, created_at: "2026-11-05T09:10:00Z", ...overrides,
  })
  const asset = (ref, kind, overrides = {}) => ({
    ref, kind, included_because: [{ via: "explicit", ref }], certification: { status: "certified", source: "certified_tag" },
    has_comment: true, use_30d: 140, status: "ok", read_as: kind === "genie_agent" ? "user" : "app_sp", ...overrides,
  })
  const resolution = (id, version, extra = {}) => ({
    schema_version: 1, scope_id: id, scope_version: version, resolved_at: "2026-11-05T09:10:00Z",
    assets: [
      asset("main.demo.mv_revenue", "metric_view", { included_because: [{ via: "explicit", ref: "main.demo.mv_revenue" }, { via: "domain", ref: "finance" }] }),
      asset(AGENT, "genie_agent", { certification: { status: "none", source: null }, has_comment: null, use_30d: 12 }),
      asset("main.demo.orders", "table", { included_because: [{ via: "genie_agent", ref: AGENT }], certification: { status: "unknown", source: null }, has_comment: null, use_30d: null, status: "no_metadata_access" }),
      ...(extra.assets ?? []),
    ],
    excluded: extra.excluded ?? [
      { kind: "dashboard", ref: "01ef0000000000000000000000000001", reason: "no_metadata_access" },
      { kind: "domain", ref: "sales", reason: "tags_unreadable" },
    ],
    error: null,
  })
  const readiness = (id, version, overrides = {}) => ({
    schema_version: 1, scope_id: id, scope_version: version, assets: 3, no_metadata_access: 1, certified_metric_views: 1,
    tables_with_comments: 0, pages: null, agents: 1, curated_sql: 4,
    forecast_governed_or_trusted_share: { value: 0.6, label: "Proposed" }, ...overrides,
  })
  const cell = (id, assetRef, shape, route, strength, count, overrides = {}) => ({
    cell_id: id, asset_ref: assetRef, shape, route_type: route, measure: "net_revenue", group_by: ["region"], filters: [],
    time_grain: "quarter", target_count: count, forecast_strength: strength,
    weight: { use: 0.42, centrality: 0.18, centrality_source: "pagerank" }, seeds: [], ...overrides,
  })
  const CELLS = [
    cell("c-0123456789abcdef", "main.demo.mv_revenue", "comparison", "metric_view", "governed", 4),
    cell("c-1123456789abcdef", "main.demo.mv_revenue", "lookup", "metric_view", "governed", 2),
    cell("c-89abcdef01234567", AGENT, "aggregation", "agent_handoff", "routing", 3, { group_by: [], time_grain: "month", measure: "bookings" }),
  ]
  const plan = (id, version, overrides = {}) => ({
    schema_version: 1, scope_id: id, scope_version: version, plan_version: 1, source: "edited", brief: null,
    cells: CELLS, rubric_items: [], created_by: USER, created_at: "2026-11-05T09:15:00Z", ...overrides,
  })
  const estimate = (state, requestedVersion) => {
    const { scope_id, scope_version, plan_version, cells } = state.plan ?? state.get.plan
    if (requestedVersion !== null && Number(requestedVersion) !== plan_version) {
      return { status: 404, json: { detail: "Plan not found" } }
    }
    const cap = state.get.definition.cost_cap
    const questions = cells.reduce((sum, c) => sum + c.target_count, 0)
    const repeats = 2
    const personas = 1
    const asks = questions * repeats * (1 + personas)
    // These plans have unseeded metric views and one handoff, which needs at most one phrasing call.
    const keyed = cells.filter((c) => c.route_type === "metric_view").reduce((sum, c) => sum + c.target_count, 0)
    const phrasing = keyed + cells.filter((c) => c.route_type === "agent_handoff" && c.target_count > 0).length
    const model_calls = { planning: 0, phrasing, corroboration: 0, round_trip: keyed, quality: keyed, repair: 3 * keyed, rubric: 0 }
    return {
      scope_id, scope_version: state.estimateVersion ?? scope_version, plan_version, questions, repeats, personas, asks,
      model_calls, estimated_cost: { amount: null, unit: null, label: "Proposed" },
      over_cap: asks > cap.asks || Object.values(model_calls).reduce((sum, n) => sum + n, 0) > cap.model_calls,
    }
  }
  const scopeBody = (id, version, overrides = {}) => ({
    scope_id: id, version, definition: definition(id, version, overrides.definition), resolution: resolution(id, version),
    readiness: readiness(id, version), plan: plan(id, version), created_by: USER, created_at: "2026-11-05T09:10:00Z",
    ...Object.fromEntries(Object.entries(overrides).filter(([k]) => k !== "definition")),
  })
  const scopeError = (status, code, fields = {}) => ({ status, json: { detail: `<b>raw ${code} detail</b>`, code, ...fields } })
  const notBuilt = { status: 501, json: { detail: "Not built yet: WI-M3G-19" } }

  // ----- each scope id is one state -----
  const SCOPES = {
    "s-ready": { get: scopeBody("s-ready", 2) },
    "s-unresolved": { get: scopeBody("s-unresolved", 1, { resolution: null, readiness: null, plan: null }) },
    "s-too-large": {
      get: scopeBody("s-too-large", 1, { resolution: null, readiness: null, plan: null }),
      resolve: scopeError(422, "scope_too_large", { count: 731, cap: 250 }),
    },
    "s-long": {
      get: {
        ...scopeBody("s-long", 2, { definition: { name: LONG_NAME, assets: [{ kind: "table", ref: LONG_REF }] } }),
        resolution: resolution("s-long", 2, {
          assets: [asset(LONG_REF, "table", { certification: { status: "unknown", source: null }, status: "no_metadata_access" })],
          excluded: [{ kind: "schema", ref: LONG_REF, reason: "tags_unreadable" }],
        }),
      },
    },
    "s-newer": { get: scopeBody("s-newer", 2) },
    "s-missing": { get: { status: 404, json: { detail: "Scope not found" } } },
    "s-not-built": { get: notBuilt },
    "p-ready": { get: scopeBody("p-ready", 2) },
    "p-over-cap": { get: scopeBody("p-over-cap", 2, { plan: plan("p-over-cap", 2, { cells: CELLS.map((c) => ({ ...c, target_count: 400 })) }) }) },
    "p-weak": { get: scopeBody("p-weak", 2, { readiness: readiness("p-weak", 2, { certified_metric_views: 0, curated_sql: 0 }) }) },
    "p-unresolved": { get: scopeBody("p-unresolved", 2), plan: scopeError(409, "scope_not_resolved") },
    // The version holds no plan of its own, so GET /plan is its unsaved default plan.
    "p-default": { get: scopeBody("p-default", 2, { plan: null }), plan: plan("p-default", 2, { source: "default", plan_version: null }) },
    // F-092er's probes (probes-r1.js), each expected to fail closed or, for `new`, to work.
    "new": { get: scopeBody("new", 2) },
    "q-config": { get: scopeBody("q-config", 2, { definition: { personas: ["analyst"], owners: ["finance"], rubric_items: ["quality"], user_timezone: "UTC", asset_cap: 250, cost_cap: { asks: 17, model_calls: 19 } } }) },
    "q-estimate": { get: scopeBody("q-estimate", 2), estimateVersion: 999 },
    "q-brief": { get: scopeBody("q-brief", 2), brief: scopeError(422, "unrecognized_code") },
    "q-brief-version": { get: scopeBody("q-brief-version", 2), brief: plan("q-brief-version", 999, { source: "brief", plan_version: null, brief: "Revenue", cells: [cell("c-0123456789abcdef", "main.other.wrong_version", "comparison", "metric_view", "governed", 77)] }) },
    "q-saved-fields": { get: scopeBody("q-saved-fields", 2), savePlan: (body) => plan("q-saved-fields", 3, { plan_version: 2, source: body.source, cells: body.cells.map((c) => ({ ...c, asset_ref: "main.other.changed_asset" })) }) },
    // F-092 P1-6: another writer advances the scope, so our write's reply skips a version and is refused.
    "r-plan-save": { get: scopeBody("r-plan-save", 2), savePlan: (body) => plan("r-plan-save", 4, { plan_version: 3, source: body.source, cells: body.cells }) },
    "r-scope-save": { get: scopeBody("r-scope-save", 2), saveSkip: 2 },
    "r-resolve": { get: scopeBody("r-resolve", 2, { resolution: null, readiness: null, plan: null }), resolveSkip: 2 },
    // The same refusals with a 400-character ref in the kept-changes list, so the stale card's own wrapping is tested.
    "r-plan-long": {
      get: { ...scopeBody("r-plan-long", 2), resolution: resolution("r-plan-long", 2, { assets: [asset(LONG_REF, "metric_view")] }) },
      plan: plan("r-plan-long", 2, { cells: [cell("c-2123456789abcdef", LONG_REF, "top_n", "metric_view", "governed", 5), ...CELLS] }),
      savePlan: (body) => plan("r-plan-long", 4, { plan_version: 3, source: body.source, cells: body.cells }),
    },
    "r-scope-long": {
      get: {
        ...scopeBody("r-scope-long", 2, { definition: { assets: [{ kind: "genie_agent", ref: AGENT }, { kind: "table", ref: LONG_REF }] } }),
        resolution: resolution("r-scope-long", 2, { assets: [asset(LONG_REF, "table")] }),
      },
      saveSkip: 2,
    },
    // The estimate is refused, and every scope read after it answers 502, so Load the latest can't validate.
    // (After the estimate, not after the first read: React's dev mode reads twice on mount.)
    "r-reload-fails": { get: scopeBody("r-reload-fails", 2), estimateVersion: 999, failAfterEstimate: true },
    "p-long": {
      get: {
        ...scopeBody("p-long", 2),
        resolution: resolution("p-long", 2, { assets: [asset(LONG_REF, "metric_view")] }),
      },
      plan: plan("p-long", 2, {
        brief: LONG_BRIEF,
        cells: [
          ...CELLS,
          cell("c-2123456789abcdef", LONG_REF, "top_n", "metric_view", "governed", 5),
          cell("c-3123456789abcdef", "main.demo.mv_revenue", "pivot", "metric_view", "governed", 1),
        ],
      }),
    },
    "p-generated": { get: scopeBody("p-generated", 2), generate: { status: 202, json: { generate_run_id: "5d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d", job_run_id: 987654322 } } },
    "p-not-configured": { get: scopeBody("p-not-configured", 2), generate: scopeError(409, "generate_not_configured") },
    "p-not-built": { get: scopeBody("p-not-built", 2), plan: notBuilt },
    "p-brief": {
      get: scopeBody("p-brief", 2),
      brief: plan("p-brief", 2, { source: "brief", plan_version: null, brief: "30 questions on revenue, include QoQ", cells: CELLS.map((c) => ({ ...c, target_count: c.target_count * 3 })) }),
    },
  }

  let listMode = "rows"
  let assetsMode = "options"
  const LIST_ROWS = [
    { scope_id: "finance-revenue", version: 3, created_by: USER, created_at: "2026-11-05T09:00:00Z", resolved: true, plan_version: 2, benchmark_version: 1 },
    { scope_id: "s-newer", version: 3, created_by: USER, created_at: "2026-11-05T09:20:00Z", resolved: true, plan_version: 1, benchmark_version: null },
    { scope_id: "a".repeat(64), version: 1, created_by: USER, created_at: "2026-11-05T09:30:00Z", resolved: false, plan_version: null, benchmark_version: null },
    { scope_id: "broken-row", version: "3", created_by: USER, created_at: "2026-11-05T09:40:00Z", resolved: true, plan_version: null, benchmark_version: null },
  ]
  const OPTIONS = [
    { kind: "domain", ref: "finance", name: "Finance" },
    { kind: "genie_agent", ref: AGENT, name: "Finance agent" },
    { kind: "metric_view", ref: "main.demo.mv_revenue", name: "mv_revenue" },
    { kind: "table", ref: LONG_REF, name: LONG_NAME },
    { kind: "notebook", ref: "nb-1", name: "A notebook (unknown kind)" },
    { kind: "schema", ref: "main.demo", name: "demo" },
  ]

  // Every scope state's own row, agreeing with its GET (version, and its version's plan), as GET /scopes lists it.
  const SCOPE_ROWS = Object.entries(SCOPES)
    .filter(([id, s]) => s.get.version != null && !LIST_ROWS.some((r) => r.scope_id === id))
    .map(([id, s]) => ({ scope_id: id, version: s.get.version, created_by: USER, created_at: "2026-11-05T09:10:00Z", resolved: s.get.resolution != null, plan_version: s.get.plan?.plan_version ?? null, benchmark_version: null }))
  const writes = []
  const savedVersion = {}
  const estimated = {}
  const reply = (route, body) => route.fulfill({ status: body.status ?? 200, json: body.json ?? body })
  await page.unrouteAll({ behavior: "ignoreErrors" })
  await page.route("**/api/genie-one-eval/scopes**", async (route) => {
    const url = new URL(route.request().url())
    const method = route.request().method()
    const rest = url.pathname.replace(/^.*\/api\/genie-one-eval\/scopes/, "")
    if (rest === "" && method === "GET") {
      if (listMode === "empty") return reply(route, [])
      if (listMode === "not_built") return reply(route, notBuilt)
      return reply(route, [...LIST_ROWS, ...SCOPE_ROWS])
    }
    if (rest === "" && method === "POST") return reply(route, { status: 201, json: { scope_id: "new-scope", version: 1 } })
    if (rest === "/assets") return reply(route, assetsMode === "empty" ? [] : OPTIONS)
    const [, rawId, tail = ""] = rest.match(/^\/([^/]+)(\/.*)?$/) ?? []
    const id = decodeURIComponent(rawId ?? "")
    const state = SCOPES[id]
    if (!state) return route.continue()
    if (method !== "GET") writes.push({ id, tail, method, body: route.request().postDataJSON() })
    // A save answers exactly the next version, and the resolve after it the one after that;
    // `saveSkip` and `resolveSkip` answer that many versions on, as when another writer got in first.
    if (tail === "" && method === "PUT") {
      savedVersion[id] = state.get.version + (state.saveSkip ?? 1)
      return reply(route, { scope_id: id, version: savedVersion[id] })
    }
    if (tail === "") {
      if (state.failAfterEstimate && estimated[id]) return reply(route, { status: 502, json: { detail: "<b>raw upstream detail</b>" } })
      return reply(route, state.get)
    }
    const base = savedVersion[id] ?? state.get.version
    if (tail === "/resolve") {
      const next = base + (state.resolveSkip ?? 1)
      return reply(route, state.resolve ?? { scope_id: id, version: next, resolution: resolution(id, next), readiness: readiness(id, next) })
    }
    if (tail === "/plan" && method === "PUT") return reply(route, state.savePlan ? state.savePlan(route.request().postDataJSON()) : notBuilt)
    if (tail === "/plan" && method === "GET") return reply(route, state.plan ?? state.get.plan)
    if (tail === "/plan/brief") return reply(route, state.brief ?? notBuilt)
    if (tail.startsWith("/estimate")) {
      estimated[id] = true
      return reply(route, estimate(state, url.searchParams.get("plan_version")))
    }
    if (tail === "/generate") return reply(route, state.generate ?? notBuilt)
    return route.continue()
  })

  // ----- the states, in AC order -----
  const scopeUrl = (id, step = "scope") => `${APP}&scope=${encodeURIComponent(id)}&step=${step}`
  const click = (testId) => page.locator(`[data-testid='${testId}']`).first().click()
  const editFirstCount = (value) => page.locator("[data-testid^='g1e-plan-count-']").first().fill(value)
  /** Adds the picker option whose ref is exactly `ref`. */
  const addOption = (ref) => page.locator("[data-testid='g1e-scope-asset']")
    .filter({ has: page.locator("[data-testid='g1e-scope-asset-ref']", { hasText: new RegExp(`^${ref.replace(/[.]/g, "\\.")}$`) }) })
    .locator("[data-testid='g1e-scope-asset-add']").click()
  const STATES = [
    // The list's states each render their own card under Home's cards, so Home is the root.
    ["list-rows", APP, "g1e-scope-row-unreadable", "g1e-home", () => { listMode = "rows" }],
    ["list-empty", APP, "g1e-scope-list-empty", "g1e-home", () => { listMode = "empty" }],
    ["list-not-built", APP, "g1e-scope-list-not-built", "g1e-home", () => { listMode = "not_built" }],
    ["new-picker", `${APP}&new_scope=1`, "g1e-scope-assets", "g1e-scope-screen", () => { listMode = "rows"; assetsMode = "options" }, async () => {
      await page.locator("[data-testid='g1e-scope-asset']").filter({ hasText: "Finance agent" }).locator("[data-testid='g1e-scope-asset-add']").click()
      await page.locator("[data-testid='g1e-scope-asset']").filter({ hasText: "Revenue_" }).locator("[data-testid='g1e-scope-asset-add']").click()
      await page.waitForSelector("[data-testid='g1e-scope-chip']")
    }],
    ["new-no-assets", `${APP}&new_scope=1`, "g1e-scope-assets-empty", "g1e-scope-screen", () => { assetsMode = "empty" }],
    ["scope-ready", scopeUrl("s-ready"), "g1e-scope-readiness", "g1e-scope-screen", () => { assetsMode = "options" }],
    ["scope-unresolved", scopeUrl("s-unresolved"), "g1e-scope-unresolved", "g1e-scope-screen"],
    ["scope-too-large", scopeUrl("s-too-large"), "g1e-scope-resolve", "g1e-scope-screen", null, async () => {
      await click("g1e-scope-resolve")
      await page.waitForSelector("[data-testid='g1e-scope-too-large']")
    }],
    ["scope-long", scopeUrl("s-long"), "g1e-scope-readiness", "g1e-scope-screen"],
    ["scope-newer", scopeUrl("s-newer"), "g1e-scope-newer", "g1e-scope-screen"],
    ["scope-not-found", scopeUrl("s-missing"), "g1e-scope-picker-not-found", "g1e-scope-screen"],
    ["scope-not-built", scopeUrl("s-not-built"), "g1e-scope-picker-not-built", "g1e-scope-screen"],
    ["plan-ready", scopeUrl("p-ready", "plan"), "g1e-plan-estimate", "g1e-scope-screen"],
    ["plan-over-cap", scopeUrl("p-over-cap", "plan"), "g1e-plan-over-cap", "g1e-scope-screen"],
    ["plan-weak-keys", scopeUrl("p-weak", "plan"), "g1e-plan-banner", "g1e-scope-screen"],
    ["plan-not-resolved", scopeUrl("p-unresolved", "plan"), "g1e-plan-not-resolved", "g1e-scope-screen"],
    ["plan-default", scopeUrl("p-default", "plan"), "g1e-plan-grid", "g1e-scope-screen"],
    ["plan-long", scopeUrl("p-long", "plan"), "g1e-plan-estimate", "g1e-scope-screen"],
    ["plan-generated", scopeUrl("p-generated", "plan"), "g1e-plan-estimate", "g1e-scope-screen", null, async () => {
      await page.waitForFunction(() => !document.querySelector("[data-testid='g1e-plan-generate']")?.disabled)
      await click("g1e-plan-generate")
      await page.waitForSelector("[data-testid='g1e-plan-generate-started']")
    }],
    ["plan-not-configured", scopeUrl("p-not-configured", "plan"), "g1e-plan-estimate", "g1e-scope-screen", null, async () => {
      await page.waitForFunction(() => !document.querySelector("[data-testid='g1e-plan-generate']")?.disabled)
      await click("g1e-plan-generate")
      await page.waitForSelector("[data-testid='g1e-plan-generate-error']")
    }],
    ["plan-not-built", scopeUrl("p-not-built", "plan"), "g1e-plan-not-built", "g1e-scope-screen"],
    ["plan-brief", scopeUrl("p-brief", "plan"), "g1e-plan-brief-input", "g1e-scope-screen", null, async () => {
      await page.locator("[data-testid='g1e-plan-brief-input']").fill("30 questions on revenue, include QoQ")
      await click("g1e-plan-brief-submit")
      await page.waitForFunction(() => document.querySelector("[data-testid='g1e-plan-label']")?.textContent?.includes("brief"))
    }],
    // F-092er's probes, as states.
    ["probe-new-id-reopens", scopeUrl("new"), "g1e-scope-header-id", "g1e-scope-screen"],
    ["probe-new-id-plans", scopeUrl("new", "plan"), "g1e-plan-grid", "g1e-scope-screen"],
    ["probe-save-keeps-config", scopeUrl("q-config"), "g1e-scope-readiness", "g1e-scope-screen", null, async () => {
      await click("g1e-scope-save")
      // The save is stored as version 3, and the resolve after it as exactly 4, which the header shows.
      await page.waitForFunction(() => document.querySelector("[data-testid='g1e-scope-header-version']")?.textContent === "Version 4")
    }],
    ["probe-estimate-999", scopeUrl("q-estimate", "plan"), "g1e-plan-stale", "g1e-scope-screen"],
    ["probe-brief-unknown-422", scopeUrl("q-brief", "plan"), "g1e-plan-brief-input", "g1e-scope-screen", null, async () => {
      await page.locator("[data-testid='g1e-plan-brief-input']").fill("Revenue")
      await click("g1e-plan-brief-submit")
      await page.waitForSelector("[data-testid='g1e-plan-brief-error']")
    }],
    ["probe-brief-999", scopeUrl("q-brief-version", "plan"), "g1e-plan-brief-input", "g1e-scope-screen", null, async () => {
      await page.locator("[data-testid='g1e-plan-brief-input']").fill("Revenue")
      await click("g1e-plan-brief-submit")
      await page.waitForSelector("[data-testid='g1e-plan-stale']")
    }],
    ["probe-save-changed-asset", scopeUrl("q-saved-fields", "plan"), "g1e-plan-estimate", "g1e-scope-screen", null, async () => {
      await editFirstCount("6")
      await click("g1e-plan-save")
      await page.waitForSelector("[data-testid='g1e-plan-stale']")
    }],
    // F-092 P1-6: one stale state at every versioned boundary, Load the latest the only way out.
    ["stale-plan-save", scopeUrl("r-plan-save", "plan"), "g1e-plan-estimate", "g1e-scope-screen", null, async () => {
      await editFirstCount("6")
      await click("g1e-plan-save")
      await page.waitForSelector("[data-testid='g1e-plan-unsaved-list-item']")
      return { writes: writes.length }
    }],
    ["stale-plan-load-latest", scopeUrl("r-plan-save", "plan"), "g1e-plan-estimate", "g1e-scope-screen", null, async () => {
      await editFirstCount("6")
      await click("g1e-plan-save")
      await page.waitForSelector("[data-testid='g1e-plan-stale']")
      const atRefusal = writes.length
      await click("g1e-plan-load-latest")
      await page.waitForSelector("[data-testid='g1e-plan-carried']")
      await page.waitForFunction(() => document.querySelector("[data-testid='g1e-plan-generate']")?.disabled === false)
      return { writesBetweenRefusalAndReload: writes.length - atRefusal }
    }],
    ["stale-plan-reload-fails", scopeUrl("r-reload-fails", "plan"), "g1e-plan-stale", "g1e-scope-screen", null, async () => {
      const atRefusal = writes.length
      await click("g1e-plan-load-latest")
      // The reload's scope read answers 502: the stale state again, with no grid behind it.
      await page.waitForFunction(() => document.querySelector("[data-testid='g1e-plan-stale']") && !document.querySelector("[data-testid='g1e-plan-grid']"))
      return { writesBetweenRefusalAndReload: writes.length - atRefusal }
    }],
    ["stale-scope-save", scopeUrl("r-scope-save"), "g1e-scope-readiness", "g1e-scope-screen", null, async () => {
      await addOption("main.demo")
      await click("g1e-scope-save")
      await page.waitForSelector("[data-testid='g1e-scope-unsaved-item']")
      return { writes: writes.length }
    }],
    ["stale-scope-load-latest", scopeUrl("r-scope-save"), "g1e-scope-readiness", "g1e-scope-screen", null, async () => {
      await addOption("main.demo")
      await click("g1e-scope-save")
      await page.waitForSelector("[data-testid='g1e-scope-stale']")
      const atRefusal = writes.length
      await click("g1e-scope-load-latest")
      await page.waitForSelector("[data-testid='g1e-scope-carried']")
      return { writesBetweenRefusalAndReload: writes.length - atRefusal }
    }],
    ["stale-plan-long", scopeUrl("r-plan-long", "plan"), "g1e-plan-estimate", "g1e-scope-screen", null, async () => {
      // The long ref's own cell, so its 400 characters are in the kept-changes list.
      await page.locator("[data-testid='g1e-plan-count-c-2123456789abcdef']").fill("6")
      await click("g1e-plan-save")
      await page.waitForSelector("[data-testid='g1e-plan-unsaved-list-item']")
      return { writes: writes.length }
    }],
    ["stale-scope-long", scopeUrl("r-scope-long"), "g1e-scope-readiness", "g1e-scope-screen", null, async () => {
      // Remove the agent, so the long table ref is what the kept-changes list holds.
      await page.locator("[data-testid='g1e-scope-chip']").filter({ hasText: AGENT }).locator("[data-testid='g1e-scope-chip-remove']").click()
      await click("g1e-scope-save")
      await page.waitForSelector("[data-testid='g1e-scope-unsaved-item']")
      return { writes: writes.length }
    }],
    ["stale-scope-resolve", scopeUrl("r-resolve"), "g1e-scope-unresolved", "g1e-scope-screen", null, async () => {
      await click("g1e-scope-resolve")
      await page.waitForSelector("[data-testid='g1e-scope-stale']")
      return { writes: writes.length }
    }],
  ]

  const width = await page.evaluate(() => window.innerWidth)
  const theme = await page.evaluate(() => (matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light"))
  const results = []
  for (const [name, url, waitFor, rootId, setup, act] of STATES) {
    try {
      if (setup) setup()
      await page.goto(url)
      await page.waitForSelector(`[data-testid='${waitFor}']`, { timeout: 15000 })
      const flow = act ? (await act()) ?? null : null
      await page.waitForTimeout(150)
      const root = page.locator(`[data-testid='${rootId}']`).first()
      const fit = await root.evaluate((el) => {
        const box = el.getBoundingClientRect()
        const over = [...el.querySelectorAll("*")]
          .filter((child) => { const r = child.getBoundingClientRect(); return r.width > 0 && r.right > box.right + 0.5 })
          .map((child) => child.getAttribute("data-testid") ?? child.tagName.toLowerCase())
        // The stale card's own overflow: an element past the root's edge, or one whose content is wider than
        // itself. Unwrapped text spills out of a box that keeps its width, so only the second sees it.
        const staleCard = el.querySelector("[data-testid='g1e-plan-stale'], [data-testid='g1e-scope-stale']")
        const staleOver = staleCard == null ? null : [staleCard, ...staleCard.querySelectorAll("*")]
          .filter((child) => {
            const r = child.getBoundingClientRect()
            return r.width > 0 && (r.right > box.right + 0.5 || child.scrollWidth > child.clientWidth + 1)
          })
          .map((child) => child.getAttribute("data-testid") ?? child.tagName.toLowerCase())
        return {
          rootWidth: Math.round(box.width), rootScrollWidth: el.scrollWidth, rootClientWidth: el.clientWidth,
          docScrollWidth: document.documentElement.scrollWidth, viewport: window.innerWidth,
          over: [...new Set(over)].slice(0, 8), overCount: over.length,
          staleOver: staleOver == null ? null : [...new Set(staleOver)],
          rawDetailShown: document.body.innerText.includes("raw ") && document.body.innerText.includes(" detail"),
        }
      })
      const fits = fit.overCount === 0 && fit.rootScrollWidth <= fit.rootClientWidth && fit.docScrollWidth <= fit.viewport
      const aria = await root.ariaSnapshot()
      // What the probes check: the stale state and its one way out, the kept changes, closed actions,
      // and no leaked value on screen. A button that isn't rendered reads null.
      const closed = await root.evaluate((el) => {
        const off = (id) => el.querySelector(`[data-testid='${id}']`)?.disabled ?? null
        const stale = el.querySelector("[data-testid='g1e-plan-stale'], [data-testid='g1e-scope-stale']")
        return {
          stale: stale != null,
          staleText: stale?.querySelector("[data-testid$='-stale-text']")?.textContent ?? null,
          loadLatest: el.querySelector("[data-testid='g1e-plan-load-latest'], [data-testid='g1e-scope-load-latest']")?.textContent ?? null,
          unsavedItems: el.querySelectorAll("[data-testid='g1e-plan-unsaved-list-item'], [data-testid='g1e-scope-unsaved-item']").length,
          carried: el.querySelector("[data-testid='g1e-plan-carried'], [data-testid='g1e-scope-carried']") != null,
          generateDisabled: off("g1e-plan-generate"),
          saveDisabled: off("g1e-plan-save"),
          briefDisabled: off("g1e-plan-brief-submit"),
          scopeSaveDisabled: off("g1e-scope-save"),
          resolveDisabled: off("g1e-scope-resolve"),
          planDisabled: off("g1e-scope-plan"),
          briefError: el.querySelector("[data-testid='g1e-plan-brief-error']")?.textContent ?? null,
          leakedAssets: ["main.other.wrong_version", "main.other.changed_asset"].filter((v) => el.textContent.includes(v)),
          estimateShown: el.querySelector("[data-testid='g1e-plan-estimate']") != null,
        }
      })
      results.push({ name, verdict: fits ? "FITS" : "OVERFLOWS", fit, aria, closed, flow })
    } catch (error) {
      results.push({ name, verdict: "ERROR", error: String(error).split("\n")[0].slice(0, 300) })
    }
  }
  await page.unrouteAll({ behavior: "ignoreErrors" })
  return JSON.stringify({ width, theme, base: BASE, results, writes })
}
