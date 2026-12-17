// Planted faults for F-092's scope and plan screens (wi_m3g_16), per mutation-checks.
//
//   node frontend/test-support/plants-wi-m3g-16.mjs <empty scratch folder>
//
// Copies the frontend sources, its test config and the API and scope contracts into the
// folder (never the worktree), links node_modules, then runs the control, each
// plant alone and the control again, printing one row per run. Each plant must
// fail a named test on an assertion; the controls must pass. Each run's raw
// output and vitest JSON report stay in <out>/logs/. The rows are requirements.md's
// AC-14, over R-03 to R-11 and AC-13.
import { execFileSync } from "node:child_process"
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const frontend = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const out = process.argv[2]
if (!out) throw new Error("usage: plants-wi-m3g-16.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
cpSync(join(frontend, "..", "contracts", "api"), join(out, "contracts", "api"), { recursive: true })
// The plan's brief-rule parity test reads both the API and the package's rule list.
const scopeContract = "contracts/package/scope.yaml"
cpSync(join(frontend, "..", scopeContract), join(out, scopeContract))
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const LIB = "src/lib/genie-one-eval-scope.ts"
const GRID = "src/components/genie-one-eval/plan/PlanGrid.tsx"
const PAGE = "src/pages/GenieOneEval.tsx"
const WIZARD = "src/components/genie-one-eval/v2/new-scope/NewScopeWizard.tsx"
const PICKER = "src/components/genie-one-eval/scope/ScopePicker.tsx"
const ASSET_PICKER = "src/components/genie-one-eval/scope/AssetPicker.tsx"
const NAV = "src/lib/navigation.ts"
// Every F-092 test file runs for every plant.
const TEST = [
  "src/lib/genie-one-eval-scope.test.ts",
  "src/lib/navigation.test.ts",
  "src/components/genie-one-eval/scope/",
  "src/components/genie-one-eval/plan/",
  "src/pages/GenieOneEval.scope.test.tsx",
]

// [name, file, text to replace, replacement]
const PLANTS = [
  // AC-11, the Generate gate
  ["AC-11 gate: a 202 no longer closes it", LIB, "|| refusedOverCap || started || rejected) return false", "|| refusedOverCap || rejected) return false"],
  ["AC-11 gate: over_cap ignored", LIB, "return estimate.over_cap === false && estimate.questions > 0", "return estimate.questions > 0"],
  ["AC-11 gate: unsaved edits ignored", LIB, "estimate == null || dirty || busy", "estimate == null || busy"],
  ["R-10 late: an estimate for another plan version counts", LIB, "matches(estimate, { scope_id, scope_version, plan_version })", "matches(estimate, { scope_id, scope_version })"],
  ["R-11 grid: started not passed to the gate", GRID, "started: generated?.kind === \"started\" || (generated?.kind === \"message\" && generated.testId === \"g1e-plan-generate-no-run-id\"),", "started: false,"],
  // R-05 and R-06, wrong owner and late
  ["R-05 late: readiness of another version accepted", LIB, "&& matches(readiness, { scope_id: scopeId, scope_version: version })", "&& matches(readiness, { scope_id: scopeId })"],
  ["R-06 wrong owner: the plan step mounts another scope's grid", PAGE, "if (!adoptScope(scope, scopeId) || !Array.isArray(list.data))", "if (!Array.isArray(list.data))"],
  // Review r1 P1-1: an existing scope saves its whole definition
  ["P1-1 save: the PUT sends only name, domains and assets", PICKER, "scopeInputFrom(baseDefinition as ScopeDefinition, screen)", "({ name, ...screen })"],
  ["P1-1 save: one input field (cost_cap) isn't carried", LIB, "\"asset_cap\", \"cost_cap\"] as const", "\"asset_cap\"] as const"],
  // Review r1 P1-2: every version identity, exactly
  ["P1-2 version: an estimate's scope_version ignored (the probe's 999)", LIB, "matches(estimate, { scope_id, scope_version, plan_version })", "matches(estimate, { scope_id, plan_version })"],
  ["P1-2 version: a brief plan's scope_version ignored", LIB, "matches(plan, { scope_id: scopeId, scope_version: scopeVersion, plan_version: null, source: \"brief\", brief })", "matches(plan, { scope_id: scopeId, plan_version: null, source: \"brief\", brief })"],
  ["P1-2 version: the brief sent not compared", LIB, "plan_version: null, source: \"brief\", brief })", "plan_version: null, source: \"brief\" })"],
  ["P1-2 version: a scope's definition.version ignored", LIB, "if (!matches(scope.definition, { scope_id: scopeId, version: scope.version })) return false", "if (!matches(scope.definition, { scope_id: scopeId })) return false"],
  ["P1-2 version: a save reply's version only above, not exactly next", LIB, "return matches(ref, { scope_id: scopeId, version })", "return ref != null && ref.scope_id === scopeId && (ref.version as number) >= version"],
  ["P1-2 version: a resolve's version not checked", LIB, "return matches(reply, { scope_id: scopeId, version }) &&", "return matches(reply, { scope_id: scopeId }) &&"],
  ["P1-2 version: a plan save's pinned scope version not checked", LIB, "scope_id: scopeId, scope_version: scopeVersion, plan_version: planVersion,", "scope_id: scopeId, plan_version: planVersion,"],
  // Review r1 P1-3: saved cells compared whole
  ["P1-3 cells: only cell_id and target_count compared", LIB, "return sent.every((cell) => byId.has(cell.cell_id) && same(byId.get(cell.cell_id), cell))", "return sent.every((cell) => byId.has(cell.cell_id) && byId.get(cell.cell_id)!.target_count === cell.target_count)"],
  // The refusal itself: an error card, and the actions closed
  ["refusal: Generate opens despite a refused reply", LIB, "|| refusedOverCap || started || rejected) return false", "|| refusedOverCap || started) return false"],
  // Review r1 P1-4: creation is its own route state
  ["P1-4 route: the ID new parses as creation", NAV, "if (scopeId) {", "if (scopeId && scopeId !== \"new\") {"],
  ["P1-4 page: the ID new opens the creation picker", PAGE, "scopeId={scopeId ?? null}", "scopeId={scopeId === \"new\" ? null : scopeId ?? null}"],
  ["P1-4 page: the ID new never plans", WIZARD, "{current.step === \"plan\" && scopeId != null && (", "{current.step === \"plan\" && scopeId != null && scopeId !== \"new\" && ("],
  // Review r1 P1-5: error copy from an allow-list
  ["P1-5 copy: any 422 reads as the brief's length", LIB, "return type === \"string_too_long\" && Array.isArray(loc)", "return true || Array.isArray(loc)"],
  ["P1-5 copy: an unverified 422 on the brief reads as its length", GRID, "if (isBriefTooLong(err)) {", "if (isBriefTooLong(err) || (err as { status?: number }).status === 422) {"],
  ["P1-5 copy: the allow-list ignored", LIB, "return allowed?.includes(read.code) ? read : null", "return read"],
  // AC-05 and Q-01
  ["AC-05 Q-01: the tag key sent as domain_id", LIB, "return { domain_id: null, tag_key: option.ref,", "return { domain_id: option.ref, tag_key: option.ref,"],
  // AC-06, never an unknown as a known value
  ["AC-06 certification unknown reads Not certified", LIB, "  unknown: \"Certification unknown\",", "  unknown: \"Not certified\","],
  ["AC-06 a null forecast share reads 0%", LIB, "return NOT_FORECAST_TEXT\n  return `${Math.round", "return \"0% (Proposed)\"\n  return `${Math.round"],
  // AC-13, upstream text
  ["AC-13 an unknown error code shows the raw detail", LIB, "    default: return fallback", "    default: return error.detail"],
  ["AC-13 labels read inherited properties", LIB, "return Object.hasOwn(labels, code) ? labels[code] : code", "return labels[code] ?? code"],
  // Review r2 P1-6 (a ruling): each failure mode of the stale state.
  // A retry re-sends a write.
  ["P1-6 retry re-sends: the plan's Load the latest saves again", GRID, "const loadLatest = () => reloadPlan(onLoadLatest)", "const loadLatest = () => { void saveGenieOneEvalScopePlan(scopeId, { source: \"edited\", brief: null, cells, rubric_items: [] }); reloadPlan(onLoadLatest) }"],
  ["P1-6 retry re-sends: the picker's Load the latest resolves again", PICKER, "    setCarried(kept)\n    reload()", "    setCarried(kept)\n    if (currentId != null) void resolveGenieOneEvalScope(currentId)\n    reload()"],
  // A reload skips validation.
  ["P1-6 reload skips validation: the plan step takes a disagreeing scopes row", PAGE, "const agrees = row != null && row.version === scope.version &&", "const agrees = row != null && row.version >= scope.version &&"],
  ["P1-6 reload skips validation: the picker's reload adopts any scope", PICKER, "if (!adoptScope(reply.data, loadId) || reply.data.version < minimum) {", "if (reply.data == null) {"],
  ["P1-6 reload skips validation: a failed reload leaves the stale state", PAGE, "if (stale && load.kind !== \"ready\") {", "if (false && stale && load.kind !== \"ready\") {"],
  // Actions open before the reload.
  // The grid has no Save button any more: Generate saves an unsaved plan first, so a stale grid's
  // Generate is the save that must stay closed.
  ["P1-6 actions open early: Generate (its save) stays open in a stale grid", GRID, "const canStartAfterSave = cells.length > 0 && !stale && !refusedOverCap", "const canStartAfterSave = cells.length > 0 && !refusedOverCap"],
  ["P1-6 actions open early: the picker's actions stay open when stale", PICKER, "const waiting = busy || newer != null || stale != null", "const waiting = busy || newer != null"],
  // Unsaved edits: kept, and never sent automatically.
  ["P1-6 unsaved edits: the kept changes are dropped across the reload", GRID, "const [carried, setCarried] = useState<readonly UnsavedEdit[]>(carriedEdits)", "const [carried, setCarried] = useState<readonly UnsavedEdit[]>([])"],
  ["P1-6 unsaved edits: Re-apply sends them", GRID, "    setNotApplied(skipped)\n", "    setNotApplied(skipped)\n    void saveGenieOneEvalScopePlan(scopeId, { source: \"edited\", brief: null, cells: next, rubric_items: [] })\n"],
  // api 1.17: the planner codes' copy and handling.
  ["1.17 copy: brief_invalid falls back", LIB, "    case \"brief_invalid\": return BRIEF_INVALID_TEXT\n", ""],
  ["1.17 copy: semantics_missing drops its asset", LIB, "return error.asset ? `${assetDisplayName(error.asset, \"table\")}: ${SEMANTICS_MISSING_TEXT}` : SEMANTICS_MISSING_TEXT", "return SEMANTICS_MISSING_TEXT"],
  ["1.17 grid: semantics_missing on the plan read is the generic error", GRID, "else if (read?.code === \"semantics_missing\") {", "else if (false) {"],
  ["1.17 grid: the brief's 502 has no Try again", GRID, " onRetry={planFromBrief} />", " />"],
  ["1.17 grid: semantics_missing on a write offers no Resolve", "src/components/genie-one-eval/plan/plan-view.ts", "resolve: read?.code === \"scope_not_resolved\" || read?.code === \"semantics_missing\",", "resolve: read?.code === \"scope_not_resolved\","],
  // api 1.17 allow-list: a code the contract documents but the list lacks, so it reads as the generic copy.
  ["1.17 allow-list: brief_invalid missing from the brief's 422", LIB, "422: [\"asset_outside_scope\", \"brief_invalid\"] },", "422: [\"asset_outside_scope\"] },"],
  ["1.17 allow-list: semantics_missing missing from the plan read's 409", LIB, "getScopePlan: { 409: [\"scope_not_resolved\", \"semantics_missing\"] },", "getScopePlan: { 409: [\"scope_not_resolved\"] },"],
  // api 1.55 documents semantics_missing on the plan save's 409 (it was 1.17's gap); the list must keep it.
  ["api 1.55 allow-list: semantics_missing missing from the plan save's 409", LIB, "saveScopePlan: { 409: [\"scope_not_resolved\", \"semantics_missing\",", "saveScopePlan: { 409: [\"scope_not_resolved\","],
  ["1.17 allow-list: cell_id_invalid missing from the plan save's 422", LIB, "\"filtered_dimension_grouped\", \"cell_id_invalid\"] },", "\"filtered_dimension_grouped\"] },"],
  ["1.17 allow-list: generate_running missing from generate's 409", LIB, "\"generate_not_configured\", \"generate_running\", \"semantics_missing\"", "\"generate_not_configured\", \"semantics_missing\""],
  // api 1.18: user_timezone_missing's allow-list and copy, and a new scope's zone.
  ["1.18 allow-list: user_timezone_missing missing from generate's 422", LIB, ", 422: [\"user_timezone_missing\"] },", " },"],
  ["1.18 copy: user_timezone_missing falls back", LIB, "    case \"user_timezone_missing\": return USER_TIMEZONE_MISSING_TEXT\n", ""],
  ["1.18 picker: a new scope is created with no time zone", PICKER, "      ? { name: savedName, ...screen, user_timezone: browserTimeZone() }\n", "      ? { name: savedName, ...screen }\n"],
  ["1.18 picker: a browser with no zone sends an empty one", LIB, "return typeof zone === \"string\" && zone !== \"\" ? zone : null", "return typeof zone === \"string\" ? zone : null"],
  ["1.17 copy: cell_id_invalid drops its cell", LIB, "`Cell ${error.cell_id} has a stale or repeated ID, so the plan wasn't saved.`", "\"The plan wasn't saved.\""],
  ["1.17 copy: generate_running falls back", LIB, "    case \"generate_running\": return GENERATE_RUNNING_TEXT\n", ""],
  ["1.17 grid: cell_id_invalid highlights no cell", "src/components/genie-one-eval/plan/plan-view.ts", " || read?.code === \"cell_id_invalid\" ? read.cell_id", " ? read.cell_id"],
  // The tree's search nests its matches, the ancestors are holders only,
  // the match is marked, and an ancestor's box picks as the browse tree's does.
  ["D2 search: flat again (matches listed without catalog and schema)", ASSET_PICKER, "  return { catalogs, flat }\n}\n\nconst escapeRegExp", "  return { catalogs: [], flat: [...options] }\n}\n\nconst escapeRegExp"],
  ["D2 ancestor: an ancestor the search didn't match reads as a match", ASSET_PICKER, "node = { option: option ?? { kind: \"catalog\", ref, name: ref }, matched: option != null, schemas: [] }", "node = { option: option ?? { kind: \"catalog\", ref, name: ref }, matched: true, schemas: [] }"],
  ["D2 highlight: a match's name is no longer marked", ASSET_PICKER, "{matched ? <Highlighted text={name} needle={needle} /> : name}", "{name}"],
  ["D2 ancestor box: an ancestor's box reads as a match's (its box is the match's testid)", ASSET_PICKER, "testId={matched ? \"g1e-scope-tree-search-checkbox\" : \"g1e-scope-tree-search-ancestor-checkbox\"}", "testId={\"g1e-scope-tree-search-checkbox\"}"],
  // D2a: the search's catalog and schema rows take the one toggle, an
  // ancestor opens by default, and a name-matched schema starts closed.
  ["D2a toggle: the search's catalog and schema rows lose their toggle", ASSET_PICKER, "disclosure={<DisclosureToggle name={option.name} expanded={expanded} onToggle={() => setExpanded((e) => !e)} />}", "disclosure={undefined}"],
  ["D2a open: a name-matched schema starts open", ASSET_PICKER, "const [expanded, setExpanded] = useState(!matched)", "const [expanded, setExpanded] = useState(true)"],
  ["D2a second toggle: the search draws its own toggle, not the shared one", ASSET_PICKER, "disclosure={<DisclosureToggle name={option.name} expanded={expanded} onToggle={() => setExpanded((e) => !e)} />}", "disclosure={<button type=\"button\" className=\"h-6 w-6 shrink-0 p-0\" aria-expanded={expanded} aria-label={expanded ? `Close ${option.name}` : `Open ${option.name}`} onClick={() => setExpanded((e) => !e)} data-testid=\"g1e-scope-tree-node-expand\">{expanded ? \"▾\" : \"▸\"}</button>}"],
]

// Each run keeps its raw output (logs/NN.log) and vitest's JSON report
// (logs/NN.json), so a row can be checked against what the child printed.
const logs = join(out, "logs")
mkdirSync(logs)
let runs = 0
const firstLine = (message) => String(message ?? "").replace(/\u001b\[[0-9;]*m/g, "").split("\n")[0].trim()

function run(test, label) {
  const n = String(++runs).padStart(2, "0")
  const report = join(logs, `${n}.json`)
  let exited = true
  let raw = ""
  try {
    raw = execFileSync("npx", ["vitest", "run", ...[test].flat(), "--reporter=default", "--reporter=json", `--outputFile.json=${report}`], {
      cwd: copy, stdio: "pipe", encoding: "utf8", env: { ...process.env, NO_COLOR: "1", FORCE_COLOR: "0" },
    })
  } catch (error) {
    exited = false
    raw = `${error.stdout ?? ""}${error.stderr ?? ""}`
  }
  writeFileSync(join(logs, `${n}.log`), `# ${label}\n# ${[test].flat().join(" ")}\n${raw}`)
  if (!existsSync(report)) return { passed: false, line: `[NOT an assertion failure] no JSON report, see logs/${n}.log` }

  const files = JSON.parse(readFileSync(report, "utf8")).testResults ?? []
  const failed = files.flatMap((f) => (f.assertionResults ?? []).filter((a) => a.status === "failed"))
  if (exited && failed.length === 0) return { passed: true, line: "" }
  if (failed.length === 0) {
    const fileError = files.map((f) => firstLine(f.message)).find(Boolean) ?? "no failed test in the report"
    return { passed: false, line: `[NOT an assertion failure] ${fileError} (logs/${n}.log)` }
  }
  // Every failed test, each with its own first failure line; caught only when each is an assertion.
  const named = failed.map((a) => {
    const message = firstLine(a.failureMessages?.[0])
    const kind = /^AssertionError\b/.test(message) ? "" : "[NOT an assertion failure] "
    return `${kind}× ${a.fullName ?? a.title} → ${message.slice(0, 220)}`
  })
  return { passed: false, line: `${named.join(" ; ")} (${failed.length} failed, logs/${n}.log)` }
}

const rows = []
const control = (label) => {
  const r = run(TEST, label)
  rows.push([label, r.passed ? "pass (expected)" : `FAIL ${r.line}`])
}
control("control before")
for (const [name, file, from, to] of PLANTS) {
  const path = join(copy, file)
  const original = readFileSync(path, "utf8")
  if (!original.includes(from)) {
    rows.push([name, "PLANT TEXT NOT FOUND: retarget it"])
    continue
  }
  writeFileSync(path, original.replace(from, to))
  const r = run(TEST, name)
  writeFileSync(path, original)
  rows.push([name, r.passed ? "NOT CAUGHT" : `caught: ${r.line}`])
}
control("control after")

for (const [name, result] of rows) console.log(`| ${name} | ${result} |`)
const bad = rows.filter(([, r]) => r.startsWith("NOT CAUGHT") || r.startsWith("PLANT") || r.startsWith("FAIL") || r.includes("[NOT"))
console.log(bad.length === 0 ? "plants: all caught, controls pass" : `plants: ${bad.length} problem rows`)
process.exitCode = bad.length === 0 ? 0 : 1
