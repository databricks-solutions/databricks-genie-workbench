// Planted faults for the api 1.15 types mirror (wi_m3_20), per mutation-checks.
//
//   node frontend/test-support/plants-wi-m3-20.mjs <empty scratch folder>
//
// Copies the frontend sources, its test config and the api contract into the
// folder (never the worktree), links node_modules, then runs the control, each
// plant alone and the control again, printing one row per run. Each plant must
// fail a named test on an assertion; the controls must pass. Two runs check the
// loader: with contracts/ moved aside, and with the contract file gone, the
// run fails (a collection error is accepted there, and only there). Each run's
// raw output and vitest JSON report stay in <out>/logs/. The rows are
// requirements.md's AC-03 and R-01.
import { execFileSync } from "node:child_process"
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, renameSync, symlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const frontend = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const out = process.argv[2]
if (!out) throw new Error("usage: plants-wi-m3-20.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
cpSync(join(frontend, "..", "contracts", "api"), join(out, "contracts", "api"), { recursive: true })
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const TYPES = "src/types/index.ts"
const API = "src/lib/api.ts"
const CONTRACT = "../contracts/api/openapi.yaml"
// The cases, the wi_m2_28 loop (which checks every contract schema) and the
// client calls run together.
const TEST = ["src/types/genie-one-eval-m3.types.test.ts", "src/types/genie-one-eval-m2.types.test.ts", "src/lib/genie-one-eval-m3-api.test.ts", "src/lib/api.test.ts"]

// [name, file, text to replace, replacement]
const PLANTS = [
  ["AC-03 field dropped: CostEstimate.over_cap", TYPES, "  over_cap: boolean\n}", "}"],
  ["AC-03 nullable made non-null: Plan.plan_version", TYPES, "  plan_version: number | null\n  source: PlanSource", "  plan_version: number\n  source: PlanSource"],
  ["AC-03 enum value added: KeyStrength", TYPES, "export type KeyStrength = \"governed\" | \"trusted\" | \"corroborated\" | \"routing\" | \"draft\"", "export type KeyStrength = \"governed\" | \"trusted\" | \"corroborated\" | \"routing\" | \"draft\" | \"unknown\""],
  ["AC-03 model renamed: ScopeSummary", TYPES, "export interface ScopeSummary {", "export interface ScopeSummaryRow {"],
  ["AC-03 $ref target swapped: Scope.readiness", TYPES, "  readiness: Readiness | null\n  plan: Plan | null", "  readiness: Resolution | null\n  plan: Plan | null"],
  ["AC-03 inline field dropped: PlanCellWeight.centrality_source", TYPES, "  centrality: number\n  centrality_source: CentralitySource\n", "  centrality: number\n"],
  ["AC-03 inline enum value lost: RouteFilterOp", TYPES, "\"eq\" | \"in\" | \"between\" | \"gte\" | \"lte\"", "\"eq\" | \"in\" | \"between\" | \"gte\""],
  ["AC-03 inline object loosened: ResolvedAsset.certification", TYPES, "  certification: AssetCertification\n", "  certification: Record<string, unknown>\n"],
  ["AC-02 1.15 field made required: RunSummary.scope_id", TYPES, "  scope_id?: string | null\n  scope_version?: number | null\n  /** 1.15 (M3-G); non-null", "  scope_id: string | null\n  scope_version?: number | null\n  /** 1.15 (M3-G); non-null"],
  ["R-01 late: the contract file is 1.17", CONTRACT, "  version: \"1.23\"", "  version: \"1.17\""],
  // api 1.17: each half of the change, missing from one side.
  ["1.17 mirror: brief_invalid missing from ScopeErrorCode", TYPES, " | \"domain_outside_scope\" | \"brief_invalid\" | \"semantics_missing\"", " | \"domain_outside_scope\" | \"semantics_missing\""],
  ["1.17 mirror: tool_call missing from PathEventKind", TYPES, " | \"answer\" | \"error\" | \"tool_call\"", " | \"answer\" | \"error\""],
  ["1.17 client: scopeErrorOf doesn't know semantics_missing", API, "  \"brief_invalid\", \"semantics_missing\", \"cell_id_invalid\"", "  \"brief_invalid\", \"cell_id_invalid\""],
  ["1.17 contract: the contract lost its planner codes", CONTRACT, ", domain_outside_scope, brief_invalid, semantics_missing, cell_id_invalid, generate_running, user_timezone_missing]", ", domain_outside_scope]"],
  ["1.17 mirror: generate_running missing from ScopeErrorCode", TYPES, " | \"cell_id_invalid\" | \"generate_running\" | ", " | \"cell_id_invalid\" | "],
  ["1.17 client: scopeErrorOf doesn't know cell_id_invalid", API, "\"semantics_missing\", \"cell_id_invalid\", \"generate_running\",", "\"semantics_missing\", \"generate_running\","],
  ["1.17 mirror: over_target missing from RetiredReason", TYPES, " | \"stale\" | \"over_target\"\n", " | \"stale\"\n"],
  // api 1.18: user_timezone_missing, missing from one side.
  ["1.18 mirror: user_timezone_missing missing from ScopeErrorCode", TYPES, " | \"generate_running\" | \"user_timezone_missing\"\n", " | \"generate_running\"\n"],
  ["1.18 client: scopeErrorOf doesn't know user_timezone_missing", API, "\"generate_running\", \"user_timezone_missing\",\n])", "\"generate_running\",\n])"],
  ["R-01 truncated: the contract lost an M3 schema", CONTRACT, "\n    MemoryReport:\n", "\n    MemoryReportGone:\n"],
  // AC-04, the client calls
  ["AC-04 path: the estimate asks the plan route", API, "`${scopePath(scopeId)}/estimate${queryOf", "`${scopePath(scopeId)}/plan${queryOf"],
  ["AC-04 method: saveScopePlan posts", API, "`${scopePath(scopeId)}/plan`, jsonBody(\"PUT\", request)", "`${scopePath(scopeId)}/plan`, jsonBody(\"POST\", request)"],
  ["AC-04 not built: a 501 throws from listScopes", API, "return notBuiltOr(() => fetchWithTimeout<ScopeSummary[]>(`${GENIE_ONE_EVAL_BASE}/scopes`))", "return { built: true, data: await fetchWithTimeout<ScopeSummary[]>(`${GENIE_ONE_EVAL_BASE}/scopes`) }"],
  ["AC-04 fail closed: scopeErrorOf takes any code", API, "if (typeof fields.code !== \"string\" || !SCOPE_ERROR_CODES.has(fields.code)) return null", "if (typeof fields.code !== \"string\") return null"],
  ["AC-04 fail closed: scopeErrorOf copies a count as sent", API, "    count: countOf(fields.count),\n", "    count: fields.count as number | null,\n"],
  // chat-lead-i: the one agent SSE reader (streamAgentRounds) hands every event on, in order.
  ["i: the SSE reader drops an event", API, `            handlers.onEvent({ event: eventType, data })`, `            if (eventType !== "message_delta") handlers.onEvent({ event: eventType, data })`],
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
  if (!existsSync(report)) return { passed: false, skipped: 0, line: `[NOT an assertion failure] no JSON report, see logs/${n}.log` }

  const json = JSON.parse(readFileSync(report, "utf8"))
  const files = json.testResults ?? []
  const skipped = json.numPendingTests ?? 0
  const failed = files.flatMap((f) => (f.assertionResults ?? []).filter((a) => a.status === "failed"))
  if (exited && failed.length === 0) return { passed: true, skipped, line: "" }
  if (failed.length === 0) {
    const fileError = files.map((f) => firstLine(f.message)).find(Boolean) ?? "no failed test in the report"
    return { passed: false, skipped, line: `[NOT an assertion failure] ${fileError} (logs/${n}.log)` }
  }
  // Every failed test, each with its own first failure line; caught only when each is an assertion.
  const named = failed.map((a) => {
    const message = firstLine(a.failureMessages?.[0])
    const kind = /^AssertionError\b/.test(message) ? "" : "[NOT an assertion failure] "
    return `${kind}× ${a.fullName ?? a.title} → ${message.slice(0, 220)}`
  })
  return { passed: false, skipped, line: `${named.join(" ; ")} (${failed.length} failed, logs/${n}.log)` }
}

const rows = []
const control = (label) => {
  const r = run(TEST, label)
  rows.push([label, TEST, r.passed ? `pass (expected), ${r.skipped} skipped` : `FAIL ${r.line}`])
}
control("control before")
for (const [name, file, from, to] of PLANTS) {
  const path = join(copy, file)
  const original = readFileSync(path, "utf8")
  if (!original.includes(from)) {
    rows.push([name, TEST, "PLANT TEXT NOT FOUND: retarget it"])
    continue
  }
  writeFileSync(path, original.replace(from, to))
  const r = run(TEST, name)
  writeFileSync(path, original)
  rows.push([name, TEST, r.passed ? "NOT CAUGHT" : `caught: ${r.line}`])
}

// The loader (learned-contract-parity): a checkout without contracts/ fails, and so does one missing the file.
const contractsDir = join(out, "contracts")
renameSync(contractsDir, `${contractsDir}-aside`)
const absent = run(TEST, "loader: contracts/ moved aside")
renameSync(`${contractsDir}-aside`, contractsDir)
rows.push(["loader: contracts/ moved aside", TEST,
  absent.passed ? "NOT CAUGHT" : `caught (a collection error is the expected kind here): ${absent.line.replace("[NOT an assertion failure] ", "")}`])
const contractPath = join(copy, CONTRACT)
renameSync(contractPath, `${contractPath}-gone`)
const missing = run(TEST, "R-01 error: the contract file missing")
renameSync(`${contractPath}-gone`, contractPath)
rows.push(["R-01 error: the contract file missing", TEST,
  missing.passed ? "NOT CAUGHT" : `caught (a collection error is the expected kind here): ${missing.line.replace("[NOT an assertion failure] ", "")}`])

control("control after")

for (const [name, test, result] of rows) console.log(`| ${name} | ${[test].flat().join(" + ")} | ${result} |`)
const bad = rows.filter(([, , r]) => r.startsWith("NOT CAUGHT") || r.startsWith("PLANT") || r.startsWith("FAIL") || r.includes("[NOT"))
console.log(bad.length === 0 ? "plants: all caught, controls pass" : `plants: ${bad.length} problem rows`)
process.exitCode = bad.length === 0 ? 0 : 1
