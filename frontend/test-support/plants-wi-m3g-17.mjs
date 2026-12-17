// Planted faults for F-093'sscreens and their placement (wi_m3g_17), per mutation-checks.
//
//   node frontend/test-support/plants-wi-m3g-17.mjs <empty scratch folder>
//
// Copies the frontend sources, its test config and the api contract into the
// folder (never the worktree), links node_modules, then runs the control, each
// plant alone and the control again, printing one row per run. Each plant must
// fail a named test on an assertion; the controls must pass. Each run's raw
// output and vitest JSON report stay in <out>/logs/. The rows are requirements-f093.md's
// AC-07 and R-04, and the review's placement after the Plan (W-06).
import { execFileSync } from "node:child_process"
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const frontend = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const out = process.argv[2]
if (!out) throw new Error("usage: plants-wi-m3g-17.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
cpSync(join(frontend, "..", "contracts", "api"), join(out, "contracts", "api"), { recursive: true })
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const LIB = "src/lib/genie-one-eval-review.ts"
const DECIDE = "src/components/genie-one-eval/review/usePatternDecision.ts"
const LINE = "src/components/genie-one-eval/review/ReviewLine.tsx"
const READ = "src/components/genie-one-eval/review/useReviewPatterns.ts"
const BENCH = "src/components/genie-one-eval/v2/benchmark/BenchmarkScreen.tsx"
const WIZARD = "src/components/genie-one-eval/v2/new-scope/NewScopeWizard.tsx"
const STEP = "src/components/genie-one-eval/v2/new-scope/GenerateStep.tsx"
const NAV = "src/lib/navigation.ts"
// Every F-093 test file runs for every plant.
const TEST = [
  "src/lib/genie-one-eval-review.test.ts",
  "src/lib/navigation.test.ts",
  "src/components/genie-one-eval/review/",
  "src/components/genie-one-eval/v2/new-scope/NewScopeWizard.test.tsx",
  "src/components/genie-one-eval/v2/benchmark/BenchmarkScreen.test.tsx",
  "src/pages/GenieOneEval.review.test.tsx",
]

// [name, file, text to replace, replacement]
const PLANTS = [
  // R-04 wrong owner: replies adopted only for what was asked and sent
  ["R-04 a list for another scope adopted", LIB, "if (!isObject(list) || list.scope_id !== scopeId || !isCount", "if (!isObject(list) || !isCount"],
  ["R-04 a list of another version adopted", LIB, "  if (benchmarkVersion !== undefined && list.benchmark_version !== benchmarkVersion) return false\n", ""],
  ["R-04 a list with a pattern twice adopted", LIB, "return new Set(ids).size === ids.length", "return true"],
  ["R-04 a decision reply with another reason adopted", LIB, "matches(reply, { decision: request.decision, reason: request.reason ?? null })", "matches(reply, { decision: request.decision })"],
  ["R-04 a decision reply shown without being adopted", DECIDE, "if (!adoptDecision(reply.data, scopeId, patternId, request)) { setOutcome(\"unconfirmed\"); return false }", ""],
  // The suggestion
  ["AC-07 a decided pattern still needs a look", LIB, `sectionOf(card) === "needs_approval" && card.decision == null`, `sectionOf(card) === "needs_approval"`],
  // W-06: the review placed after the Plan, failing closed
  ["W-06 the Plan step has no way on to review", WIZARD, "onGenerateStarted: startReview,", "onGenerateStarted: () => {},"],
  ["W-06 the Benchmark has no review line", BENCH, "<ReviewLine cards={cards} onStartReview={() => ctx.onStartReview(version.benchmark_version)} />", "null"],
  ["W-06 the review step isn't placed", WIZARD, "{current.step === \"review\" && scopeId != null && (", "{false && ("],
  ["W-06 continuing without deciding goes back to the Plan, not on to Run", STEP, "onContinue={onContinue}", "onContinue={onBack}"],
  ["W-06 step=review isn't parsed", NAV, "new Set<ScopeStep>([\"scope\", \"plan\", \"review\",", "new Set<ScopeStep>([\"scope\", \"plan\","],
  ["W-06 the line over a refused list", READ, " || !adoptPatternList(read.data, scopeId, version)", ""],
  ["W-06 the line with nothing readable says nothing needs a look", LINE, "cards.length === 0) return null", "false) return null"],
  ["W-06 the line counts unreadable cards", READ, "if (!patterns.every((card) => isPatternCard(card, scopeId))) return null", ""],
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
