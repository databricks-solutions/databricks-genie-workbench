// Planted faults for F-055's Report tab tests (wi_m2_26) at api 1.13, per mutation-checks.
//
//   node frontend/test-support/plants-wi-m2-26.mjs <empty scratch folder>
//
// Copies the frontend sources, its test config and the api contract into the
// folder (never the worktree), links node_modules, then runs the control, each
// plant alone and the control again, printing one row per run. Each plant must
// fail its named test on an assertion; the controls must pass. A plant's row
// names every test that failed and the first line of its failure message, read
// from vitest's JSON report; each run's raw output and report stay in <out>/logs/.
// The rows are requirements-f055.md's R-01 to R-03.
import { execFileSync } from "node:child_process"
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const frontend = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const out = process.argv[2]
if (!out) throw new Error("usage: plants-wi-m2-26.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
cpSync(join(frontend, "..", "contracts", "api"), join(out, "contracts", "api"), { recursive: true })
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const REPORT = "src/components/genie-one-eval/ReportTab.tsx"
// The run screen replaced Run detail; the Report tab's rules are unchanged.
const DETAIL = "src/components/genie-one-eval/v2/run/RunScreen.tsx"
// The slice-004 cases and F-055's 1.13 cases, run together for every Report tab plant.
const REPORT_TEST = ["src/components/genie-one-eval/ReportTab.test.tsx", "src/components/genie-one-eval/ReportTab.f055.test.tsx"]
const DETAIL_TEST = "src/components/genie-one-eval/v2/run/RunScreen.test.tsx"

// The run the previous-run lookup is given, with question_set_version back on it (R6 plants).
const R6_DIGEST_ON_SELF = [
  ["const self = { run_id: runId, started_at: startedAt, question_set_ref: setRef, question_set_name: setName, retest, identity }",
    "const self = { run_id: runId, started_at: startedAt, question_set_ref: setRef, question_set_name: setName, retest, identity, question_set_version: run.question_set_version }"],
]

// [name, file, text to replace, replacement, test file]; or [name, file, [[from, to], ...], null, test file]
const PLANTS = [
  // R-01, the report read
  ["R-01 truncated: Copy trims the report", REPORT, "navigator.clipboard.writeText(payload)", "navigator.clipboard.writeText(payload.trim())", REPORT_TEST],
  ["R-01 truncated: the report is rendered as HTML", REPORT, "<Markdown text={text} className=\"border-t border-default pt-3\" testId=\"g1e-report-text\" />", "<div className=\"border-t border-default pt-3\" data-testid=\"g1e-report-text\" dangerouslySetInnerHTML={{ __html: text }} />", REPORT_TEST],
  ["R-01 empty: a blank report is shown", REPORT, "report: result.data.report?.trim() ? result.data.report : null", "report: result.data.report", REPORT_TEST],
  ["R-01 wrong owner: another run's report is shown", REPORT, "        else if (result.data.run_id !== runId) setReport({ kind: \"error\", error: null })\n", "", REPORT_TEST],
  ["R-01 status: Compare shows for a failed run with a report", REPORT, "toolbar={comparable && compareButton}", "toolbar={compareButton}", REPORT_TEST],
  ["R-01 late: the Report tab stays pending once the run finishes", DETAIL, "    if (running) {\n      // Recommendations", "    if (running || panel === \"report\") {\n      // Recommendations", DETAIL_TEST],
  // R-02, the previous-run lookup
  ["R-02 wrong owner: the ref check removed", REPORT, "    r.question_set_ref === run.question_set_ref &&\n", "", REPORT_TEST],
  ["R-02 version: the name check removed", REPORT, "    r.question_set_name === run.question_set_name &&\n", "", REPORT_TEST],
  // architect's R6 ruling: the per-pin digest never pairs two runs of one YAML version.
  // Each restores the digest on the run the lookup is given, as the code before the ruling had it.
  ["R-02 R6: the old version-digest condition", REPORT, R6_DIGEST_ON_SELF.concat([[
    "    r.question_set_name === run.question_set_name &&\n",
    "    run.question_set_version != null &&\n    r.question_set_version === run.question_set_version &&\n",
  ]]), null, REPORT_TEST],
  ["R-02 R6: name or digest, either pairs", REPORT, R6_DIGEST_ON_SELF.concat([[
    "    r.question_set_name === run.question_set_name &&\n",
    "    (r.question_set_name === run.question_set_name || r.question_set_version === run.question_set_version) &&\n",
  ]]), null, REPORT_TEST],
  // F-055an unknown name (not a string, empty or blank) never matches.
  ["R-02 r2: the non-blank guard removed", REPORT, [
    ["  if (!isKnownName(run.question_set_name)) return null\n", ""],
    ["    isKnownName(r.question_set_name) &&\n", ""],
  ], null, REPORT_TEST],
  ["R-02 r2: the guard counts whitespace as a name", REPORT, "return typeof name === \"string\" && name.trim().length > 0", "return typeof name === \"string\" && name.length > 0", REPORT_TEST],
  ["R-02 r2: the guard takes any string", REPORT, "return typeof name === \"string\" && name.trim().length > 0", "return typeof name === \"string\"", REPORT_TEST],
  ["R-02 truncated: the started-before check removed", REPORT, "    Date.parse(r.started_at) < startedAt &&\n", "", REPORT_TEST],
  ["R-02 truncated: the lookup asks for 20", REPORT, "const PREVIOUS_LOOKUP_LIMIT = 100", "const PREVIOUS_LOOKUP_LIMIT = 20", REPORT_TEST],
  ["R-02 version: the oldest earlier run is taken", REPORT, "candidates.sort((a, b) => Date.parse(b.started_at) - Date.parse(a.started_at))", "candidates.sort((a, b) => Date.parse(a.started_at) - Date.parse(b.started_at))", REPORT_TEST],
  // R-03, the comparison
  ["R-03 409 versions: the detail replaced by the fallback", REPORT, "detail: conflictDetail(err)", "detail: COMPARE_CONFLICT_FALLBACK_TEXT", REPORT_TEST],
  ["R-03 wrong owner: another pair's comparison is shown", REPORT, "      else if (result.data.run_id !== run.run_id || result.data.with_run_id !== earlier.run_id) setCompare({ kind: \"error\", error: null })\n", "", REPORT_TEST],
  ["R-03 wrong owner: only with_run_id is checked", REPORT, "result.data.run_id !== run.run_id || result.data.with_run_id !== earlier.run_id", "result.data.with_run_id !== earlier.run_id", REPORT_TEST],
  ["R-03 A-05: the comparison is also checked by version", REPORT, "result.data.with_run_id !== earlier.run_id) setCompare", "result.data.with_run_id !== earlier.run_id || result.data.question_set_version !== run.question_set_version) setCompare", REPORT_TEST],
  ["R-03 late: Compare stays enabled while its request is in flight", REPORT, "const compareDisabled = earlier == null || compare?.kind === \"loading\"", "const compareDisabled = earlier == null", REPORT_TEST],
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

const tests = [REPORT_TEST, DETAIL_TEST]
const rows = []
const control = (label) => {
  for (const test of tests) {
    const r = run(test, label)
    rows.push([label, test, r.passed ? "pass (expected)" : `FAIL ${r.line}`])
  }
}
control("control before")
for (const [name, file, from, to, test] of PLANTS) {
  const path = join(copy, file)
  const original = readFileSync(path, "utf8")
  // A plant is one replacement, or several ([from, to] pairs) applied together.
  const pairs = Array.isArray(from) ? from : [[from, to]]
  if (pairs.some(([f]) => !original.includes(f))) {
    rows.push([name, test, "PLANT TEXT NOT FOUND: retarget it"])
    continue
  }
  writeFileSync(path, pairs.reduce((text, [f, t]) => text.replace(f, t), original))
  const r = run(test, name)
  writeFileSync(path, original)
  rows.push([name, test, r.passed ? "NOT CAUGHT" : `caught: ${r.line}`])
}
control("control after")

for (const [name, test, result] of rows) console.log(`| ${name} | ${[test].flat().join(" + ")} | ${result} |`)
const bad = rows.filter(([, , r]) => r.startsWith("NOT CAUGHT") || r.startsWith("PLANT") || r.startsWith("FAIL") || r.includes("[NOT"))
console.log(bad.length === 0 ? "plants: all caught, controls pass" : `plants: ${bad.length} problem rows`)
process.exitCode = bad.length === 0 ? 0 : 1
