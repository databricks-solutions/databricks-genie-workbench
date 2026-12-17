// Planted faults for F-073 option (c)'s frontend tests (wi_m2_03), per mutation-checks.
//
//   node frontend/test-support/plants-wi-m2-03.mjs <empty scratch folder>
//
// Copies the frontend sources, its test config and the api contract into the
// folder (never the worktree), links node_modules, then runs the control, each
// plant alone and the control again, printing one row per run. Each plant must
// fail its named test on an assertion; the controls must pass. A plant's row
// names every test that failed and the first line of its failure message, read
// from vitest's JSON report; each run's raw output and report stay in <out>/logs/.
import { execFileSync } from "node:child_process"
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const frontend = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const out = process.argv[2]
if (!out) throw new Error("usage: plants-wi-m2-03.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
cpSync(join(frontend, "..", "contracts", "api"), join(out, "contracts", "api"), { recursive: true })
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const LIB = "src/lib/genie-one-eval.ts"
const LAUNCH = "src/components/genie-one-eval/RunLaunchPanel.tsx"
// The set page's Runs tab and the run screen replaced the runs list and Run
// detail (-06); both word a run's version with versionText.
const LIB_V2 = "src/lib/genie-one-eval-v2.ts"
const DETAIL = "src/components/genie-one-eval/v2/run/RunScreen.tsx"
const REPORT = "src/components/genie-one-eval/ReportTab.tsx"
const PANEL = "src/components/genie-one-eval/ComparePanel.tsx"
const VERSIONS_TEST = "src/components/genie-one-eval/QuestionSetVersions.test.tsx"
const REPORT_TEST = "src/components/genie-one-eval/ReportTab.test.tsx"
const API_TEST = "src/lib/genie-one-eval-m2-api.test.ts"

const CONFLICT_P = `return <p className="text-sm text-secondary" data-testid="g1e-compare-conflict">{state.detail}</p>`

// [name, file, text to replace, replacement, test file]
const PLANTS = [
  ["the picker sorts by name", LAUNCH, `{questionSets.map((set) => (`, `{[...questionSets].sort((a, b) => a.name.localeCompare(b.name)).map((set) => (`, VERSIONS_TEST],
  ["the picker shows a digest beside a label", LAUNCH, `  if (hasVersionLabel(set.name)) return \`\${set.name} · \${set.question_count ?? 0} questions\`\n`, ``, VERSIONS_TEST],
  ["the picker rewrites a labelled name", LAUNCH, "return `${set.name} · ${set.question_count ?? 0} questions`", "return `${set.scope} · ${set.question_count ?? 0} questions`", VERSIONS_TEST],
  ["the label check runs before the error", LAUNCH, `  if (set.error) return \`\${set.name} (invalid: \${set.error})\`\n  // A YAML`, `  if (hasVersionLabel(set.name)) return set.name\n  if (set.error) return \`\${set.name} (invalid: \${set.error})\`\n  // A YAML`, VERSIONS_TEST],
  ["the label match ignores case", LIB, `/ \\(v[0-9a-f]{8}\\)$/`, `/ \\(v[0-9a-f]{8}\\)$/i`, VERSIONS_TEST],
  ["the label match isn't anchored", LIB, `/ \\(v[0-9a-f]{8}\\)$/`, `/ \\(v[0-9a-f]{8}\\)/`, VERSIONS_TEST],
  ["the label match takes 7 or 8 hex", LIB, `/ \\(v[0-9a-f]{8}\\)$/`, `/ \\(v[0-9a-f]{7,8}\\)$/`, VERSIONS_TEST],
  ["the runs list shows the digest for a label", LIB_V2, `  if (hasVersionLabel(run.question_set_name)) return run.question_set_name.slice(run.question_set_name.lastIndexOf("(") + 1, -1)\n`, ``, VERSIONS_TEST],
  ["the runs list hides every digest", LIB_V2, "return run.question_set_version ? `v ${run.question_set_version.slice(0, 8)}` : \"–\"", `return "–"`, VERSIONS_TEST],
  ["run detail's version adds the digest", DETAIL, `<span data-testid="g1e-detail-version">{versionText(run)}</span>`, `<span data-testid="g1e-detail-version">{versionText(run)} v {run.question_set_version?.slice(0, 7)}</span>`, VERSIONS_TEST],
  ["a 409 shows the generic message, not the fallback", REPORT, `detail: conflictDetail(err)`, `detail: errorMessage(err, "")`, REPORT_TEST],
  ["a 409's detail is replaced by the view's own", REPORT, `return typeof detail === "string" && detail.trim() !== "" ? detail : COMPARE_CONFLICT_FALLBACK_TEXT`, `return COMPARE_CONFLICT_FALLBACK_TEXT`, REPORT_TEST],
  ["a 409 shows a comparison heading beside its detail", PANEL, CONFLICT_P, `return <><h3 data-testid="g1e-compare-heading">Compared with run of earlier</h3><p className="text-sm text-secondary" data-testid="g1e-compare-conflict">{state.detail}</p></>`, REPORT_TEST],
  ["the previous run ignores the version", REPORT, `    r.question_set_name === run.question_set_name &&\n`, ``, REPORT_TEST],
  ["a 409 counts as not built", "src/lib/api.ts", `if (error instanceof ApiError && error.status === 501)`, `if (error instanceof ApiError && (error.status === 501 || error.status === 409))`, API_TEST],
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
    raw = execFileSync("npx", ["vitest", "run", test, "--reporter=default", "--reporter=json", `--outputFile.json=${report}`], {
      cwd: copy, stdio: "pipe", encoding: "utf8", env: { ...process.env, NO_COLOR: "1", FORCE_COLOR: "0" },
    })
  } catch (error) {
    exited = false
    raw = `${error.stdout ?? ""}${error.stderr ?? ""}`
  }
  writeFileSync(join(logs, `${n}.log`), `# ${label}\n# ${test}\n${raw}`)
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

const tests = [VERSIONS_TEST, REPORT_TEST, API_TEST]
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
  if (!original.includes(from)) {
    rows.push([name, test, "PLANT TEXT NOT FOUND: retarget it"])
    continue
  }
  writeFileSync(path, original.replace(from, to))
  const r = run(test, name)
  writeFileSync(path, original)
  rows.push([name, test, r.passed ? "NOT CAUGHT" : `caught: ${r.line}`])
}
control("control after")

for (const [name, test, result] of rows) console.log(`| ${name} | ${test} | ${result} |`)
const bad = rows.filter(([, , r]) => r.startsWith("NOT CAUGHT") || r.startsWith("PLANT") || r.startsWith("FAIL") || r.includes("[NOT"))
console.log(bad.length === 0 ? "plants: all caught, controls pass" : `plants: ${bad.length} problem rows`)
process.exitCode = bad.length === 0 ? 0 : 1
