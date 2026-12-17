// Planted faults for the run cost card's tests (wi_m2_12 run cost) at api 1.14, per mutation-checks.
//
//   node frontend/test-support/plants-wi-m2-12-cost.mjs <empty scratch folder>
//
// Copies the frontend sources, its test config and the api contract into the
// folder (never the worktree), links node_modules, then runs the control, each
// plant alone and the control again, printing one row per run. Each plant must
// fail its named test on an assertion; the controls must pass. A plant's row
// names every test that failed and the first line of its failure message, read
// from vitest's JSON report; each run's raw output and report stay in <out>/logs/.
// The rows are requirements-run-cost.md's R-01.
import { execFileSync } from "node:child_process"
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const frontend = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const out = process.argv[2]
if (!out) throw new Error("usage: plants-wi-m2-12-cost.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
cpSync(join(frontend, "..", "contracts", "api"), join(out, "contracts", "api"), { recursive: true })
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const LIB = "src/lib/genie-one-eval.ts"
// The run's Summary replaced Overview: the cost is its This run block's.
const CARD = "src/components/genie-one-eval/v2/run/RunCost.tsx"
const SUMMARY = "src/components/genie-one-eval/v2/run/RunSummary.tsx"
const TEST = "src/components/genie-one-eval/v2/run/RunCost.test.tsx"
const SUMMARY_COST = "<RunCost cost={scorecard.data.cost} grants={grants} onOpenGrant={onOpenGrant} />"

// [name, file, text to replace, replacement, test file]
const PLANTS = [
  ["R-01 label: the amount is labelled Total", LIB, "export const COST_ACTUAL_LABEL = \"Job compute and Genie One\"", "export const COST_ACTUAL_LABEL = \"Total\"", TEST],
  ["R-01 partial: an unknown cost shows as 0", LIB, "const amount = cost.actual_status === \"pending\" ? \"Pending\" : \"Not evaluable\"", "const amount = `${(cost.dbus ?? 0).toFixed(2)} DBUs`", TEST],
  ["R-01 wrong owner: joined with no dbus shows 0", LIB, "return { amount: \"No amount recorded\", reasons: [] }", "return { amount: \"0.00 DBUs\", reasons: [] }", TEST],
  ["R-01 empty reason: a missing reason shows nothing", LIB, "?? [{ component: null, text: COST_NO_REASON_TEXT, grant: null }]", "?? []", TEST],
  ["R-01 partial: the reason is dropped", LIB, "  return { amount, reasons }\n", "  return { amount, reasons: [] }\n", TEST],
  ["R-01 partial: the component isn't named", CARD, "const prefix = reason.component == null ? \"\" : `${reason.component}: `", "const prefix = \"\"", TEST],
  ["R-01 unknown code: free text is dropped", LIB, "  if (!match) return { component: null, text: Object.hasOwn(COST_REASON_TEXT, reason) ? COST_REASON_TEXT[reason] : reason, grant: null }\n", "  if (!match) return { component: null, text: \"\", grant: null }\n", TEST],
  ["R-01 counts: graders count one kind only", LIB, "const n = Object.values(calls).reduce((sum, c) => sum + c, 0)", "const n = Object.values(calls)[0] ?? 0", TEST],
  ["R-01 counts: warehouse not labelled not evaluable", CARD, "            detail={COST_NOT_ATTRIBUTABLE_TEXT}\n            testId=\"g1e-overview-cost-warehouse\"", "            detail={null}\n            testId=\"g1e-overview-cost-warehouse\"", TEST],
  ["R-01 Summary: the cost isn't shown", SUMMARY, SUMMARY_COST, "null", TEST],
  // Review r1
  ["R-01 r1 inherited: the reason lookup reads inherited properties", LIB, "Object.hasOwn(COST_REASON_TEXT, code) ? COST_REASON_TEXT[code] : code", "COST_REASON_TEXT[code] ?? code", TEST],
  ["R-01 r1 inherited: the component lookup reads inherited properties", LIB, "Object.hasOwn(COST_COMPONENT_LABEL, key) ? COST_COMPONENT_LABEL[key] : key", "COST_COMPONENT_LABEL[key] ?? key", TEST],
  ["R-01 r1 layout: the value column can't shrink", CARD, "grid-cols-[12rem_minmax(0,1fr)]", "grid-cols-[12rem_1fr]", TEST],
  ["R-01 r1 layout: unbroken text doesn't wrap", CARD, "<dd className=\"min-w-0 wrap-anywhere\"", "<dd className=\"\"", TEST],
  // Architect 3c92153f: the ux-spec's reason phrases
  ["R-01 phrases: genie_identity_shared keeps the old phrase", LIB, "\"the run asked as the app, so its usage can't be told apart from the app's own\"", "\"asked as app, whose usage the app's own Genie One traffic shares\"", TEST],
  ["R-01 phrases: billing_not_landed reworded", LIB, "billing_not_landed: \"billing hasn't landed yet\"", "billing_not_landed: \"billing not landed\"", TEST],
  ["R-01 phrases: no_access names the grant ID, not its object", LIB, "return { component, text: grant.object, grant }", "return { component, text: grant.id, grant }", TEST],
  ["R-01 phrases: no_access ignores the grant row", LIB, "const grant = missingGrantOf(code, grants)\n", "const grant = null as GrantStatus | null\n", TEST],
  ["R-01 phrases: the no_access link doesn't open its row", CARD, "onClick={() => onOpenGrant(grant.id)}", "onClick={() => undefined}", TEST],
  ["R-01 phrases: the Summary drops the grants", SUMMARY, SUMMARY_COST, "<RunCost cost={scorecard.data.cost} />", TEST],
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
  rows.push([label, TEST, r.passed ? "pass (expected)" : `FAIL ${r.line}`])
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

for (const [name, test, result] of rows) console.log(`| ${name} | ${[test].flat().join(" + ")} | ${result} |`)
const bad = rows.filter(([, , r]) => r.startsWith("NOT CAUGHT") || r.startsWith("PLANT") || r.startsWith("FAIL") || r.includes("[NOT"))
console.log(bad.length === 0 ? "plants: all caught, controls pass" : `plants: ${bad.length} problem rows`)
process.exitCode = bad.length === 0 ? 0 : 1
