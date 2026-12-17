// Planted faults for F-071's frontend tests (wi_m2_35, wi_m2_28), per mutation-checks.
//
//   node frontend/test-support/plants-wi-m2-35.mjs <empty scratch folder>
//
// Copies the frontend sources, its test config and the api contract into the
// folder (never the worktree), links node_modules, then runs the control, each
// plant alone and the control again, printing one row per run. Each plant must
// fail its named test on an assertion; the controls must pass.
import { execFileSync } from "node:child_process"
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const frontend = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const out = process.argv[2]
if (!out) throw new Error("usage: plants-wi-m2-35.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
cpSync(join(frontend, "..", "contracts", "api"), join(out, "contracts", "api"), { recursive: true })
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const LIB = "src/lib/genie-one-eval.ts"
const TYPES = "src/types/index.ts"
const CHECKLIST = "src/components/genie-one-eval/SetupChecklist.tsx"
const MLFLOW_TEST = "src/components/genie-one-eval/v2/run/MlflowLine.test.tsx"
const CHECKLIST_TEST = "src/components/genie-one-eval/SetupChecklist.test.tsx"
const M2_TYPES_TEST = "src/types/genie-one-eval-m2.types.test.ts"

// [name, file, text to replace, replacement, test file]
const PLANTS = [
  ["pending shows the line", LIB, `mlflow.status !== "not_recorded"`, `mlflow.status === "recorded"`, MLFLOW_TEST],
  ["a reason of the frontend's own for unknown", LIB, `default:\n      return { reason: null }`, `default:\n      return { reason: "MLflow was down." }`, MLFLOW_TEST],
  ["a step outside the enum is shown", LIB, `MLFLOW_STEPS.includes(mlflow.step as RunMlflowStep)`, `mlflow.step != null`, MLFLOW_TEST],
  ["no_experiment_folder copy drifts", LIB, `"No experiment folder was set for this run."`, `"No experiment folder."`, MLFLOW_TEST],
  ["stopped_before_mlflow falls to no reason", LIB, `    case "stopped_before_mlflow":\n`, ``, MLFLOW_TEST],
  ["an unknown grant status passes through", LIB, `GRANT_STATUSES.includes(grant.status) ? grant.status : "unknown"`, `grant.status`, CHECKLIST_TEST],
  ["not_yet_observed makes Setup needed", LIB, `status === "not_yet_observed" || (status`, `(status`, CHECKLIST_TEST],
  ["not_yet_observed sorts with ok", LIB, `not_yet_observed: 2, ok: 3`, `not_yet_observed: 4, ok: 3`, CHECKLIST_TEST],
  ["an app_sp row shows a principal", LIB, `  if (grant.identity !== "eval_sp") return null\n`, ``, CHECKLIST_TEST],
  ["an empty principal is shown", LIB, ` && grant.principal !== ""`, ``, CHECKLIST_TEST],
  ["F-1: a missing eval_sp row gets Genie One's copy", CHECKLIST, `{genieOne ? "The last run couldn't reach Genie One" : "The last run found this missing"}`, `{"The last run couldn't reach Genie One"}`, CHECKLIST_TEST],
  ["F-1: an unknown eval_sp row gets Genie One's copy", CHECKLIST, `genieOne ? "The last run couldn't check Genie One" : "The last run didn't check this"`, `"The last run couldn't check Genie One"`, CHECKLIST_TEST],
  ["F-1: every run-recorded row is taken for the Genie One row", CHECKLIST, `const genieOne = grant.id === GENIE_ONE_MCP_GRANT`, `const genieOne = grant.source === "run"`, CHECKLIST_TEST],
  ["F-1: the Genie One row loses its copy", CHECKLIST, `const genieOne = grant.id === GENIE_ONE_MCP_GRANT`, `const genieOne = grant.id === "eval_identity.genie_one_mcp"`, CHECKLIST_TEST],
  ["not_yet_observed shown as missing", CHECKLIST, `status === "not_yet_observed" ? "not yet observed" : status`, `status === "not_yet_observed" ? "missing" : status`, CHECKLIST_TEST],
  ["GrantStatus loses principal", TYPES, `  principal?: string | null\n}`, `}`, M2_TYPES_TEST],
  ["GrantProbeStatus loses not_yet_observed", TYPES, ` | "unknown" | "not_yet_observed"`, ` | "unknown"`, M2_TYPES_TEST],
  ["RunMlflowReason loses stopped_before_mlflow", TYPES, ` | "stopped_before_mlflow"`, ``, M2_TYPES_TEST],
  ["RunMlflow.reason not nullable", TYPES, `  reason: RunMlflowReason | null`, `  reason: RunMlflowReason`, M2_TYPES_TEST],
  ["RunSummary.mlflow required", TYPES, `  mlflow?: RunMlflow`, `  mlflow: RunMlflow`, M2_TYPES_TEST],
]

function run(test) {
  try {
    execFileSync("npx", ["vitest", "run", test], { cwd: copy, stdio: "pipe", encoding: "utf8" })
    return { passed: true, line: "" }
  } catch (error) {
    const text = `${error.stdout ?? ""}${error.stderr ?? ""}`
    const failed = text.match(/^ *(?:×|FAIL) .*$/m)?.[0]?.trim() ?? "(no failing test line)"
    const assertion = /AssertionError|expected .* to (?:be|equal|contain)|toBe|toEqual/.test(text)
    return { passed: false, line: `${failed}${assertion ? "" : " [NOT an assertion failure]"}` }
  }
}

const tests = [MLFLOW_TEST, CHECKLIST_TEST, M2_TYPES_TEST, "src/types/genie-one-eval.types.test.ts"]
const rows = []
const control = (label) => {
  for (const test of tests) {
    const r = run(test)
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
  const r = run(test)
  writeFileSync(path, original)
  rows.push([name, test, r.passed ? "NOT CAUGHT" : `caught: ${r.line}`])
}
control("control after")

for (const [name, test, result] of rows) console.log(`| ${name} | ${test} | ${result} |`)
const bad = rows.filter(([, , r]) => r.startsWith("NOT CAUGHT") || r.startsWith("PLANT") || r.startsWith("FAIL") || r.includes("[NOT"))
console.log(bad.length === 0 ? "plants: all caught, controls pass" : `plants: ${bad.length} problem rows`)
process.exitCode = bad.length === 0 ? 0 : 1
