// Planted faults for the Setup row's Domains count (api 1.51), per mutation-checks.
//
//   node frontend/test-support/plants-wi-m3g-22.mjs <empty scratch folder>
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
if (!out) throw new Error("usage: plants-wi-m3g-22.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
cpSync(join(frontend, "..", "contracts", "api"), join(out, "contracts", "api"), { recursive: true })
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const LIB = "src/lib/genie-one-eval.ts"
const CHECKLIST = "src/components/genie-one-eval/SetupChecklist.tsx"
const CHECKLIST_TEST = "src/components/genie-one-eval/SetupChecklist.test.tsx"

// [name, file, text to replace, replacement, test file]
const PLANTS = [
  ["any row shows a count", LIB, `grant.id !== "app_sp.domains_api.read" || grant.status`, `grant.status`, CHECKLIST_TEST],
  ["a row not ok shows its count", LIB, `grant.id !== "app_sp.domains_api.read" || grant.status !== "ok"`, `grant.id !== "app_sp.domains_api.read"`, CHECKLIST_TEST],
  ["a fractional count shown", LIB, `!Number.isInteger(n) || n < 0`, `n < 0`, CHECKLIST_TEST],
  ["a negative count shown", LIB, `!Number.isInteger(n) || n < 0`, `!Number.isInteger(n)`, CHECKLIST_TEST],
  ["no domain readable read as some", LIB, `n === 0 ? "Granted, no domain readable"`, `n < 0 ? "Granted, no domain readable"`, CHECKLIST_TEST],
  ["the count left out of the words", LIB, "`Some domains (${n})`", `"Some domains"`, CHECKLIST_TEST],
  ["the line never drawn", CHECKLIST, `{domains != null && (`, `{false && (`, CHECKLIST_TEST],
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

const tests = [CHECKLIST_TEST]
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
  if (original.split(from).length !== 2) {
    rows.push([name, test, "PLANT TEXT NOT FOUND ONCE: retarget it"])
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
