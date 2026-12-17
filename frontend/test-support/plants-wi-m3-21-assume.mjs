// Planted faults for the Personas section's Assume grant flow (api 1.80, PersonaSetupStatus.eval_identity_name), per
// mutation-checks.
//
//   node frontend/test-support/plants-wi-m3-21-assume.mjs <empty scratch folder>
//
// Copies the frontend sources, its test config and the api contract into the
// folder (never the worktree), links node_modules, then runs the control, each
// plant alone and the control again, printing one row per run. Each plant must
// fail its named test on an assertion; the controls must pass.
import { execFileSync } from "node:child_process"
import { randomUUID } from "node:crypto"
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const frontend = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const out = process.argv[2]
if (!out) throw new Error("usage: plants-wi-m3-21-assume.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
cpSync(join(frontend, "..", "contracts", "api"), join(out, "contracts", "api"), { recursive: true })
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const COPY = "src/components/genie-one-eval/personas/personas-copy.ts"
const SECTION = "src/components/genie-one-eval/personas/PersonaSetup.tsx"
const TEST = "src/components/genie-one-eval/personas/PersonasSection.test.tsx"

// [name, file, text to replace, replacement, test file]
const PLANTS = [
  // The grantee is the app, not a configurable evaluation identity.
  ["the application ID shown on screen", COPY, `"Choose the app's service principal."`, `"Choose ${randomUUID()}."`, TEST],
  ["the principal left blank", COPY, `"Choose the app's service principal."`, `"Choose ."`, TEST],
  ["the flow shown only for a refused Assume", SECTION, `step.step === "assume" && status !== "ok" && <AssumeFlow`, `step.step === "assume" && status === "missing" && <AssumeFlow`, TEST],
  ["the flow shown when Assume is in place", SECTION, `step.step === "assume" && status !== "ok" && <AssumeFlow`, `step.step === "assume" && <AssumeFlow`, TEST],
  ["who can grant it left out", SECTION, `data-testid={\`g1e-personas-assume-who-\${personaId}\`}>{ASSUME_WHO_TEXT}</p>`, `data-testid={\`g1e-personas-assume-who-\${personaId}\`}></p>`, TEST],
  ["the account console path left out", COPY, `"Or do the same in the account console, under User management → Groups."`, `"Or do the same in the account console."`, TEST],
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

const tests = [TEST]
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
