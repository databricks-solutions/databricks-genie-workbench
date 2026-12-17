// Planted faults for F-158 (WI-UX2-27 Run benchmark on a scope; WI-UX2-03 the landing page's cards): the card title and
// its chip, and the Run benchmark press (busy and disabled at once, one request, back to clickable on a refusal).
//
//   node frontend/test-support/plants-wi-ux2-27-f158.mjs <empty scratch folder>
//
// Copies the frontend sources, its test config and the api contract into the folder (never the worktree), links
// node_modules, then runs the control, each plant alone and the control again, printing one row per plant. Each plant
// must fail its named test on an assertion; the controls must pass.
import { execFileSync } from "node:child_process"
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const frontend = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const out = process.argv[2]
if (!out) throw new Error("usage: plants-wi-ux2-27-f158.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
cpSync(join(frontend, "..", "contracts", "api"), join(out, "contracts", "api"), { recursive: true })
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const V2 = "src/components/genie-one-eval/v2"
const HOME = `${V2}/home/Home.tsx`
const SETS = `${V2}/home/useSets.ts`
const RUN_BUTTON = `${V2}/scope-page/run-benchmark.tsx`
const HOME_TEST = `${V2}/home/Home.test.tsx`
const RUN_TEST = `${V2}/scope-page/run-benchmark.test.tsx`

// [name, file, text to replace, replacement, test file]
const PLANTS = [
  ["the ref shown as the card's title again", HOME, `data-testid="g1e-home-card-open">\n            {group.name}`, `data-testid="g1e-home-card-open">\n            {ref}`, HOME_TEST],
  ["the card's title has no tooltip", HOME, ` title={group.name} onClick={() => onOpenSet(ref)}`, ` onClick={() => onOpenSet(ref)}`, HOME_TEST],
  ["the card's title doesn't wrap", HOME, `"block max-w-full break-words text-left hover:text-accent"`, `"block max-w-full text-left hover:text-accent"`, HOME_TEST],
  ["the status chip can leave the card's header", HOME, `<StatusBadge status={state} className="shrink-0" />`, `<StatusBadge status={state} />`, HOME_TEST],
  ["the button left clickable while starting", RUN_BUTTON, `disabled={disabled} aria-busy`, `disabled={disabled && !starting} aria-busy`, RUN_TEST],
  ["the button isn't busy while starting", RUN_BUTTON, `aria-busy={starting}`, `aria-busy={false}`, RUN_TEST],
  ["the starting label is the old one", RUN_BUTTON, `export const STARTING_TEXT = "Starting run…"`, `export const STARTING_TEXT = "Starting…"`, RUN_TEST],
  ["a second press sends a second request", SETS, `    if (inFlight.current) return\n    inFlight.current = true`, `    inFlight.current = true`, RUN_TEST],
  ["a refusal leaves the button busy", SETS, `      inFlight.current = false\n      setStarting(false)`, `      inFlight.current = false`, RUN_TEST],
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

const tests = [HOME_TEST, RUN_TEST]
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
if (bad.length > 0) {
  console.error(`${bad.length} row(s) need a look`)
  process.exitCode = 1
}
