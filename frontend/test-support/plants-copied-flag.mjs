// Planted faults for useCopiedFlag (the copy buttons' 2 s "Copied" flag), per mutation-checks.
//
//   node frontend/test-support/plants-copied-flag.mjs <empty scratch folder>
//
// Copies the frontend sources, its test config into the folder (never the
// worktree), links node_modules, then runs the control, each plant alone and
// the control again, printing one row per run. Each plant must fail its named
// test on an assertion; the controls must pass.
import { execFileSync } from "node:child_process"
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const frontend = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const out = process.argv[2]
if (!out) throw new Error("usage: plants-copied-flag.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const HOOK = "src/hooks/useCopiedFlag.ts"
const TEST = "src/hooks/useCopiedFlag.test.ts"

// [name, file, text to replace, replacement]
const PLANTS = [
  [
    "unmount cleanup removed: the pending timer survives unmount",
    HOOK,
    "  useEffect(() => () => {\n    if (timer.current !== null) clearTimeout(timer.current)\n  }, [])\n\n",
    "",
  ],
]

function run() {
  try {
    execFileSync("npx", ["vitest", "run", TEST], { cwd: copy, stdio: "pipe", encoding: "utf8" })
    return { passed: true, line: "" }
  } catch (error) {
    const text = `${error.stdout ?? ""}${error.stderr ?? ""}`
    const failed = text.match(/^ *(?:×|FAIL) .*$/m)?.[0]?.trim() ?? "(no failing test line)"
    const assertion = /AssertionError|expected .* to (?:be|equal|contain)|toBe|toEqual/.test(text)
    const caught = text.match(/^AssertionError.*$/m)?.[0]?.trim() ?? ""
    return { passed: false, line: `${failed}${assertion ? "" : " [NOT an assertion failure]"}${caught ? ` | ${caught}` : ""}` }
  }
}

const rows = []
const control = (label) => {
  const r = run()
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
  const r = run()
  writeFileSync(path, original)
  rows.push([name, r.passed ? "NOT CAUGHT" : `caught: ${r.line}`])
}
control("control after")

for (const [name, result] of rows) console.log(`| ${name} | ${result} |`)
const bad = rows.filter(([, r]) => r.startsWith("NOT CAUGHT") || r.startsWith("PLANT") || r.startsWith("FAIL") || r.includes("[NOT"))
console.log(bad.length === 0 ? "plants: all caught, controls pass" : `plants: ${bad.length} problem rows`)
process.exitCode = bad.length === 0 ? 0 : 1
