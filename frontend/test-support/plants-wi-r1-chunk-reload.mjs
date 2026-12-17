// Planted faults for the reload once after a deploy: lib/chunk-reload.ts and its App.tsx wiring.
//
//   node frontend/test-support/plants-wi-r1-chunk-reload.mjs <empty scratch folder>
//
// Copies the frontend sources and test config into the folder (never the worktree), links node_modules, then runs the
// control, each plant alone and the control again, printing one row per run. Each plant must fail a named test on an
// assertion; the controls must pass. Each run's raw output and vitest JSON report stay in <out>/logs/.
import { execFileSync } from "node:child_process"
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const frontend = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const out = process.argv[2]
if (!out) throw new Error("usage: plants-wi-r1-chunk-reload.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const RULE = "src/lib/chunk-reload.ts"
const APP = "src/App.tsx"
const TEST = ["src/lib/chunk-reload.test.ts", "src/App.chunk-reload.test.tsx"]

// [name, file, text to replace, replacement]
const PLANTS = [
  // A repeat of the same chunk's failure reloads again, so a real failure loops
  ["r1: reload without the guard (loops)", RULE,
    "  if (last && last.key === key && now - last.at < REPEAT_WINDOW_MS) return false\n", ""],
  // Any error reloads the page, not only a chunk load error
  ["r1: reload on any error", RULE,
    "  if (!isChunkLoadError(error)) return false\n", ""],
  // The listener's rethrow is suppressed even when no reload happens, so a repeat failure never reaches the boundary
  ["r1: the preload error's rethrow is always suppressed", RULE,
    "  if (reloadOnceForChunkError(payload)) event.preventDefault()\n", "  reloadOnceForChunkError(payload); event.preventDefault()\n"],
  // The listener is not registered in the shell, so the event path is never wired
  ["r1: the shell doesn't register the preload listener", APP,
    "    window.addEventListener(\"vite:preloadError\", onVitePreloadError)\n", ""],
]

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
  rows.push([label, r.passed ? `pass (expected), ${r.skipped} skipped` : `FAIL ${r.line}`])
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
