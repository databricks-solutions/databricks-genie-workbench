// Planted faults for Genie One's tool calls on the Question drawer's path (wi_m3_08), per mutation-checks.
//
//   node frontend/test-support/plants-wi-m3-08.mjs <empty scratch folder>
//
// Copies the frontend sources, its test config and the api contract into the
// folder (never the worktree), links node_modules, then runs the control, each
// plant alone and the control again, printing one row per run. Each plant must
// fail a named test on an assertion; the controls must pass. Each run's raw
// output and vitest JSON report stay in <out>/logs/. The rows are
// Harness/sprints/009/app-frontend/requirements-f110.md's "Plants".
import { execFileSync } from "node:child_process"
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const frontend = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const out = process.argv[2]
if (!out) throw new Error("usage: plants-wi-m3-08.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
cpSync(join(frontend, "..", "contracts", "api"), join(out, "contracts", "api"), { recursive: true })
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const TIMELINE = "src/components/genie-one-eval/PathTimeline.tsx"
const DRAWER = "src/components/genie-one-eval/QuestionDrawer.tsx"
const TYPES = "src/types/index.ts"
const TEST = ["src/components/genie-one-eval/QuestionDrawer.test.tsx", "src/types/genie-one-eval-m2.types.test.ts"]

// [name, file, text to replace, replacement]
const PLANTS = [
  ["label: a tool call reads its kind code", TIMELINE, "  tool_call: \"Tool call\",\n", "  tool_call: \"tool_call\",\n"],
  ["text: a tool call shows its label, not its service and tool", TIMELINE, "            {event.kind === \"tool_call\"\n", "            {false\n"],
  ["split: at the last colon", TIMELINE, "const at = ref.indexOf(\":\")", "const at = ref.lastIndexOf(\":\")"],
  ["malformed: an empty side is parsed", TIMELINE, "if (at <= 0 || at === ref.length - 1) return null", "if (at < 0) return null"],
  ["malformed: a ref with no colon is dropped", TIMELINE, "toolRef != null && <code", "false && <code"],
  ["observed: the word is dropped", TIMELINE, "{TOOL_CALL_OBSERVED_TEXT}</span>", "</span>"],
  ["observed: not muted", TIMELINE, "<span className=\"text-xs text-muted\" data-testid=\"g1e-drawer-tool-observed\">", "<span className=\"text-xs\" data-testid=\"g1e-drawer-tool-observed\">"],
  ["time: an untimed event shows a time", TIMELINE, "  if (at == null) return null\n", "  if (at == null) return \"—\"\n"],
  ["order: the path isn't sorted by seq", TIMELINE, "[...observation.path].sort((a, b) => a.seq - b.seq)", "[...observation.path]"],
  ["dropped: a tool call is left off the path", TIMELINE, "[...observation.path].sort(", "[...observation.path].filter((e) => e.kind !== \"tool_call\").sort("],
  ["raw HTML: the ref is rendered as markup", TIMELINE, "<code className=\"font-mono\" data-testid=\"g1e-drawer-tool-service\">{parts.service}</code>", "<code className=\"font-mono\" data-testid=\"g1e-drawer-tool-service\" dangerouslySetInnerHTML={{ __html: parts.service }} />"],
  ["unchanged: other events gain the observed word", TIMELINE, "              : <span className=\"min-w-0 flex-1 break-words text-primary\">{event.label}</span>}", "              : <span className=\"min-w-0 flex-1 break-words text-primary\">{event.label} observed </span>}"],
  ["title: renamed", DRAWER, ">Path, as observed</h3>", ">Path, as traced</h3>"],
  ["mirror: tool_call missing from PathEventKind", TYPES, " | \"answer\" | \"error\" | \"tool_call\"", " | \"answer\" | \"error\""],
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
  if (!existsSync(report)) return { passed: false, line: `[NOT an assertion failure] no JSON report, see logs/${n}.log` }

  const json = JSON.parse(readFileSync(report, "utf8"))
  const files = json.testResults ?? []
  const failed = files.flatMap((f) => (f.assertionResults ?? []).filter((a) => a.status === "failed"))
  if (exited && failed.length === 0) return { passed: true, line: "" }
  if (failed.length === 0) {
    const fileError = files.map((f) => firstLine(f.message)).find(Boolean) ?? "no failed test in the report"
    return { passed: false, line: `[NOT an assertion failure] ${fileError} (logs/${n}.log)` }
  }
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
