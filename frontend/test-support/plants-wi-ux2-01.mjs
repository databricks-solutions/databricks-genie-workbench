// Planted faults for the UX v2 shell and the canonical fixture (wi_ux2_01, wi_ux2_02), per mutation-checks.
//
//   node frontend/test-support/plants-wi-ux2-01.mjs <empty scratch folder>
//
// Copies the frontend sources, its test config and the UX spec (the glossary
// test reads it) into the folder (never the worktree), links node_modules, then
// runs the control, each plant alone and the control again, printing one row
// per run. Each plant must fail a named test on an assertion; the controls must
// pass. Most plants make a check fail open: a setup that reads ✓ when it isn't,
// a quick-start run that doesn't say so, an ⓘ past the cap, an invariant that
// can't fail. Each run's raw output and vitest JSON report stay in <out>/logs/.
import { execFileSync } from "node:child_process"
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const frontend = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const out = process.argv[2]
if (!out) throw new Error("usage: plants-wi-ux2-01.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
const SPEC = join("docs", "docs", "platform", "genie-one-eval", "guide", "reference.md")
mkdirSync(dirname(join(out, SPEC)), { recursive: true })
cpSync(join(frontend, "..", SPEC), join(out, SPEC))
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const V2 = "src/lib/genie-one-eval-v2.ts"
const GLOSSARY = "src/lib/genie-one-eval-glossary.ts"
const NAV = "src/lib/navigation.ts"
const TERM = "src/components/genie-one-eval/v2/shell/Term.tsx"
const SHELL = "src/components/genie-one-eval/v2/shell/Shell.tsx"
const ANSWERED = "src/components/genie-one-eval/v2/shell/AnsweredAs.tsx"
const BADGE = "src/components/genie-one-eval/v2/shell/StatusBadge.tsx"
const CRUMB = "src/components/genie-one-eval/v2/shell/Breadcrumb.tsx"
const CHECKLIST = "src/components/genie-one-eval/SetupChecklist.tsx"
const FIXTURE = "src/components/genie-one-eval/v2/fixtures-v2.ts"
const INVARIANTS = "src/components/genie-one-eval/v2/consistency.ts"
const TEST = [
  "src/components/genie-one-eval/v2/shell/shell.test.tsx",
  "src/components/genie-one-eval/v2/shell/Term.test.tsx",
  "src/components/genie-one-eval/v2/consistency.test.tsx",
  "src/pages/GenieOneEval.shell.test.tsx",
  "src/App.ux2-shell.test.tsx",
]

// [name, file, text to replace, replacement]
const PLANTS = [
  // The setup indicator, failing open to ✓
  ["01.7 fail open: no config reads Setup: ✓", V2, "if (config == null) return { kind: \"unknown\" }", "if (config == null) return { kind: \"ready\" }"],
  ["01.7 fail open: a missing required grant isn't required", V2, "if (required > 0) return { kind: \"required\", count: required }", "if (required > 99) return { kind: \"required\", count: required }"],
  ["01.7 fail open: an app not configured reads ready", V2, "    + (config.configured ? 0 : 1)\n", "    + 0\n"],
  ["01.7 fail open: an optional grant that couldn't be checked counts as ok", "src/lib/genie-one-eval-setup.ts",
    ' || (grantStatusOf(g) === "unknown" && !isNotCheckedYet(g))', ""],
  // Who answered, never hiding an app run or guessing
  ["01.6 fail open: an app run reads as the evaluation identity", V2, '|| evalIdentity === "app") return evalIdentity', '|| evalIdentity === "app") return evalIdentity === "app" ? "eval_sp" : evalIdentity'],
  ["01.6 fail open: an unknown identity is guessed as the evaluation identity", V2, "  return \"unknown\"\n}", "  return \"eval_sp\"\n}"],
  ["01.6 the quick-start ⚠ is dropped", ANSWERED, " <span role=\"img\" aria-label=\"warning\">⚠</span>", ""],
  // First use only, at most 20
  ["01.4 fail open: no cap on ⓘ a screen", TERM, "    if (shown.size < max) shown.add(id)", "    shown.add(id)"],
  ["01.4 an ⓘ on every use, not the first", TERM, "    if (seen.has(u.key)) continue\n", ""],
  // AC-WI-UX2-01.3 and .5
  ["01.3 an explanation drifts from the spec", GLOSSARY, "What you expect Genie One to say", "What you expect"],
  ["01.5 a status shown by colour and icon, without its word", BADGE, "icon={d.icon} word={d.word}", "icon={d.icon} word=\"\""],
  ["01.5 a status's icon is the same for right and wrong", V2, "  wrong: { icon: \"✕\", word: \"Wrong\"", "  wrong: { icon: \"✓\", word: \"Wrong\""],
  // AC-WI-UX2-01.1 and .2
  ["01.1 the setup route isn't read from the URL", NAV, "return params.get(\"setup\") === \"1\" ? { view, setup: true } : { view }", "return { view }"],
  ["01.1 filters keep their order and repeats", NAV, "  const list = [...new Set((raw ?? \"\").split(\",\").map((f) => f.trim()).filter(Boolean))].sort()", "  const list = (raw ?? \"\").split(\",\").map((f) => f.trim()).filter(Boolean)"],
  ["01.2 focus stays put on a route change", SHELL, "      h1.focus()\n", ""],
  ["01.2 a modified click on a crumb is taken from the browser", CRUMB, "if (crumb.onSelect == null || e.metaKey || e.ctrlKey", "if (crumb.onSelect == null || e.ctrlKey"],
  ["01.7 the setup route doesn't open the checklist", CHECKLIST, "    if (expand) setFocusRequest((n) => n + 1)\n", ""],
  ["01.7 a second press of Setup does nothing", CHECKLIST, "const opened = `${expand}|${expandRequest}`", "const opened = `${expand}`"],
  // Review r1 fixes
  ["01.7 fail open: a backend that says no run can start reads ✓", V2, "const required = missing === 0 && !config.can_start ? 1 : missing", "const required = missing"],
  ["01.7 fail open: a required app check that couldn't run reads ✓", V2, "  if (unchecked) return { kind: \"unknown\" }\n", ""],
  ["01.2 focus moves on first load under StrictMode", SHELL, "    if (shown.current === routeKey) return\n", ""],
  ["01.2 an arrow key in a tablist sends focus to the heading", SHELL, '[role="tab"], [data-route-focus]', '[data-route-focus]'],
  ["01.2 a late heading takes focus the user moved outside the view", SHELL, "      return active !== before.current ||", "      return (el.contains(active) && active !== before.current) ||"],
  ["01.4 a hidden tab panel's use takes the ⓘ", TERM, "u.el.isConnected && u.el.closest(\"[hidden]\") == null", "u.el.isConnected"],
  ["01.4 a reorder inside a child leaves the ⓘ on a later use", TERM, "  useLayoutEffect(() => registry?.recompute())\n", ""],
  ["01.3 the popover flips from its last box, not the icon", TERM,
    "anchor.left + w <= vw - EDGE_PX", `document.querySelector('[role="tooltip"]')!.getBoundingClientRect().right <= vw - EDGE_PX`],
  ["01.3 two explanations open at once", TERM, "    document.addEventListener(\"click\", onClick, true)\n", ""],
  ["01.3 Esc reaches the panel around the explanation", TERM, "      e.stopPropagation()\n", ""],
  ["01.3 a second click leaves it open while focused", TERM, "    if (pinned) close()\n", "    if (pinned) setPinned(false)\n"],
  ["02 the term audit ignores control text", INVARIANTS, "        count((el.textContent ?? \"\").replace(/\\s+/g, \" \").trim(), CONTROL_TERMS)\n", ""],
  ["02 fail open: runsRowsRound doesn't need the current run on top", INVARIANTS, "rows[0]?.raw.current === true ? rows[0] : null", "rows.find((x) => x.raw.current)"],
  ["02 fixes waiting only on the current run", FIXTURE, "fixes_waiting: finished ? fixesWaitingOf", "fixes_waiting: r.current ? fixesWaitingOf"],
  // F-131's retest button, from the fix pipeline
  ["02 fail open: the retest button needs two waiting fixes", V2, "return counts.awaiting > 0 ?", "return counts.awaiting > 1 ?"],
  ["02 a fix being retested counts as awaiting one", V2, "awaiting: n((s) => s === \"applied\" || s === \"not_enough_evidence\"),", "awaiting: n((s) => s === \"applied\" || s === \"not_enough_evidence\" || s === \"retesting\"),"],
  // AC-WI-UX2-02.2 and .3: the fixture and the invariants
  ["02 the fixture loses a regressed question", FIXTURE, "regressedIds: [2, 3, 6, 7, 9, 15, 22],", "regressedIds: [2, 3, 6, 7, 9, 15],"],
  ["02 the baseline's right count ignores the regressed", FIXTURE, "r.change === \"regressed\" || (r.change == null && r.outcome === \"right\")", "r.change == null && r.outcome === \"right\""],
  ["02 a held-out row's outcome isn't its own result", FIXTURE, "OUTCOME[f.outcome === \"held\" ? f.held_result ?? \"right\" : f.outcome]", "OUTCOME[f.outcome === \"held\" ? \"right\" : f.outcome]"],
  ["02 fail open: the cap invariant can't fail", INVARIANTS, "ctx.audits.every((a) => a.icons <= 20)", "ctx.audits.every((a) => a.icons <= 99)"],
  ["02 fail open: the first-use invariant can't fail", INVARIANTS, "if (seen !== 1) audit.problems.push", "if (seen > 99) audit.problems.push"],
  ["02 fail open: no invariant is ever reported", INVARIANTS, "filter((name) => !INVARIANTS[name](f, ctx))", "filter(() => false)"],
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
