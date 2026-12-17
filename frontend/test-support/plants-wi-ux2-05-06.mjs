// Planted faults for the UX v2 Questions table and Question panel (wi_ux2_05, wi_ux2_06), per mutation-checks.
//
//   node frontend/test-support/plants-wi-ux2-05-06.mjs <empty scratch folder>
//
// Copies the frontend sources and test config into the folder (never the
// worktree), links node_modules, then runs the control, each plant alone and
// the control again, printing one row per run. Each plant must fail a named
// test on an assertion; the controls must pass. Most plants make the table fail
// open: a filter that keeps every question, a source still loading read as
// empty, changes from another pair counted, a selection a filter hid still
// acted on. Each run's raw output and vitest JSON report stay in <out>/logs/.
import { execFileSync } from "node:child_process"
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const frontend = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const out = process.argv[2]
if (!out) throw new Error("usage: plants-wi-ux2-05-06.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
// G-REC-11 reads the engine's MIN_CHANGED from beside the frontend.
const VERDICT = "packages/genie-one-eval/src/genie_one_eval/verify/verdict.py"
cpSync(join(frontend, "..", VERDICT), join(out, VERDICT))
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const LIB = "src/lib/genie-one-eval-questions.ts"
const V2 = "src/lib/genie-one-eval-v2.ts"
const NAV = "src/lib/navigation.ts"
const TABLE = "src/components/genie-one-eval/v2/questions/QuestionsTable.tsx"
const PANEL = "src/components/genie-one-eval/v2/questions/QuestionPanel.tsx"
const FRAME = "src/components/genie-one-eval/v2/questions/QuestionPanelFrame.tsx"
const COHORTS = "src/components/genie-one-eval/v2/results/cohorts.ts"
const SCREEN = "src/components/genie-one-eval/v2/run/RunScreen.tsx"
const APP = "src/App.tsx"
const TEST = [
  "src/App.ux2-shell.test.tsx",
  "src/lib/genie-one-eval-questions.test.ts",
  "src/lib/genie-one-eval-v2.test.ts",
  "src/lib/navigation.test.ts",
  "src/components/genie-one-eval/v2/questions/QuestionsTable.test.tsx",
  "src/components/genie-one-eval/v2/questions/QuestionPanel.test.tsx",
  "src/components/genie-one-eval/v2/questions/QuestionWorkspace.test.tsx",
  "src/components/genie-one-eval/v2/run/RunTabs.test.tsx",
]
const TYPING_GUARD = " || isTyping(event.target)"
const COMPARISON_GATE = "(judged === \"wrong\" || judged === \"right\") && combined?.outcome === detail.answer_outcome"
const CHIP_COUNT = "tokens.some(unreadableToken) ? UNAVAILABLE : matched == null ? null : counts[key]"

// [name, file, text to replace, replacement]
const PLANTS = [
  // The answer state and the counts, the headline's rule
  ["05.1 fail open: a question with no answer verdict reads right", LIB, "return stopped && question.repeats.length === 0 ? \"not_asked\" : \"not_evaluable\"", "return stopped && question.repeats.length === 0 ? \"not_asked\" : \"right\""],
  ["05.1 a finished run's unanswered question reads not asked", LIB, "return stopped && question.repeats.length === 0 ?", "return question.repeats.length === 0 ?"],
  ["05.1 Not evaluable leaves out the unasked", LIB, "not_evaluable: count((r) => r.state === \"not_evaluable\" || r.state === \"not_asked\"),", "not_evaluable: count((r) => r.state === \"not_evaluable\"),"],
  ["05.1 fail open: Regressed reads 0 while the changes load", LIB, "changes == null || changes === UNAVAILABLE ? changes : count(", "changes == null ? 0 : changes === UNAVAILABLE ? changes : count("],
  ["05.1 fail open: a run that can't be compared waits for changes it never asks for", TABLE, "const changesUnavailable = !comparable || changesGone ||", "const changesUnavailable = changesGone ||"],
  ["05.1 fail open: changes for another pair are counted", COHORTS, "changes?.run_id !== runId", "changes == null"],
  ["05.1 fail open: a baseline moved since still filters", COHORTS, "summary?.with_run_id !== withRunId", "summary == null"],
  ["05.1 fail open: a null ID list reads as no question changed", TABLE, "return comparison?.status !== \"comparable\" || !comparison.ids", "return comparison?.status !== \"comparable\""],
  ["05.1 a failed changes call holds the table loading", TABLE, "|| changesGone || changesLoad.status === \"error\" ||", "|| changesGone ||"],
  ["05.1 the summary's count opens Questions without its token", SCREEN, "changeQuestions(exact ? { filters: [exact.marker] } : {})", "changeQuestions({})"],
  // Tokens, AND, the URL
  ["05.2 fail open: tokens combine with OR", LIB, "predicates.every((matches) => matches(row))", "predicates.length === 0 || predicates.some((matches) => matches(row))"],
  ["05.2 fail open: a token naming no question keeps every question", LIB, "return ids == null ? null : (row) => ids.has(row.question.question_id)", "return ids == null ? null : (row) => ids.size === 0 || ids.has(row.question.question_id)"],
  ["05.2 fail open: recommendations still loading read as none", LIB, "if (recs == null) return null", "if (recs == null) return new Set()"],
  ["05.2 fail open: the scorecard still loading reads as no failures", LIB, "if (measures == null) return null", "if (measures == null) return new Set()"],
  ["05.2 fail open: changes still loading read as no change", LIB, "if (sources.changes == null) return null", "if (sources.changes == null) return () => false"],
  ["05.2 evidence that isn't a list names a question", LIB, "return Array.isArray(ids) ? ids.filter((x): x is string => typeof x === \"string\") : []", "return Array.isArray(ids) ? ids.filter((x): x is string => typeof x === \"string\") : [String(ids)]"],
  ["05.2 a source loading reads as empty in the table", TABLE, "load.status === \"loading\" ? null : UNAVAILABLE", "load.status === \"loading\" ? [] : UNAVAILABLE"],
  ["05.2 the recommendations load on every open", TABLE, "const [wantRecs, setWantRecs] = useState(false)", "const [wantRecs, setWantRecs] = useState(true)"],
  ["05.2 the scorecard loads on every open", TABLE, "const needMeasures = tokens.some((t) => t.startsWith(\"measure:\"))", "const needMeasures = true"],
  ["05.2 an open question in the URL needs no q", NAV, "if (question && params.get(\"qpage\") === \"1\") route.questionPage = true", "if (params.get(\"qpage\") === \"1\") route.questionPage = true"],
  ["05.5 closing the panel drops the filters", SCREEN, "changeQuestions({ filters: questions.filters, sort: questions.sort })\n    const closed = openId", "changeQuestions({})\n    const closed = openId"],
  // AC-WI-UX2-05.3 and .4
  ["05.3 Regressed doesn't come first", LIB, "if (row.change === \"regressed\") return 0", "if (row.change === \"regressed\") return 1"],
  ["05.4 a missing grant in Why is plain words, not its link", TABLE, "if (row.state === \"not_evaluable\" && check != null && missingGrantOf(check.reason, grants) != null) {", "if (false) {"],
  // AC-WI-UX2-05.5 and .6
  ["05.5 J typed in a field moves the table", TABLE, TYPING_GUARD, ""],
  ["05.5 the first row has the cursor before any key", TABLE, "setCursor(null)", "setCursor(order[0] ?? null)"],
  ["05.6 fail open: a row a filter hid is still copied", TABLE, "detail.questions.filter((q) => selectedShown.has(q.question_id))", "detail.questions.filter((q) => selected.has(q.question_id))"],
  // Windowing
  ["05.8 the table never windows", TABLE, "const windowed = order.length > WINDOW_AFTER\n  const offsets", "const windowed = order.length > 5000\n  const offsets"],
  ["05.8 the bottom spacer is dropped", TABLE, "{windowed && end < shown.length && <tr", "{false && end < shown.length && <tr"],
  // AC-WI-UX2-06.1 to 06.6
  ["06.1 not evaluable shows a comparison", PANEL, `${COMPARISON_GATE} && (\n            <Comparison state={judged}`,
    `(judged === "not_evaluable" || (${COMPARISON_GATE})) && (\n            <Comparison state={judged === "right" ? "right" : "wrong"}`],
  ["06.3 fail open: every wrong answer blames the key", PANEL, "const keyWrong = judged === \"wrong\" && keyLooksWrong(detail.repeats)", "const keyWrong = judged === \"wrong\""],
  ["06.3 fail open: any judge score says the key looks wrong", LIB, "s.outcome === \"fail\"))?.evidence?.pick", "s.outcome === \"fail\")) ? \"reference_wrong\" : undefined"],
  ["06.3 off-route whatever the sources check said", LIB, "if (question.checks.find((c) => c.check_id === \"citation_match\")?.outcome !== \"fail\") return null", "if (false) return null"],
  ["06.2 the miss stage isn't emphasised", PANEL, "const emphasised = s.stage === missStage", "const emphasised = false"],
  ["06.5 the deciding check isn't first", LIB, "return [...checks.filter((c) => c.check_id === ANSWER_CHECK), ...checks.filter((c) => c.check_id !== ANSWER_CHECK)]", "return [...checks]"],
  ["06.5 a confidence word stronger than its number", LIB, "if (probability >= 0.8) return \"High confidence\"", "if (probability >= 0.6) return \"High confidence\""],
  // JUDGE-1 retired the label. The live fault is now incorrectly restoring it on older AI checks.
  ["06.5 an AI check regains uncalibrated", "src/components/genie-one-eval/v2/questions/InventoryView.tsx",
    "{checkedBy(row, rowsDecided)}", "{checkedBy(row, rowsDecided)}{row.uncalibrated && <span>uncalibrated</span>}"],
  ["06.6 J typed in a field moves the panel", FRAME, TYPING_GUARD, ""],
  ["06.6 focus is lost once the question loads", FRAME, "[headingRef, questionId, state]", "[headingRef, questionId]"],
  // Batch Cthe set's current name
  ["P2 a broken set's name is used", V2, "s.ref === run.question_set_ref && s.error == null", "s.ref === run.question_set_ref"],
  // Batch D review: a source that can't be read is unknown, never empty and never everything
  ["D fail open: changes that can't be read count 0", TABLE, CHIP_COUNT,
    `(key === "regressed" || key === "improved") && sources.changes === UNAVAILABLE ? 0 : ${CHIP_COUNT}`],
  ["D fail open: changes that can't be read match every question", LIB, "if (sources.changes === UNAVAILABLE) return () => false", "if (sources.changes === UNAVAILABLE) return () => true"],
  ["D failed recommendations hold the table loading", LIB, "if (recs === UNAVAILABLE) return new Set()", "if (recs === UNAVAILABLE) return null"],
  ["D a failed scorecard holds the table loading", LIB, "if (measures == null) return null", "if (measures == null || measures === UNAVAILABLE) return null"],
  ["D a not-compared filter reads as a plain no-match", TABLE, "? NOT_COMPARED_FILTER_TEXT", "? NO_MATCHES_TEXT"],
  ["D a filter on a failed source reads as a plain no-match", TABLE, ": tokens.some(unreadableToken) ? UNREADABLE_FILTER_TEXT", ": false ? UNREADABLE_FILTER_TEXT"],
  ["D a hidden chip's filter has no pill to remove it", TABLE, "{tokens.map((t) => {", "{tokens.map((t) => {\n            const chip = chipOfToken(t)\n            if (chip && !chipShown(chip)) return null"],
  ["D failed fixes read as no fix covers them", TABLE, "recommendations: sourceOfLoad(recs,", "recommendations: recs.status === \"error\" ? [] : sourceOfLoad(recs,"],
  // The window now stores its own offset across remounts; removing the DOM key alone still resets it.
  ["D the scroller keeps its offset through a no-match", TABLE, "    setScrollTop(0)\n    if (scroller.current) scroller.current.scrollTop = 0\n", ""],
  ["D J on a row checkbox is read as typing", TABLE, "  if (target instanceof HTMLInputElement && [\"checkbox\", \"radio\"].includes(target.type)) return false\n", ""],
  ["D close focuses only the opener", SCREEN, "const target = row?.querySelector<HTMLElement>(\"[data-open]\")\n        ?? (back?.isConnected ? back : null)", "const target = (back?.isConnected ? back : null)"],
  ["D the grader's evidence is read at the top level only", LIB, "  if (items.length === 0) return evidence\n", "  return evidence\n"],
  ["D the comparison guesses the first result", PANEL, "if (itemId != null) return results.find((r) => r.item_id === itemId) ?? null", "if (itemId != null) return results[0] ?? null"],
  ["D a tab switch drops the Questions filters", APP, "...(route.filters?.length ? { filters: route.filters } : {}),", ""],
  ["D a score's unmatched items guessed as its first", LIB, "i.reason === score?.reason) ?? {}", "i.reason === score?.reason) ?? items[0]"],
  ["D a right answer decided by a repeat that wasn't graded", LIB, " ?? scores.find((s) => s.outcome === \"pass\") ?? scores[0] ?? null", " ?? scores[0] ?? null"],
  ["D the comparison read from the repeat the route shows", PANEL, "observation={detail.repeats.find((r) => r.repeat === deciding?.repeat) ?? null}", "observation={observation}"],
  // The panel now rejects a mismatched repeat before rendering. Give it the combined verdict instead of its own.
  ["D rows shown as matching from a score that didn't pass", PANEL, "const deciding = score?.outcome === combined?.outcome ? score : null", "const deciding = score && combined ? { ...score, outcome: combined.outcome } : null"],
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
