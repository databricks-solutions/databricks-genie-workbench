// Planted faults for the screens' frontend tests (wi_ux2_03 Home, wi_ux2_04
// Overview and Summary, wi_ux2_08 Runs, wi_ux2_02 on the rendered screens), per
// mutation-checks.
//
//   node frontend/test-support/plants-wi-ux2-03-08.mjs <empty scratch folder>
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
if (!out) throw new Error("usage: plants-wi-ux2-03-08.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
cpSync(join(frontend, "..", "contracts", "api"), join(out, "contracts", "api"), { recursive: true })
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const V2 = "src/components/genie-one-eval/v2"
const LIB = "src/lib/genie-one-eval-v2.ts"
const HOME = `${V2}/home/Home.tsx`
const SET = `${V2}/set/SetPage.tsx`
const RUNS = `${V2}/set/RunsTab.tsx`
const BASELINE = `${V2}/set/useBaselineChange.ts`
const BLOCKS = `${V2}/results/blocks.tsx`
const RESULTS = `${V2}/results/RunResults.tsx`
const SUMMARY_TEST = `${V2}/run/RunSummary.benchmark.test.tsx`
const CHANGES = `${V2}/results/useOpenChanges.ts`
const COHORTS = `${V2}/results/cohorts.ts`
const SUMMARY = `${V2}/run/RunSummary.tsx`
const SCREEN = `${V2}/run/RunScreen.tsx`
const SETS = `${V2}/home/useSets.ts`
const REPORT = "src/components/genie-one-eval/ReportTab.tsx"
const PAGE = "src/pages/GenieOneEval.tsx"
const HOME_TEST = `${V2}/home/Home.test.tsx`
const SET_TEST = `${V2}/set/SetPage.test.tsx`
const RUNS_TEST = `${V2}/set/RunsTab.test.tsx`
const BLOCKS_TEST = `${V2}/results/blocks.test.tsx`
const RENDERED_TEST = `${V2}/rendered-invariants.test.tsx`
const SCREEN_TEST = `${V2}/run/RunTabs.test.tsx`
const REPORT_TEST = "src/components/genie-one-eval/ReportTab.test.tsx"
const PAGE_TEST = "src/pages/GenieOneEval.test.tsx"
// The Chat | Screens toggle (charter C1): its default, its lazy Chat face and its remembered choice.
const FACE_PREF = "src/components/genie-one-eval/v2/shell/face-preference.ts"
const FACE_TEST = "src/pages/GenieOneEval.face.test.tsx"

// [name, file, text to replace, replacement, test file]
const PLANTS = [
  ["Home hides a set that fails validation", HOME, `const invalid = data.sets.filter((s) => s.error != null)`, `const invalid = data.sets.filter(() => false)`, HOME_TEST],
  ["nothing evaluable reads 0%", LIB, `headline.right == null || headline.evaluable === 0 ? null : pctOf(headline.right, headline.evaluable)`, `headline.right == null || headline.evaluable === 0 ? 0 : pctOf(headline.right, headline.evaluable)`, HOME_TEST],
  ["the arrow shows when not comparable", LIB, `if (!vs?.comparable || vs.versions_differ`, `if (vs == null || vs.versions_differ`, HOME_TEST],
  ["the arrow crosses versions", LIB, `if (!vs?.comparable || vs.versions_differ || `, `if (!vs?.comparable || `, HOME_TEST],
  ["the arrow shows with nothing evaluable in both", LIB, `|| vs.versions_differ || nothingInBoth(vs) || isRetest(run)) return null`, `|| vs.versions_differ || isRetest(run)) return null`, HOME_TEST],
  ["the arrow shows on a partial figure", LIB, ` || run.headline.partial || baseline.headline.partial) return null`, `) return null`, HOME_TEST],
  ["a retest draws an arrow", LIB, ` || nothingInBoth(vs) || isRetest(run)) return null`, ` || nothingInBoth(vs)) return null`, SCREEN_TEST],
  ["the arrow is the stored delta", LIB, `return a == null || b == null ? null : a - b`, `return a == null || b == null ? null : Math.round(run.vs_baseline.delta_pts ?? 0)`, HOME_TEST],
  ["a retest is the shown run", LIB, `(r.status === "succeeded" || r.status === "partial") && !isRetest(r)) ?? null`, `(r.status === "succeeded" || r.status === "partial")) ?? null`, HOME_TEST],
  ["a retest's state is the set's", LIB, `return runs.find((r) => !isRetest(r)) ?? null`, `return runs[0] ?? null`, HOME_TEST],
  ["nothing evaluable in both reads unchanged", LIB, `if (vs == null || !vs.comparable || nothingInBoth(vs)) return vs?.reason === "is_baseline"`, `if (vs == null || !vs.comparable) return vs?.reason === "is_baseline"`, HOME_TEST],
  ["nothing evaluable in both counts 0 and 0", LIB, `if (vs == null || !vs.comparable || nothingInBoth(vs)) return null`, `if (vs == null || !vs.comparable) return null`, BLOCKS_TEST],
  ["a run with no headline reads No results yet", HOME, `: shown == null ? (`, `: shown == null || h == null ? (`, HOME_TEST],
  ["the trend mixes identities", LIB, `plottable(r) && identityKeyOf(r) === key`, `plottable(r)`, RUNS_TEST],
  ["the evaluation identity ignores its principal", LIB, "? `${run.eval_identity}|${principal.trim().toLowerCase()}`", `? run.eval_identity`, RUNS_TEST],
  ["the principal's case and spacing count", LIB, "`${run.eval_identity}|${principal.trim().toLowerCase()}`", "`${run.eval_identity}|${principal}`", RUNS_TEST],
  ["an unknown identity is plotted", LIB, `  if (key == null) return []\n`, ``, RUNS_TEST],
  // The accuracy action owns the wrong cohort. Suggestions no longer partition wrong answers.
  ["the run adds a 0 wrong aside", RESULTS, `: wrong != null && wrong > 0 && <span`, `: wrong != null && <span`, SUMMARY_TEST],
  ["the wrong count opens fewer questions than it counts", RESULTS, `exactIds(candidates, wrong)`, `candidates?.length`, SUMMARY_TEST],
  ["unlinked wrong answers are claimed to have no cause", BLOCKS, `Suggestions can apply to correct answers too.`, `Suggestions can apply to correct answers too. All other misses have no cause listed.`, RENDERED_TEST],
  ["a pending scorecard shows its measures", BLOCKS, `{load.status === "ready" && !load.data.ready ? (`, `{false ? (`, BLOCKS_TEST],
  ["what M2 never measures goes unlisted", BLOCKS, `, ...NOT_MEASURED_IN_M2]`, `]`, BLOCKS_TEST],
  ["another run's changes filter this run", COHORTS, ` || changes?.run_id !== runId`, ``, SET_TEST],
  ["a moved baseline's changes filter this run", COHORTS, ` || summary?.with_run_id !== withRunId`, ``, SET_TEST],
  ["the unchanged count opens nothing", CHANGES, `comparison.ids?.[kind]`, `(kind === "unchanged" ? [] : comparison.ids?.[kind])`, SET_TEST],
  ["Home never reloads when a run ends", HOME, `useRunProgress(run.run_id, true, onEnded)`, `useRunProgress(run.run_id, true)`, HOME_TEST],
  ["Home blanks to skeletons on a refresh", SETS, `(setsLoad.attempt !== attempt.n && !attempt.quiet)`, `(setsLoad.attempt !== attempt.n)`, HOME_TEST],
  ["Home shows the raw error", HOME, `text: historyErrorText(d.error) })`, `text: historyErrorText(d.error) ?? d.error })`, HOME_TEST],
  ["Home's partial figure is untagged", HOME, `{h.partial && <PartialTag testId="g1e-home-card-partial" />}`, ``, HOME_TEST],
  ["the set page never reloads when a run ends", SET, `useRunProgress(run.run_id, true, onEnded)`, `useRunProgress(run.run_id, true)`, SET_TEST],
  ["the set's tabs ignore the arrow keys", SET, `onChange(SET_PAGE_TABS[to])`, `void to`, SET_TEST],
  ["a retest can be made the baseline from its page", SCREEN, `{!isBaseline && !isRetest(run) && (`, `{!isBaseline && (`, SCREEN_TEST],
  ["the report pairs a retest", REPORT, `const canCompare = !isRetest(run) && identity != null`, `const canCompare = identity != null`, REPORT_TEST],
  ["the report pairs with an earlier retest", REPORT, `    !isRetest(r) &&\n`, ``, REPORT_TEST],
  ["the report pairs across identities", REPORT, `    identityKeyOf(r) === run.identity &&\n`, ``, REPORT_TEST],
  ["Back on the set reopens the launch", PAGE, `launch={key.setRef != null && pendingLaunch === key.setRef}`, `launch={key.setRef != null}`, PAGE_TEST],
  ["the toggle defaults to Chat", FACE_PREF, `export const DEFAULT_FACE: Face = "screens"`, `export const DEFAULT_FACE: Face = "chat"`, FACE_TEST],
  ["ChatFace imported eagerly", PAGE, `const ChatFace: ComponentType<ChatFaceMount> = lazy(() => import("@/components/genie-one-eval/chat/index") as Promise<{ default: ComponentType<ChatFaceMount> }>)`, `import ChatFace from "@/components/genie-one-eval/chat/index"`, FACE_TEST],
  ["the Chat choice isn't remembered", FACE_PREF, `    storage.setItem(faceKey(email), face)`, `    void faceKey`, FACE_TEST],
  ["the fixes route selects no tab", SET, `SET_PAGE_TABS.includes(tab) ? tab : "overview"`, `tab === "runs" ? "runs" : "overview"`, SET_TEST],
  ["another pair's comparison opens questions", COHORTS, ` || changes?.run_id !== runId || summary?.with_run_id !== withRunId`, ``, RUNS_TEST],
  ["compare keeps the pick order", RUNS, `Date.parse(a.started_at) >= Date.parse(b.started_at) ? [a, b] : [b, a]`, `[a, b]`, RUNS_TEST],
  ["a retest can be picked to compare", RUNS, `{finished && !isRetest(run) && (\n                    <input`, `{finished && (\n                    <input`, RUNS_TEST],
  ["not comparable shows an arrow", RUNS, `if (!vs.comparable) {`, `if (false) {`, RUNS_TEST],
  ["another version's row shows no shared count", RUNS, "if (vs.versions_differ) return `Another version", "if (false) return `Another version", RUNS_TEST],
  ["nothing evaluable in both compares as counts", RUNS, `{nothingChecked ? NOTHING_IN_BOTH_TEXT :`, `{false ? NOTHING_IN_BOTH_TEXT :`, RUNS_TEST],
  ["causes side by side for runs that can't be compared", RUNS, `{ids && !nothingChecked &&`, `{(ids || comparison?.status === "not_comparable") && !nothingChecked &&`, RUNS_TEST],
  ["causes side by side with nothing evaluable in both", RUNS, `{ids && !nothingChecked &&`, `{ids &&`, RUNS_TEST],
  ["compare counts 0 regressed with nothing evaluable in both", RUNS, `? (["new", "retired"] as const)`, `? (["regressed", "improved", "new", "retired"] as const)`, RUNS_TEST],
  ["a refused baseline change is silent", BASELINE, `setBaseline({ runId: null, error: errorMessage(err, "Couldn't set the baseline.") })`, `setBaseline({ runId: null, error: null })`, RUNS_TEST],
  ["the Summary's first baseline has no mark", SUMMARY, `<TermText>{\`(baseline, \${how})\`}</TermText>`, `{\`(baseline, \${how})\`}`, RENDERED_TEST],
  ["the Overview's first baseline has no mark", SET, `<TermText>vs baseline:</TermText>`, `vs baseline:`, RENDERED_TEST],
  ["the M3 cause is placed", LIB, `export function causeRows(recommendations: readonly Recommendation[]): CauseRow[] {`, `export function causeRows(recommendations: readonly Recommendation[]): CauseRow[] {\n  if (recommendations.length > 0) recommendations = [...recommendations, { ...recommendations[0], category: "fiscal_calendar", evidence: { ...recommendations[0].evidence, question_ids: ["q-009", "q-019"] } }]`, RENDERED_TEST],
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

const tests = [HOME_TEST, SET_TEST, RUNS_TEST, BLOCKS_TEST, RENDERED_TEST, SCREEN_TEST, SUMMARY_TEST, REPORT_TEST, PAGE_TEST, FACE_TEST]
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
