import { readFileSync, readdirSync } from "node:fs"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import { describe, expect, it } from "vitest"
import { runProgress } from "@/components/genie-one-eval/fixtures"
import {
  ANOTHER_RUN_TEXT,
  WAITING_TEXT,
  anotherRunGoing,
  askCounts,
  doneText,
  elapsedText,
  liveAskText,
  progressStages,
  runErrorWords,
  stopTextOf,
  timeLeftText,
} from "./genie-one-eval-progress"
import type { PhaseStatus, RecentAsk, RunProgress, RunSummary } from "@/types"

const here = dirname(fileURLToPath(import.meta.url))
const T0 = Date.parse("2026-11-06T14:02:00Z")
const at = (s: number) => new Date(T0 + s * 1000).toISOString()
const phase = (name: PhaseStatus["name"], status: PhaseStatus["status"], from: number | null = null, to: number | null = null): PhaseStatus =>
  ({ name, status, started_at: from == null ? null : at(from), finished_at: to == null ? null : at(to) })

const asking = (over: Partial<RunProgress> = {}): RunProgress => runProgress({
  phase: "ask",
  phases: [phase("prepare", "succeeded", 0, 40), phase("ask", "running", 40), phase("grade", "pending"), phase("publish", "pending")],
  questions_total: 60,
  asks_total: 120,
  asks_done: 38,
  asks_failed: 2,
  graded: 0,
  history: { status: "cleared", reason: null, deleted: 18 },
  ...over,
})

describe("wi_ux2_09 the five stages (AC-WI-UX2-09.1)", () => {
  it("wi_ux2_09 five stages in order, Clear history from the clearing record, each with its note", () => {
    expect(progressStages(asking())).toEqual([
      { key: "prepare", label: "Prepare", state: "done", note: "0:40" },
      { key: "clear_history", label: "Clear history", state: "done", note: "deleted 18 old chats" },
      { key: "ask", label: "Ask Genie One", state: "current", note: "asking" },
      { key: "grade", label: "Grade", state: "waiting", note: null },
      { key: "report", label: "Report", state: "waiting", note: null },
    ])
  })

  it("wi_ux2_09 Clear history: one chat, none, turned off, couldn't clear, not yet, and not recorded", () => {
    const clear = (p: Partial<RunProgress>) => progressStages(asking(p))[1]
    expect(clear({ history: { status: "cleared", reason: null, deleted: 1 } })).toMatchObject({ state: "done", note: "deleted 1 old chat" })
    expect(clear({ history: { status: "cleared", reason: null, deleted: 0 } })).toMatchObject({ state: "done", note: "nothing to delete" })
    expect(clear({ history: { status: "cleared", reason: null, deleted: null } })).toMatchObject({ state: "done", note: "cleared" })
    expect(clear({ history: { status: "skipped", reason: "opted_out", deleted: null } })).toMatchObject({ state: "skipped", note: "turned off for this run" })
    expect(clear({ history: { status: "not_cleared", reason: "forbidden", deleted: null } })).toMatchObject({ state: "failed", note: "couldn't clear" })
    const preparing = [phase("prepare", "running", 0), phase("ask", "pending"), phase("grade", "pending"), phase("publish", "pending")]
    expect(clear({ phases: preparing, history: null })).toMatchObject({ state: "waiting", note: null })
    // Prepare finished without a record: never shown as cleared.
    expect(clear({ history: null })).toMatchObject({ state: "unknown", note: "not recorded" })
    const failed = [phase("prepare", "failed", 0, 5), phase("ask", "pending"), phase("grade", "pending"), phase("publish", "pending")]
    expect(clear({ phases: failed, history: null })).toMatchObject({ state: "waiting", note: null })
  })

  it("wi_ux2_09 a phase's status maps to its stage: failed, cancelled, skipped, and a missing phase waits", () => {
    const p = asking({ phases: [phase("prepare", "succeeded", 0, 40), phase("ask", "failed", 40, 400), phase("grade", "cancelled"), phase("publish", "skipped")] })
    expect(progressStages(p).map((s) => s.state)).toEqual(["done", "done", "failed", "stopped", "skipped"])
    expect(progressStages(asking({ phases: [] })).map((s) => s.state)).toEqual(["waiting", "done", "waiting", "waiting", "waiting"])
    expect(progressStages(asking({ phases: [], history: null })).map((s) => s.state)).toEqual(["waiting", "waiting", "waiting", "waiting", "waiting"])
  })

  it("wi_ux2_09 one unit throughout: asks, answered being done less failed", () => {
    expect(askCounts(asking())).toEqual({ done: 38, total: 120, answered: 36, failed: 2 })
    expect(askCounts(asking({ asks_done: 1, asks_failed: 3 }))).toEqual({ done: 1, total: 120, answered: 0, failed: 3 })
  })

  it("wi_ux2_09 the time left reads about, from this run's pace, and is hidden until 10 asks finish", () => {
    // 38 asks in 360 s since asking began: 82 more at that pace is 777 s, about 13 min.
    expect(timeLeftText(asking(), T0 + 400_000)).toBe("about 13 min left")
    expect(timeLeftText(asking({ asks_done: 9 }), T0 + 400_000)).toBeNull()
    expect(timeLeftText(asking({ asks_done: 10 }), T0 + 400_000)).not.toBeNull()
    expect(timeLeftText(asking({ asks_done: 120 }), T0 + 400_000)).toBeNull()
    expect(timeLeftText(asking({ asks_total: null }), T0 + 400_000)).toBeNull()
    // Under a minute still says about, never 0.
    expect(timeLeftText(asking({ asks_done: 119 }), T0 + 400_000)).toBe("about 1 min left")
  })

  it("wi_ux2_09 grading's time left is from its questions, hidden until 10 are graded", () => {
    const grading = asking({
      phase: "grade",
      phases: [phase("prepare", "succeeded", 0, 40), phase("ask", "succeeded", 40, 640), phase("grade", "running", 640), phase("publish", "pending")],
      asks_done: 120, graded: 20,
    })
    // 20 graded in 120 s: 40 more is 240 s.
    expect(timeLeftText(grading, T0 + 760_000)).toBe("about 4 min left")
    expect(timeLeftText({ ...grading, graded: 9 }, T0 + 760_000)).toBeNull()
  })

  it("wi_ux2_09 elapsed", () => {
    expect(elapsedText(at(0), T0 + 360_000)).toBe("6 min elapsed")
    expect(elapsedText(at(0), T0 + 20_000)).toBe("under 1 min elapsed")
    expect(elapsedText("not a time", T0)).toBeNull()
  })
})

describe("wi_ux2_09 the live list (AC-WI-UX2-09.2)", () => {
  const ask = (over: Partial<RecentAsk>): RecentAsk =>
    ({ question_id: "q1", question: "What was net revenue?", repeat: 1, status: "completed", latency_ms: 14_200, asked_at: at(60), graded: false, ...over })

  it("wi_ux2_09 answered with its time, failed, didn't finish; a graded tick, never a verdict", () => {
    expect(liveAskText(ask({}), 1)).toEqual({ icon: "✓", text: "answered · 14 s" })
    expect(liveAskText(ask({ graded: true }), 1)).toEqual({ icon: "✓", text: "answered · 14 s · graded" })
    expect(liveAskText(ask({ status: "failed", latency_ms: null }), 1)).toEqual({ icon: "✕", text: "failed" })
    expect(liveAskText(ask({ status: "error" }), 1)).toEqual({ icon: "✕", text: "failed · 14 s" })
    expect(liveAskText(ask({ status: "incomplete" }), 1)).toEqual({ icon: "⚠", text: "didn't finish · 14 s" })
    expect(liveAskText(ask({ repeat: 2 }), 2)).toEqual({ icon: "✓", text: "answered · 14 s · repeat 2" })
    for (const status of ["completed", "incomplete", "failed", "error"] as const) {
      for (const graded of [false, true]) {
        expect(liveAskText(ask({ status, graded }), 1).text).not.toMatch(/right|wrong|pass|fail(?!ed)|correct|verdict/i)
      }
    }
  })
})

describe("wi_ux2_09 the run states (AC-WI-UX2-09.3, 09.4)", () => {
  const stop = (status: RunProgress["status"], error: string | null, over: Partial<RunProgress> = {}, me: string | null = "dana@example.com") =>
    stopTextOf({ ...asking(over), status, error }, me)

  it("wi_ux2_09 waiting to start", () => {
    expect(WAITING_TEXT).toBe("Waiting for the job to start (usually under a minute)")
  })

  it("wi_ux2_09 cancelled by you, by someone else, and after grading began", () => {
    expect(stop("cancelled", "cancel: Dana@Example.com")).toEqual({ title: "Cancelled by you at 38 of 120 asks. Nothing was graded.", detail: null, runAgain: false })
    expect(stop("cancelled", "cancel: lee@example.com")?.title).toBe("Cancelled by lee@example.com at 38 of 120 asks. Nothing was graded.")
    expect(stop("cancelled", "cancel: dana@example.com (after ask: TimeoutError)")?.title).toBe("Cancelled by you at 38 of 120 asks. Nothing was graded.")
    expect(stop("cancelled", "cancel: dana@example.com", {}, null)?.title).toBe("Cancelled by dana@example.com at 38 of 120 asks. Nothing was graded.")
    expect(stop("cancelled", null)?.title).toBe("Cancelled at 38 of 120 asks. Nothing was graded.")
    expect(stop("cancelled", "cancel: unrecognised")?.title).toBe("Cancelled at 38 of 120 asks. Nothing was graded.")
    expect(stop("cancelled", "cancel: dana@example.com", { asks_total: null })?.title).toBe("Cancelled by you after 38 asks. Nothing was graded.")
    // Grading had started: "Nothing was graded" would be false.
    expect(stop("cancelled", "cancel: dana@example.com", { graded: 4 })?.title).toBe("Cancelled by you at 38 of 120 asks. No results were published.")
  })

  it("wi_ux2_09 clearing history failed stops before asking, with the reason's text and Run again", () => {
    expect(stop("failed", "prepare: genie_one_history forbidden", { asks_done: 0 })).toEqual({
      title: "Stopped before asking: couldn't delete the asking group's earlier chats. Nothing was asked, so nothing is wrong yet.",
      detail: "The run stopped before asking anything: it couldn't clear the asking group's Genie One history. Nothing was asked.",
      runAgain: true,
    })
    expect(stop("failed", "prepare: genie_one_history preview_off", { asks_done: 0 })?.detail).toContain("the Genie One API preview is off")
  })

  // delete_failed is almost always Genie One's listing lagging the
  // deletes; it says what happened and what to do, and its Run again works (a 404 on a deleted chat is counted).
  it("h1 delete_failed says Genie One is still removing the earlier chats, and to run again in a few minutes", () => {
    expect(stop("failed", "prepare: genie_one_history delete_failed", { asks_done: 0 })).toEqual({
      title: "Stopped before asking: Genie One is still removing the asking group's earlier chats. Nothing was asked.",
      detail: "The run deletes the asking group's earlier Genie One chats before it asks, and asks only once Genie One no longer lists them. After 10 minutes Genie One still listed some (it can take several minutes to remove them), or a delete failed. Run again in a few minutes; if it stops the same way again, open the job run.",
      runAgain: true,
    })
  })

  it("wi_ux2_09 failed while asking: Stopped at n of total asks with the reason in words, Run again only", () => {
    expect(stop("failed", "ask: TimeoutError")).toEqual({ title: "Stopped at 38 of 120 asks: an unexpected error (TimeoutError).", detail: null, runAgain: true })
    expect(stop("failed", "ask: all 120 repeats errored", { asks_done: 120, asks_failed: 120 })?.title).toBe("Stopped at 120 of 120 asks: every ask failed.")
  })

  it("explains a single-attempt stop without offering replay or claiming nothing was asked", () => {
    for (const [reason, words] of [
      ["phase repair or out-of-order delivery refused", "order"],
      ["persona registry unreadable", "personas"],
      ["persona scope missing", "scope"],
      ["trace repair refused", "trace"],
      ["repeat or conversation refused", "repeat"],
    ]) {
      const error = `prepare: single_attempt: ${reason}`
      const result = stop("failed", error)
      expect(result?.title).toContain(words)
      expect(result?.title).not.toContain("Nothing was asked")
      expect(result?.runAgain).toBe(false)
      expect(runErrorWords(`${error}: upstream text`)).toBe("an unexpected error")
    }
  })

  it("wi_ux2_09 failed before asking, while grading, while writing the report, or with no phase", () => {
    expect(stop("failed", "prepare: retest version_changed", { asks_done: 0 })?.title)
      .toBe("Stopped before asking: the question set changed since the fix's run, so the retest can't compare. Nothing was asked.")
    expect(stop("failed", "start: ValueError", { asks_done: 0 })?.title).toBe("Stopped before asking: the job couldn't start (ValueError). Nothing was asked.")
    expect(stop("failed", "grade: KeyError", { asks_done: 120 })?.title).toBe("Stopped while grading: an unexpected error (KeyError).")
    expect(stop("failed", "publish: OSError", { asks_done: 120 })?.title).toBe("Stopped while writing the report: an unexpected error (OSError).")
    expect(stop("failed", "unrecognised", { asks_done: 3 })?.title).toBe("Stopped at 3 of 120 asks: an unexpected error.")
    expect(stop("failed", null, { asks_done: 0 })?.title).toBe("Stopped before asking: an unexpected error. Nothing was asked.")
  })

  it("wi_ux2_09 counts that couldn't be read: the stop without them, never a made-up 0", () => {
    const unknown = { asks_done: null, asks_total: null, graded: null }
    expect(stopTextOf({ status: "failed", error: "ask: TimeoutError", ...unknown }, null)?.title).toBe("Stopped while asking: an unexpected error (TimeoutError).")
    expect(stopTextOf({ status: "failed", error: "prepare: genie_one_mcp missing", ...unknown }, null)?.title)
      .toBe("Stopped before asking: the asking group can't use Genie One's MCP server. Nothing was asked.")
    expect(stopTextOf({ status: "failed", error: null, ...unknown }, null)?.title).toBe("Stopped: an unexpected error.")
    expect(stopTextOf({ status: "cancelled", error: "cancel: dana@example.com", ...unknown }, "dana@example.com")?.title).toBe("Cancelled by you.")
  })

  it("w64 a run whose job ended without the run writing why says it stopped, and why, in words", () => {
    const unknown = { asks_done: null, asks_total: null, graded: null }
    const title = (status: "failed" | "cancelled", error: string) => stopTextOf({ status, error, ...unknown }, null)?.title
    expect(title("failed", "grade: timed_out")).toBe("Stopped while grading: it ran past the job's time limit.")
    expect(title("failed", "grade: failed")).toBe("Stopped while grading: the job's task failed without recording why.")
    expect(title("failed", "publish: internal_error")).toBe("Stopped while writing the report: Databricks Jobs hit an internal error.")
    expect(title("failed", "prepare: unrecorded"))
      .toBe("Stopped before asking: the job ended without recording the run's result. Nothing was asked.")
    expect(title("failed", "ask: cancelled")).toBe("Stopped while asking: the job was cancelled in Databricks.")
    expect(title("cancelled", "grade: cancelled")).toBe("Cancelled in Databricks.")
    expect(title("failed", "grade: timed_out_soon")).toBe("Stopped while grading: an unexpected error.")
  })

  it("wi_m2_29 a run stopped because another run of its identity was going reads in words, before or while asking (AC-WI-M2-29.8)", () => {
    const unknown = { asks_done: null, asks_total: null, graded: null }
    const going = "another run on the same identity was still running, so their asks would have overlapped"
    expect(stopTextOf({ status: "failed", error: "prepare: run_in_progress", ...unknown }, null)?.title)
      .toBe(`Stopped before asking: ${going}. Nothing was asked.`)
    expect(stopTextOf({ status: "failed", error: "ask: run_in_progress", asks_done: 0, asks_total: 40, graded: null }, null)?.title)
      .toBe(`Stopped at 0 of 40 asks: ${going}.`)
    expect(stopTextOf({ status: "failed", error: "ask: runs_unread", ...unknown }, null)?.title)
      .toBe("Stopped while asking: the identity's other runs couldn't be read, so an overlapping run couldn't be ruled out.")
    expect(stopTextOf({ status: "failed", error: "prepare: run_in_progress extra", ...unknown }, null)?.title)
      .toBe("Stopped before asking: an unexpected error. Nothing was asked.")
  })

  it("wi_ux2_09 a run still going, or finished, has no stop text", () => {
    for (const status of ["queued", "running", "succeeded", "partial"] as const) expect(stop(status, null)).toBeNull()
  })

  it("wi_ux2_09 done: the headline and its change, or just finished", () => {
    const run = { status: "succeeded", headline: { right: 42, evaluable: 60, partial: false }, vs_baseline: null, retest_of: null } as unknown as RunSummary
    expect(doneText(run, null)).toBe("Run finished · Answer accuracy 70%")
    expect(doneText(run, 6)).toBe("Run finished · Answer accuracy 70% (▲ 6 pts)")
    expect(doneText(run, -6)).toBe("Run finished · Answer accuracy 70% (▼ 6 pts)")
    expect(doneText({ ...run, status: "partial", headline: { right: 42, evaluable: 60, partial: true } } as unknown as RunSummary, null)).toBe("Run finished, partly · Answer accuracy 70%")
    expect(doneText({ ...run, headline: null } as unknown as RunSummary, null)).toBe("Run finished")
    expect(doneText({ ...run, headline: { right: null, evaluable: 0, partial: false } } as unknown as RunSummary, null)).toBe("Run finished")
  })

  it("wi_ux2_09 another run going: the newest queued or running run, one asking identity per M2 install", () => {
    const r = (run_id: string, status: RunSummary["status"], started_at: string) => ({ run_id, status, started_at }) as RunSummary
    expect(anotherRunGoing([r("a", "succeeded", at(0)), r("b", "running", at(10)), r("c", "queued", at(20))])?.run_id).toBe("c")
    expect(anotherRunGoing([r("a", "succeeded", at(0)), r("b", "failed", at(10))])).toBeNull()
    expect(ANOTHER_RUN_TEXT).toBe("A run is already going for this identity.")
  })
})

describe("wi_ux2_09 a stop's reason in words, never the stored text (G-SHR-09)", () => {
  it("wi_ux2_09 each named form reads as words", () => {
    expect(runErrorWords("prepare: genie_one_mcp missing")).toBe("the asking group can't use Genie One's MCP server")
    expect(runErrorWords("prepare: mlflow_unavailable:dataset_import OSError")).toBe("MLflow wasn't available while importing the evaluation dataset")
    expect(runErrorWords("prepare: retest version_changed")).toBe("the question set changed since the fix's run, so the retest can't compare")
    expect(runErrorWords("ask: all 60 repeats errored")).toBe("every ask failed")
    // uc 1.32: an asset's context couldn't be read at run start, so its questions couldn't be checked for leaks
    expect(runErrorWords("prepare: benchmark_items context_unreadable")).toBe("an asset's description couldn't be read when the run started, so its questions couldn't be checked for leaks")
  })

  it("wi_ux2_09 anything outside the grammar reads as an unexpected error, never as stored", () => {
    for (const raw of [
      "prepare: question set not found",
      "ask: HTTPError: 403 for https://host/api?token=dapi123",
      "prepare: eval_identity token_rejected",
      "prepare: mlflow_unavailable:somewhere OSError",
      "prepare: retest NOT_A_REASON",
      "grade: unrecognised",
      "nonsense",
      "",
    ]) {
      expect(runErrorWords(raw)).toBe("an unexpected error")
    }
  })

  // The backend's runs.error grammar (`shown_error`), read from its source: every reason it can
  // give has words here, so a new engine reason without words fails this test, not a screen.
  const results = readFileSync(join(here, "../../../backend/services/genie_one_eval_results.py"), "utf8")
  const tuple = (name: string) => {
    const body = results.match(new RegExp(`^${name} = \\(([^)]*)\\)`, "m"))?.[1]
    return [...(body ?? "").matchAll(/"([^"]+)"/g)].map((m) => m[1])
  }

  it("wi_ux2_09 parity: every MLflow step the backend names has words", () => {
    const steps = tuple("MLFLOW_STEPS")
    expect(steps.length).toBeGreaterThanOrEqual(4)
    for (const s of steps) expect(runErrorWords(`prepare: mlflow_unavailable:${s} OSError`)).not.toBe("an unexpected error")
  })

  it("wi_ux2_09 parity: every history reason has its stop text", () => {
    const reasons = tuple("HISTORY_REASONS")
    expect(reasons.length).toBeGreaterThanOrEqual(5)
    for (const r of reasons) expect(stopTextOf({ ...asking({ asks_done: 0 }), status: "failed", error: `prepare: genie_one_history ${r}` }, null)?.detail).toBeTruthy()
  })

  it("wi_ux2_09 parity: every named stop the engine writes from a literal has words", () => {
    const root = join(here, "../../../packages/genie-one-eval/src/genie_one_eval")
    // Every engine file, as the backend's mirror scans them: a stop raised from a module this list didn't name
    // (run_keys.py's benchmark_items refusals) was shown as "an unexpected error".
    const files = readdirSync(root, { recursive: true }).map(String).filter((f) => f.endsWith(".py")).map((f) => readFileSync(join(root, f), "utf8"))
    const literals = [...new Set(files.flatMap((src) => [...src.matchAll(/\b(?:PreflightError|RetestRefused)\("([^"]*)"\)/g)].map((m) => m[1])))]
    expect(literals.length).toBeGreaterThanOrEqual(11)
    for (const s of literals) expect(runErrorWords(`prepare: ${s}`), s).not.toBe("an unexpected error")
  })
})
