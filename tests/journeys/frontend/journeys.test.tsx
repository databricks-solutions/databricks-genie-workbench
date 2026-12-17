// The MVP journeys' screen half: the question workspace renders the route replies the backend journeys
// recorded (tests/journeys/.out), so the server's shapes and the client's reading of them meet with no hand-made
// fixture between. Run `pytest tests/journeys` first; without its replies these specs fail, naming the step.
import { existsSync, readFileSync } from "fs"
import path from "path"
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import type { QuestionDetail, QuestionResult, RunVerdicts } from "@/types"

const api = vi.hoisted(() => ({ getGenieOneEvalRunQuestion: vi.fn(), listGenieOneEvalRunVerdicts: vi.fn(), listBenchmarks: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { QuestionWorkspace } from "@/components/genie-one-eval/v2/questions/QuestionWorkspace"
import { BenchmarksScreen } from "@/components/genie-one-eval/v2/benchmarks/BenchmarksScreen"
import type { Benchmark } from "@/types"

interface Recorded {
  run: { run: { run_id: string }; questions: QuestionResult[] }
  question: QuestionDetail
  verdicts: RunVerdicts
}

function recorded(name: string): Recorded {
  const file = path.join(__dirname, "..", ".out", `${name}.json`)
  if (!existsSync(file)) throw new Error(`${file}: run \`pytest tests/journeys\` first; it records the replies`)
  return JSON.parse(readFileSync(file, "utf8")) as Recorded
}

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.stubGlobal("localStorage", { getItem: () => null, setItem: () => {}, removeItem: () => {} })
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} }))
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(() => {
  act(() => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
})

async function workspace(r: Recorded) {
  api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: r.question })
  api.listGenieOneEvalRunVerdicts.mockResolvedValue(r.verdicts)
  await act(async () => root.render(
    <QuestionWorkspace runId={r.run.run.run_id} questionId={r.question.question_id} questions={r.run.questions}
      stopped={false} evalIdentity={null} onOpenQuestion={() => {}} onBack={() => {}} onOpenFix={() => {}}
      onForbidden={() => {}} />,
  ))
  for (let i = 0; i < 4; i++) await act(async () => {})
}

const $ = (sel: string) => host.querySelector<HTMLElement>(sel)

describe("lane B10 MVP journeys, the screens", () => {
  it("(a) Chat: the re-run's question opens with the judges' outcome, as the run graded it", async () => {
    const r = recorded("chat")
    await workspace(r)
    expect($("[data-testid='g1e-ws-title']")?.textContent).toBe(r.question.question)
    expect($("[data-testid='g1e-ws-answer']")?.dataset.decidedBy).toBe("judges")
    expect([...host.querySelectorAll("[data-testid='g1e-ws-list-row']")]).toHaveLength(r.run.questions.length)
  })

  it("(b) the screens: the person's Wrong on the run's answer is its outcome, the judges' beside it (HG1)", async () => {
    const r = recorded("ui")
    await workspace(r)
    const answer = $("[data-testid='g1e-ws-answer']")
    expect([answer?.dataset.answer, answer?.dataset.decidedBy]).toEqual(["wrong", "you"])
    expect(answer?.parentElement?.textContent).toContain("Your review")
    expect($("[data-testid='g1e-ws-answer-judges']")?.textContent).toBe("This run: Not evaluable")
  })
})

describe("lane B20 what landed today, the screens", () => {
  it("(a) Chat: the Benchmarks list names each new benchmark as saved, typed or by the dated default", async () => {
    const r = JSON.parse(readFileSync(path.join(__dirname, "..", ".out", "chat-names.json"), "utf8")) as
      { benchmarks: Benchmark[]; names: string[] }
    api.listBenchmarks.mockResolvedValue(r.benchmarks)
    await act(async () => root.render(<BenchmarksScreen onForbidden={() => {}} onOpenBenchmark={() => {}} />))
    for (let i = 0; i < 4; i++) await act(async () => {})
    const shown = [...host.querySelectorAll("[data-testid='g1e-benchmarks-open']")].map((b) => b.textContent)
    for (const name of r.names) expect(shown).toContain(name)
  })

  it("(b) a non-owner's question: hidden from them, and no asset it cites is named anywhere on screen", async () => {
    const r = recorded("ui-non-owner") as Recorded & { names: string[] }
    await workspace(r)
    expect($("[data-testid='g1e-ws-title']")?.textContent).toBe(r.question.question)
    expect(host.textContent).toContain("This question's answers and evidence are hidden from you.")
    expect($("[data-testid='g1e-ws-sections']")).toBeNull()
    for (const name of r.names) expect(host.innerHTML).not.toContain(name)
  })
})
