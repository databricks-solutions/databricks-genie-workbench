// @vitest-environment jsdom
import { act, useState } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { Draft, DraftCsvResult } from "@/types"
import { CsvButton, CsvReportLine, type CsvReport } from "./CsvUpload"

const opened: Draft = {
  draft_id: "draft", name: "Sales checks", revision: 1, owner: "a", questions: [], created_at: "", updated_at: "",
}
const result: DraftCsvResult = {
  ...opened, revision: 2,
  questions: ["Already here?", "Revenue?", "Revenue?"].map((question, i) => ({
    id: `q${i}`, question, expected_answer: null, expected_facts: [], expected_sources: [],
  })),
  rows: [
    { row: 1, status: "added", question_id: "q2", reason: null },
    { row: 2, status: "refused", question_id: null, reason: "question is empty" },
    { row: 3, status: "added", question_id: "q1", reason: null },
    { row: 4, status: "refused", question_id: null, reason: "duplicate question" },
  ],
}
const client = {
  read: vi.fn(), edit: vi.fn(), save: vi.fn(), startRun: vi.fn(),
  create: vi.fn(async () => opened), importCsv: vi.fn(async () => result),
}
const onOpened = vi.fn()
const onImported = vi.fn()
const onReview = vi.fn()

function Chat({ draft = null, first = true }: { draft?: Draft | null; first?: boolean }) {
  const [report, setReport] = useState<CsvReport | null>(null)
  return <>
    <CsvButton client={client} draft={draft} first={first} name={opened.name}
      onOpened={onOpened} onImported={onImported} onReport={setReport} />
    {report && <CsvReportLine report={report} onReview={onReview} />}
  </>
}

let host: HTMLDivElement
let root: Root
const get = (id: string) => host.querySelector<HTMLElement>(`[data-testid="g1e-chat-${id}"]`)!
async function choose(file?: File) {
  const input = get("csv-input")
  Object.defineProperty(input, "files", { configurable: true, value: file ? [file] : [] })
  await act(async () => { input.dispatchEvent(new Event("change", { bubbles: true })) })
}

beforeEach(() => {
  vi.clearAllMocks()
  host = document.createElement("div")
  root = createRoot(host)
})
afterEach(async () => { await act(async () => root.unmount()) })

describe("8G CSV questions in Chat", () => {
  it("shows one visible status, suppresses repeated selection and ignores a reply for another draft", async () => {
    let finish!: () => void
    client.importCsv.mockImplementationOnce(() => new Promise((resolve) => { finish = () => resolve(result) }))
    await act(async () => root.render(<Chat first={false} draft={opened} />))
    const input = get("csv-input")
    const file = new File(["question\nSales?"], "sales.csv")
    Object.defineProperty(input, "files", { configurable: true, value: [file] })
    await act(async () => {
      input.dispatchEvent(new Event("change", { bubbles: true }))
      input.dispatchEvent(new Event("change", { bubbles: true }))
    })
    expect(client.importCsv).toHaveBeenCalledOnce()
    const status = host.querySelector('[role="status"]')!
    expect(status.textContent).toContain("Adding questions…")
    expect(status.closest(".sr-only,[hidden],[aria-busy=true]")).toBeNull()
    await act(async () => root.render(<Chat first={false} draft={{ ...opened, draft_id: "other" }} />))
    expect(host.textContent).not.toContain("Adding questions…")
    await act(async () => finish())
    expect(onImported).not.toHaveBeenCalled()
    expect(get("csv-report")).toBeNull()
  })

  it("explains the draft write and format before selection; cancelling makes no request", async () => {
    await act(async () => root.render(<Chat />))
    const button = get("way-csv")
    expect(button?.textContent).toBe("Upload CSV")
    expect(host.textContent).toMatch(/selecting a file imports questions into a draft/i)
    expect(host.textContent).toMatch(/question.*optional.*expected_answer.*expected_sources.*expected_tools/i)
    const picker = vi.spyOn(get("csv-input"), "click")
    await act(async () => button.click())
    expect(picker).toHaveBeenCalledOnce()
    await choose()
    expect(client.create).not.toHaveBeenCalled()
    expect(client.importCsv).not.toHaveBeenCalled()
    expect(get("csv-report")).toBeNull()
  })

  it("reuses the active draft and shows only the returned additions, including duplicates, before review", async () => {
    await act(async () => root.render(<Chat first={false} draft={opened} />))
    expect(get("way-csv")).toBeNull()
    expect(get("csv").getAttribute("aria-label")).toMatch(/upload.*csv/i)
    const file = new File(["question\nRevenue?"], "sales.csv")
    await choose(file)
    expect(client.create).not.toHaveBeenCalled()
    expect(client.importCsv).toHaveBeenCalledWith("draft", 1, file)
    expect(onImported).toHaveBeenCalledWith(result)
    const report = get("csv-report")
    expect(report.textContent).toContain("Sales checks")
    expect(report.textContent).toContain("Added 2 questions")
    expect(report.textContent).not.toContain("Already here?")
    expect(report.textContent).toContain("Row 1: Revenue?")
    expect(report.textContent).toContain("Row 3: Revenue?")
    expect(report.textContent).toContain("Row 2: question is empty")
    expect(report.textContent).toContain("Row 4: duplicate question")
    expect(report.textContent).toMatch(/save a version/i)
    const review = report.querySelector("button")!
    expect(review.textContent).toMatch(/review/i)
    await act(async () => review.click())
    expect(onReview).toHaveBeenCalledOnce()
    expect(client.importCsv).toHaveBeenCalledOnce()
    expect(client.save).not.toHaveBeenCalled()
  })

  it.each([
    ["bad header", "The file has no question column."],
    ["", "The file is empty."],
    ["oversized", "The file is too large."],
  ])("shows the route's refusal for %j and tells Chat about the opened draft once", async (body, message) => {
    client.importCsv.mockRejectedValueOnce(Object.assign(new Error(message), { status: 422 }))
    await act(async () => root.render(<Chat />))
    await choose(new File([body], "questions.csv"))
    expect(get("csv-report").textContent).toBe(message)
    expect(onOpened).toHaveBeenCalledWith(opened)
    expect(onOpened.mock.invocationCallOrder[0]).toBeLessThan(client.importCsv.mock.invocationCallOrder[0])
    expect(onImported).toHaveBeenCalledExactlyOnceWith(opened)
    expect(client.save).not.toHaveBeenCalled()
  })

  it.each([409, 502])("preserves a newly opened draft after a %i and never retries the upload", async (status) => {
    client.importCsv.mockRejectedValueOnce(Object.assign(new Error("upstream"), { status }))
    await act(async () => root.render(<Chat />))
    await choose(new File(["question\nSales?"], "questions.csv"))
    expect(get("csv-report").textContent).toMatch(status === 409 ? /draft changed/i : /couldn.t confirm/i)
    expect(get("csv-report").textContent).not.toMatch(/nothing was added|try again/i)
    expect(onImported).toHaveBeenCalledExactlyOnceWith(opened)
    expect(client.importCsv).toHaveBeenCalledOnce()
    expect(client.save).not.toHaveBeenCalled()
  })
})
