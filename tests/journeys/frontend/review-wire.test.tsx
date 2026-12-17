// Run tests/journeys/test_review_wire.py first. Only fetch and the client turn UUID are
// replaced: the panel makes its own request and consumes FastAPI's actual SSE and GET bodies.
import { existsSync, readFileSync } from "node:fs"
import { join } from "node:path"
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { RunAssistant } from "@/components/genie-one-eval/v2/benchmark-home/RunAssistant"
import type { ReviewChatSession, ReviewChatTurnRequest } from "@/types"

type Wire = { path: string; status: number; headers: Record<string, string>; body: string }

function recording() {
  const path = join(__dirname, "..", ".out", "review-wire.json")
  if (!existsSync(path)) throw new Error("Run ./scripts/test.sh tests/journeys/test_review_wire.py first")
  return JSON.parse(readFileSync(path, "utf8")) as {
    request: ReviewChatTurnRequest; stream: Wire; restored: Wire; withheld: Wire
    interrupted: { request: ReviewChatTurnRequest; stream: Wire; restored: Wire }
  }
}

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true)
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(() => {
  act(() => root.unmount())
  host.remove()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
})

const get = (name: string) => host.querySelector<HTMLElement>(`[data-testid="g1e-assistant-${name}"]`)
const click = (name: string) => act(async () => get(name)!.click())

it("takes the published flight thread from the answer to the other question's ground truth", async () => {
  const { turns } = JSON.parse(readFileSync(join(__dirname, "..", ".out", "review-flight-wire.json"), "utf8")) as {
    turns: { request: ReviewChatTurnRequest; stream: string; restore: string; path: string }[]
  }
  const fetch = vi.fn()
  vi.stubGlobal("fetch", fetch)
  const navigate = vi.fn()
  const uuid = vi.spyOn(crypto, "randomUUID")
  const first = turns[0].request
  await act(async () => {
    root.render(<RunAssistant open onClose={vi.fn()} onOpenDestination={navigate} context={{
      runId: first.run_id, publicationId: first.publication_id,
      benchmarkId: first.benchmark_id, benchmarkVersion: first.benchmark_version,
    }} />)
  })
  expect(fetch).not.toHaveBeenCalled()
  const input = host.querySelector("textarea")!
  for (const [index, { request, stream, restore, path }] of turns.entries()) {
    uuid.mockReturnValueOnce(request.turn_id as ReturnType<Crypto["randomUUID"]>)
    fetch.mockResolvedValueOnce(new Response(stream, { headers: { "content-type": "text/event-stream" } }))
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(input, request.message)
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await click("send")
    expect(JSON.parse(fetch.mock.calls.at(-1)![1].body)).toEqual(request)
    const messages = host.querySelectorAll('[data-testid="g1e-assistant-msg-assistant"]')
    const latest = messages[index]
    expect(messages).toHaveLength(index + 1)
    expect(latest.getAttribute("data-verified")).toBe("true")
    expect(latest.textContent).toContain(["0 of 1", "citation check failed", "supporting-claims"][index])
    expect(latest.textContent).not.toMatch(/q_flight_y[12]/)
    if (index) {
      expect(latest.textContent).toContain(`Question ${index}`)
      const dest = index === 1 ? "answer" : "ground_truth"
      fetch.mockResolvedValueOnce(new Response(restore, { headers: { "content-type": "application/json" } }))
      await click(`dest-${dest}`)
      expect(fetch.mock.calls.at(-1)).toEqual([path, expect.objectContaining({ method: "GET", cache: "no-store" })])
      expect(navigate.mock.calls.at(-1)![0]).toMatchObject({ kind: dest, question_id: `q_flight_y${index}` })
    }
  }
  expect(fetch).toHaveBeenCalledTimes(5)
  expect(navigate).toHaveBeenCalledTimes(2)
})

it.each(["complete", "lost done", "upstream interrupted"])("Review: %s, one Send and uncached evidence checks", async delivery => {
  const wire = recording()
  const uncertain = delivery === "upstream interrupted"
  const { request, stream, restored } = uncertain ? wire.interrupted : wire
  const { withheld } = wire
  const [, reply] = (JSON.parse(restored.body) as ReviewChatSession).messages
  const navigate = vi.fn()
  const lost = delivery === "lost done"
  vi.spyOn(crypto, "randomUUID").mockReturnValueOnce(request.turn_id as ReturnType<Crypto["randomUUID"]>)
  let writer!: ReadableStreamDefaultController<Uint8Array>
  const body = new ReadableStream<Uint8Array>({ start(controller) { writer = controller } })
  const fetch = vi.fn()
    .mockResolvedValueOnce(new Response(body, stream))
    .mockResolvedValueOnce(new Response(restored.body, restored))
    .mockResolvedValueOnce(new Response(withheld.body, withheld))
  vi.stubGlobal("fetch", fetch)
  await act(async () => {
    root.render(<RunAssistant open onClose={vi.fn()} onOpenDestination={navigate} context={{
      runId: request.run_id, publicationId: request.publication_id,
      focusQuestionId: request.focus_question_id, focusRepeat: request.focus_repeat_num,
    }} />)
  })
  const input = host.querySelector("textarea")!
  await act(async () => {
    Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(input, request.message)
    input.dispatchEvent(new Event("input", { bubbles: true }))
  })
  expect(fetch).not.toHaveBeenCalled()
  await click("send")
  const format = expect.objectContaining({ "Genie-One-Eval-Reply-Format": "blocks-v1" })
  expect(fetch).toHaveBeenCalledExactlyOnceWith(stream.path, expect.objectContaining({
    method: "POST", cache: "no-store", headers: format,
  }))
  expect(JSON.parse(fetch.mock.calls[0][1].body)).toEqual(request)

  // The interrupted recording ends after dispatch, before verification or a provisional message.
  const terminal = stream.body.indexOf("event: done")
  expect(terminal).toBeGreaterThan(0)
  const encoder = new TextEncoder()
  const bytes = encoder.encode(stream.body.slice(0, terminal))
  await act(async () => {
    for (let i = 0; i < bytes.length; i += 13) writer.enqueue(bytes.slice(i, i + 13))
  })
  expect(get("msg-assistant")).toBeNull()
  expect(get("activity")?.textContent).toBe(uncertain ? "Reviewing evidence..." : "Verifying explanation...")
  await act(async () => {
    if (!lost) writer.enqueue(encoder.encode(stream.body.slice(terminal)))
    writer.close()
  })
  expect(fetch).toHaveBeenCalledTimes(1)
  if (uncertain) {
    expect(get("msg-assistant")).toBeNull()
    expect(input.value).toBe(request.message)
    expect(get("send")).toBeNull()
    expect(get("restore")?.textContent).toBe("Check status")
    await click("restore")
    expect(fetch.mock.calls.slice(1)).toEqual([[restored.path, expect.objectContaining({ method: "GET", cache: "no-store", headers: format })]])
    expect(get("stop")).not.toBeNull()
    expect(get("send")).toBeNull()
    expect(get("verified-badge")).toBeNull()
    return
  }
  if (lost) {
    expect(get("msg-assistant")).toBeNull()
    expect(get("restore")?.textContent).toBe("Check status")
    expect(input.value).toBe(request.message)
    await click("restore")
  }
  expect(get("msg-assistant")?.querySelector("p")?.textContent).toBe(reply.content)
  expect(get("verified-badge")).not.toBeNull()
  expect(get("evidence-cites")?.textContent).toContain(reply.evidence_citations[0].label)
  expect(reply.ui_elements).toEqual([expect.objectContaining({ kind: "answer", question_id: "q1", repeat_num: 1 })])
  await click("dest-answer")
  if (lost) {
    // The evidence disappeared between explicit recovery and opening the link.
    expect(navigate).not.toHaveBeenCalled()
    expect(get("msg-assistant")).toBeNull()
    expect(get("error")).not.toBeNull()
  } else {
    expect(navigate).toHaveBeenCalledExactlyOnceWith(reply.ui_elements[0], {
      publicationId: request.publication_id, asker: request.asker, retestRunId: null,
    })
  }
  const checks = lost ? [restored, withheld] : [restored]
  expect(fetch.mock.calls.slice(1)).toEqual(checks.map(({ path }) => [
    path, expect.objectContaining({ method: "GET", cache: "no-store", redirect: "error", headers: format }),
  ]))
})
