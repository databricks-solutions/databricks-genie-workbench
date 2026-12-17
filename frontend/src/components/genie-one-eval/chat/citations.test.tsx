// @vitest-environment jsdom
/** chat-3ae: Chat's cited sources follow the one link rule, through the shared CitationList.
 * A workspace object links only on the workspace's own host; a web source names its site's host, marked external. */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, expect, it, vi } from "vitest"
import { EXTERNAL_WORD } from "@/components/genie-one-eval/CitationLabel"
import type { DraftActions } from "./useDraft"
import { LiveAnswerCard } from "./LiveAnswerCard"
import { fakeLiveAsk } from "./live-ask-fake"
import type { LiveAskEvent } from "./live-ask"
import { loadMarkdown } from "@/components/agent-runtime/chat-ui/markdown-loader"

const OWN = "adb-1.example.com"
vi.mock("@/hooks/useWorkspaceHost", () => ({ useWorkspaceHost: () => OWN }))

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const cite = (kind: string, label: string, url: string) =>
  ({ event: "citation", data: { kind, ref: label, label, url, names_a_source: true } }) as LiveAskEvent
const script: LiveAskEvent[] = [
  { event: "started", data: { run_id: "run-i1", observation_ref: "obs-1", question_id: "q1", contamination: { possibly: false, marked_run_id: null } } },
  cite("table_or_metric_view", "sales.orders", `https://${OWN}/explore/data/main/sales/orders`),
  cite("table_or_metric_view", "other.orders", "https://adb-2.example.net/explore/data/main/other/orders"),
  cite("web", "Revenue glossary", "https://docs.example.org/glossary"),
  { event: "final_answer", data: { text: "Net revenue was $4.2M." } },
  { event: "done", data: { observation_ref: "obs-1", trace_id: "tr-1", status: "completed", trace_status: "ok" } },
] as LiveAskEvent[]

it("chat-3ai (lane B25, C1): the answer's own source footer links a Page by the answer's citation, under EL-1", async () => {
  const PAGE = "7a1b2c3d-0000-4000-8000-f63af1abb502"
  const text = ["Each leg counts as one flight [Flight-Count Disambiguation](#source-b7-0-3).", "",
    '<a id="source-b7-0-3"></a> **Source 3: Flight-Count Disambiguation**', `KNOWLEDGE_PAGE: ${PAGE}`].join("\n")
  const withPage: LiveAskEvent[] = [
    script[0],
    { event: "citation", data: { kind: "page", ref: PAGE, label: "Flight-Count Disambiguation", url: `https://${OWN}/one/discover/pages/${PAGE}`, names_a_source: true } },
    { event: "final_answer", data: { text } }, script[script.length - 1],
  ] as LiveAskEvent[]
  const draft = { draft: null, busy: false, problem: null, correct: vi.fn(), acceptAnswer: vi.fn(), markNeedsFacts: vi.fn() } as unknown as DraftActions
  await act(async () => root.render(<LiveAnswerCard question="Flights?" draftId={"d0".repeat(16)} questionId="q1" client={fakeLiveAsk(withPage)} draft={draft} />))
  await act(async () => host.querySelector<HTMLElement>('[data-testid="g1e-live-ask"]')!.click())
  await act(async () => { await loadMarkdown(); for (let i = 0; i < 10; i++) await new Promise((r) => setTimeout(r, 0)) })

  const page = host.querySelector<HTMLElement>('[data-testid="g1e-live-final"] [data-testid="g1e-answer-source"]')
  expect(page?.querySelector("a")?.getAttribute("href")).toBe(`https://${OWN}/one/discover/pages/${PAGE}`)
})

it("the live answer's sources: a workspace object links on the workspace's own host only; a web one shows its host, external", async () => {
  const draft = { draft: null, busy: false, problem: null, correct: vi.fn(), acceptAnswer: vi.fn(), markNeedsFacts: vi.fn() } as unknown as DraftActions
  await act(async () => root.render(<LiveAnswerCard question="Net revenue?" draftId={"d0".repeat(16)} questionId="q1" client={fakeLiveAsk(script)} draft={draft} />))
  await act(async () => host.querySelector<HTMLElement>('[data-testid="g1e-live-ask"]')!.click())
  await act(async () => { for (let i = 0; i < 10; i++) await new Promise((r) => setTimeout(r, 0)) })

  const sources = host.querySelector('[data-testid="g1e-live-sources"]')!
  const links = [...sources.querySelectorAll("a")].map((a) => a.textContent)
  expect(links).toContain("sales.orders")       // on the workspace's own host
  expect(links).not.toContain("other.orders")   // another host's workspace object is its name only
  expect(sources.textContent).toContain("other.orders")
  expect(sources.querySelector('[data-testid="g1e-citation-external"]')?.textContent).toContain(`docs.example.org, ${EXTERNAL_WORD}`)
})
