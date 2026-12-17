// @vitest-environment jsdom
/** The one chat interface both faces use (Create Agent and the Genie One Eval chat). */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { findings, screenText } from "@/components/genie-one-eval/v2/quality-rules"
import type { ChatItem } from "../rounds"
import { AssistantMessage, ChatComposer, ChatEmpty, ChatTranscript, ErrorMessage, SuggestionChips, UserMessage } from "./index"
import { groupTranscript } from "./transcript"
import { countText } from "./chat-ui-copy"
import { triedLabel } from "./tried-label"
import { loadMarkdown } from "./markdown-loader"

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
  vi.unstubAllGlobals()
})

const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
/** chat-3y: the Markdown renderer loads lazily; a test of how it renders waits for it. */
const rendererLoaded = () => act(async () => { await loadMarkdown(); await new Promise((r) => setTimeout(r, 0)) })
const all = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid="${id}"]`)]
const item = (id: string, role: ChatItem["role"], text = "", over: Partial<ChatItem> = {}): ChatItem => ({ id, role, text, open: false, ...over })
/** Each tool step's name, as its row shows it. */
const stepLabels = () => all("chat-tool-step").map((s) => s.querySelector("button span.font-medium")?.textContent)

describe("the transcript's grouping", () => {
  it("collapses each run of tool steps into one round between the messages", () => {
    const entries = groupTranscript([
      item("1", "user", "Check the runs"), item("2", "tool", "", { tool: "list_runs" }), item("3", "tool", "", { tool: "run_fixes" }),
      item("4", "assistant", "Two runs."), item("5", "tool", "", { tool: "run_results", open: true }),
    ])

    expect(entries.map((e) => e.kind)).toEqual(["user", "tools", "assistant", "tools"])
    expect(entries[1]).toMatchObject({ kind: "tools", running: false, steps: [{ id: "2" }, { id: "3" }] })
    expect(entries[3]).toMatchObject({ kind: "tools", running: true })
  })

  it("a round is running while any of its steps is, not only its first", () => {
    const [round] = groupTranscript([item("1", "tool", "", { tool: "list_runs" }), item("2", "tool", "", { tool: "run_fixes", open: true })])

    expect(round).toMatchObject({ kind: "tools", running: true })
  })
})

describe("the messages", () => {
  it("the user's and the assistant's are distinct and named for screen readers", async () => {
    await act(async () => root.render(<><UserMessage text="How many stores opened?" /><AssistantMessage text="Twelve." /></>))

    expect(q("chat-user-message")?.getAttribute("aria-label")).toBe("You")
    expect(q("chat-assistant-message")?.getAttribute("aria-label")).toBe("Assistant")
    expect(q("chat-user-message")?.className).not.toBe(q("chat-assistant-message")?.className)
  })

  it("the assistant's message renders Markdown: code, a code block and a table", async () => {
    const md = "Run `SELECT 1`:\n\n```sql\nSELECT count(*) FROM orders\n```\n\n| Store | Opened |\n|---|---|\n| North | 12 |"
    await act(async () => root.render(<AssistantMessage text={md} />))
    await rendererLoaded()

    expect(host.querySelector("p code")?.textContent).toBe("SELECT 1")
    expect(host.querySelector("pre code")?.textContent).toContain("SELECT count(*) FROM orders")
    expect(host.querySelector("table td")?.textContent).toBe("North")
  })

  it("a message still streaming says so and offers no copy yet", async () => {
    await act(async () => root.render(<AssistantMessage text="Twel" streaming />))

    expect(q("chat-assistant-message")?.getAttribute("aria-busy")).toBe("true")
    expect(q("chat-copy")).toBeNull()
  })

  it("Copy puts the message's own text on the clipboard and says it did", async () => {
    const writeText = vi.fn(async () => {})
    vi.stubGlobal("navigator", { ...navigator, clipboard: { writeText } })
    await act(async () => root.render(<AssistantMessage text="**Twelve** stores." />))

    await act(async () => q("chat-copy")!.click())

    expect(writeText).toHaveBeenCalledWith("**Twelve** stores.")
    expect(q("chat-copy")?.getAttribute("aria-label")).toBe("Copied")
  })

  it("RW1: Copy is an icon alone, named for screen readers, with a tooltip, shown on hover or focus", async () => {
    await act(async () => root.render(<AssistantMessage text="Twelve stores." />))

    const copy = q("chat-copy")!
    expect(copy.textContent).toBe("")
    expect(copy.getAttribute("aria-label")).toBe("Copy this message")
    expect(copy.getAttribute("title")).toBe("Copy")
    expect(copy.querySelector("svg")).not.toBeNull()
    expect(copy.className).toContain("opacity-0")
    expect(copy.className).toContain("group-hover:opacity-100")
    expect(copy.className).toContain("focus-visible:opacity-100")
    expect(copy.closest(".group")).toBe(q("chat-assistant-message"))
  })

  it("an error says what went wrong and offers Retry", async () => {
    const onRetry = vi.fn()
    await act(async () => root.render(<ErrorMessage text="The connection dropped." onRetry={onRetry} />))

    expect(q("chat-error")?.getAttribute("role")).toBe("alert")
    expect(q("chat-error")?.textContent).toContain("Something went wrong")
    await act(async () => q("chat-retry")!.click())
    expect(onRetry).toHaveBeenCalledTimes(1)
  })
})

describe("the transcript", () => {
  const items = [
    item("1", "user", "Check the runs"), item("2", "tool", "", { tool: "list_runs" }), item("3", "tool", "", { tool: "run_fixes" }),
    item("4", "assistant", "Two runs, one with fixes."),
  ]
  const label = (tool: string) => ({ list_runs: "Read the runs", run_fixes: "Read the fixes" })[tool] ?? tool

  it("RW2: each tool call is its own row, as Create shows it: named, with its result's summary, collapsed", async () => {
    const summary = (i: ChatItem) => (i.tool === "list_runs" ? "2 runs" : null)
    await act(async () => root.render(<ChatTranscript items={items} toolLabel={label} toolSummary={summary} />))

    expect(stepLabels()).toEqual(["Read the runs", "Read the fixes"])
    expect(all("chat-tool-step")[0].textContent).toBe("Read the runs· 2 runs")
    expect(all("chat-tool-step").map((s) => s.getAttribute("data-state"))).toEqual(["done", "done"])
    expect(all("chat-tool-step").map((s) => s.querySelector("button")?.getAttribute("aria-expanded"))).toEqual(["false", "false"])
    expect(q("chat-tool-json")).toBeNull()
  })

  it("chat-3ak: a refused step shows the face's plain line at once; its raw input and result only behind the disclosure", async () => {
    const refused = item("2", "tool", "", { tool: "list_runs", args: { limit: 5 }, result: { error: "unavailable", message: "raw words" } })
    await act(async () => root.render(<ChatTranscript toolLabel={label} items={[item("1", "user", "x"), refused]}
      renderToolError={(i) => (i.tool === "list_runs" ? <span>The face's own line.</span> : null)} />))

    expect(q("chat-tool-error")?.textContent).toBe("The face's own line.")
    expect(q("chat-tool-json")).toBeNull()
    await act(async () => all("chat-tool-step")[0].querySelector("button")!.click())
    expect(all("chat-tool-json")).toHaveLength(2)
  })

  it("chat-3al: a refused step reads as tried; a done one keeps its label", async () => {
    const words = (tool: string) => ({ add_questions: "Added questions to the draft", list_runs: "Read the runs" })[tool] ?? tool
    await act(async () => root.render(<ChatTranscript toolLabel={words} items={[item("1", "user", "x"),
      item("2", "tool", "", { tool: "add_questions", result: { error: "unavailable" } }),
      item("3", "tool", "", { tool: "list_runs", result: { runs: [] } })]} />))

    expect(stepLabels()).toEqual(["Adding questions to the draft", "Read the runs"])
  })

  it.each([
    ["Added questions to the draft", "Adding questions to the draft"], ["Read the runs", "Reading the runs"],
    ["Compared with the baseline", "Comparing with the baseline"], ["Edited a question", "Editing a question"],
    ["Set the expected sources", "Setting the expected sources"], ["Looked for assets", "Looking for assets"],
    ["Proposed facts to confirm", "Proposing facts to confirm"], ["Created the agent", "Creating the agent"],
    ["Generated a plan", "Generating a plan"], ["Ran the query", "Running the query"],
    ["Search the catalog", "Search the catalog"],  // not a past tense it knows: left as it is
  ])("chat-3al: %s, tried, reads %s", (done, tried) => {
    expect(triedLabel(done)).toBe(tried)
  })

  it("chat-3ak: a face with no line for a refused step shows none (Create's behaviour stays)", async () => {
    await act(async () => root.render(<ChatTranscript toolLabel={label} items={[item("1", "user", "x"),
      item("2", "tool", "", { tool: "list_runs", result: { error: "unavailable" } })]} />))

    expect(q("chat-tool-error")).toBeNull()
  })

  it("RW2: an opened step shows its input and its result, never its own name again", async () => {
    await act(async () => root.render(<ChatTranscript toolLabel={label} items={[
      item("1", "user", "x"),
      item("2", "tool", "", { tool: "list_runs", args: { limit: 5 }, result: { runs: [{ set: "Finance" }] } }),
    ]} />))

    await act(async () => all("chat-tool-step")[0].querySelector("button")!.click())

    const parts = all("chat-tool-json")
    expect(parts.map((p) => p.querySelector("p")?.textContent)).toEqual(["Input", "Result"])
    expect(parts[0].textContent).toContain('"limit": 5')
    expect(parts[1].textContent).toContain('"set": "Finance"')
    expect(all("chat-tool-step")[0].textContent?.split("Read the runs")).toHaveLength(2)
  })

  it("RW2: a step still running spins, and a refused one shows the error mark with no summary", async () => {
    await act(async () => root.render(<ChatTranscript toolLabel={label} toolSummary={() => "never"} items={[
      item("1", "user", "x"),
      item("2", "tool", "", { tool: "list_runs", result: { error: "upstream", message: "x" } }),
      item("3", "tool", "", { tool: "run_fixes", open: true }),
    ]} />))

    expect(all("chat-tool-step").map((s) => s.getAttribute("data-state"))).toEqual(["error", "running"])
    expect(all("chat-tool-step")[1].querySelector(".animate-spin")).not.toBeNull()
    expect(host.textContent).not.toContain("never")
  })

  it("only the last error offers Retry, and only when the face can retry", async () => {
    const onRetry = vi.fn()
    await act(async () => root.render(<ChatTranscript items={[item("1", "error", "a"), item("2", "user", "x"), item("3", "error", "b")]}
      toolLabel={label} onRetry={onRetry} />))

    expect(all("chat-retry")).toHaveLength(1)
  })

  it("a face with its own tool rendering (Create's cards) renders each step itself", async () => {
    await act(async () => root.render(<ChatTranscript items={items} toolLabel={label}
      renderTools={(steps) => <p data-testid="own-tools">{steps.length}</p>} />))

    expect(q("own-tools")?.textContent).toBe("2")
    expect(q("chat-tool-step")).toBeNull()
  })

  it("a step the face labels as nothing is left out", async () => {
    const hide = (tool: string) => (tool === "offer_choices" ? null : label(tool))
    await act(async () => root.render(<ChatTranscript toolLabel={hide} items={[
      item("1", "user", "x"), item("2", "tool", "", { tool: "list_runs" }), item("3", "tool", "", { tool: "offer_choices" }),
      item("4", "assistant", "Which one?"), item("5", "tool", "", { tool: "offer_choices" }),
    ]} />))

    expect(stepLabels()).toEqual(["Read the runs"])
    expect(all("chat-tool-steps")).toHaveLength(1)
  })

  it("CH5: a step the face shows as a card is a card in the assistant's place, in order, and never a step", async () => {
    const card = (i: ChatItem) => (i.tool === "offer_action" && !i.open ? <button type="button" data-testid="own-card">Open</button> : null)
    await act(async () => root.render(<ChatTranscript toolLabel={label} renderToolCard={card} items={[
      item("1", "user", "x"), item("2", "tool", "", { tool: "list_runs" }), item("3", "tool", "", { tool: "offer_action" }),
      item("4", "tool", "", { tool: "run_fixes" }), item("5", "assistant", "Here it is."),
    ]} />))

    expect([...host.querySelectorAll("[data-kind]")].map((e) => e.getAttribute("data-kind"))).toEqual(["user", "tools", "card", "tools", "assistant"])
    const holder = q("chat-card")
    expect(holder?.getAttribute("aria-label")).toBe("Assistant")
    expect(holder?.querySelector("[data-testid=own-card]")).not.toBeNull()
    expect(stepLabels()).toEqual(["Read the runs", "Read the fixes"])
  })

  it("CH5: a card's step still running, or refused, shows as a step until the face has a card for it", async () => {
    const card = (i: ChatItem) => (!i.open && i.result != null ? <span data-testid="own-card" /> : null)
    await act(async () => root.render(<ChatTranscript toolLabel={(t) => (t === "offer_action" ? "Offered a button" : label(t))}
      renderToolCard={card} items={[item("1", "user", "x"), item("2", "tool", "", { tool: "offer_action", open: true })]} />))

    expect(q("own-card")).toBeNull()
    expect(stepLabels()).toEqual(["Offered a button"])
    expect(q("chat-tool-step")?.getAttribute("data-state")).toBe("running")
  })

  it("its words pass the v2 gate's rules", async () => {
    await act(async () => root.render(<ChatTranscript items={items} toolLabel={label} />))

    expect(findings(screenText(host))).toEqual([])
  })

  it("Eval labels both speakers and folds only contiguous routine steps around refusals and actions", async () => {
    const routine = (id: string) => item(id, "tool", "", { tool: "list_runs", result: { runs: [] } })
    const thread = [
      items[0], routine("a"), routine("b"), routine("c"),
      item("blocked", "tool", "", { tool: "offer_choices", result: { error: "unavailable" } }),
      routine("d"), routine("e"),
      item("proposal", "tool", "", { tool: "propose_facts", result: { proposed: ["12"] } }),
      item("save", "tool", "", { tool: "ask_to_save", result: { confirm: { action: "save" } } }),
      items[3],
    ]
    const render = (rows: ChatItem[]) => act(async () => root.render(<ChatTranscript evalMode items={rows}
      toolLabel={(t) => t === "offer_choices" ? null : t === "propose_facts" ? "Proposed facts to confirm" : label(t)}
      toolSummary={() => "Summary"} renderToolError={() => <button>Open setup</button>}
      renderToolCard={(s) => s.id === "save" ? <button data-testid="save">Save benchmark</button> : null} />))
    await render(thread)
    expect(q("chat-user-message")?.textContent).toBe("YouCheck the runs")
    expect(q("chat-assistant-message")?.textContent).toContain("AssistantTwo runs, one with fixes.")
    const groups = [...host.querySelectorAll("details")]
    expect(groups.map((g) => [g.open, g.querySelector("summary")?.textContent, g.querySelectorAll("button").length]))
      .toEqual([[false, "Activity", 3], [false, "Activity", 2]])
    expect(q("chat-tool-error")!.textContent).toBe("Open setup")
    expect(q("chat-tool-error")!.closest("details")).toBeNull()
    expect(all("chat-tool-step").at(-1)!.textContent).toContain("Proposed facts to confirm")
    expect(all("chat-tool-step").at(-1)!.closest("details")).toBeNull()
    expect(q("save")!.closest("details")).toBeNull()
    expect(q("chat-tool-json")).toBeNull()
    await act(async () => groups[0].querySelector("summary")!.click())
    await act(async () => groups[0].querySelector("button")!.click())
    expect(groups[0].textContent).toContain("Summary")
    expect(q("chat-tool-json")!.textContent).toContain('"runs"')
    const save = q("save")
    await render([...thread, routine("next"), item("active", "tool", "", { tool: "run_fixes", open: true })])
    expect(q("save")).toBe(save)
    expect(groups[0].open).toBe(true)
    expect(q("chat-tool-json")).not.toBeNull()
    expect(host.querySelector('[data-state="running"]')!.closest("details")).toBeNull()
    expect(host.querySelector('[data-state="running"]')!.textContent).toBe("Reading the fixes")
  })

  it("groups adjacent Eval replies for reading and copy without crossing actions, users or errors", async () => {
    const messages = [
      item("a", "assistant", "First."), item("b", "assistant", "**Second.**"),
      item("save", "tool", "", { tool: "ask_to_save" }), item("c", "assistant", "Third."),
      item("err", "error", "Offline"), item("d", "assistant", "Fourth."),
      item("you", "user", "Next"), item("e", "assistant", "Last."), item("f", "assistant", "Still writing", { open: true }),
    ]
    const render = (evalMode: boolean) => act(async () => root.render(<ChatTranscript evalMode={evalMode}
      items={messages} toolLabel={label} renderToolCard={() => <button>Review</button>} />))
    await render(true)
    await rendererLoaded()
    const replies = all("chat-assistant-message")
    expect(replies).toHaveLength(4)
    expect(replies[0].querySelector("strong")?.textContent).toBe("Second.")
    expect(replies[3].getAttribute("aria-busy")).toBe("true")
    expect(replies[3].querySelector("button")).toBeNull()
    const writeText = vi.fn(async () => {})
    vi.stubGlobal("navigator", { clipboard: { writeText } })
    await act(async () => q("chat-copy")!.click())
    expect(writeText).toHaveBeenCalledWith("First.\n\n**Second.**")
    await render(false)
    expect(all("chat-assistant-message")).toHaveLength(6)
  })

  it("Eval reuses completed tool summaries through a later stream, and refreshes changed evidence", async () => {
    const history = Array.from({ length: 50 }, (_, i) => item(`step${i}`, "tool", "", { tool: "run_fixes", result: { n: i } }))
    const summary = vi.fn((step: ChatItem) => `${(step.result as { n: number }).n} fixes`)
    const render = (text: string) => act(async () => root.render(<ChatTranscript evalMode toolLabel={label}
      toolSummary={summary} renderToolError={() => null} items={[...history, item("reply", "assistant", text, { open: true })]} />))
    await render("A")
    await render("A longer")
    await render("A longer reply")
    expect(summary).toHaveBeenCalledTimes(50)
    history[0] = { ...history[0], result: { n: 101 } }
    await render("A longer reply.")
    expect(summary).toHaveBeenCalledTimes(51)
    expect(q("chat-tool-step")!.textContent).toContain("101 fixes")
  })
})

describe("the composer", () => {
  async function composer(props: Partial<Parameters<typeof ChatComposer>[0]> = {}) {
    const onSend = vi.fn()
    const onStop = vi.fn()
    let value = props.value ?? ""
    const render = async (v: string) => {
      value = v
      await act(async () => root.render(<ChatComposer onChange={(n) => void render(n)} onSend={onSend} onStop={onStop}
        placeholder="Ask a question" {...props} value={value} />))
    }
    await render(value)
    return { onSend, onStop, box: () => q("chat-input") as HTMLTextAreaElement }
  }
  const press = async (el: HTMLElement, key: string, shiftKey = false) =>
    act(async () => { el.dispatchEvent(new KeyboardEvent("keydown", { key, shiftKey, bubbles: true, cancelable: true })) })

  it("Enter sends the trimmed text; Shift+Enter is a new line", async () => {
    const { onSend, box } = await composer({ value: "  How many stores?  " })

    await press(box(), "Enter", true)
    expect(onSend).not.toHaveBeenCalled()
    await press(box(), "Enter")
    expect(onSend).toHaveBeenCalledWith("How many stores?")
  })

  it("nothing typed, nothing to send", async () => {
    const { onSend, box } = await composer({ value: "   " })

    await press(box(), "Enter")

    expect(onSend).not.toHaveBeenCalled()
    expect((q("chat-send") as HTMLButtonElement).disabled).toBe(true)
  })

  it("chat-3ab: a capped composer takes no more than its limit and shows its count only once the text is near it", async () => {
    const max = 100
    await composer({ value: "x".repeat(max / 2), maxLength: max })
    expect(q("chat-input")?.getAttribute("maxlength")).toBe(String(max))
    expect(q("chat-composer-count")).toBeNull()

    await composer({ value: "x".repeat(max), maxLength: max })
    expect(q("chat-composer-count")?.textContent).toBe(countText(max, max))
    expect((q("chat-send") as HTMLButtonElement).disabled).toBe(false)
  })

  it("chat-3ab: text over the cap (set from outside the box) can't be sent", async () => {
    const { onSend, box } = await composer({ value: "x".repeat(101), maxLength: 100 })

    await press(box(), "Enter")

    expect(onSend).not.toHaveBeenCalled()
    expect((q("chat-send") as HTMLButtonElement).disabled).toBe(true)
    expect(box().getAttribute("aria-invalid")).toBe("true")
  })

  it("an uncapped composer shows no count", async () => {
    await composer({ value: "x".repeat(5000) })

    expect(q("chat-composer-count")).toBeNull()
  })

  it("while the agent writes, Stop replaces Send", async () => {
    const { onStop } = await composer({ streaming: true })

    expect(q("chat-send")).toBeNull()
    expect(q("chat-stop")?.getAttribute("aria-label")).toBe("Stop streaming")
    expect(host.textContent).not.toContain("Assistant is replying")
    await act(async () => q("chat-stop")!.click())
    expect(onStop).toHaveBeenCalledTimes(1)
  })

  it("the box is named, and a face can add its own controls beside Send", async () => {
    await composer({ extra: <span data-testid="model-menu" /> })

    expect(q("chat-input")?.getAttribute("aria-label")).toBe("Message")
    expect(q("chat-input")?.className).toContain("min-h-10")  // never collapses below one line
    expect(q("chat-send")?.getAttribute("aria-label")).toBe("Send message")
    expect(q("model-menu")).not.toBeNull()
  })

  it("Eval names the recipient visibly and keeps controls and the near-limit count on the same form", async () => {
    const { box, onSend } = await composer({ evalMode: true, maxLength: 2000, value: "x".repeat(2000),
      extra: <><button type="button">Upload CSV</button><button type="button">Model</button></> })
    expect(q("chat-send")!.textContent).toBe("Send to assistant")
    expect(q("chat-send")!.getAttribute("aria-label")).toBe("Send to assistant")
    expect(q("chat-composer")!.textContent).toContain("Upload CSVModel")
    expect(box().maxLength).toBe(2000)
    expect(q("chat-composer-count")!.textContent).toBe(countText(2000, 2000))
    await act(async () => q("chat-send")!.click())
    expect(onSend).toHaveBeenCalledWith("x".repeat(2000))
  })

  it("Eval sends once on Enter plus click, not on composition, Shift+Enter or key repeat", async () => {
    const { box, onSend } = await composer({ evalMode: true, value: "  Sales?  " })
    const enter = (options: KeyboardEventInit) => box().dispatchEvent(new KeyboardEvent("keydown",
      { key: "Enter", bubbles: true, cancelable: true, ...options }))
    await act(async () => {
      expect(enter({ shiftKey: true })).toBe(true)
      expect(enter({ isComposing: true })).toBe(true)
      expect(enter({ keyCode: 229 })).toBe(true)
      enter({ repeat: true })
    })
    expect(onSend).not.toHaveBeenCalled()
    await act(async () => { expect(enter({})).toBe(false); q("chat-send")!.click() })
    expect(onSend.mock.calls).toEqual([["Sales?"]])
  })

  it("Eval lets the reader type but never submits or queues that text while streaming", async () => {
    const onSend = vi.fn()
    const turn = (streaming: boolean) => act(async () => root.render(<ChatComposer evalMode value="Next question"
      onChange={vi.fn()} onSend={onSend} streaming={streaming} placeholder="Message the assistant" />))
    await turn(false)
    const input = q("chat-input") as HTMLTextAreaElement
    input.focus()
    const hint = host.querySelector("#chat-composer-hint")!
    await turn(true)
    expect(document.activeElement).toBe(input)
    expect(hint.getAttribute("role")).toBe("status")
    expect(hint.closest(".sr-only, .invisible")).toBeNull()
    expect(hint.textContent).toMatch(/Assistant is replying.*type.*send/i)
    expect(q("chat-stop")).not.toBeNull()
    expect(input.disabled).toBe(false)
    await press(input, "Enter")
    await turn(false)
    expect(hint.textContent).not.toContain("Assistant is replying")
    expect(q("chat-input")).toBe(input)
    expect(input.value).toBe("Next question")
    expect(onSend).not.toHaveBeenCalled()
    await press(input, "Enter")
    expect(onSend.mock.calls).toEqual([["Next question"]])
  })

  it("Eval keeps a second press on the original Send from stopping the reply", async () => {
    const onStop = vi.fn()
    const render = (streaming: boolean) => act(async () => root.render(<ChatComposer evalMode value={streaming ? "" : "Sales?"}
      onChange={vi.fn()} onSend={vi.fn()} streaming={streaming} onStop={onStop} placeholder="Message the assistant" />))
    await render(false)
    const send = q("chat-send")!
    await press(q("chat-input")!, "Enter")
    await render(true)
    await act(async () => send.click())
    expect(onStop).not.toHaveBeenCalled()
    await act(async () => q("chat-stop")!.click())
    expect(onStop).toHaveBeenCalledTimes(1)
  })
})

describe("the empty state and suggestion chips", () => {
  it("offers its suggestions as buttons that send them", async () => {
    const onPick = vi.fn()
    await act(async () => root.render(<ChatEmpty title="Create a Genie Agent" text="Describe what you want to build."
      suggestions={["Use samples.tpch", "Use samples.nyctaxi"]} onPick={onPick} />))

    expect(host.textContent).toContain("Create a Genie Agent")
    await act(async () => all("chat-suggestion")[1].click())
    expect(onPick).toHaveBeenCalledWith("Use samples.nyctaxi")
  })

  it("chips are a named group, and say nothing while disabled", async () => {
    const onPick = vi.fn()
    await act(async () => root.render(<SuggestionChips label="Suggested answers" options={["Yes", "No"]} onPick={onPick} disabled />))

    expect(q("chat-suggestions")?.getAttribute("role")).toBe("group")
    expect(q("chat-suggestions")?.getAttribute("aria-label")).toBe("Suggested answers")
    await act(async () => all("chat-suggestion")[0].click())
    expect(onPick).not.toHaveBeenCalled()
  })
})
