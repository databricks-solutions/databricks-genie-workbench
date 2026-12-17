import { lazy, memo, useLayoutEffect, useRef, useState } from "react"
import { createPortal } from "react-dom"
import { loadMarkdown } from "@/components/agent-runtime/chat-ui/markdown-loader"
import { Button } from "@/components/ui/button"
import { useCopiedFlag } from "@/hooks/useCopiedFlag"
import { cn } from "@/lib/utils"
import { TYPE } from "../../v2/shell/visual-tokens"
import { codePayload, streamingBlocks } from "./streaming-blocks"

const Markdown = lazy(() => loadMarkdown().then(({ Markdown }) => ({ default: Markdown })))

type Toolbar = { mount: HTMLElement; code: HTMLElement; language?: string; payload: string }

function CodeActions({ code, language, payload }: Toolbar) {
  const [copied, markCopied] = useCopiedFlag()
  const [failed, setFailed] = useState(false)
  const [attempt, setAttempt] = useState<string>()
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(payload)
      setFailed(false)
      markCopied()
    } catch {
      setFailed(true)
    }
    setAttempt(payload)
  }
  const select = () => {
    const selection = document.getSelection()
    const range = document.createRange()
    range.selectNodeContents(code)
    selection?.removeAllRanges()
    selection?.addRange(range)
  }
  const current = attempt === payload
  const success = current && copied && !failed
  return <div role="group" aria-label={language ? `${language} code` : "Code"}
    className={cn(TYPE.chatDetail, "not-prose flex flex-wrap items-center gap-1 text-secondary")}>
    <span className="mr-auto min-w-0 wrap-anywhere">{language ?? "Code"}</span>
    {current && failed && <>
      <span role="status">Couldn’t copy.</span>
      <Button type="button" size="sm" variant="outline" onClick={select}>Select code</Button>
    </>}
    <Button type="button" size="sm" variant="ghost" onClick={() => void copy()}
      aria-label={success ? "Copied code" : "Copy code"}>{success ? "Copied" : "Copy"}</Button>
  </div>
}

// v2/Markdown owns headings, links, numeric cells, sources and media policy. Its table
// scrollbox and pre have no slots: enhance the real elements locally, without moving them,
// rewriting their contents or maintaining a parallel set of Markdown components.
const MarkdownRange = memo(function MarkdownRange({ text, partialUrl }: { text: string; partialUrl: boolean }) {
  const block = useRef<HTMLDivElement>(null)
  const [tools, setTools] = useState<Toolbar[]>([])
  useLayoutEffect(() => {
    const root = block.current!
    // GFM can autolink the destination *inside* an unfinished [label](URL,
    // even on interruption. Suppress only such links and the open bare URL;
    // the renderer supplies every href, including when that URL settles.
    for (const link of root.querySelectorAll("a[href]")) {
      const before = link.previousSibling?.textContent ?? ""
      const literal = /^(?:https?:\/\/|www\b)|@/i.test(link.textContent ?? "")
      if (literal && (partialUrl || /(?:]\(\s*|<|\[)$/.test(before))) {
        link.removeAttribute("href")
      }
    }
    for (const table of root.querySelectorAll("table")) {
      const box = table.parentElement!
      box.tabIndex = 0
      box.setAttribute("role", "region")
      const names = [...table.querySelectorAll("th")].map((th) => th.textContent).join(", ")
      box.setAttribute("aria-label", names ? `Table: ${names}` : "Table")
    }
    // Keep the same portal host while the same pre survives, including when the
    // final newline arrives with the next paragraph. Replacing it would drop focus.
    const codes = [...root.querySelectorAll<HTMLElement>("pre > code")]
    const targets = codes.map((code, i) => {
      const previous = tools[i]
      const language = code.className.match(/\blanguage-(\S+)/)?.[1]
      const pre = code.parentElement!
      pre.tabIndex = 0
      pre.setAttribute("role", "region")
      pre.setAttribute("aria-label", language ? `${language} code` : "Code")
      const displayed = code.textContent ?? ""
      const payload = codes.length === 1 ? codePayload(text, displayed) : displayed
      if (previous?.code === code && previous.language === language && previous.payload === payload) return previous
      const mount = previous?.code === code ? previous.mount : document.createElement("div")
      if (!mount.parentNode) pre.before(mount)
      return { mount, code, language, payload }
    })
    if (targets.length === tools.length && targets.every((tool, i) => tools[i] === tool)) return
    tools.forEach(({ mount }, i) => { if (mount !== targets[i]?.mount) mount.remove() })
    setTools(targets)
  }, [text, partialUrl, tools])
  return <div className="g1e-write-range" ref={block}>
    <Markdown key={partialUrl ? "partial" : "settled"} text={text} className="text-primary" />
    {tools.map((tool, index) => createPortal(<CodeActions {...tool} />, tool.mount, index))}
  </div>
})

export default function MarkdownBlocks({ text, streaming }: { text: string; streaming: boolean }) {
  const blocks = streamingBlocks(text, streaming)
  const pending = blocks.at(-1)?.pending
  return <div className="g1e-write-markdown">
    {blocks.map(({ start, markdown, partialUrl }) => <MarkdownRange key={start} text={markdown} partialUrl={partialUrl} />)}
    {pending && <div className="whitespace-pre-wrap wrap-anywhere select-text">{pending}</div>}
  </div>
}
