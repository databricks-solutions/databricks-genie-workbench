import { useRef, useState } from "react"
import { BookOpen, Copy, FileText } from "lucide-react"
import { Button } from "@/components/ui/button"
import { useCopiedFlag } from "@/hooks/useCopiedFlag"
import { sameReviewDestination } from "@/lib/api"
import { cn } from "@/lib/utils"
import type { ReviewChatDestination, ReviewChatMessage } from "@/types"
import { destinationKey } from "../../v2/benchmark-home/assistant-turn"
import { RADIUS, TYPE } from "../../v2/shell/visual-tokens"
import { ConversationTurn } from "../conversation/ConversationTurn"

function SuggestedWording({ text }: { text: string }) {
  const quote = useRef<HTMLQuoteElement>(null)
  const [copied, markCopied] = useCopiedFlag()
  const [failed, setFailed] = useState(false)
  async function copy() {
    try {
      await navigator.clipboard.writeText(text)
      setFailed(false)
      markCopied()
    } catch {
      setFailed(true)
      if (quote.current) window.getSelection()?.selectAllChildren(quote.current)
    }
  }
  return (
    <div className="border-l-2 border-default pl-3">
      <div className={cn(TYPE.chatDetail, "flex flex-wrap items-center gap-1 text-secondary")}>
        Suggested wording · Not applied
        <Button type="button" size="sm" variant="ghost" aria-label="Copy suggested wording"
          data-testid="g1e-assistant-copy-wording" onClick={() => void copy()}>
          <Copy aria-hidden className="size-3.5" />{copied && !failed ? "Copied" : "Copy"}
        </Button>
      </div>
      <blockquote ref={quote} className="whitespace-pre-wrap select-all">{text}</blockquote>
      {failed && <p role="status" className={cn(TYPE.chatDetail, "text-secondary")}>Couldn’t copy. Select the wording to copy it manually.</p>}
    </div>
  )
}

/** The projection is already validated. Never infer a relationship from prose, array order or a label. */
export function ReviewReply({ message, ready, navigate }: {
  message: ReviewChatMessage
  ready: boolean
  navigate: (target: ReviewChatDestination, button: HTMLButtonElement) => void
}) {
  const [original, setOriginal] = useState(false)
  const { blocks, evidence_citations: evidence, guide_citations: guides, ui_elements: links } = message
  const binding = blocks?.next.binding
  const primary = binding ? links.find(link => sameReviewDestination(link, binding.destination)) : links[0]
  const byHandle = new Map(evidence.map(item => [item.handle, item]))
  const handles = new Set(blocks ? blocks.this_run.flatMap(line => line.handles) : byHandle.keys())
  const nextOnly = binding && !handles.has(binding.handle)
  if (binding) handles.add(binding.handle)
  const sources = new Map([...handles].map((handle, index) => [handle, { number: index + 1, ...byHandle.get(handle)! }]))
  const count = sources.size
  function citation(handle: string, line: number) {
    const { label, number } = sources.get(handle)!
    if (!binding || binding.handle !== handle || !primary) {
      return <span key={handle} className={cn(TYPE.chatDetail, "py-1 text-secondary")}>[{number}] {label}</span>
    }
    return (
      <button key={handle} type="button" aria-label={`Source ${number}: ${label}`} aria-disabled={!ready}
        data-review-control={JSON.stringify(["source", handle, line, destinationKey(primary)])} data-route-focus=""
        className={cn(TYPE.chatDetail, RADIUS.control, "min-h-9 max-w-full bg-accent/10 px-2 py-1 text-left text-accent hover:underline focus-visible:underline aria-disabled:opacity-50")}
        onClick={event => { if (ready) navigate(primary, event.currentTarget) }}>
        [{number}] {label}
      </button>
    )
  }
  const guideList = guides.length > 0 && (
    <ul className={cn(TYPE.chatDetail, "space-y-1 py-1 text-secondary")} data-testid="g1e-assistant-guide-cites">
      {guides.map(item => (
        <li key={item.section_id} className="flex items-start gap-1.5">
          <BookOpen aria-hidden className="mt-1 size-3.5 shrink-0" />
          <span>{item.citation_label} ({item.bundle_revision})</span>
        </li>
      ))}
    </ul>
  )
  return (
    <div data-testid="g1e-assistant-msg-assistant" data-verified={String(message.verified)}>
      <ConversationTurn busy={false} original={message.verified ? message.content : undefined}>
        {blocks ? (
          <div className="space-y-3 whitespace-pre-wrap">
            <p className="font-medium">{blocks.lead}</p>
            {blocks.this_run.length > 0 && (
              <div className="space-y-2">
                <h4 className={cn(TYPE.chatDetail, "font-semibold text-secondary")}>This run</h4>
                {blocks.this_run.map((line, index) => (
                  <div key={index}>
                    <p>{line.text}</p>
                    <div className="mt-1 flex flex-wrap items-center gap-x-2 gap-y-1">
                      {line.handles.map(handle => citation(handle, index))}
                    </div>
                  </div>
                ))}
              </div>
            )}
            <div>
              <h4 className={cn(TYPE.chatDetail, "font-semibold text-secondary")}>What to check</h4>
              <p>{blocks.next.text}</p>
              {nextOnly && citation(binding.handle, blocks.this_run.length)}
            </div>
            {blocks.clarifying_question && <p>{blocks.clarifying_question}</p>}
            {blocks.suggested_wording && <SuggestedWording text={blocks.suggested_wording} />}
          </div>
        ) : (
          <p className="whitespace-pre-wrap" data-testid={!message.verified ? "g1e-assistant-unverified-note" : undefined}>
            {message.content}
          </p>
        )}
        {message.verified && message.note && (
          <p className={cn(TYPE.chatDetail, "mt-3 border-l-2 border-default pl-3 text-secondary")} data-testid="g1e-assistant-note">
            <span className="font-medium text-primary">In the Advisor's words: </span>{message.note}
          </p>
        )}
        {message.verified && count > 0 ? (
          <details className={cn(TYPE.chatDetail, "mt-2 text-secondary")}>
            <summary className="w-fit cursor-pointer py-1 hover:text-primary" data-testid="g1e-assistant-verified-badge">
              From saved results · {count} {count === 1 ? "source" : "sources"}
            </summary>
            <ul className="space-y-1 py-1" data-testid="g1e-assistant-evidence-cites">
              {[...sources.values()].map(item => (
                <li key={item.handle} className="flex items-start gap-1.5">
                  <FileText aria-hidden className="mt-1 size-3.5 shrink-0" />
                  <span>{blocks ? `[${item.number}] ` : "Saved result: "}{item.label}</span>
                </li>
              ))}
            </ul>
            {guideList}
          </details>
        ) : guideList}
        {links.length > 0 && (
          <div className="flex flex-wrap gap-1.5 py-2" data-testid="g1e-assistant-destinations">
            {links.map((target, index) => (
              <Button key={`${target.kind}:${index}`} type="button" size="sm" variant={target === primary ? "secondary" : "ghost"}
                data-testid={`g1e-assistant-dest-${target.kind}`} data-review-control={destinationKey(target)}
                data-route-focus="" aria-disabled={!ready}
                className="h-auto min-h-9 max-w-full whitespace-normal wrap-anywhere aria-disabled:opacity-50"
                onClick={event => { if (ready) navigate(target, event.currentTarget) }}>
                {target.label}
              </Button>
            ))}
          </div>
        )}
        {blocks && <>
          <button type="button" aria-expanded={original} className={cn(TYPE.chatDetail, "text-secondary hover:underline")}
            onClick={() => setOriginal(!original)}>{original ? "Hide original" : "Read original"}</button>
          {original && <p className="mt-1 whitespace-pre-wrap">{message.content}</p>}
        </>}
      </ConversationTurn>
    </div>
  )
}
