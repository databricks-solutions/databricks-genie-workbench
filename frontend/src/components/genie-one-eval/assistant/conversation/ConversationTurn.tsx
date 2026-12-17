import { memo, useRef, useState, type ReactNode } from "react"
import { Check, Copy, Pencil, Sparkles } from "lucide-react"
import { ASSISTANT_LABEL, COPIED_LABEL, COPY_LABEL, COPY_TEXT, YOU_LABEL } from "@/components/agent-runtime/chat-ui/chat-ui-copy"
import { Button } from "@/components/ui/button"
import { useCopiedFlag } from "@/hooks/useCopiedFlag"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../../v2/shell/visual-tokens"

export const QuestionTurn = memo(function QuestionTurn({ text, id, onEdit }: {
  text: string; id: string; onEdit?: () => void
}) {
  return (
    <article role="article" tabIndex={-1} aria-label={YOU_LABEL} data-question-turn={id} data-testid="chat-user-message"
      className={cn(TYPE.chat, RADIUS.card, "ml-auto flex w-fit max-w-[80%] items-end gap-2 bg-accent/10 px-4 py-2 text-primary focus-visible:outline-accent")}>
      <p className="min-w-0 whitespace-pre-wrap wrap-anywhere">{text}</p>
      {onEdit && <Button type="button" variant="ghost" size="sm" className="shrink-0 gap-1 px-1"
        aria-label="Edit last question" onClick={onEdit} data-testid="chat-edit">
        <Pencil className="size-3.5" aria-hidden />Edit
      </Button>}
    </article>
  )
})

function MessageCopy({ text }: { text: string }) {
  const [copied, markCopied] = useCopiedFlag()
  const [failed, setFailed] = useState(false)
  const source = useRef<HTMLPreElement>(null)
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(text)
      setFailed(false)
      markCopied()
    } catch {
      setFailed(true)
    }
  }
  const select = () => {
    const selection = document.getSelection()
    if (!selection || !source.current) return
    const range = document.createRange()
    range.selectNodeContents(source.current)
    selection.removeAllRanges()
    selection.addRange(range)
  }
  const success = copied && !failed
  return (
    <>
      <Button type="button" size="icon" variant="ghost" data-testid="chat-copy" onClick={() => void copy()}
        aria-label={success ? COPIED_LABEL : COPY_LABEL} title={COPY_TEXT}
        className="size-8 text-secondary opacity-0 transition-opacity duration-150 ease-out group-hover:opacity-100 focus-visible:opacity-100 [@media(hover:none)]:opacity-100 motion-reduce:transition-none">
        {success ? <Check className="size-4" aria-hidden /> : <Copy className="size-4" aria-hidden />}
      </Button>
      {failed && <>
        <span role="status">Couldn’t copy.</span>
        <Button type="button" size="sm" variant="outline" data-testid="chat-copy-select" onClick={select}>Select text</Button>
        <pre ref={source} className={cn(RADIUS.control, "max-h-32 w-full overflow-auto whitespace-pre-wrap wrap-anywhere bg-surface-secondary p-2")}>{text}</pre>
      </>}
    </>
  )
}

/** Callers supply the body. Only completed replies have a copyable original. */
export function ConversationTurn({ children, busy, original }: { children: ReactNode; busy: boolean; original?: string }) {
  return (
    <article role="article" aria-label={ASSISTANT_LABEL} aria-busy={busy || undefined} data-testid="chat-assistant-message"
      className={cn(TYPE.chat, "g1e-reply group flex min-w-0 items-start gap-2 text-primary")}>
      <Sparkles className="mt-1 size-4 shrink-0 text-accent" aria-hidden />
      <div className="min-w-0 flex-1">
        {children}
        <div className={cn(TYPE.small, "flex min-h-8 flex-wrap items-center gap-1 text-secondary")}>
          {!busy && original?.trim() && <MessageCopy text={original} />}
        </div>
      </div>
    </article>
  )
}
