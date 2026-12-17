import type { ReactNode } from "react"
import type { ChatItem } from "@/components/agent-runtime/rounds"
import { groupTranscript } from "@/components/agent-runtime/chat-ui"
import { ASSISTANT_LABEL, ERROR_TITLE, RETRY_LABEL, RETRY_TEXT } from "@/components/agent-runtime/chat-ui/chat-ui-copy"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import { ActivitySummary, ProgressLabel } from "../assistant/activity/ActivitySummary"
import { StreamingMarkdown } from "../assistant/content/StreamingMarkdown"
import { ConversationTurn, QuestionTurn } from "../assistant/conversation/ConversationTurn"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"
import { toolLabel } from "./chat-copy"

interface WriteTranscriptProps {
  items: readonly ChatItem[]
  interrupted?: ReadonlySet<string>
  latest?: ChatItem
  busy: boolean
  progress: string | null
  onEdit: () => void
  onRetry: () => void
  renderToolCard: (item: ChatItem) => ReactNode
  renderToolError: (item: ChatItem) => ReactNode
}

export function WriteTranscript({ items, interrupted, latest, busy, progress, onEdit, onRetry, renderToolCard, renderToolError }: WriteTranscriptProps) {
  const cards = new Map<string, ReactNode>()
  const shown = items.filter((item, index) => {
    if (item.role === "assistant") return !!item.text.trim()
    if (item.role !== "tool") return true
    const result = item.result
    if (result && typeof result === "object" && ("error" in result || "refused" in result)) return true
    const card = renderToolCard(item)
    if (card != null) cards.set(item.id, card)
    if (result && typeof result === "object" && "warning" in result) return true
    if (card || toolLabel(item.tool ?? "") !== null) return true
    // Choices appear in the footer. Between reads, keep a boundary so activity never folds across a decision.
    return items[index - 1]?.role === "tool" && items[index + 1]?.role === "tool"
  })
  const entries = groupTranscript(shown, (item) => cards.has(item.id), true)
  // A pending slot and its first text or recovery share a key, without predicting the runtime's next ID.
  const replyKey = (index: number) => `reply-after-${entries[index - 1]?.id ?? "start"}`
  const rows = entries.map((entry, index) => {
    const key = entry.kind === "assistant" || entry.kind === "error" ? replyKey(index) : entry.id
    switch (entry.kind) {
      case "user":
        return <li key={key} data-kind="user">
          <QuestionTurn id={entry.id} text={entry.item.text} onEdit={entry.item === latest ? onEdit : undefined} />
        </li>
      case "assistant": {
        const parts = [entry.item, ...(entry.continuations ?? [])]
        const streaming = parts.at(-1)!.open && busy && index === entries.length - 1
        return <li key={key} data-kind="assistant">
          <ConversationTurn busy={streaming} original={streaming ? undefined : parts.map((part) => part.text).join("\n\n")}>
            {/* Adjacent continuations remain independent Markdown documents. */}
            {parts.map((item) => <StreamingMarkdown key={item.id} text={item.text}
              streaming={item.open || !!interrupted?.has(item.id)} />)}
          </ConversationTurn>
        </li>
      }
      case "card":
        return <li key={key} data-kind="card">
          <div role="group" aria-label={ASSISTANT_LABEL} data-testid="chat-card">{cards.get(entry.id)}</div>
        </li>
      case "tools":
        return <li key={key} data-kind="tools">
          <ActivitySummary steps={entry.steps} busy={busy} renderToolError={renderToolError} />
        </li>
      case "error":
        return <li key={key} data-kind="error">
          {/* The single polite chat-announce region speaks this failure. */}
          <div role="alert" aria-live="off" data-testid="chat-error"
            className={cn(TYPE.chatDetail, RADIUS.control, "flex flex-wrap items-center gap-2 bg-danger/10 px-3 py-2 text-danger-foreground")}>
            <div className="min-w-0 flex-1"><strong>{ERROR_TITLE}</strong><p>{entry.item.text}</p></div>
            {!busy && index === entries.length - 1 && entry.item.retryable !== false &&
              <Button type="button" size="sm" variant="outline" data-testid="chat-retry" aria-label={RETRY_LABEL} onClick={onRetry}>
                {RETRY_TEXT}
              </Button>}
          </div>
        </li>
    }
  })
  if (progress) rows.push(
    <li key={replyKey(entries.length)} data-kind="assistant">
      <ConversationTurn busy><ProgressLabel label={progress} /></ConversationTurn>
    </li>,
  )
  return <ol className="g1e-write-turns" data-testid="chat-transcript" data-chat-transcript>{rows}</ol>
}
