import { useRef } from "react"
import { List } from "lucide-react"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../../v2/shell/visual-tokens"

export function ConversationOutline({ questions }: { questions: readonly { id: string; text: string }[] }) {
  const disclosure = useRef<HTMLDetailsElement>(null)
  if (questions.length < 6) return null
  const close = () => {
    const el = disclosure.current
    if (!el) return
    el.open = false
    el.querySelector("summary")?.focus({ preventScroll: true })
  }
  return (
    <details ref={disclosure} className={cn(TYPE.small, "relative text-secondary")} data-testid="chat-outline"
      onBlur={(event) => { if (!event.currentTarget.contains(event.relatedTarget)) event.currentTarget.open = false }}
      onKeyDown={(event) => {
        if (event.key !== "Escape" || !event.currentTarget.open) return
        event.stopPropagation()
        close()
      }}>
      <summary className={cn(RADIUS.control, "flex min-h-8 cursor-pointer list-none items-center gap-1 px-1 hover:bg-elevated focus-visible:outline-accent")}
        aria-label="Conversation outline" title="Conversation outline">
        <List className="size-4" aria-hidden /><span className="max-sm:sr-only">Outline</span>
      </summary>
      <div className={cn(RADIUS.card, "absolute right-0 z-30 max-h-[min(18rem,50dvh)] w-72 max-w-[80vw] overflow-y-auto border border-default bg-surface p-1 shadow-lg")}>
        {questions.map(({ id, text }, index) => (
          <button type="button" key={id} className={cn(RADIUS.control, "block min-h-9 w-full truncate px-2 text-left hover:bg-elevated focus-visible:outline-accent")}
            onClick={() => {
              const column = disclosure.current?.closest("[data-testid=g1e-chat-column]")
              const target = column?.querySelector<HTMLElement>(`[data-question-turn="${id}"]`)
              close()
              target?.scrollIntoView?.({ block: "start" })
              target?.focus({ preventScroll: true })
            }}>{index + 1}. {text}</button>
        ))}
      </div>
    </details>
  )
}
