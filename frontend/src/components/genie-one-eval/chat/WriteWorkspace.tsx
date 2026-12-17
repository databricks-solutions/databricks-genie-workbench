import { useId, useRef } from "react"
import { GripVertical, PanelLeftClose, PanelLeftOpen } from "lucide-react"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"
import { RECENT_CHATS_LABEL, leftAtText } from "./chat-copy"
import type { RecentChat } from "./session-memory"

export function ResizeGrip({ width, max, setWidth }: { width: number; max: number; setWidth: (n: number) => void }) {
  const origin = useRef<number | null>(null)
  const resize = (px: number) => setWidth(Math.max(360, Math.min(max, Math.round(px))))
  return <div role="separator" aria-orientation="vertical" aria-label="Resize benchmark workspace"
    aria-valuemin={360} aria-valuemax={max} aria-valuenow={width} aria-valuetext={`${width} pixels`}
    tabIndex={0} className={cn(RADIUS.control, "flex touch-none cursor-col-resize items-center justify-center text-muted hover:bg-elevated focus-visible:outline-accent")}
    onKeyDown={(event) => {
      if (event.key === "ArrowLeft") resize(width + 16)
      else if (event.key === "ArrowRight") resize(width - 16)
      else if (event.key === "Home") resize(360)
      else if (event.key === "End") resize(max)
      else return
      event.preventDefault()
    }}
    onPointerDown={(event) => {
      if (!event.isPrimary || event.button !== 0) return
      event.currentTarget.setPointerCapture(event.pointerId)
      origin.current = event.clientX + width
    }}
    onPointerMove={(event) => {
      if (origin.current != null && event.currentTarget.hasPointerCapture(event.pointerId)) resize(origin.current - event.clientX)
    }}
    onLostPointerCapture={() => { origin.current = null }}>
    <GripVertical className="size-4" aria-hidden />
  </div>
}

export function HistoryRail({ recent, collapsed, toggle, onPick }: {
  recent: readonly RecentChat[]; collapsed: boolean; toggle: () => void; onPick: (id: string) => void
}) {
  const id = useId()
  const Icon = collapsed ? PanelLeftOpen : PanelLeftClose
  return <nav aria-label={RECENT_CHATS_LABEL} className="mr-2 min-h-0 overflow-y-auto overscroll-contain border-r border-default pr-1">
    <Button type="button" variant="ghost" size="sm" className="min-h-10 gap-2 px-2"
      data-testid="g1e-chat-history-toggle" onClick={toggle} aria-controls={id} aria-expanded={!collapsed}
      aria-label={RECENT_CHATS_LABEL} title={collapsed ? RECENT_CHATS_LABEL : "Collapse recent chats"}>
      <Icon className="size-4" aria-hidden />{!collapsed && RECENT_CHATS_LABEL}
    </Button>
    <ul id={id} hidden={collapsed} data-testid="g1e-chat-history">
      {recent.map((chat) => <li key={chat.id}>
        <button type="button" className={cn(TYPE.chatDetail, RADIUS.card, "w-full p-2 text-left hover:bg-elevated focus-visible:outline-accent")}
          onClick={() => onPick(chat.id)}>
          <span className="line-clamp-2 wrap-anywhere font-medium">{chat.title}</span>
          <span className={cn(TYPE.chatCaption, "block text-secondary")}>{leftAtText(chat.at)}</span>
        </button>
      </li>)}
    </ul>
  </nav>
}
