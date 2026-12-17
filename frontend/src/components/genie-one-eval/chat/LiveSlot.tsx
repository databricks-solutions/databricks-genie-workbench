/**
 * chat-3ag one live card per question, in the conversation. A live card in the chat column sits in
 * a slot that tells the face where it is (`register`), so the panel's Try live or Ask again live goes to it, scrolls
 * it into view and focuses it, and never draws a second card. Type, radius and font come only from the shared tokens.
 */
import { useCallback, useState, type ReactNode } from "react"
import { FIELD_FOCUS } from "./field-focus"
import { PinLiveSlot } from "./live-slot-context"
import { cn } from "@/lib/utils"

export function LiveSlot({ slot: offeredSlot, register, label: offeredLabel, children }: {
  slot: string
  register?: (slot: string, el: HTMLElement | null) => void
  label: string
  children: ReactNode
}) {
  const [pinned, setPinned] = useState<{ slot: string; label: string } | null>(null)
  const pin = useCallback(() => {
    setPinned((current) => current ?? { slot: offeredSlot, label: offeredLabel })
  }, [offeredSlot, offeredLabel])
  const slot = pinned?.slot ?? offeredSlot
  const label = pinned?.label ?? offeredLabel
  const bind = useCallback((el: HTMLDivElement | null) => {
    register?.(slot, el)
    return () => register?.(slot, null)
  }, [register, slot])
  return (
    <div ref={bind} role="group" tabIndex={-1} aria-label={label} className={cn("min-w-0 scroll-mt-4", FIELD_FOCUS)}
      data-testid="g1e-chat-live-slot" data-slot={slot}>
      <PinLiveSlot.Provider value={pin}>{children}</PinLiveSlot.Provider>
    </div>
  )
}
