/**
 * W71 and W77 (as AC-2 restated it): the one rule both ladders (the run map's LadderMap and the estate
 * map's EstateLadder) follow for a node: it takes keyboard focus, and its tooltip, the node's full name and its words,
 * shows on focus as on hover, through the one Tooltip. A ladder passes its node (focusable: a button, or an element
 * with tabIndex 0) as the child.
 */
import type { ReactNode } from "react"
import { Tooltip } from "@/components/ui/tooltip"

export function LadderTip({ name, words, children }: { name: string; words: string; children: ReactNode }) {
  const tip = <span className="block">{name}<span className="block text-muted">{words}</span></span>
  return <Tooltip content={tip} side="right" wrapperClassName="flex w-full min-w-0">{children}</Tooltip>
}
