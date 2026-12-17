/** No path data (ux-spec Screen 9 states, frame 09-pathmap nodata): nothing observable to draw, with the strip as text. */
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { NO_DATA_BODY, NO_DATA_TITLE, SHOW_STRIP } from "./pathmap-copy"

export function NoData({ onShowStrip }: { onShowStrip: () => void }) {
  return (
    <div className={cn("border border-dashed border-default p-8 text-center", RADIUS.card)} data-testid="g1e-pathmap-nodata">
      <h2 className="font-medium text-primary">{NO_DATA_TITLE}</h2>
      <p className={cn("mt-1 text-secondary", TYPE.small)}>{NO_DATA_BODY}</p>
      <Button variant="secondary" size="sm" className="mt-4" onClick={onShowStrip} data-testid="g1e-pathmap-show-strip">{SHOW_STRIP}</Button>
    </div>
  )
}
