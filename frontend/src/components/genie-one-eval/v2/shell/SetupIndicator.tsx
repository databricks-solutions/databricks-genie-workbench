/**
 * The header's setup indicator on every Genie One Eval page:
 * "Setup: ✓", "Setup: {n} optional" (grey), "Setup: {n} required" (amber), or
 * "Setup: ?" when a check couldn't run. It opens Setup.
 */
import { setupIndicatorOf, setupIndicatorText } from "@/lib/genie-one-eval-v2"
import { cn } from "@/lib/utils"
import type { GenieOneEvalConfig } from "@/types"
import { RADIUS, TYPE } from "./visual-tokens"

export function SetupIndicator({ config, onOpen }: { config: GenieOneEvalConfig | null | undefined; onOpen: () => void }) {
  const indicator = setupIndicatorOf(config)
  const text = setupIndicatorText(indicator)
  const what = indicator.kind === "unknown" ? `${text} (couldn't check)` : text
  return (
    <button
      type="button"
      onClick={onOpen}
      aria-label={`${what}, open setup and access`}
      data-testid="g1e-setup-indicator"
      data-kind={indicator.kind}
      className={cn(
        "inline-flex min-h-6 items-center border px-2.5 py-0.5 font-semibold transition-colors", TYPE.small, RADIUS.round,
        indicator.kind === "required"
          ? "border-warning/40 bg-warning/10 text-warning-foreground dark:bg-warning/20"
          : "border-default bg-elevated text-secondary hover:text-primary",
      )}
    >
      {text}
    </button>
  )
}
