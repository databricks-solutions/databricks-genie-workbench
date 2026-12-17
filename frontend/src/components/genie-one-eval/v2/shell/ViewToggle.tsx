/**
 * The one List or Cards control (its rules and remembered pick are view-toggle.ts's): two count chips, "List" then
 * "Cards", the shown one pressed. Test IDs are `<prefix>-view-list` and `<prefix>-view-cards`.
 */
import { CountChip } from "./visual"
import { VIEW_MODE_LABEL, type ViewMode } from "./view-toggle"

export function ViewToggle({ view, onChoose, testIdPrefix, className }: {
  view: ViewMode
  onChoose: (next: ViewMode) => void
  testIdPrefix: string
  className?: string
}) {
  return (
    <div className={className ?? "flex gap-1.5"} role="group" aria-label="Show as">
      {(["list", "cards"] as const).map((mode) => (
        <CountChip key={mode} selected={view === mode} label={VIEW_MODE_LABEL[mode]} onClick={() => onChoose(mode)}
          data-testid={`${testIdPrefix}-view-${mode}`} />
      ))}
    </div>
  )
}
