/**
 * "This run will ask Genie One as <group>", shown before a run starts, with a way to
 * change it. The same AskingGroupPicker the start uses; the group the person checked is passed up as the run's
 * asking group, and nothing is checked again here (the start checks it).
 */
import { useId, useLayoutEffect } from "react"

import { askingLineWords } from "@/lib/genie-one-eval-asking"
import { AskingGroupPicker } from "./AskingGroupPicker"
import { useAskingGroup, type AskingGroupOptions } from "./useAskingGroup"

export interface AskingGroupLineProps extends AskingGroupOptions {
  /** A confirmation page can wait for the read or an unfinished group change. */
  onPendingChange?: (state: "loading" | "editing" | null) => void
}

export function AskingGroupLine(props: AskingGroupLineProps) {
  const group = useAskingGroup(props)
  const { onPendingChange } = props
  const { pending } = group
  useLayoutEffect(() => { onPendingChange?.(pending) }, [onPendingChange, pending])
  return <AskingGroupView group={group} waitForChoice={!!onPendingChange} />
}

export function AskingGroupView({ group, waitForChoice = true }: { group: ReturnType<typeof useAskingGroup>; waitForChoice?: boolean }) {
  const { questionSetRef, picked, loaded, mount } = group
  const owner = useId()
  useLayoutEffect(() => mount(owner), [mount, owner])
  const changing = group.editor === owner
  if (!questionSetRef) return null
  const unavailable = waitForChoice && loaded && !loaded.choice && !picked
  return (
    <div className="space-y-2" data-testid="g1e-asking-group-line">
      <p className="wrap-anywhere text-sm" role="status" data-testid="g1e-asking-group-line-words">
        {waitForChoice && !loaded && !picked ? "Checking which group Genie One will answer as…"
          : unavailable ? "We couldn’t confirm the group. Try again or choose and check a group below."
          : loaded?.failed && !picked
          ? "The group couldn’t be confirmed. Choose a group below or use the server’s default."
          : askingLineWords(loaded?.choice ?? null, picked)}
      </p>
      {unavailable && <button type="button" className="mr-3 text-sm text-accent hover:underline"
        onClick={group.retry} data-testid="g1e-asking-group-retry">Try again</button>}
      <button type="button" aria-expanded={changing} className="text-sm text-accent underline-offset-4 hover:underline"
        onClick={() => group.toggle(owner)} data-testid="g1e-asking-group-change">
        {changing ? unavailable ? "Cancel" : "Keep this group" : unavailable ? "Choose a group" : "Change the group"}
      </button>
      {changing && (
        <AskingGroupPicker
          requireEligible={waitForChoice}
          defaultName={picked ?? ""}
          onChecked={(check) => group.change(owner, check.name)}
          onChecking={() => group.change(owner, null)}
          onEdit={() => group.change(owner, null)}
        />
      )}
    </div>
  )
}
