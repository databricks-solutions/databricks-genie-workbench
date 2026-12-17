/**
 * the group a run asks as, named by the person and checked with the server's
 * group check. "Act as this group" in plain words; the Databricks term only behind the learn-more link.
 */
import { useLayoutEffect, useRef, useState } from "react"

import { Button } from "@/components/ui/button"
import { checkGenieOneEvalGroup } from "@/lib/api"
import {
  ACT_AS_LABEL,
  ACT_AS_LEARN_MORE_URL,
  ACT_AS_PLAIN,
  groupCheckWords,
} from "@/lib/genie-one-eval-asking"
import type { GroupCheck } from "@/types"

export interface AskingGroupPickerProps {
  /** Called with the checked group whenever the person has named one and the check answered. */
  onChecked?: (check: GroupCheck) => void
  /** Plan and Run keep an edit pending until it can be submitted. Older launchers let the server refuse it. */
  requireEligible?: boolean
  /** The group the run would ask as, when the person has already named one. */
  defaultName?: string
  /** Called when the name is edited: the checked group no longer stands until the next check. */
  onEdit?: () => void
  /** A repeat check of the same name is also pending until it answers. */
  onChecking?: () => void
  /** The check, injected by the tests. */
  check?: (name: string) => Promise<GroupCheck>
}

export function AskingGroupPicker({ onChecked, onEdit, onChecking, requireEligible, defaultName = "", check = checkGenieOneEvalGroup }: AskingGroupPickerProps) {
  const [name, setName] = useState(defaultName)
  const [result, setResult] = useState<GroupCheck | null>(null)
  const [failed, setFailed] = useState(false)
  const [busy, setBusy] = useState(false)
  const revision = useRef(0)
  // Closing the picker (including Keep this group) invalidates the check before it can notify its parent.
  useLayoutEffect(() => () => { revision.current++ }, [])

  const run = async () => {
    const trimmed = name.trim()
    if (!trimmed) return
    const request = ++revision.current
    setBusy(true)
    setFailed(false)
    setResult(null)
    onChecking?.()
    try {
      const answer = await check(trimmed)
      if (request !== revision.current) return
      // Membership is known now. The app's own access can legitimately be unknown until submit.
      const eligible = answer.status === "ready" || answer.status === "unknown_until_run"
      if (answer.name !== trimmed || !groupCheckWords(answer) || (requireEligible && eligible && (
        answer.member !== true || answer.you_can_act !== "ok" ||
        answer.app_can_act !== (answer.status === "ready" ? "ok" : "unknown")
      ))) {
        setFailed(true)
        return
      }
      setResult(answer)
      if (!requireEligible || eligible) onChecked?.(answer)
    } catch {
      if (request !== revision.current) return
      setResult(null)
      setFailed(true)
    } finally {
      if (request === revision.current) setBusy(false)
    }
  }

  return (
    <section aria-label={ACT_AS_LABEL} data-testid="g1e-asking-group-picker" className="min-w-0 space-y-2 wrap-anywhere">
      <h3 className="text-sm font-medium">{ACT_AS_LABEL}</h3>
      <p className="text-sm text-muted">
        {ACT_AS_PLAIN}{" "}
        <a href={ACT_AS_LEARN_MORE_URL} target="_blank" rel="noreferrer" className="underline"
          data-testid="g1e-asking-group-learn-more">Learn more</a>
      </p>
      <label className="block text-sm">
        Name a group
        <input
          className="mt-1 block h-9 w-full min-w-0 rounded-lg border border-default bg-surface px-2 text-primary focus-visible:outline-accent"
          value={name}
          onChange={(event) => {
            revision.current++
            setName(event.target.value)
            setBusy(false)
            setFailed(false)
            setResult(null)
            onEdit?.()
          }}
          data-testid="g1e-asking-group-name"
        />
      </label>
      <Button type="button" size="sm" variant="secondary" onClick={() => void run()} disabled={busy || !name.trim()} aria-busy={busy}
        data-testid="g1e-asking-group-check">
        {busy ? "Checking group…" : "Check group"}
      </Button>
      {failed && (
        <p role="alert" className="text-sm" data-testid="g1e-asking-group-failed">
          The group couldn't be checked just now. Try again in a moment.
        </p>
      )}
      {result && (
        <p role="status" className="text-sm" data-testid="g1e-asking-group-result" data-status={result.status}>
          {groupCheckWords(result)}
        </p>
      )}
    </section>
  )
}
