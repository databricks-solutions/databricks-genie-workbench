/**
 * the group a run asks as, chosen by the person and checked with the server's
 * group check. "Act as this group" in plain words; the Databricks term only behind the learn-more link.
 * 2026-12-22 (api 1.231): the person's own account groups are a list to choose from (GET /groups/mine), the default
 * marked; choosing one checks it. Typing a name stays: while the list loads, when it fails or is empty, and for any
 * group not in it.
 */
import { useEffect, useLayoutEffect, useRef, useState } from "react"

import { Button } from "@/components/ui/button"
import { checkGenieOneEvalGroup, listMyGroups } from "@/lib/api"
import {
  ACT_AS_LABEL,
  ACT_AS_LEARN_MORE_URL,
  ACT_AS_PLAIN,
  groupCheckWords,
} from "@/lib/genie-one-eval-asking"
import type { GroupCheck, MyGroups } from "@/types"

const TYPE_OTHER = "\u0000type"  // the list's last option: type a group's name instead
export const CHOOSE_GROUP_TEXT = "Choose a group"
export const TYPE_OTHER_TEXT = "Another group: type its name…"
export const FROM_LIST_TEXT = "Choose from your groups"
export const DEFAULT_MARK = " (default)"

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
  /** The person's own groups (GET /groups/mine), injected by the tests. */
  listGroups?: () => Promise<MyGroups>
}

export function AskingGroupPicker({ onChecked, onEdit, onChecking, requireEligible, defaultName = "", check = checkGenieOneEvalGroup,
  listGroups = listMyGroups }: AskingGroupPickerProps) {
  const [name, setName] = useState(defaultName)
  const [mine, setMine] = useState<MyGroups | null>(null)
  // Typing until the list arrives (and for good once the person types, or the list fails or is empty).
  const [typing, setTyping] = useState(true)
  const touched = useRef(false)
  useEffect(() => {
    let live = true
    listGroups().then((list) => {
      if (!live || !list.groups.length) return
      setMine(list)
      const names = new Set(list.groups.map((g) => g.name))
      if (touched.current || (defaultName && !names.has(defaultName))) return
      setTyping(false)
      if (!defaultName && list.default && names.has(list.default)) setName(list.default)
    }, () => {})
    return () => { live = false }
  }, [listGroups, defaultName])
  const [result, setResult] = useState<GroupCheck | null>(null)
  const [failed, setFailed] = useState(false)
  const [busy, setBusy] = useState(false)
  const revision = useRef(0)
  // Closing the picker (including Keep this group) invalidates the check before it can notify its parent.
  useLayoutEffect(() => () => { revision.current++ }, [])

  const edit = (value: string) => {
    revision.current++
    setName(value)
    setBusy(false)
    setFailed(false)
    setResult(null)
    onEdit?.()
  }
  const run = async (value = name) => {
    const trimmed = value.trim()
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
      {!typing && mine ? (
        <label className="block text-sm">
          {CHOOSE_GROUP_TEXT}
          <select
            className="mt-1 block h-9 w-full min-w-0 rounded-lg border border-default bg-surface px-2 text-primary focus-visible:outline-accent"
            value={mine.groups.some((g) => g.name === name) ? name : ""}
            onChange={(event) => {
              const value = event.target.value
              if (value === TYPE_OTHER) {
                touched.current = true
                setTyping(true)
                edit("")
                return
              }
              edit(value)
              if (value) void run(value)
            }}
            data-testid="g1e-asking-group-select"
          >
            <option value="" disabled>{CHOOSE_GROUP_TEXT}</option>
            {mine.groups.map((g) => (
              <option key={g.group_id} value={g.name}>{g.name}{g.name === mine.default ? DEFAULT_MARK : ""}</option>
            ))}
            <option value={TYPE_OTHER}>{TYPE_OTHER_TEXT}</option>
          </select>
        </label>
      ) : (
        <label className="block text-sm">
          Name a group
          <input
            className="mt-1 block h-9 w-full min-w-0 rounded-lg border border-default bg-surface px-2 text-primary focus-visible:outline-accent"
            value={name}
            onChange={(event) => {
              touched.current = true
              edit(event.target.value)
            }}
            data-testid="g1e-asking-group-name"
          />
        </label>
      )}
      {typing && mine && (
        <button type="button" className="mr-3 text-sm text-accent underline-offset-4 hover:underline"
          onClick={() => { setTyping(false); edit(mine.groups.some((g) => g.name === name) ? name : "") }}
          data-testid="g1e-asking-group-from-list">{FROM_LIST_TEXT}</button>
      )}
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
