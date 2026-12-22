import { useEffect, useState } from "react"
import { Play } from "lucide-react"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { Checkbox } from "@/components/ui/checkbox"
import { Input } from "@/components/ui/input"
import { Skeleton } from "@/components/ui/skeleton"
import {
  CLEAR_HISTORY_ADMIN_ONLY_TEXT,
  CLEAR_HISTORY_LABEL,
  CLEAR_HISTORY_OFF_TEXT,
  DEFAULT_REPEATS,
  START_UPSTREAM_NOTE,
  errorMessage,
  estimateText,
  hasVersionLabel,
  isUpstream,
  parseRepeats,
} from "@/lib/genie-one-eval"
import type { AskingGroupChoice, QuestionSetInfo } from "@/types"
import { getAskingGroupChoice } from "@/lib/api"
import { askingLineWords } from "@/lib/genie-one-eval-asking"
import { StartRefusalBlock } from "./v2/new-scope/GrantBlock"
import { AskingGroupPicker } from "./AskingGroupPicker"
import { SETUP_CHECKLIST_ID } from "./SetupChecklist"
import { UpstreamError } from "./UpstreamError"

export const LAUNCH_PANEL_ID = "g1e-launch"

interface RunLaunchPanelProps {
  questionSets: QuestionSetInfo[]
  loading: boolean
  /** The `GET /question-sets` error, if it failed. */
  loadError: unknown
  /** `can_start` from `GET /config`. */
  canStart: boolean
  starting: boolean
  /** The last `POST /runs` error: a 502 gets the shared Upstream state. */
  startError: unknown
  /** Copy for a non-502 start error (missing grants, validation). */
  startErrorText: string | null
  /** The 409 or 403 that refused `clear_history: false` (openapi 1.9, 1.10); shows under the box. */
  clearHistoryErrorText?: string | null
  /** `caller_is_admin` from `GET /config` (openapi 1.10): only an admin may uncheck the box. */
  callerIsAdmin?: boolean
  onRetry: () => void
  /** `askingGroup` is the group the person named and checked in the picker; absent, the server chooses. */
  onStart: (ref: string, repeats: number, clearHistory: boolean, askingGroup?: string) => void
  /** Opens Setup and access when it's a route of its own; else the link is to the checklist on this page. */
  onOpenSetup?: () => void
}

function setLabel(set: QuestionSetInfo): string {
  if (set.error) return `${set.name} (invalid: ${set.error})`
  // A YAML version's name carries its version; the digest would be a second "v" (api 1.13).
  if (hasVersionLabel(set.name)) return `${set.name} · ${set.question_count ?? 0} questions`
  const parts = [set.version ? `v ${set.version.slice(0, 8)}` : null, `${set.question_count ?? 0} questions`]
  return `${set.name} (${parts.filter(Boolean).join(", ")})`
}

/**
 * New run: question set, repeats (default 2), the Proposed estimate,
 * and the history-clearing box, checked by default.
 */
export function RunLaunchPanel({
  questionSets, loading, loadError, canStart, starting, startError, startErrorText, clearHistoryErrorText = null, callerIsAdmin = false, onRetry, onStart, onOpenSetup,
}: RunLaunchPanelProps) {
  const valid = questionSets.filter((s) => !s.error)
  const [chosenRef, setChosenRef] = useState<string | null>(null)
  const [repeatsInput, setRepeatsInput] = useState(String(DEFAULT_REPEATS))
  const [unchecked, setUnchecked] = useState(false)
  // Anyone but an admin always clears: the box stays checked and disabled,
  // even if it was unchecked before caller_is_admin turned false.
  const clearHistory = !(callerIsAdmin && unchecked)
  const selected = valid.find((s) => s.ref === chosenRef) ?? valid[0] ?? null
  const parsedRepeats = parseRepeats(repeatsInput)
  const repeatsValid = parsedRepeats != null
  const repeats = parsedRepeats ?? 0
  // One eligibility rule for Start run and the 502 Start again: a recheck that
  // sets can_start false blocks both.
  const eligible = canStart && selected != null && repeatsValid
  const [askingGroup, setAskingGroup] = useState<string | null>(null)
  // 2026-12-22: the group the start would ask as when none is chosen here (GET /asking-group): with none, Start run
  // waits for a group instead of the start refusing it (409 no_asking_group). A failed read leaves it to the server.
  const [choice, setChoice] = useState<{ ref: string; value: AskingGroupChoice | null } | null>(null)
  const selectedRef = selected?.ref ?? null
  useEffect(() => {
    if (!selectedRef) return
    let live = true
    getAskingGroupChoice(selectedRef).then((value) => { if (live) setChoice({ ref: selectedRef, value }) }, () => {})
    return () => { live = false }
  }, [selectedRef])
  const known = choice && choice.ref === selectedRef ? choice : null
  const noGroup = known != null && known.value == null && !askingGroup
  const startDisabled = !eligible || starting || noGroup
  const submit = () => {
    if (!eligible || starting || !selected || noGroup) return
    if (askingGroup) onStart(selected.ref, repeats, clearHistory, askingGroup)
    else onStart(selected.ref, repeats, clearHistory)
  }

  return (
    <Card id={LAUNCH_PANEL_ID} className="p-5" data-testid="g1e-launch">
      <h2 className="text-base font-semibold text-primary">New run</h2>
      {loading ? (
        <div className="mt-4 space-y-3" aria-busy="true">
          <Skeleton className="h-10 w-full max-w-md" />
          <Skeleton className="h-10 w-24" />
        </div>
      ) : isUpstream(loadError) ? (
        <div className="mt-3">
          <UpstreamError detail={errorMessage(loadError, "")} onRetry={onRetry} testId="g1e-launch-upstream" />
        </div>
      ) : loadError ? (
        <div className="mt-3 flex items-center gap-3" data-testid="g1e-launch-error">
          <p className="text-sm text-secondary">Couldn't load question sets. {errorMessage(loadError, "")}</p>
          <Button variant="secondary" size="sm" onClick={onRetry}>Try again</Button>
        </div>
      ) : questionSets.length === 0 ? (
        <p className="mt-3 text-sm text-secondary" data-testid="g1e-launch-empty">
          No question sets found in the configured volume.
        </p>
      ) : (
        <div className="mt-4 grid gap-4 sm:grid-cols-[8rem_1fr] sm:items-center">
          <label htmlFor="g1e-launch-set" className="text-sm font-medium text-secondary">Question set</label>
          <select
            id="g1e-launch-set"
            data-testid="g1e-launch-set"
            className="h-10 w-full max-w-md rounded-lg border border-default bg-surface px-3 text-sm text-primary"
            value={selected?.ref ?? ""}
            onChange={(e) => setChosenRef(e.target.value)}
          >
            {questionSets.map((set) => (
              <option key={set.ref} value={set.ref} disabled={Boolean(set.error)}>{setLabel(set)}</option>
            ))}
          </select>
          <label htmlFor="g1e-launch-repeats" className="text-sm font-medium text-secondary">Repeats</label>
          <Input
            id="g1e-launch-repeats"
            data-testid="g1e-launch-repeats"
            type="number"
            min={1}
            step={1}
            className="w-24"
            value={repeatsInput}
            onChange={(e) => setRepeatsInput(e.target.value)}
          />
          <span className="text-sm font-medium text-secondary">Estimate</span>
          <p className="text-sm text-primary" data-testid="g1e-launch-estimate">
            {selected && repeatsValid
              ? <>Estimate (Proposed): {estimateText(selected.question_count ?? 0, repeats)}</>
              : "Estimate (Proposed): pick a question set and at least 1 repeat"}
          </p>
          <div className="sm:col-start-2">
            <label className="flex items-center gap-2 text-sm text-primary">
              <Checkbox
                checked={clearHistory}
                disabled={!callerIsAdmin}
                onCheckedChange={(checked) => setUnchecked(!checked)}
                aria-describedby="g1e-launch-clear-history-note"
                data-testid="g1e-launch-clear-history"
              />
              {CLEAR_HISTORY_LABEL}
            </label>
            <div id="g1e-launch-clear-history-note">
              {!callerIsAdmin && (
                <p className="mt-1 text-sm text-muted" data-testid="g1e-launch-clear-history-admin-only">{CLEAR_HISTORY_ADMIN_ONLY_TEXT}</p>
              )}
              {!clearHistory && (
                <p className="mt-1 text-sm text-secondary" data-testid="g1e-launch-clear-history-off">{CLEAR_HISTORY_OFF_TEXT}</p>
              )}
              {clearHistoryErrorText && (
                <p className="mt-1 text-sm text-danger" role="alert" data-testid="g1e-launch-clear-history-refused">{clearHistoryErrorText}</p>
              )}
            </div>
          </div>
        </div>
      )}
      <div className="mt-4 flex flex-wrap items-center justify-end gap-3">
        {/* While the setup checklist loads, canStart isn't known yet: no "Setup needed" link. */}
        {!loading && !canStart && (onOpenSetup ? (
          <button type="button" onClick={onOpenSetup} className="text-sm text-accent underline-offset-4 hover:underline" data-testid="g1e-launch-setup-link">
            Setup needed: see the setup checklist
          </button>
        ) : (
          <a href={`#${SETUP_CHECKLIST_ID}`} className="text-sm text-accent underline-offset-4 hover:underline" data-testid="g1e-launch-setup-link">
            Setup needed: see the setup checklist
          </a>
        ))}
        {known && (
          <p className="w-full text-sm text-secondary" role="status" data-testid="g1e-launch-asking-line">
            {askingLineWords(known.value, askingGroup)}
          </p>
        )}
        <AskingGroupPicker key={known?.value?.name ?? ""} defaultName={known?.value?.name ?? ""}
          onChecked={(check) => setAskingGroup(check.name)} onEdit={() => setAskingGroup(null)} />
        {startErrorText && <p className="text-sm text-danger" role="alert" data-testid="g1e-launch-start-error">{startErrorText}</p>}
        {/* L2b (step 2): a refusal for the asking group shows the whole run block, as the Access step does. */}
        <StartRefusalBlock error={startError} />
        {/* W49 (FX-15): Start run is off while the setup check runs; the reason sits beside it. */}
        {!starting && loading && (
          <p className="text-sm text-secondary" role="status" data-testid="g1e-launch-start-reason">Checking setup…</p>
        )}
        <Button
          onClick={submit}
          disabled={startDisabled}
          data-testid="g1e-runs-start"
        >
          <Play className="mr-1.5 h-4 w-4" aria-hidden />
          {starting ? "Starting..." : "Start run"}
        </Button>
      </div>
      {isUpstream(startError) && (
        <div className="mt-3">
          <UpstreamError
            detail={errorMessage(startError, "")}
            note={START_UPSTREAM_NOTE}
            onRetry={submit}
            retryLabel="Start again"
            retrying={starting}
            retryDisabled={!eligible}
            testId="g1e-launch-start-upstream"
          />
        </div>
      )}
    </Card>
  )
}
