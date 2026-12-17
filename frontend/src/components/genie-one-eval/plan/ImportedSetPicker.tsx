import { useState } from "react"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import type { ImportedSets, QuestionSetInfo } from "@/types"
import { TermText } from "../v2/shell/Term"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"
import { PlanDisclosure } from "./PlanDisclosure"
import { IMPORTED_KINDS, IMPORTED_KIND_TEXT, addableSetsOf, importedSetLineText } from "./plan-view"

/** The mock's line: each kind named with its ⓘ, and the file format. */
export const IMPORTED_NOTE_TEXT = "one per kind: What we want or Must never break · a YAML file"
export const NO_SET_TO_ADD_TEXT = "No question set to add: each one is already here, unreadable, or has no kind."
export const SETS_UNREAD_TEXT = "Couldn't list the question sets."

export interface ImportedSetPickerProps {
  /** listQuestionSets' reply, or null when it couldn't be read. */
  sets: readonly QuestionSetInfo[] | null
  /** The list is still being read: the lines show, and Add waits for it. */
  loading?: boolean
  value: ImportedSets
  onChange: (next: ImportedSets) => void
  /** Choosing a set can interrupt a pending launch; only Add changes the saved selection. */
  onDraftChange?: () => void
  disabled?: boolean
}

/**
 * "Imported question set (optional)" (ux-spec Screen 2, step 3): at most one set per kind, each
 * line as the Benchmark shows it. The plan saves them as its imported_sets (api 1.43).
 */
export function ImportedSetPicker({ sets: read, loading = false, value, onChange, onDraftChange, disabled = false }: ImportedSetPickerProps) {
  const [adding, setAdding] = useState(false)
  const [choice, setChoice] = useState("")
  const sets = loading ? [] : read
  const addable = sets == null ? [] : addableSetsOf(sets, value)
  const full = IMPORTED_KINDS.every((kind) => value[kind] != null)
  const selected = IMPORTED_KINDS.filter((kind) => value[kind] != null).map((kind) => importedSetLineText(kind, value[kind]))
  const add = () => {
    const set = addable.find((s) => s.ref === choice)
    if (set == null) return
    onChange({ ...value, [set.kind]: set })
    setAdding(false)
    setChoice("")
  }
  const choices = (
    <>
      <ul className="space-y-1">
        {IMPORTED_KINDS.map((kind) => {
          const set = value[kind]
          return (
            <li key={kind} className="flex min-w-0 flex-wrap items-center gap-2 text-secondary" data-testid="g1e-plan-imported-line" data-kind={kind}>
              <span className="min-w-0 wrap-anywhere">{importedSetLineText(kind, set)}</span>
              {set != null && (
                <Button
                  variant="link"
                  size="sm"
                  className="px-0"
                  onClick={() => onChange({ ...value, [kind]: null })}
                  disabled={disabled}
                  aria-label={`Remove ${IMPORTED_KIND_TEXT[kind]}`}
                  data-testid={`g1e-plan-imported-remove-${kind}`}
                >
                  Remove
                </Button>
              )}
            </li>
          )
        })}
      </ul>
      {sets != null && !full && !adding && (
        <Button variant="secondary" size="sm" onClick={() => setAdding(true)} disabled={disabled || addable.length === 0} data-testid="g1e-plan-imported-add">+ Add</Button>
      )}
      {adding && addable.length > 0 && (
        <div className="flex flex-wrap items-center gap-2">
          <select
            value={choice}
            onChange={(e) => { onDraftChange?.(); setChoice(e.target.value) }}
            disabled={disabled}
            aria-label="A question set to import"
            className={cn("h-9 min-w-0 max-w-full border border-default bg-surface px-2 text-primary focus-visible:outline-accent", RADIUS.control, TYPE.small)}
            data-testid="g1e-plan-imported-select"
          >
            <option value="">Choose a question set</option>
            {addable.map((set) => <option key={set.ref} value={set.ref}>{importedSetLineText(set.kind, set)}</option>)}
          </select>
          <Button variant="secondary" size="sm" onClick={add} disabled={disabled || choice === ""} data-testid="g1e-plan-imported-confirm">Add</Button>
          <Button variant="ghost" size="sm" onClick={() => { setAdding(false); setChoice("") }} disabled={disabled} data-testid="g1e-plan-imported-cancel">Cancel</Button>
        </div>
      )}
    </>
  )
  return (
    <>
      <PlanDisclosure id="g1e-plan-imports-details" label="Imported question sets" note={selected.join(" · ") || "Optional"}>
        <section className="min-w-0 space-y-2" aria-label="Imported question sets" data-testid="g1e-plan-imported">
          <p className={cn("text-secondary", TYPE.small)}><TermText>{IMPORTED_NOTE_TEXT}</TermText></p>
          <p className={cn("text-secondary", TYPE.small)}>Imported questions are separate from the planned counts and estimate.</p>
          {choices}
          {sets != null && !loading && !full && addable.length === 0 && (
            <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-plan-imported-none">{NO_SET_TO_ADD_TEXT}</p>
          )}
        </section>
      </PlanDisclosure>
      {loading && <p className={cn("pb-2 text-muted", TYPE.small)} role="status">Loading question sets…</p>}
      {sets == null && <p className={cn("pb-2 text-secondary", TYPE.small)} role="status" data-testid="g1e-plan-imported-unread">{SETS_UNREAD_TEXT}</p>}
    </>
  )
}
