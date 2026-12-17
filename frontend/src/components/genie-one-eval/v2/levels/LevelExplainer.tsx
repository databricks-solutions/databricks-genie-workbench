/**
 * "What is this based on?" (AC-WI-UX2-22.1 to 22.4): one explainer, opened from one link on every screen that
 * shows a level. Its words are the glossary's (`genie-one-eval-glossary.ts`), in three groups kept apart: the levels
 * of ground truth, the labels that aren't levels, and what can happen to a question.
 */
import { useState } from "react"
import { Button } from "@/components/ui/button"
import { glossaryEntry } from "@/lib/genie-one-eval-glossary"
import type { GlossaryEntry } from "@/lib/genie-one-eval-glossary"
import { cn } from "@/lib/utils"
import { Dialog } from "../shell/Dialog"
import { TYPE } from "../shell/visual-tokens"
import { LEVELS } from "../benchmark/answer-key"
import { LevelMarker } from "./LevelMarker"

export const EXPLAINER_TITLE = "What is this based on?"
export const READY_LINE = "Ready: the question can run without further approval. It may still be skipped or left out of the score."

const GROUP = { levels: "Ground truth levels", notLevels: "Not levels", happens: "What can happen to a question" } as const
const NOT_LEVELS = ["handoff_check", "not_scored"] as const
const HAPPENS = ["set_aside", "rejected", "retired", "held_out"] as const
const CHECK = {
  certified: "Check that it’s the right metric for the question.",
  defined: "Check that the owner’s filters and dates match what you mean.",
  inferred: "Verify the rule first. For net sales, does the calculation subtract refunds? Approval doesn’t change the level.",
}

function entryOf(key: string): GlossaryEntry {
  const entry = glossaryEntry(key)
  if (entry == null) throw new Error(`no glossary entry for ${key}`)
  return entry
}

function Term({ entry }: { entry: GlossaryEntry }) {
  return (
    <>
      <strong className="text-primary">{entry.term}.</strong> {entry.explanation}
    </>
  )
}

/** The explainer's panel: the three groups, each a labelled section. */
export function LevelExplainer({ onClose }: { onClose: () => void }) {
  return (
    <Dialog
      title={EXPLAINER_TITLE}
      onClose={onClose}
      scrollable
      testId="g1e-level-explainer"
      footer={<Button variant="secondary" size="sm" onClick={onClose} data-testid="g1e-level-explainer-close">Close</Button>}
    >
      <section data-testid="g1e-level-group" data-group="levels" className="space-y-2">
        <h3 className={cn("font-semibold text-primary", TYPE.small)}>{GROUP.levels}</h3>
        <p className={TYPE.small}>{entryOf("key_strength").explanation}.</p>
        <p className={cn(TYPE.small, "font-medium text-primary")}>
          A question marked Ready needs no approval. Approve a pattern only if the rule fits every question it covers. If unsure, leave it waiting.
        </p>
        <ol>
          {LEVELS.map((level) => (
            <li key={level} data-testid="g1e-level-ladder-row" data-level={level}
              className={cn("grid items-start gap-x-3 gap-y-1 border-b border-default py-2 sm:grid-cols-[6rem_1fr]", TYPE.small)}>
              <span><LevelMarker word={level} /></span>
              <div className="min-w-0 space-y-1">
                <p>{entryOf(level).explanation}.</p>
                <p className="font-medium text-primary">{CHECK[level]}</p>
              </div>
            </li>
          ))}
        </ol>
        <p className={TYPE.small} data-testid="g1e-level-headline">{entryOf("certified_or_defined").explanation}</p>
      </section>
      <details className="space-y-3">
        <summary tabIndex={0} className={cn("cursor-pointer py-1 font-medium text-accent", TYPE.small)}>Other checks and question statuses</summary>
        <section data-testid="g1e-level-group" data-group="not-levels" className="space-y-2">
          <h3 className={cn("font-semibold text-primary", TYPE.small)}>{GROUP.notLevels}</h3>
          <ul className="space-y-1">
            {NOT_LEVELS.map((key) => (
              <li key={key} data-testid="g1e-level-not-line" data-key={key} className={TYPE.small}><Term entry={entryOf(key)} /></li>
            ))}
          </ul>
        </section>
        <section data-testid="g1e-level-group" data-group="happens" className="space-y-2">
          <h3 className={cn("font-semibold text-primary", TYPE.small)}>{GROUP.happens}</h3>
          <ul className="space-y-1">
            <li data-testid="g1e-level-happens-line" data-state="ready" className={TYPE.small}>{READY_LINE}</li>
            {HAPPENS.map((key) => (
              <li key={key} data-testid="g1e-level-happens-line" data-state={key} className={TYPE.small}><Term entry={entryOf(key)} /></li>
            ))}
          </ul>
        </section>
      </details>
    </Dialog>
  )
}

/** The same link opens the explainer on every level screen. */
export function LevelExplainerLink() {
  const [open, setOpen] = useState(false)
  return (
    <>
      <Button variant="link" size="sm" className="h-auto min-h-7 max-w-full whitespace-normal px-0" onClick={() => setOpen(true)} data-testid="g1e-level-explainer-open">
        {EXPLAINER_TITLE}
      </Button>
      {open && <LevelExplainer onClose={() => setOpen(false)} />}
    </>
  )
}
