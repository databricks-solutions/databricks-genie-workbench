/**
 * CM-5 (a): Compare, the question panel's third view of the Path section (beside Strip and Map). The path as a flow through
 * the layers (PathFlow): what happened and what should have happened, in the one layer order, aligned column for
 * column. Each node opens a note: what happened, its grade and check, the cause, the fix, and the step in the strip. A
 * text view lists the same rows in words. Keyboard: every node is a button in tab order. Its own data: the repeat's
 * inventory, its sources lists and path, and the run's map for domains and sub-domains (not placed until the map is built).
 */
import { useLayoutEffect, useMemo, useRef, useState } from "react"
import type { Ref } from "react"
import { Button } from "@/components/ui/button"
import { getGenieOneEvalRunMap } from "@/lib/api"
import { checkLabel, reasonText } from "@/lib/genie-one-eval"
import { roleLabel, runLabel } from "@/lib/genie-one-eval-v2"
import { cn } from "@/lib/utils"
import type { ObservationView, QuestionDetail } from "@/types"
import { useLoad } from "../results/useLoad"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { KNOWLEDGE_SNIPPET_TEXT } from "../markdown-sources"
import { RelatedFixes, type FixNavigation } from "../questions/AnswerEvidence"
import { SOURCE_FACT_SENTENCE } from "../questions/source-words"
import {
  COMPARE_GRAPH, COMPARE_HELD_OUT, COMPARE_LEGEND, COMPARE_NONE_EXPECTED, COMPARE_NONE_USED, COMPARE_NOT_READABLE,
  COMPARE_NOTE_CAUSE, COMPARE_NOTE_CLOSE, COMPARE_NOTE_EXPECTED, COMPARE_NOTE_FIX, COMPARE_NOTE_GRADE, COMPARE_NOTE_HAPPENED,
  COMPARE_NOTE_NO_CAUSE, COMPARE_NOTE_NO_FIX, COMPARE_NOTE_NOT_ON_PATH, COMPARE_NO_ROWS, COMPARE_SHOW_STEP,
  COMPARE_SNIPPETS, COMPARE_SNIPPETS_NOTE, COMPARE_SNIPPET_NO_TEXT, COMPARE_TEXT, COMPARE_TEXT_TOGGLE, COMPARE_TOOLS_EXPECTED_NONE,
  COMPARE_TOOLS_OBSERVED_NONE, COMPARE_VIEW, GRADE_SENTENCE, WRONG_ORDER_SENTENCE, WRONG_ORDER_WORD,
} from "./compare-copy"
import { compareOf } from "./compare-model"
import type { CompareModel, CompareRow, CompareSide } from "./compare-model"
import { MAP_BANDS } from "./map-layers"
import { PathFlow } from "./PathFlow"
import { flowOfCompare, wordOf } from "./flow-model"

export interface PathCompareProps extends Partial<FixNavigation> {
  runId: string
  detail: QuestionDetail
  observation: ObservationView | null
  onForbidden: () => void
  /** Switches the Path section to its Strip, the replay step's view. */
  onShowStrip: () => void
}

export function PathCompare({ runId, detail, observation, onForbidden, onShowStrip, onOpenFix, onOpenFixes }: PathCompareProps) {
  const [load] = useLoad(`${runId}/map`, () => getGenieOneEvalRunMap(runId), onForbidden)
  const graph = load.status === "ready" ? load.data.graph : null
  const model = useMemo(() => compareOf(observation, detail, graph), [observation, detail, graph])
  const [picked, setPicked] = useState<string | null>(null)
  const [asText, setAsText] = useState(false)
  const pickedRow = model.rows.find((r) => picked?.startsWith(`${r.key}|`)) ?? null
  const pickedSide = pickedRow && picked ? (picked.endsWith("|e") ? pickedRow.expected : pickedRow.observed) : null
  const flow = useMemo(() => flowOfCompare(model), [model])
  const pick = (key: string) => setPicked(picked === key ? null : key)
  const pickedRef = useRef<HTMLButtonElement>(null)
  const noteRef = useRef<HTMLElement>(null)
  useLayoutEffect(() => {
    if (!picked || !noteRef.current) return
    noteRef.current.scrollIntoView?.({ block: "nearest" })
    // On short screens the whole note may not fit. Keep the focused source in view.
    pickedRef.current?.scrollIntoView?.({ block: "nearest" })
  }, [picked])
  const closeNote = () => {
    pickedRef.current?.focus()
    setPicked(null)
  }

  if (detail.run_id !== runId) {
    return <p className="text-secondary" role="alert">The question doesn't match this run.</p>
  }
  if (model.rows.length === 0 && model.snippets.length === 0) {
    return <p className="text-secondary" data-testid="g1e-compare-empty">{COMPARE_NO_ROWS}</p>
  }
  return (
    <div className="space-y-3" data-testid="g1e-compare">
      <div className={cn("inline-flex border border-default", RADIUS.control)} role="group" aria-label={COMPARE_TEXT_TOGGLE}>
        {([[false, COMPARE_GRAPH], [true, COMPARE_TEXT]] as const).map(([text, word], i) => (
          <button key={word} type="button" aria-pressed={asText === text} onClick={() => setAsText(text)}
            className={cn("px-2 py-0.5", TYPE.small, i > 0 && "border-l border-default", asText === text ? "bg-elevated font-medium text-primary" : "text-muted")}>
            {word}
          </button>
        ))}
      </div>
      {asText ? <CompareText model={model} /> : (
        <>
          <p className={cn("text-muted", TYPE.small)}>{COMPARE_LEGEND}</p>
          <PathFlow model={flow} picked={picked} pickedRef={pickedRef} onPick={pick} />
          <ToolsNotes model={model} />
          {pickedRow && pickedSide && (
            <NotePanel noteRef={noteRef} row={pickedRow} side={pickedSide} expected={picked?.endsWith("|e") ?? false} detail={detail}
              onOpenFix={onOpenFix} onOpenFixes={onOpenFixes} onShowStrip={onShowStrip} onClose={closeNote} />
          )}
        </>
      )}
      {model.snippets.length > 0 && (
        <section className="space-y-1" aria-labelledby="g1e-compare-snippets" data-testid="g1e-compare-snippets">
          <h4 id="g1e-compare-snippets" className="font-medium text-primary">{COMPARE_SNIPPETS}</h4>
          <p className={cn("text-muted", TYPE.small)}>{COMPARE_SNIPPETS_NOTE}</p>
          {model.snippets.some((s) => s.text == null) && <p className={cn("text-muted", TYPE.small)} data-testid="g1e-compare-snippet-no-text">{COMPARE_SNIPPET_NO_TEXT}</p>}
          <ul className="space-y-1">
            {model.snippets.map((s) => (
              <li key={s.key} className={cn("text-secondary", TYPE.small)} data-testid="g1e-compare-snippet">
                <span className="font-medium text-primary">{s.title ?? KNOWLEDGE_SNIPPET_TEXT}</span>
                {s.seq != null ? ` · step ${s.seq}` : ""}
                {s.text != null && <span className="line-clamp-2 block text-secondary" data-testid="g1e-compare-snippet-text">{s.text}</span>}
              </li>
            ))}
          </ul>
        </section>
      )}
    </div>
  )
}

/** The MCP and skill lines: not observable yet on either side, said once each. */
function ToolsNotes({ model }: { model: CompareModel }) {
  if (model.observedTools && model.expectedTools) return null
  return (
    <div className={cn("space-y-0.5 text-muted", TYPE.small)}>
      <p data-testid="g1e-compare-tools-observed">{model.observedTools ? "" : COMPARE_TOOLS_OBSERVED_NONE}</p>
      <p data-testid="g1e-compare-tools-expected">{model.expectedTools ? "" : COMPARE_TOOLS_EXPECTED_NONE}</p>
    </div>
  )
}

function NotePanel({ noteRef, row, side, expected, detail, onOpenFix, onOpenFixes, onShowStrip, onClose }: Partial<FixNavigation> & {
  noteRef: Ref<HTMLElement>
  row: CompareRow
  side: CompareSide
  /** The right-hand node: what the question expected, not what the answer did. */
  expected: boolean
  detail: QuestionDetail
  onShowStrip: () => void
  onClose: () => void
}) {
  const diagnosis = detail.diagnosis
  const isCause = row.grade === "missing" || row.grade === "failed" || row.grade === "extra_out"
  const openOne = onOpenFix ?? (onOpenFixes && ((id: string) => onOpenFixes([id])))
  const reason = row.reason ? reasonText(row.reason) ?? row.reason : null
  return (
    <section ref={noteRef} className={cn("scroll-my-3 space-y-2 border border-default p-3", RADIUS.card)} aria-label={`Note: ${side.label}`} data-testid="g1e-compare-note">
      <div className="flex items-start justify-between gap-2">
        <h4 className="font-medium text-primary">{side.label}</h4>
        <Button variant="secondary" size="sm" onClick={onClose}>{COMPARE_NOTE_CLOSE}</Button>
      </div>
      <dl className={cn("grid grid-cols-[auto_minmax(0,1fr)] gap-x-3 gap-y-1", TYPE.small)}>
        <dt className="text-muted">{COMPARE_NOTE_HAPPENED}</dt>
        <dd className="text-secondary">
          {expected ? COMPARE_NOTE_EXPECTED
            : side.seq != null
              ? [`Step ${side.seq}`, side.pathKind, side.at ? runLabel(side.at) : null].filter(Boolean).join(" · ")
              : COMPARE_NOTE_NOT_ON_PATH}
        </dd>
        <dt className="text-muted">{COMPARE_NOTE_GRADE}</dt>
        <dd className="text-secondary">{wordOf(row)}. {row.fact != null ? SOURCE_FACT_SENTENCE[row.fact] : GRADE_SENTENCE[row.grade]}{row.heldOut ? ` ${COMPARE_HELD_OUT}` : ""}</dd>
        {row.checkId && (
          <>
            <dt className="text-muted">Check</dt>
            <dd className="text-secondary">{checkLabel(row.checkId)}{reason ? `: ${reason}` : ""}</dd>
          </>
        )}
        {row.wrongOrder && (
          <>
            <dt className="text-muted">Order</dt>
            <dd className="text-secondary">{WRONG_ORDER_SENTENCE}</dd>
          </>
        )}
        {side.unreadable && (
          <>
            <dt className="text-muted">Read</dt>
            <dd className="text-secondary">{COMPARE_NOT_READABLE}</dd>
          </>
        )}
        {(!diagnosis || isCause) && (
          <>
            <dt className="text-muted">{COMPARE_NOTE_CAUSE}</dt>
            <dd className="text-secondary">
              {diagnosis ? `${diagnosis.category_label} · Owner: ${roleLabel(diagnosis.owner_role)}` : COMPARE_NOTE_NO_CAUSE}
            </dd>
          </>
        )}
        <dt className="text-muted">{COMPARE_NOTE_FIX}</dt>
        <dd className="text-secondary">
          {detail.redaction ? "Suggested changes are hidden for this question."
            : !detail.recommendation_ids.some((id) => id.trim()) ? COMPARE_NOTE_NO_FIX
            : openOne ? <RelatedFixes detail={detail} testId="g1e-compare-open-fix" onOpenFix={openOne} onOpenFixes={onOpenFixes} />
            : "See this run’s Fixes."}
        </dd>
      </dl>
      <div className="flex flex-wrap gap-2">
        {side.seq != null && <Button variant="secondary" size="sm" onClick={onShowStrip}>{COMPARE_SHOW_STEP}</Button>}
      </div>
    </section>
  )
}

/** The same rows in words, in the layer order: the accessible alternative to the flow. */
function CompareText({ model }: { model: CompareModel }) {
  return (
    <ol className={cn("space-y-1 text-secondary", TYPE.small)} aria-label={COMPARE_VIEW} data-testid="g1e-compare-text">
      {model.rows.map((row) => {
        const band = MAP_BANDS[row.band]?.label ?? ""
        const expected = row.expected ? `${row.expected.label} expected` : COMPARE_NONE_EXPECTED.toLowerCase()
        const action = row.observed?.line?.observed_by === "citation" ? "cited" : "used"
        const observed = row.observed ? `${row.observed.label} ${action}` : COMPARE_NONE_USED.toLowerCase()
        const step = row.observed?.seq != null ? `, step ${row.observed.seq}` : ""
        const reason = row.reason && (row.checkId || !row.fact) ? reasonText(row.reason) ?? row.reason : null
        return (
          <li key={row.key}>
            {`${band}: ${expected}; ${observed}${step}. ${row.wrongOrder ? `${WRONG_ORDER_WORD}. ` : ""}${wordOf(row)}${row.checkId ? `, ${checkLabel(row.checkId)}` : ""}${reason ? `: ${reason}` : ""}.`}
          </li>
        )
      })}
      {model.snippets.map((s) => (
        <li key={s.key}>{`${COMPARE_SNIPPETS}: ${s.title ?? KNOWLEDGE_SNIPPET_TEXT}${s.text != null ? `, "${s.text}"` : ""}${s.seq != null ? `, step ${s.seq}` : ""}.`}</li>
      ))}
    </ol>
  )
}
