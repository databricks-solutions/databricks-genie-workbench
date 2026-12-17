/**
 * The Question panel opened from the Benchmark: the same panel as the Run screen's, on a
 * benchmark item rather than a run's answer. It shows the question, what Genie One should do, and the calculation
 * if available. What the Benchmark adds (the ground truth level and its basis, its Pattern with its count,
 * Approve pattern and Reject pattern) is the opener's, passed as `adds`. On close, focus goes back to the closed
 * question's row (J and K may have moved past the one that opened it), else to whatever opened the panel.
 */
import { useCallback, useRef, useState } from "react"
import type { ReactNode } from "react"
import { SqlCodeBlock } from "@/components/SqlCodeBlock"
import { cn } from "@/lib/utils"
import type { BenchmarkExpect, BenchmarkItem } from "@/types"
import { isRetired, isSetAside } from "../benchmark/benchmark-view"
import { TYPE } from "../shell/visual-tokens"
import { QuestionPanelFrame } from "./QuestionPanelFrame"

const EXPECT_TEXT: Readonly<Record<BenchmarkExpect, string>> = {
  answer: "Genie One should answer it.",
  partial: "Genie One should answer the part the data holds and say what it can't answer.",
  refusal: "Genie One should decline it.",
  clarify: "Genie One should ask which meaning was intended.",
  no_data: "Genie One should say the data doesn't hold this.",
}

export interface BenchmarkQuestionPanelProps {
  item: BenchmarkItem
  /** 1-based place in the order J and K step through; null when the question isn't in it. */
  position: { index: number; total: number } | null
  /** What the Benchmark adds, below the question. */
  adds?: ReactNode
  /** The focusable control in the opener's row for a question, if that row is on screen. */
  rowFor?: (itemId: string) => HTMLElement | null
  onPrev: () => void
  onNext: () => void
  onClose: () => void
  /** The caller isn't an owner of the scope, so the calculation reads Hidden. */
  keysHidden?: boolean
}

export function BenchmarkQuestionPanel({ item, position, adds, rowFor, onPrev, onNext, onClose, keysHidden = false }: BenchmarkQuestionPanelProps) {
  const heading = useRef<HTMLHeadingElement>(null)
  // Read while rendering the panel's first frame, before its heading takes focus.
  const [opener] = useState(() => (document.activeElement instanceof HTMLElement ? document.activeElement : null))
  const close = useCallback(() => {
    const closed = item.item_id
    onClose()
    requestAnimationFrame(() => {
      const target = rowFor?.(closed) ?? (opener?.isConnected ? opener : null)
      target?.focus()
    })
  }, [item.item_id, onClose, opener, rowFor])
  const sql = item.golden_route?.sql ?? null
  // The Benchmark's words: retired was taken out of the set; set aside never qualified.
  const meta = [item.holdout ? "Held out" : null, isRetired(item) ? "Retired" : isSetAside(item) ? "Set aside" : null].filter(Boolean)
  return (
    <QuestionPanelFrame questionId={item.item_id} position={position} page={false} state="ready" headingRef={heading}
      onPrev={onPrev} onNext={onNext} onClose={close}>
      <header className="space-y-1">
        <h2 ref={heading} tabIndex={-1} id="g1e-panel-title" className={cn(TYPE.h2, "outline-none")} data-testid="g1e-panel-title">
          {item.question}
        </h2>
        {meta.length > 0 && <p className={cn("text-muted", TYPE.small)} data-testid="g1e-panel-meta">{meta.join(" · ")}</p>}
      </header>
      <section data-testid="g1e-panel-expect" data-section="expect" data-expect={item.expect}>
        <p className="text-primary">{EXPECT_TEXT[item.expect]}</p>
      </section>
      {adds != null && <section data-testid="g1e-panel-benchmark" data-section="benchmark">{adds}</section>}
      {keysHidden ? (
        <section className="text-muted" data-testid="g1e-panel-key-sql" data-section="key" data-hidden="true">Hidden</section>
      ) : sql != null && (
        <section data-testid="g1e-panel-key-sql" data-section="key">
          <SqlCodeBlock code={sql} maxLines={12} label="Calculation" />
        </section>
      )}
    </QuestionPanelFrame>
  )
}
