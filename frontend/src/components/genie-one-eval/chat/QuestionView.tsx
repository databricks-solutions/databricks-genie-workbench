/**
 * Polish item 4: a run answer's Open, in Chat. Lane Q's question workspace, as the Run screen mounts it
 * (RunQuestionWorkspace, with its ground-truth seam), as a full view over the chat. The chat stays mounted beneath it,
 * so its live cards and their answers are there on the way back. Back returns the focus to the Open that opened it.
 */
import { lazy, Suspense, useEffect, useRef } from "react"
import { Card } from "@/components/genie-one-eval/v2/shell/visual"
import { TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { cn } from "@/lib/utils"
import { BACK_TO_CHAT_TEXT, OPENING_QUESTION_TEXT } from "./chat-copy"
import { FIELD_FOCUS } from "./field-focus"
import type { LiveAskClient } from "./live-ask"
import type { OpenedQuestion } from "./RunAnswers"

const RunQuestionWorkspace = lazy(() => import("@/components/genie-one-eval/v2/questions/RunQuestionWorkspace")
  .then((m) => ({ default: m.RunQuestionWorkspace })))
const QuestionPathMap = lazy(() => import("@/components/genie-one-eval/v2/pathmap/QuestionPathMap")
  .then((m) => ({ default: m.QuestionPathMap })))

export function QuestionView({ open, client, onOpenQuestion, onBack, onOpenFixes, onForbidden }: {
  open: OpenedQuestion
  client: Pick<LiveAskClient, "verdict" | "current">
  /** Previous and Next, within the same run. */
  onOpenQuestion: (open: OpenedQuestion) => void
  onBack: () => void
  onOpenFixes: (ids: readonly string[]) => void
  onForbidden: () => void
}) {
  // The view takes the focus when it opens, so Tab goes on into the workspace, its own Back first (lane M7's backLabel).
  const view = useRef<HTMLDivElement>(null)
  useEffect(() => { view.current?.focus() }, [])
  const { detail, questionId } = open
  const runId = detail.run.run_id
  return (
    <Card className="space-y-3" data-testid="g1e-chat-question-view">
      <div ref={view} tabIndex={-1} role="region" className={FIELD_FOCUS}
        aria-label={detail.questions.find((q) => q.question_id === questionId)?.question} data-testid="g1e-chat-question-region">
      <Suspense fallback={<p className={cn(TYPE.small, "text-muted")} role="status">{OPENING_QUESTION_TEXT}</p>}>
        <RunQuestionWorkspace
          run={detail.run}
          runId={runId}
          questionId={questionId}
          questions={detail.questions}
          stopped={detail.run.status !== "succeeded"}
          evalIdentity={detail.run.eval_identity ?? null}
          onOpenQuestion={(id) => onOpenQuestion({ detail, questionId: id })}
          onBack={onBack}
          backLabel={BACK_TO_CHAT_TEXT}
          onOpenFix={(id) => onOpenFixes([id])}
          onOpenFixes={onOpenFixes}
          onForbidden={onForbidden}
          client={client}
          pathMap={QuestionPathMap}
        />
      </Suspense>
      </div>
    </Card>
  )
}
