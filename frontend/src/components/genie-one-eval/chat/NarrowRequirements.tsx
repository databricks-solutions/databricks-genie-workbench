/**
 * Task 5 (Option B): narrow accidental requirements on eligible authored single questions in Chat and DraftPanel.
 * - Shows "What the next run will check" accurately reflecting P/scorers/facts.py:213-216 (both facts and expected
 *   answer are checked when both are present).
 * - Offers explicit "Edit expected answer" and "Use only these facts" (explicit confirmation + Cancel, showing the
 *   exact prose that will no longer be graded, requiring >=1 retained fact, sending explicit `"expected_answer": null`
 *   while preserving expected_sources and expected_tools, never auto-trimming or inventing quotes).
 */
import { useState } from "react"
import { Button } from "@/components/ui/button"
import { EXPECTED_ANSWER_MAX_CHARS, capFacts } from "@/lib/genie-one-eval-bounds"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { cn } from "@/lib/utils"
import type { DraftQuestion } from "@/types"
import { isConversation } from "./conversation"
import { FIELD_FOCUS } from "./field-focus"
import type { DraftActions } from "./useDraft"

const linesOf = (text: string) => text.split("\n").map((f) => f.trim()).filter(Boolean)

function nextRunCheckSummary(expectedAnswer: string | null | undefined, factsCount: number): string {
  const hasAnswer = Boolean(expectedAnswer?.trim())
  if (factsCount > 0 && hasAnswer) {
    return "The next run checks your facts and the saved answer. Remove details you don't want to require."
  }
  if (factsCount > 0) {
    return "Facts only. The next run checks your expected facts (no saved prose answer)."
  }
  if (hasAnswer) {
    return "Expected answer. An AI judge compares the answer with this saved answer."
  }
  return "Without expected facts or an expected answer, this question won't have an answer score."
}

export function NarrowRequirements({ question, draft, disabled = false }: {
  question: DraftQuestion
  draft: DraftActions
  disabled?: boolean
}) {
  const [mode, setMode] = useState<"idle" | "edit" | "facts-only">("idle")
  const [answerText, setAnswerText] = useState(question.expected_answer ?? "")
  const [factsText, setFactsText] = useState(question.expected_facts.join("\n"))
  const [saving, setSaving] = useState(false)
  const [savedNotice, setSavedNotice] = useState<string | null>(null)

  // Eligible authored single questions only: never generated items or conversations.
  if (question.origin === "generated" || isConversation(question)) return null

  const hasAnswer = Boolean(question.expected_answer?.trim())
  const factsCount = question.expected_facts.length
  const busy = disabled || draft.busy || saving
  const retainedFacts = linesOf(factsText)
  const failure = draft.problemAt === `answer:${question.id}` || draft.problemAt === `fact:${question.id}`
    ? draft.problem : null

  const openEdit = () => {
    setAnswerText(question.expected_answer ?? "")
    setSavedNotice(null)
    setMode("edit")
  }

  const openFactsOnly = () => {
    setFactsText(question.expected_facts.join("\n"))
    setSavedNotice(null)
    setMode("facts-only")
  }

  const saveEditedAnswer = async () => {
    if (busy) return
    setSaving(true)
    setSavedNotice(null)
    try {
      const ok = await draft.correct(question.id, { expected_answer: answerText.trim() || null })
      if (ok) {
        setMode("idle")
        setSavedNotice("Expected answer updated in your draft.")
      }
    } finally {
      setSaving(false)
    }
  }

  const confirmFactsOnly = async () => {
    if (busy || retainedFacts.length === 0) return
    setSaving(true)
    setSavedNotice(null)
    try {
      const ok = await draft.correct(question.id, {
        expected_answer: null,
        expected_facts: retainedFacts,
      })
      if (ok) {
        setMode("idle")
        setSavedNotice("Expected answer cleared in your draft. The next run will check only these facts.")
      }
    } finally {
      setSaving(false)
    }
  }

  return (
    <div className={cn(TYPE.small, "space-y-2 border-t border-default pt-2 text-secondary")} data-testid="g1e-narrow-requirements">
      <p data-testid="g1e-next-run-check">
        <span className="font-medium text-primary">What the next run will check: </span>
        {nextRunCheckSummary(question.expected_answer, factsCount)}
      </p>

      {mode === "idle" && (
        <div className="flex flex-wrap items-center gap-2">
          <Button type="button" size="sm" variant="outline" disabled={busy} onClick={openEdit}
            data-testid="g1e-edit-expected-answer">
            Edit expected answer
          </Button>
          {hasAnswer && (
            <Button type="button" size="sm" variant="outline" disabled={busy} onClick={openFactsOnly}
              data-testid="g1e-use-only-facts">
              Use only these facts
            </Button>
          )}
        </div>
      )}

      {mode === "edit" && (
        <div className={cn("space-y-2 border border-default p-2.5", RADIUS.control)} data-testid="g1e-edit-expected-answer-form">
          <label className="block space-y-1">
            <span className="font-medium text-primary">Expected answer</span>
            <textarea
              rows={3}
              value={answerText}
              readOnly={busy}
              maxLength={EXPECTED_ANSWER_MAX_CHARS}
              onChange={(e) => setAnswerText(e.target.value)}
              className={cn("w-full border border-default bg-surface px-2 py-1 text-primary", FIELD_FOCUS, RADIUS.control)}
              data-testid="g1e-edit-expected-answer-input"
            />
          </label>
          <p className="text-muted">
            Editing Expected answer removes its previous Right attribution in this draft without changing personal reviews on prior runs.
          </p>
          <div className="flex flex-wrap items-center gap-2">
            <Button type="button" size="sm" disabled={busy} aria-busy={saving || undefined}
              onClick={() => void saveEditedAnswer()} data-testid="g1e-edit-expected-answer-save">
              {saving ? "Saving…" : "Save expected answer"}
            </Button>
            <Button type="button" size="sm" variant="ghost" disabled={saving}
              onClick={() => setMode("idle")} data-testid="g1e-edit-expected-answer-cancel">
              Cancel
            </Button>
          </div>
        </div>
      )}

      {mode === "facts-only" && (
        <div className={cn("space-y-2 border border-default p-2.5", RADIUS.control)} data-testid="g1e-use-only-facts-confirm">
          <p className="font-medium text-primary">Confirm: use only these facts</p>
          <div>
            <p className="text-muted">This saved expected answer will no longer be graded:</p>
            <blockquote className={cn("mt-1 whitespace-pre-wrap border-l-2 border-default bg-surface-subtle px-2.5 py-1.5 text-primary")}
              data-testid="g1e-use-only-facts-removed">
              {question.expected_answer}
            </blockquote>
          </div>
          <label className="block space-y-1">
            <span className="font-medium text-primary">Retained expected facts (one per line)</span>
            <textarea
              rows={3}
              value={factsText}
              readOnly={busy}
              onChange={(e) => setFactsText(capFacts(e.target.value))}
              className={cn("w-full border border-default bg-surface px-2 py-1 text-primary", FIELD_FOCUS, RADIUS.control)}
              data-testid="g1e-use-only-facts-input"
            />
          </label>
          {retainedFacts.length === 0 ? (
            <p className="text-warning-foreground" data-testid="g1e-use-only-facts-needs-fact">
              Add at least one checkable fact (with a number or exact quoted value) before clearing Expected answer. For a qualitative definition without a number or exact quoted value, keep it in Expected answer instead.
            </p>
          ) : (
            <p className="text-muted">
              Clearing Expected answer removes its previous Right attribution in this draft without changing personal reviews on prior runs. Expected sources and tools stay unchanged.
            </p>
          )}
          <div className="flex flex-wrap items-center gap-2">
            <Button type="button" size="sm" disabled={busy || retainedFacts.length === 0} aria-busy={saving || undefined}
              onClick={() => void confirmFactsOnly()} data-testid="g1e-use-only-facts-confirm-btn">
              {saving ? "Updating draft…" : "Confirm: use only these facts"}
            </Button>
            <Button type="button" size="sm" variant="ghost" disabled={saving}
              onClick={() => setMode("idle")} data-testid="g1e-use-only-facts-cancel">
              Cancel
            </Button>
          </div>
        </div>
      )}

      {savedNotice && <p role="status" className="text-secondary" data-testid="g1e-narrow-requirements-status">{savedNotice}</p>}
      {failure && <p role="alert" className="text-danger-foreground" data-testid="g1e-narrow-requirements-error">{failure}</p>}
    </div>
  )
}
