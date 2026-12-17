import { memo, useMemo, useState } from "react"
import { FilePenLine, ListPlus } from "lucide-react"
import type { ChatItem } from "@/components/agent-runtime/rounds"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import type { Draft } from "@/types"
import type { DraftActions } from "../../chat/useDraft"
import { RADIUS, TYPE } from "../../v2/shell/visual-tokens"
import { addedRows, consecutive, object, receiptFor, sameRow, type Receipt } from "./ActionReceipt-model"

export type ReviewRows = (ids: readonly string[]) => void
type Pair = NonNullable<DraftActions["readPair"]>

/** Only data read from the draft can reach the comparison. The operation is a
 * witness, not display text. A tool view lacks some fields of the full GET. */
function matchesRead(view: unknown, after: Draft) {
  const doc = object(view)
  if (doc?.draft_id !== after.draft_id || doc.revision !== after.revision
    || ("owner" in doc && doc.owner !== after.owner)
    || !Array.isArray(doc.questions) || doc.questions.length !== after.questions.length) return false
  const expected = new Map(after.questions.map((q) => [q.id, q]))
  for (const item of doc.questions) {
    const row = object(item)
    if (typeof row?.id !== "string") return false
    const fresh = expected.get(row.id)
    if (!fresh || row.question !== fresh.question || row.expected_answer !== fresh.expected_answer
      || JSON.stringify(row.expected_facts) !== JSON.stringify(fresh.expected_facts)
      || JSON.stringify(row.expected_sources, ["kind", "ref"]) !== JSON.stringify(fresh.expected_sources, ["kind", "ref"])
      || JSON.stringify(row.expected_tools ?? [], ["kind", "name"]) !== JSON.stringify(fresh.expected_tools ?? [], ["kind", "name"])
      || (row.goal ?? null) !== (fresh.goal ?? null)
      || JSON.stringify(row.turns ?? [], turnFields) !== JSON.stringify(fresh.turns ?? [], turnFields)) return false
    expected.delete(row.id)
  }
  return !expected.size
}

const turnFields = ["turn", "question", "expected_answer", "expected_facts", "expected_sources", "expected_tools", "kind", "ref", "name", "graded_by"]

function confirmed(item: ChatItem, { before, after }: Pair, revision: unknown): Receipt | null {
  const result = object(item.result)
  const changed = object(result?.changed)
  if (item.open || !result || ["error", "refused", "confirm", "warning"].some((k) => k in result)
    || !Number.isSafeInteger(revision) || revision !== after.revision || changed?.draft_id !== after.draft_id
    || changed.revision !== revision || !matchesRead(result.draft, after)) return null
  if (item.tool === "add_questions") {
    const receipt = addedRows(before, after, item.args?.questions)
    const offered = object(result.offered)
    const first = after.questions.find((q) => q.id === offered?.question_id)
    return receipt && offered?.action === "try_question" && offered.draft_id === after.draft_id
      && first && receipt.ids.includes(first.id) && first.question === offered.question ? receipt : null
  }
  const args = item.args
  if (item.tool !== "edit_question" || !before || !consecutive(before, after)
    || before.questions.length !== after.questions.length || !args || args.turn != null) return null
  const previous = new Map(before.questions.map((q) => [q.id, q]))
  const prior = previous.get(String(args.question_id))
  const row = after.questions.find((q) => q.id === args.question_id)
  if (!prior || !row || row.turns?.length || prior.turns?.length || !after.questions.every((q) => {
    const old = previous.get(q.id)
    return old && (q === row || sameRow(old, q))
  })) return null
  if (row.question !== prior.question && args.question !== row.question) return null
  if (row.expected_answer !== prior.expected_answer && args.expected_answer !== row.expected_answer) return null
  if (row.question !== prior.question) {
    return receiptFor(after, [row], { field: "Question", before: prior.question, after: row.question })
  }
  if (row.expected_answer !== prior.expected_answer) {
    return receiptFor(after, [row], { field: "Expected answer", before: prior.expected_answer ?? "Not set", after: row.expected_answer ?? "Not set" })
  }
  return null
}

function Comparison({ value }: { value: NonNullable<Receipt["comparison"]> }) {
  const pair = <dl className={cn(TYPE.chatReceipt, "space-y-1")}>
    <div><dt className="inline font-medium text-secondary">Before: </dt><dd className="inline whitespace-pre-wrap">{value.before}</dd></div>
    <div><dt className="inline font-medium text-secondary">After: </dt><dd className="inline whitespace-pre-wrap">{value.after}</dd></div>
  </dl>
  if (value.before.length + value.after.length > 480 || `${value.before}\n${value.after}`.split("\n").length > 6) {
    return <details><summary className="cursor-pointer font-medium">{value.field} · Compare before and after</summary>{pair}</details>
  }
  return <>{value.field === "Expected answer" && <p className="font-medium">{value.field}</p>}{pair}</>
}

function RowReceipt({ receipt, draft, review }: { receipt: Receipt | null; draft: Draft | null; review?: ReviewRows }) {
  if (!receipt || !draft || draft.draft_id !== receipt.draftId || draft.owner !== receipt.owner) {
    return <p className={cn(TYPE.chatDetail, "text-secondary")}>Check the current draft to see which questions it contains.</p>
  }
  const { comparison, number, ids, missing } = receipt
  const current = draft.revision === receipt.revision
  const Icon = comparison ? FilePenLine : ListPlus
  return (
    <div className={cn(RADIUS.card, "space-y-2 border border-default bg-surface p-3 wrap-anywhere text-primary")}
      data-testid={comparison ? "g1e-chat-edited-line" : "g1e-chat-added-line"}>
      <p className={cn(TYPE.chatBase, "flex items-center gap-2 font-semibold")}>
        <Icon className="size-4 shrink-0 text-accent" aria-hidden />
        {comparison ? `Question ${number} updated` : `${ids.length} ${ids.length === 1 ? "question" : "questions"} added`}
      </p>
      {comparison && <Comparison value={comparison} />}
      <div className={cn(TYPE.chatDetail, "flex flex-wrap items-center justify-between gap-2 text-secondary")}>
        <span>Draft revision {receipt.revision}{!comparison && !!missing && ` · ${missing} without an expected answer or facts`}</span>
        {current && review && <Button type="button" size="sm" variant="secondary" className="min-h-10"
          data-testid="g1e-chat-review-questions" onClick={() => review(ids)}>
          {ids.length > 1 ? "Review questions" : `Review question ${number}`}
        </Button>}
      </div>
    </div>
  )
}

/** A later edit retires the link. Keep only the short historical receipt on
 * this mounted step; returning to the session must not reconstruct a diff. */
export const ActionReceipt = memo(function ActionReceipt({ item, pair, revision, draft, review }: {
  item: ChatItem; pair?: Pair | null; revision: unknown; draft: Draft | null; review?: ReviewRows
}) {
  const receipt = useMemo(() => pair ? confirmed(item, pair, revision) : null, [item, pair, revision])
  const [past, setPast] = useState<Receipt | null>(null)
  if (receipt && receipt !== past) setPast(receipt)
  return <RowReceipt receipt={receipt ?? past} draft={draft} review={receipt ? review : undefined} />
})
