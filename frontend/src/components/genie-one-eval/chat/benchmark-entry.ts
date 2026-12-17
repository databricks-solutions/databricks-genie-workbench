import type { BenchmarkRecordItem, Draft, DraftSummary } from "@/types"
import type { DraftClient } from "./draft-types"

/** A one-use handoff, not a URL or a stored conversation. Opening it never submits an ask. */
export interface BenchmarkChatEntry {
  benchmarkId: string
  name: string
  version: number
  question?: { id: string; text: string }
  resumeId?: string
}

export interface OpenedBenchmark {
  entry: BenchmarkChatEntry
  draft: Draft
  unchanged: boolean
  items: ReturnType<typeof savedMembership>
}

export function savedMembership(items: BenchmarkRecordItem[]) {
  return { questionIds: new Set(items.map((item) => item.question_id)), graded: items.filter((item) => item.graded_by).length }
}

export function pendingDraft(drafts: DraftSummary[], id: string, version: number) {
  return drafts.find((d) => d.benchmark_id === id && d.base_version === version
    && d.revision_saved === false && d.revision > 1)
}

/** Prefer work the user hasn't published yet. A failed lookup is not permission to start over. */
export async function openBenchmarkDraft(entry: BenchmarkChatEntry, client: DraftClient, active: () => boolean,
  restored?: Draft): Promise<OpenedBenchmark | null> {
  if (!client.versions || !client.drafts || !client.versionItems) return null
  const { benchmarkId, version, question } = entry
  const [versions, drafts, items] = await Promise.all([
    client.versions(benchmarkId), client.drafts(), client.versionItems(benchmarkId, version),
  ])
  const base = versions.find((v) => v.benchmark_id === benchmarkId && v.version === version)
  if (!active() || !base?.dataset_ref || versions.some((v) => v.benchmark_id !== benchmarkId || v.version > version)) return null
  const saved = savedMembership(items)
  if (saved.questionIds.size !== items.length || (base.item_count != null && base.item_count !== items.length)) return null
  if (question && !items.some((q) => q.question_id === question.id && q.question === question.text
    && q.origin === "chat" && !q.turns?.length)) return null
  const pending = pendingDraft(drafts, benchmarkId, version)
  if (entry.resumeId && entry.resumeId !== pending?.draft_id) return null
  // A restored session already names its draft. Never substitute a more recent one or create a new one for it.
  const match = restored ? drafts.find((d) => d.draft_id === restored.draft_id && d.benchmark_id === benchmarkId && d.base_version === version)
    : pending ?? drafts.find((d) => d.benchmark_id === benchmarkId && d.base_version === version)
  if (restored && !match) return null
  const draft = restored ?? (match ? await client.read(match.draft_id) : await client.create?.(entry.name, benchmarkId))
  if (!draft?.draft_id || !draft.owner || draft.benchmark_id !== benchmarkId || draft.base_version !== version
    || !Number.isSafeInteger(draft.revision) || draft.revision < 1
    || (match && (draft.draft_id !== match.draft_id || draft.revision !== match.revision))) return null
  const byId = new Map(draft.questions.map((q) => [q.id, q]))
  if (byId.size !== draft.questions.length) return null
  // Older drafts could have been seeded with only a conversation's first turn.
  if (items.some((item) => item.turns?.length && !byId.get(item.question_id)?.turns?.length)) return null
  const target = question && byId.get(question.id)
  if (question && (target?.question !== question.text || target.origin !== "chat" || target.turns?.length)) return null
  return { entry, draft, items: saved, unchanged: draft.revision === 1 || match?.revision_saved === true }
}
