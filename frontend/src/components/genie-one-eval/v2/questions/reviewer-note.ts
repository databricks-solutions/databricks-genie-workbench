/** Task 4: judge provenance and inert text do not authorize disclosure. */
import type { CheckScore, ObservationView, QuestionDetail } from "@/types"

export function isReviewerCheck(id: string): boolean {
  return id === "correctness" || id === "groundedness" || id === "context_sufficiency"
}

const MAX_NOTE_CHARS = 320

const UNSAFE_PATTERNS: readonly RegExp[] = [
  /https?:\/\//i,
  /javascript:|data:/i,
  /\[[^\]]+\]\([^)]+\)/, // Markdown link
  /<\/?[a-z!][^>]*>/i, // HTML / script tags
  /```/, // fenced code block
  /\b(?:SELECT\s+.+\s+FROM|GRANT\s+|REVOKE\s+|DROP\s+TABLE|ALTER\s+TABLE)\b/i,
  /\/(?:Workspace|Volumes|Users)\//i,
  /\b(?:dbfs|s3|abfss|gs):\/\//i,
  /\b(?:dapi[a-z0-9]{8,}|Bearer\s+\S+)\b/i,
  /\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/i,
  /\b[0-9a-f]{32}\b/i,
  /\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b/,
]

export function normalizeAsker(value: string | null | undefined): string {
  const cleaned = (value ?? "").trim()
  if (!cleaned || cleaned === "base" || cleaned === "default") return "base"
  return cleaned.startsWith("persona:") ? cleaned : `persona:${cleaned}`
}

function promptMatchesCheck(promptRef: string, checkId: string): boolean {
  const lower = promptRef.trim().toLowerCase()
  if (!lower) return false
  return lower === checkId || lower.startsWith(`${checkId}@`) || lower.startsWith(`${checkId}:`) || lower.startsWith(`${checkId}_`)
}

export interface ReviewerNoteBinding {
  detail: Pick<QuestionDetail, "run_id" | "question_id" | "redaction" | "persona">
  observation?: Pick<ObservationView, "repeat" | "status" | "trace_id" | "trace_status" | "persona" | "turn"> | null
  turn?: number | null
}

// Independent test fixtures only. No field on a score, observation or question can grant clearance.
interface NoteClearance {
  runId: string
  questionId: string
  asker: string
  turn: number | null
  repeat: number
  traceId: string
  checkId: string
  text: string
}

const reviewerNoteGate = (clearances: readonly NoteClearance[]) => (
  score: CheckScore | null | undefined,
  binding: ReviewerNoteBinding,
): string | null => {
  if (!clearances.length || !score) return null
  const { detail, observation: obs } = binding
  if (detail.redaction != null || !detail.run_id?.trim() || !detail.question_id?.trim() || !detail.persona?.trim()) return null
  if (score.grader_kind !== "ai" || score.outcome !== "fail") return null
  if (!isReviewerCheck(score.check_id)) return null

  if (!obs || obs.status !== "completed" || obs.trace_status !== "ok") return null
  if (!Number.isSafeInteger(score.repeat) || score.repeat <= 0 || score.repeat !== obs.repeat) return null
  if (typeof score.trace_id !== "string" || !score.trace_id.trim() || score.trace_id !== obs.trace_id) return null
  const turn = obs.turn ?? null
  if (turn != null && (!Number.isSafeInteger(turn) || turn <= 0)) return null
  if (binding.turn !== undefined && binding.turn !== turn) return null

  const evidence = score.evidence
  if (!evidence || typeof evidence !== "object" || Array.isArray(evidence)) return null
  if (evidence.turn != null && evidence.turn !== turn) return null
  for (const asker of [obs.persona, evidence.asker_ref, evidence.asker]) {
    if (asker == null) continue
    if (typeof asker !== "string" || !asker.trim() || normalizeAsker(asker) !== normalizeAsker(detail.persona)) return null
  }

  const verdict = typeof evidence.verdict === "string" ? evidence.verdict.trim().toLowerCase() : ""
  if (verdict !== "fail" && verdict !== "no") return null

  const promptRef = typeof evidence.prompt === "string" && evidence.prompt.trim()
    ? evidence.prompt.trim()
    : (score.grader_ref ?? "").trim()
  if (!promptMatchesCheck(promptRef, score.check_id)) return null

  // Match the original text before normalization or truncation; never return prose from the score.
  const approved = clearances.find((c) =>
    c.runId === detail.run_id && c.questionId === detail.question_id && c.asker === detail.persona &&
    c.turn === turn && c.repeat === obs.repeat && c.traceId === obs.trace_id &&
    c.checkId === score.check_id && c.text === evidence.rationale)
  if (!approved) return null
  const raw = approved.text
  for (let i = 0; i < raw.length; i += 1) {
    const code = raw.charCodeAt(i)
    if ((code < 32 && code !== 9 && code !== 10 && code !== 13) || code === 127) return null
  }

  const collapsed = raw.replace(/\s+/g, " ").trim()
  if (!collapsed) return null

  for (const pattern of UNSAFE_PATTERNS) {
    if (pattern.test(collapsed)) return null
  }

  if (collapsed.length <= MAX_NOTE_CHARS) return collapsed
  return `${collapsed.slice(0, MAX_NOTE_CHARS - 1).trimEnd()}…`
}

// M9-3 excludes raw notes, even when an older API sends them. The app never supplies a clearance.
export const displaySafeAiReviewerNote = reviewerNoteGate([])
export const reviewerNoteGateForTests = import.meta.env.MODE === "test" ? reviewerNoteGate : undefined
