/**
 * chat-3r: a live card's finished answer, kept for this tab, so a reload draws the card with it again rather than
 * blank. Kept in sessionStorage (gone when the tab closes), under the chat session and the draft question, and only
 * once the ask is done: its observation_ref (for the verdict read back, GET /ask/{ref}/verdict), the answer, its
 * citations and its status. Nothing is asked again. With no session, or a storage that can't be read, nothing is kept.
 */
import type { LiveAnswer } from "./live-ask"

const PREFIX = "genie-one-eval.chat-live."
// chat-3v: the keys kept, oldest first, so a long session's answers stay bounded.
const INDEX = `${PREFIX}index`
/** chat-3v: the newest answers a tab keeps; the oldest goes first. */
export const MAX_KEPT_ANSWERS = 40

function key(sessionId: string, questionId: string): string {
  return `${PREFIX}${sessionId}.${questionId}`
}

function readIndex(s: Pick<Storage, "getItem">): string[] {
  try {
    const raw = JSON.parse(s.getItem(INDEX) ?? "[]")
    return Array.isArray(raw) ? raw.filter((k): k is string => typeof k === "string") : []
  } catch {
    return []
  }
}

function storage(): Pick<Storage, "getItem" | "setItem" | "removeItem"> | null {
  try {
    return typeof sessionStorage === "undefined" ? null : sessionStorage
  } catch {
    return null
  }
}

/** The finished answer to keep: only a done ask with its observation (the ref its verdict is read back by). */
export function rememberLiveAnswer(sessionId: string | null | undefined, questionId: string, answer: LiveAnswer): void {
  const s = storage()
  if (!s || !sessionId || answer.phase !== "done" || !answer.started?.observation_ref) return
  const kept: LiveAnswer = { ...answer, commentary: [] }
  const k = key(sessionId, questionId)
  // The index, oldest first, with this key moved to the end; past the cap, the oldest answers go.
  const index = [...readIndex(s).filter((x) => x !== k), k]
  const write = () => {
    s.setItem(k, JSON.stringify(kept))
    while (index.length > MAX_KEPT_ANSWERS) s.removeItem(index.shift()!)
    s.setItem(INDEX, JSON.stringify(index))
  }
  try {
    write()
  } catch {
    // Storage full: drop the oldest kept answer and try once more; failing that, the card is drawn blank on a reload.
    try {
      const oldest = index.find((x) => x !== k)
      if (oldest) {
        s.removeItem(oldest)
        index.splice(index.indexOf(oldest), 1)
      }
      write()
    } catch {
      // Storage disabled or still full: nothing is kept.
    }
  }
}

/** This session's finished answer to the question, or null: a card with nothing kept starts blank. */
export function readLiveAnswer(sessionId: string | null | undefined, questionId: string): LiveAnswer | null {
  const s = storage()
  if (!s || !sessionId) return null
  try {
    const raw = s.getItem(key(sessionId, questionId))
    if (!raw) return null
    const kept = JSON.parse(raw) as LiveAnswer
    return kept?.phase === "done" && typeof kept.started?.observation_ref === "string" ? kept : null
  } catch {
    return null
  }
}
