/**
 * chat-3ag: a held conversation's turns, kept for the chat session so a reload draws the thread again. Each
 * turn's question, its own question id and, once answered, its answer's ref; the answers themselves are read back by
 * ref (GET /ask/{ref}), never kept here. In localStorage under the chat session and the thread's key, so a new tab on
 * the same session draws it too. With no session, or a storage that can't be read, nothing is kept.
 */
const PREFIX = "genie-one-eval.chat-thread."
const INDEX = `${PREFIX}index`
/** The newest threads kept; the oldest goes first. */
export const MAX_KEPT_THREADS = 20

export interface KeptTurn {
  question: string
  questionId: string
  ref: string | null
}

export interface KeptThread {
  /** The held conversation's key, its turns' ids' middle part. */
  key: string
  turns: KeptTurn[]
}

function store(): Pick<Storage, "getItem" | "setItem" | "removeItem"> | null {
  try {
    return typeof localStorage === "undefined" ? null : localStorage
  } catch {
    return null
  }
}

const keyOf = (sessionId: string, thread: string) => `${PREFIX}${sessionId}.${thread}`

function index(s: Pick<Storage, "getItem">): string[] {
  try {
    const raw = JSON.parse(s.getItem(INDEX) ?? "[]")
    return Array.isArray(raw) ? raw.filter((k): k is string => typeof k === "string") : []
  } catch {
    return []
  }
}

/** The thread kept for this session and key, or null. */
export function readThread(sessionId: string | null | undefined, thread: string): KeptThread | null {
  const s = store()
  if (!s || !sessionId) return null
  try {
    const raw = JSON.parse(s.getItem(keyOf(sessionId, thread)) ?? "null") as KeptThread | null
    if (!raw || typeof raw.key !== "string" || !Array.isArray(raw.turns) || raw.turns.length === 0) return null
    const turns = raw.turns.filter((t): t is KeptTurn => t != null && typeof t.question === "string" && typeof t.questionId === "string")
      .map((t) => ({ question: t.question, questionId: t.questionId, ref: typeof t.ref === "string" ? t.ref : null }))
    return turns.length ? { key: raw.key, turns } : null
  } catch {
    return null
  }
}

/** Keep the thread; past the cap, the oldest thread goes. */
export function rememberThread(sessionId: string | null | undefined, thread: string, kept: KeptThread): void {
  const s = store()
  if (!s || !sessionId) return
  const k = keyOf(sessionId, thread)
  const all = [...index(s).filter((x) => x !== k), k]
  try {
    s.setItem(k, JSON.stringify(kept))
    while (all.length > MAX_KEPT_THREADS) s.removeItem(all.shift()!)
    s.setItem(INDEX, JSON.stringify(all))
  } catch {
    // Storage full or refused: the thread is drawn from turn 1 on a reload.
  }
}
