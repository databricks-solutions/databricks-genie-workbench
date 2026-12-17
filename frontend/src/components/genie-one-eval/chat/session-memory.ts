/**
 * The signed-in person's active chat session, so returning to the Chat face (after Screens, or a reload) picks the
 * conversation up again through GET /chat/sessions/{session_id}. Kept as the face choice is (face-preference.ts): in
 * localStorage, under a key naming the user, and only the session's ID, never its content. With no readable email,
 * nothing is read or written.
 */
import { getGenieOneEvalChatSession } from "@/lib/api"
import type { ChatSession } from "@/types"

/** Reads a session back (GET /chat/sessions/{session_id}); the caller's own only, anyone else's is 404. */
export interface ChatSessionReader {
  read: (sessionId: string) => Promise<ChatSession>
}

/** RW7 (api 1.88): api.ts's reader. A face given null starts a new chat each time it mounts. */
export const apiChatSessions: ChatSessionReader | null = { read: (sessionId) => getGenieOneEvalChatSession(sessionId) }

export const CHAT_SESSION_KEY_PREFIX = "genie-one-eval.chat-session."
const SESSION_ID = /^[0-9a-f]{32}$/

export function chatSessionKey(email: string): string {
  return `${CHAT_SESSION_KEY_PREFIX}${email.trim().toLowerCase()}`
}

export function readChatSession(storage: Pick<Storage, "getItem"> | null | undefined, email: string | null): string | null {
  if (!storage || !email) return null
  try {
    const value = storage.getItem(chatSessionKey(email))
    return value && SESSION_ID.test(value) ? value : null
  } catch {
    return null
  }
}

export function rememberChatSession(storage: Pick<Storage, "setItem"> | null | undefined, email: string | null, sessionId: string): void {
  if (!storage || !email || !SESSION_ID.test(sessionId)) return
  try {
    storage.setItem(chatSessionKey(email), sessionId)
  } catch {
    // Storage full or disabled: the chat holds for this page only.
  }
}

// chat-3ak the chats left by New chat, newest first, so each stays reachable: its ID (read back by
// GET /chat/sessions/{id}, the owner's only), its first question as its title, and when it was left. Kept as the active
// session is, under a key naming the user.
export const CHAT_RECENT_KEY_PREFIX = "genie-one-eval.chat-recent."
/** The most recent chats kept. */
export const MAX_RECENT_CHATS = 8

export interface RecentChat {
  id: string
  title: string
  at: string
}

const recentKey = (email: string) => `${CHAT_RECENT_KEY_PREFIX}${email.trim().toLowerCase()}`

export function readRecentChats(storage: Pick<Storage, "getItem"> | null | undefined, email: string | null): RecentChat[] {
  if (!storage || !email) return []
  try {
    const raw = JSON.parse(storage.getItem(recentKey(email)) ?? "[]")
    return Array.isArray(raw)
      ? raw.filter((c): c is RecentChat => c != null && SESSION_ID.test(String(c.id)) && typeof c.title === "string" && typeof c.at === "string")
      : []
  } catch {
    return []
  }
}

/** Keep a chat at the front of the list (once), or take one off it (`chat` null), and return the list as kept. */
export function rememberRecentChat(storage: Pick<Storage, "getItem" | "setItem"> | null | undefined, email: string | null,
  chat: RecentChat | null, without?: string): RecentChat[] {
  const all = readRecentChats(storage, email).filter((c) => c.id !== chat?.id && c.id !== without)
  const next = (chat && SESSION_ID.test(chat.id) ? [chat, ...all] : all).slice(0, MAX_RECENT_CHATS)
  if (!storage || !email) return next
  try {
    storage.setItem(recentKey(email), JSON.stringify(next))
  } catch {
    // Storage full or disabled: the list holds for this page only.
  }
  return next
}

export function forgetChatSession(storage: Pick<Storage, "removeItem"> | null | undefined, email: string | null): void {
  if (!storage || !email) return
  try {
    storage.removeItem(chatSessionKey(email))
  } catch {
    // Nothing to do: a storage that can't be written has nothing remembered.
  }
}
