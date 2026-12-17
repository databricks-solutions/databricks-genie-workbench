/**
 * chat-3r: a failed chat turn's line in plain words. The stream's error event carries the server's own message, and a
 * refused request the route's detail: either may be an exception's text (an LLM client's payload, a class, a URL).
 * The one helper (plainErrorWords) drops a trailing class and refuses a URL or an API path; a payload, a traceback or a
 * long message gets the same fallback. A rejected panel update may leave nothing to retry.
 */
import { refusedNoteIndex } from "@/components/agent-runtime/rounds"
import { ApiError } from "@/lib/api"
import { plainErrorWords } from "@/lib/genie-one-eval"

export const STREAM_FAILED_TEXT = "The chat couldn't answer just now. Press Retry to send your message again."
const UPDATE_FAILED_TEXT = "The assistant didn't receive this update. You can describe the change in your next message."

// What no plain sentence holds: an exception's payload, a traceback, an LLM client's status line.
const RAW = /[{}[\]]|Traceback|Error code:|\bline \d+\b|^\s*[A-Z][A-Za-z0-9]*(?:Error|Exception)\b/
const MAX_CHARS = 240

/** The live card supplies its own fallback. Only Chat turns carry panel updates. */
export function plainStreamWords(message: string | null | undefined, fallback?: string): string {
  const text = (message ?? "").trim()
  if (refusedNoteIndex(text) !== null) return fallback ?? UPDATE_FAILED_TEXT
  const failure = fallback ?? STREAM_FAILED_TEXT
  if (!text || text.length > MAX_CHARS || RAW.test(text)) return failure
  const words = plainErrorWords(new ApiError(text, 500), failure)
  return words === text ? text : words.replace(/[:\s]+$/, "") || failure
}
