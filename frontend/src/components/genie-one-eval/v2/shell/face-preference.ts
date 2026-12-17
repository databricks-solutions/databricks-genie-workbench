/**
 * Which face of Genie One Eval the signed-in person sees: Chat or Screens (charter C1). Screens is the default.
 *
 * The app keeps no per-user preference store on the server, so the choice lives in localStorage under a key
 * that names the user (`genie-one-eval.face.<email>`). With no readable email the choice holds for the page
 * only and nothing is written.
 */
import { useEffect, useState } from "react"
import { useResolvedMe } from "./useMe"

// How it works is a tab of the How It Works page, not a face of Genie One Eval, so it isn't one here.
export const FACES = ["chat", "screens"] as const
export type Face = (typeof FACES)[number]

export const DEFAULT_FACE: Face = "screens"
/** The tab bar's words, kept short. The route values and the stored face names above don't change with them. */
export const FACE_LABEL: Record<Face, string> = { chat: "Write in Chat", screens: "Benchmarks" }
/** The full words, read by a screen reader (the tab's accessible name). */
export const FACE_FULL_NAME: Record<Face, string> = {
  chat: "Write in Chat: questions you write, answered by Genie One as you, and graded by you",
  screens: "Benchmarks: generated and saved benchmarks, their runs, judges and fixes",
}
export const FACE_KEY_PREFIX = "genie-one-eval.face."

export function faceKey(email: string): string {
  return `${FACE_KEY_PREFIX}${email.trim().toLowerCase()}`
}

function isFace(value: unknown): value is Face {
  return typeof value === "string" && (FACES as readonly string[]).includes(value)
}

/** The remembered face for this user, or the default: a missing key, a bad value, or no storage all read as the default. */
export function readFace(storage: Pick<Storage, "getItem"> | null | undefined, email: string | null): Face {
  if (!storage || !email) return DEFAULT_FACE
  try {
    const value = storage.getItem(faceKey(email))
    return isFace(value) ? value : DEFAULT_FACE
  } catch {
    return DEFAULT_FACE
  }
}

export function writeFace(storage: Pick<Storage, "setItem"> | null | undefined, email: string | null, face: Face): void {
  if (!storage || !email) return
  try {
    storage.setItem(faceKey(email), face)
  } catch {
    // Storage full or disabled: the choice holds for this page only.
  }
}

function faceStorage() {
  try { return window.localStorage } catch { return null }
}

/** An explicit choice wins even if the page's single identity read hasn't settled yet. */
export function useFace(): [Face, (face: Face) => void, boolean] {
  const me = useResolvedMe()
  const [chosen, setChosen] = useState<Face | null>(null)
  useEffect(() => {
    if (chosen && me) writeFace(faceStorage(), me, chosen)
  }, [chosen, me])
  return [chosen ?? (me ? readFace(faceStorage(), me) : DEFAULT_FACE), setChosen, chosen !== null || me !== undefined]
}
