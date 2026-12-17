/**
 * The signed-in person's email, read once per page load: Fixes and Run in
 * progress say "you" only for the person the record names.
 */
import { useEffect, useState } from "react"
import { getCurrentUser } from "@/lib/api"

let pending: Promise<string | null> | null = null

function loadMe(): Promise<string | null> {
  pending ??= getCurrentUser().then(
    (user) => (typeof user?.email === "string" && user.email.trim() !== "" ? user.email : null),
    () => null,
  )
  return pending
}

/** Null until known, and when it can't be read: then nobody reads as "you". */
export function useMe(): string | null {
  return useResolvedMe() ?? null
}

/** Only the face picker needs to distinguish pending (undefined) from unavailable (null). */
export function useResolvedMe(): string | null | undefined {
  const [me, setMe] = useState<string | null>()
  useEffect(() => {
    let live = true
    void loadMe().then((email) => { if (live) setMe(email) })
    return () => { live = false }
  }, [])
  return me
}

/** Tests only: forget the cached answer. */
export function resetMeForTests() {
  pending = null
}
