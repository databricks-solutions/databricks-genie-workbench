import { useCallback, useEffect, useState } from "react"
import { getAskingGroupChoice } from "@/lib/api"
import type { AskingGroupChoice } from "@/types"

function validChoice(choice: AskingGroupChoice | null): choice is AskingGroupChoice {
  return (choice?.source === "default" || choice?.source === "chosen")
    && typeof choice.name === "string" && choice.name.trim() !== "" && choice.name.trim() === choice.name
}

export interface AskingGroupOptions {
  /** Nothing is read without a question set and a mounted group line. */
  questionSetRef: string | null
  /** Standalone pickers report manual choices. Run also pins the displayed default. */
  onAskingGroup?: (name: string | null) => void
  read?: (questionSetRef: string) => Promise<AskingGroupChoice | null>
}

/** The header, empty state and retry share one choice. Only the mounted editor that made a pick owns it. */
export function useAskingGroup({ questionSetRef, onAskingGroup, read = getAskingGroupChoice }: AskingGroupOptions, pickerKey?: string) {
  const [lines, setLines] = useState(0)
  const ref = lines > 0 ? questionSetRef : null
  const [attempt, setAttempt] = useState(0)
  const [loaded, setLoaded] = useState<{ choice: AskingGroupChoice | null; failed: boolean } | null>(null)
  const [pick, setPick] = useState<{ owner: string; name: string | null; open: boolean; pending: boolean } | null>(null)
  const [session, setSession] = useState({ ref, pickerKey })
  if (session.ref !== ref || session.pickerKey !== pickerKey) {
    setSession({ ref, pickerKey })
    setLoaded(null)
    setPick(null)
  }

  const mount = useCallback((owner: string) => {
    setLines((n) => n + 1)
    return () => {
      setLines((n) => n - 1)
      setPick((current) => current?.owner === owner ? null : current)
    }
  }, [])

  useEffect(() => {
    if (!ref) return
    let live = true
    read(ref)
      .then((choice) => {
        const valid = validChoice(choice)
        if (live) setLoaded({ choice: valid ? choice : null, failed: choice != null && !valid })
      })
      .catch(() => { if (live) setLoaded({ choice: null, failed: true }) })
    return () => { live = false }
  }, [ref, pickerKey, read, attempt])

  const picked = pick?.name ?? null
  const pending = pick?.pending ? "editing" as const : questionSetRef && !loaded ? "loading" as const : null
  return {
    questionSetRef, picked, pending, loaded, mount,
    // Run must send the name on screen, even if the server's last-used group changes before the click.
    confirmed: ref && !pending ? picked ?? loaded?.choice?.name ?? null : null,
    retry() {
      setLoaded(null)
      setAttempt((n) => n + 1)
    },
    editor: pick?.open ? pick.owner : null,
    toggle(owner: string) {
      const open = !pick?.open || pick.owner !== owner
      setPick({ owner, name: picked, open, pending: open })
    },
    change(owner: string, name: string | null) {
      setPick({ owner, name, open: true, pending: !name })
      onAskingGroup?.(name)
    },
  }
}
