/**
 * The one List or Cards toggle's rules (its control is ViewToggle.tsx), and where each
 * person's pick is kept. Cards is the default; a pick the person made wins, remembered for them per list (each
 * list keeps its own key), as the Chat | Screens toggle keeps its own. A browser that keeps nothing keeps the pick for
 * the visit.
 */
import { useState } from "react"
import { useMe } from "./useMe"

export type ViewMode = "list" | "cards"
export const DEFAULT_VIEW_MODE: ViewMode = "cards"
export const VIEW_MODE_LABEL: Readonly<Record<ViewMode, string>> = { list: "List", cards: "Cards" }

/** Where one list's pick is kept for one signed-in person: `genie-one-eval.<list>-view.<email>`. */
export const viewStorageKey = (list: string, email: string): string => `genie-one-eval.${list}-view.${email}`

function storedView(list: string, me: string | null): ViewMode | null {
  if (!me) return null
  try {
    const value = localStorage.getItem(viewStorageKey(list, me))
    return value === "list" || value === "cards" ? value : null
  } catch {
    return null
  }
}

/** The list's shown view and the way to pick another: the pick this visit, else the remembered one, else Cards. */
export function useRememberedView(list: string): [ViewMode, (next: ViewMode) => void] {
  const me = useMe()
  const [chosen, setChosen] = useState<ViewMode | null>(null)
  const view = chosen ?? storedView(list, me) ?? DEFAULT_VIEW_MODE
  const choose = (next: ViewMode) => {
    setChosen(next)
    if (me) {
      try { localStorage.setItem(viewStorageKey(list, me), next) } catch { /* a browser that keeps nothing: the pick lasts the visit */ }
    }
  }
  return [view, choose]
}
