import { useEffect } from "react"

export const PENDING_DECISION_TEXT = "Your decision hasn’t been confirmed. If you leave, check Review before trying again."

/** Browser Back inside this app doesn't unload the page. Where supported, ask before
 * traversal commits; popstate would be too late. Never insert synthetic history entries. */
export function useLeaveWarning(message: string | null) {
  useEffect(() => {
    if (!message) return
    const warn = (event: BeforeUnloadEvent) => { event.preventDefault() }
    const navigation = (window as Window & { navigation?: EventTarget }).navigation
    const traverse = (event: Event) => {
      const nav = event as Event & { navigationType: string; destination: { sameDocument: boolean } }
      if (!event.cancelable || nav.navigationType !== "traverse" || !nav.destination.sameDocument) return
      if (!window.confirm(message)) event.preventDefault()
    }
    window.addEventListener("beforeunload", warn)
    navigation?.addEventListener("navigate", traverse)
    return () => {
      window.removeEventListener("beforeunload", warn)
      navigation?.removeEventListener("navigate", traverse)
    }
  }, [message])
}
