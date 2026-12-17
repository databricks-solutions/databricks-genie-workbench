// Ported from frontend/src/hooks/useTheme.ts at commit 49643e2a (ontology branch), ADR-026.
// Keep in sync: the theme-hook patch, taken read-only. When the source changes, re-port it and
// update this header. Local change: the source patched the app's shared useTheme(); this port
// leaves that hook alone (so the main bundle is unchanged) and gives the map its own hook that
// tracks the applied <html>.dark class. The source's cross-tab `storage` listener is dropped:
// the app's useTheme here doesn't apply cross-tab writes, so the class stays the truth.
/**
 * The theme ACTUALLY applied to the document, read from `<html>.dark`. This is the shared
 * source of truth every map instance agrees on: the app restyles off that class, and
 * components that pick colours in React (e.g. the map's `graphTokens`) must track it live.
 * SSR / no-DOM falls back to the stored setting so `renderToStaticMarkup` and the node test
 * env stay light-by-default (unchanged behaviour).
 */
import { useSyncExternalStore } from "react"

/** The key the app's useTheme() persists the setting under (frontend/src/hooks/useTheme.ts). */
const STORAGE_KEY = "genierx-theme"

function getStoredTheme(): "light" | "dark" | "system" {
  if (typeof window === "undefined") return "system"
  const stored = localStorage.getItem(STORAGE_KEY)
  if (stored === "light" || stored === "dark" || stored === "system") return stored
  return "system"
}

export function readAppliedTheme(): "light" | "dark" {
  if (typeof document !== "undefined" && document.documentElement) {
    return document.documentElement.classList.contains("dark") ? "dark" : "light"
  }
  return getStoredTheme() === "dark" ? "dark" : "light"
}

/** Observe `<html>`'s class attribute: any useTheme() toggle flips it. */
function subscribe(onChange: () => void): () => void {
  if (typeof document === "undefined" || typeof MutationObserver === "undefined") return () => {}
  const observer = new MutationObserver(onChange)
  observer.observe(document.documentElement, { attributes: true, attributeFilter: ["class"] })
  return () => observer.disconnect()
}

/** The applied theme, re-rendering whenever `<html>.dark` flips. Light on the server. */
export function useAppliedTheme(): "light" | "dark" {
  return useSyncExternalStore(subscribe, readAppliedTheme, () => "light")
}
