/**
 * Reload once after a deploy. A tab opened before a deploy holds the old build's chunk names; the new
 * build removed those files, so a lazy import fails with "Failed to fetch dynamically imported module". index.html is
 * served no-store, so one reload recovers. The rule lives here, used by both entry points: Vite's `vite:preloadError`
 * event (App.tsx registers it) and the app's error boundary (App.tsx's ErrorBoundary).
 *
 * The guard is per tab (sessionStorage) and keyed by the failing chunk: a real failure reloads once, then shows the
 * error as before; a later deploy has new chunk names, so it reloads again.
 */

export const CHUNK_RELOAD_GUARD_KEY = "genie-workbench:chunk-reload"

/**
 * A repeat of the same failure this soon after its reload is the real failure (shown, never a loop); later, it
 * is a later deploy's stale chunk. Safari's message names no chunk, so without this a tab that reloaded once for one
 * deploy would show the error screen for every later one.
 */
export const REPEAT_WINDOW_MS = 60_000

/** The reload and the clock, seams for tests (jsdom's window.location.reload can't be replaced). */
export const chunkReloadDeps = { reload: (): void => window.location.reload(), now: (): number => Date.now() }

const CHUNK_ERROR_PATTERNS = [
  /Failed to fetch dynamically imported module/,
  /Importing a module script failed/,
  /error loading dynamically imported module/,
]

function messageOf(error: unknown): string {
  if (error instanceof Error) return error.message
  return typeof error === "string" ? error : ""
}

export function isChunkLoadError(error: unknown): boolean {
  const message = messageOf(error)
  return CHUNK_ERROR_PATTERNS.some((pattern) => pattern.test(message))
}

function guardStorage(): Storage | null {
  try {
    return typeof sessionStorage === "undefined" ? null : sessionStorage
  } catch {
    return null
  }
}

/** The failing chunk's URL when the message names one, else the whole message: one key per failing chunk. */
function chunkKey(error: unknown): string {
  const message = messageOf(error)
  const url = message.match(/Failed to fetch dynamically imported module: (\S+)/)
  return url ? url[1] : message
}

/**
 * Reloads the page once for a chunk load error. Returns true when it reloaded. A non-chunk error, a repeat of the same
 * chunk's failure in this tab, or a tab whose sessionStorage can't hold the guard returns false: the error is shown.
 */
export function reloadOnceForChunkError(error: unknown): boolean {
  if (!isChunkLoadError(error)) return false
  const storage = guardStorage()
  if (!storage) return false
  const key = chunkKey(error)
  const now = chunkReloadDeps.now()
  const last = readGuard(storage.getItem(CHUNK_RELOAD_GUARD_KEY))
  if (last && last.key === key && now - last.at < REPEAT_WINDOW_MS) return false
  storage.setItem(CHUNK_RELOAD_GUARD_KEY, JSON.stringify({ key, at: now }))
  chunkReloadDeps.reload()
  return true
}

/** The guard as stored: the failing chunk's key and when it reloaded; an older plain key reads as long ago. */
function readGuard(raw: string | null): { key: string; at: number } | null {
  if (raw === null) return null
  try {
    const parsed = JSON.parse(raw) as { key?: unknown; at?: unknown }
    if (typeof parsed?.key === "string" && typeof parsed?.at === "number") return { key: parsed.key, at: parsed.at }
  } catch {
    // a plain key from before lane M18
  }
  return { key: raw, at: 0 }
}

/**
 * The `vite:preloadError` listener (Vite's Load Error Handling): a failed preload reloads once, and its default
 * rethrow is suppressed only when the reload happens, so a repeat failure still reaches the error boundary.
 */
export function onVitePreloadError(event: Event): void {
  const payload = (event as Event & { payload?: unknown }).payload
  if (reloadOnceForChunkError(payload)) event.preventDefault()
}
