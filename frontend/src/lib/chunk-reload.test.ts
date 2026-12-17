// @vitest-environment jsdom
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import {
  CHUNK_RELOAD_GUARD_KEY,
  chunkReloadDeps,
  isChunkLoadError,
  onVitePreloadError,
  reloadOnceForChunkError,
} from './chunk-reload'

const CHUNK_MESSAGE =
  'Failed to fetch dynamically imported module: https://example.test/assets/RunSummary-abc123.js'
const NEW_DEPLOY_MESSAGE =
  'Failed to fetch dynamically imported module: https://example.test/assets/RunSummary-def456.js'

let reload: ReturnType<typeof vi.fn>
const originalReload = chunkReloadDeps.reload

beforeEach(() => {
  sessionStorage.clear()
  reload = vi.fn()
  chunkReloadDeps.reload = reload
})
afterEach(() => {
  chunkReloadDeps.reload = originalReload
  sessionStorage.clear()
})

it('a chunk load error reloads the page once', () => {
  expect(reloadOnceForChunkError(new TypeError(CHUNK_MESSAGE))).toBe(true)
  expect(reload).toHaveBeenCalledTimes(1)
  expect(sessionStorage.getItem(CHUNK_RELOAD_GUARD_KEY)).not.toBeNull()
})

it('a second chunk load error inside the guard does not reload', () => {
  reloadOnceForChunkError(new TypeError(CHUNK_MESSAGE))
  expect(reloadOnceForChunkError(new TypeError(CHUNK_MESSAGE))).toBe(false)
  expect(reload).toHaveBeenCalledTimes(1)
})

it('an unrelated error never reloads', () => {
  expect(reloadOnceForChunkError(new Error('Cannot read properties of undefined'))).toBe(false)
  expect(reload).not.toHaveBeenCalled()
  expect(sessionStorage.getItem(CHUNK_RELOAD_GUARD_KEY)).toBeNull()
})

it('a later deploy, with new chunk names, reloads again in the same tab', () => {
  expect(reloadOnceForChunkError(new TypeError(CHUNK_MESSAGE))).toBe(true)
  expect(reloadOnceForChunkError(new TypeError(NEW_DEPLOY_MESSAGE))).toBe(true)
  expect(reload).toHaveBeenCalledTimes(2)
})

it('a vite:preloadError reloads once and suppresses its rethrow; a repeat is left to the error boundary', () => {
  const first = new Event('vite:preloadError', { cancelable: true }) as Event & { payload?: unknown }
  first.payload = new TypeError(CHUNK_MESSAGE)
  onVitePreloadError(first)
  expect(reload).toHaveBeenCalledTimes(1)
  expect(first.defaultPrevented).toBe(true)

  const repeat = new Event('vite:preloadError', { cancelable: true }) as Event & { payload?: unknown }
  repeat.payload = new TypeError(CHUNK_MESSAGE)
  onVitePreloadError(repeat)
  expect(reload).toHaveBeenCalledTimes(1)
  expect(repeat.defaultPrevented).toBe(false)
})

it('recognises the Vite preload error payload and the browser import messages', () => {
  expect(isChunkLoadError(new TypeError(CHUNK_MESSAGE))).toBe(true)
  expect(isChunkLoadError(new TypeError('Importing a module script failed.'))).toBe(true)
  expect(isChunkLoadError(new Error('Unrelated failure'))).toBe(false)
  expect(isChunkLoadError(undefined)).toBe(false)
})

// Safari's message names no chunk, so every deploy's stale chunk reads the same. A tab that lived through
// one deploy's reload must still reload for the next deploy's, not show the error screen for good.
it('a message that names no chunk reloads again for a later deploy, not twice for one', () => {
  const originalNow = chunkReloadDeps.now
  let at = 1_000_000
  chunkReloadDeps.now = () => at
  try {
    const safari = () => new TypeError('Importing a module script failed.')
    expect(reloadOnceForChunkError(safari())).toBe(true)
    expect(reloadOnceForChunkError(safari())).toBe(false) // the same failure right after its reload: shown
    at += 2 * 60 * 60 * 1000 // hours later, after another deploy
    expect(reloadOnceForChunkError(safari())).toBe(true)
    expect(reload).toHaveBeenCalledTimes(2)
  } finally {
    chunkReloadDeps.now = originalNow
  }
})
