// @vitest-environment jsdom
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { chunkReloadDeps, CHUNK_RELOAD_GUARD_KEY } from '@/lib/chunk-reload'

const api = vi.hoisted(() => ({
  getSpaceDetail: vi.fn(async () => ({ space: { title: 'Synthetic Agent' } })),
  getGenieOneEvalConfig: vi.fn(async () => { throw new Error('Not Found') }),
}))
vi.mock('@/lib/api', async (importOriginal) => ({ ...(await importOriginal<typeof import('@/lib/api')>()), ...api }))

// The detail view throws the error the test plants, in render, as a lazy chunk's failure reaches the boundary.
const planted = vi.hoisted(() => ({ error: null as Error | null }))
vi.mock('@/pages/SpaceDetail', () => ({
  SpaceDetail: () => {
    if (planted.error) throw planted.error
    return <div>space-detail</div>
  },
}))
vi.mock('@/pages/SpaceList', () => ({ SpaceList: () => <div>space-list</div> }))
vi.mock('@/pages/AdminDashboard', () => ({ AdminDashboard: () => <div>admin</div> }))
vi.mock('@/pages/HowItWorks', () => ({ HowItWorks: () => <div>how-it-works</div> }))
vi.mock('@/components/CreateAgentChat', () => ({ CreateAgentChat: () => <div>create-agent</div> }))
vi.mock('@/components/ThemeToggle', () => ({ ThemeToggle: () => null }))
vi.mock('@/hooks/useTheme', () => ({ useTheme: () => undefined }))

import App from './App'

const CHUNK_ERROR = new TypeError(
  'Failed to fetch dynamically imported module: https://example.test/assets/RunSummary-abc123.js',
)

let host: HTMLDivElement
let root: Root
let reload: ReturnType<typeof vi.fn>
const originalReload = chunkReloadDeps.reload

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  sessionStorage.clear()
  planted.error = null
  reload = vi.fn()
  chunkReloadDeps.reload = reload
  window.history.replaceState(null, '', '/?view=detail&space=s1')
  host = document.createElement('div')
  root = createRoot(host)
  vi.spyOn(console, 'error').mockImplementation(() => undefined)
})
afterEach(async () => {
  await act(async () => root.unmount())
  chunkReloadDeps.reload = originalReload
  sessionStorage.clear()
  window.history.replaceState(null, '', '/')
  vi.restoreAllMocks()
})

const text = () => host.textContent ?? ''

async function mountApp() {
  await act(async () => root.render(<App />))
}

it('a chunk load error reaching the boundary reloads the page once', async () => {
  planted.error = CHUNK_ERROR
  await mountApp()
  expect(reload).toHaveBeenCalledTimes(1)
  expect(sessionStorage.getItem(CHUNK_RELOAD_GUARD_KEY)).not.toBeNull()
})

it('a second chunk failure inside the guard does not reload and shows the error as today', async () => {
  planted.error = CHUNK_ERROR
  await mountApp()
  expect(reload).toHaveBeenCalledTimes(1)

  // the reloaded tab fails the same way: the guard holds, the error is shown
  await act(async () => root.unmount())
  root = createRoot(host)
  await mountApp()
  expect(reload).toHaveBeenCalledTimes(1)
  expect(text()).toContain('Something went wrong')
  expect(text()).toContain('Failed to fetch dynamically imported module')
})

it('an unrelated error never reloads and shows the error', async () => {
  planted.error = new Error('Cannot read properties of undefined')
  await mountApp()
  expect(reload).not.toHaveBeenCalled()
  expect(sessionStorage.getItem(CHUNK_RELOAD_GUARD_KEY)).toBeNull()
  expect(text()).toContain('Something went wrong')
})

it('a vite:preloadError reloads once, and its rethrow is suppressed only when it reloads', async () => {
  await mountApp()
  const first = new Event('vite:preloadError', { cancelable: true }) as Event & { payload?: unknown }
  first.payload = CHUNK_ERROR
  await act(async () => { window.dispatchEvent(first) })
  expect(reload).toHaveBeenCalledTimes(1)
  expect(first.defaultPrevented).toBe(true)

  const repeat = new Event('vite:preloadError', { cancelable: true }) as Event & { payload?: unknown }
  repeat.payload = CHUNK_ERROR
  await act(async () => { window.dispatchEvent(repeat) })
  expect(reload).toHaveBeenCalledTimes(1)
  expect(repeat.defaultPrevented).toBe(false)
})
