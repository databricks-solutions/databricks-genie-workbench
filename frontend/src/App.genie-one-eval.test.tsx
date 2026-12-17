// @vitest-environment jsdom
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { ApiError } from '@/lib/api'
import { CONFIG_EXAMPLE } from '@/components/genie-one-eval/fixtures'

const api = vi.hoisted(() => ({
  getSpaceDetail: vi.fn(),
  getGenieOneEvalAvailability: vi.fn(),
  getGenieOneEvalConfig: vi.fn(),
}))
vi.mock('@/lib/api', async (importOriginal) => ({ ...(await importOriginal<typeof import('@/lib/api')>()), ...api }))

// Only the navigation gate is under test; the views and the theme are stubbed.
vi.mock('@/pages/SpaceList', () => ({ SpaceList: () => <div>space-list</div> }))
vi.mock('@/pages/SpaceDetail', () => ({ SpaceDetail: () => <div>space-detail</div> }))
vi.mock('@/pages/AdminDashboard', () => ({ AdminDashboard: () => <div>admin</div> }))
vi.mock('@/pages/HowItWorks', () => ({
  HowItWorks: ({ tab, genieOneEvalVisible }: { tab?: string; genieOneEvalVisible?: boolean }) => (
    <div>how-it-works:{tab ?? 'agents'}:{genieOneEvalVisible ? 'g1e' : 'no-g1e'}</div>
  ),
}))
vi.mock('@/components/CreateAgentChat', () => ({ CreateAgentChat: () => <div>create-agent</div> }))
vi.mock('@/components/ThemeToggle', () => ({ ThemeToggle: () => null }))
vi.mock('@/hooks/useTheme', () => ({ useTheme: () => undefined }))
vi.mock('@/pages/GenieOneEval', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/pages/GenieOneEval')>()),
  GenieOneEval: ({ access, runId, onScopeCreated }: { access: { recheck: (refresh?: boolean) => void }; runId?: string; onScopeCreated?: (id: string) => void }) => (
    <div>
      genie-one-eval-page{runId ? `:${runId}` : ''}
      <button data-testid="stub-recheck" onClick={() => access.recheck(true)}>recheck</button>
      <button data-testid="stub-created" onClick={() => onScopeCreated?.('synthetic-scope')}>created</button>
    </div>
  ),
}))

import App from './App'

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  // The tab's gate (api 1.62) answers ready unless a test says otherwise; /config is read after it.
  api.getGenieOneEvalAvailability.mockResolvedValue({ enabled: true, configured: true })
  host = document.createElement('div')
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  window.history.replaceState(null, '', '/')
})

const text = () => host.textContent ?? ''
const navButton = () => host.querySelector('[data-testid="g1e-nav"]') as HTMLButtonElement | null

/** Each page loads at its own boundary; this lets a page's module arrive past its loading state. */
async function settle() {
  for (let i = 0; i < 200 && host.querySelector('[data-testid="page-loading"]'); i++) {
    await act(async () => { await new Promise((resolve) => setTimeout(resolve, 10)) })
  }
}

async function mount(url: string) {
  window.history.replaceState(null, '', url)
  await act(async () => root.render(<App />))
  await settle()
}

/** A promise the test settles by hand, for an answer that arrives late. */
function pendingOf<T>(mock: { mockReturnValue: (value: Promise<T>) => unknown }) {
  let settle: { resolve: (v: unknown) => void; reject: (e: unknown) => void } = { resolve: () => {}, reject: () => {} }
  mock.mockReturnValue(new Promise((resolve, reject) => { settle = { resolve, reject } }))
  return settle
}

describe('walk W10: the header never wraps a label', () => {
  it('each nav link keeps its name on one line, shown from lg up; below lg its icon alone, named for assistive tech', async () => {
    api.getGenieOneEvalConfig.mockResolvedValue(CONFIG_EXAMPLE)
    await mount('/?view=genie-one-eval')
    const nav = host.querySelector('nav[aria-label="Main"]')!
    const buttons = [...nav.querySelectorAll('button')]
    expect(buttons.map((b) => b.getAttribute('aria-label'))).toEqual(['Agents', 'Genie One Eval', 'Admin', 'How It Works'])  // Genie One Eval beside Agents
    for (const b of buttons) {
      expect(b.className).toContain('whitespace-nowrap')
      expect(b.getAttribute('title')).toBe(b.getAttribute('aria-label'))
      // The label hides below lg (CSS), leaving the icon; the accessible name stays.
      expect(b.querySelector('[data-testid="nav-label"]')?.className).toBe('hidden lg:inline')
      expect(b.querySelector('svg')?.getAttribute('aria-hidden')).toBe('true')
    }
    expect(buttons[1].getAttribute('aria-current')).toBe('page')  // Genie One Eval, now second
    expect(buttons[0].getAttribute('aria-current')).toBeNull()
    expect([...host.querySelectorAll('header span')].find((s) => s.textContent === 'Genie Workbench')?.className).toContain('whitespace-nowrap')
  })
})

describe('wi_m1_15 navigation (WI-M1-15)', () => {
  it('wi_m1_15 flag on and access: the header shows Genie One Eval and ?view=genie-one-eval opens it', async () => {
    api.getGenieOneEvalConfig.mockResolvedValue(CONFIG_EXAMPLE)
    await mount('/?view=genie-one-eval')
    expect(navButton()?.textContent).toContain('Genie One Eval')
    expect(text()).toContain('genie-one-eval-page')
  })

  it('wi_m1_15 the header button opens the view from the list', async () => {
    api.getGenieOneEvalConfig.mockResolvedValue(CONFIG_EXAMPLE)
    await mount('/')
    expect(text()).toContain('space-list')
    await act(async () => navButton()!.click())
    await settle()
    expect(text()).toContain('genie-one-eval-page')
    expect(window.location.search).toBe('?view=genie-one-eval')
  })

  it('wi_m1_15 a run deep link opens Run detail', async () => {
    api.getGenieOneEvalConfig.mockResolvedValue(CONFIG_EXAMPLE)
    await mount('/?view=genie-one-eval&run=r1&tab=questions')
    expect(text()).toContain('genie-one-eval-page:r1')
  })

  it('wi_m1_15 flag off: no header entry and a direct link falls back to the list view', async () => {
    api.getGenieOneEvalAvailability.mockRejectedValue(new ApiError('Not Found', 404))
    await mount('/?view=genie-one-eval')
    expect(navButton()).toBeNull()
    expect(text()).toContain('space-list')
    expect(text()).not.toContain('genie-one-eval-page')
    expect(window.location.search).toBe('')
    expect(api.getGenieOneEvalConfig).not.toHaveBeenCalled()
  })

  it('wi_m1_15 enabled false is treated as the flag off', async () => {
    api.getGenieOneEvalAvailability.mockResolvedValue({ enabled: false, configured: false })
    await mount('/?view=genie-one-eval')
    expect(navButton()).toBeNull()
    expect(text()).toContain('space-list')
  })

  it('wi_m1_15 no access: no header entry and a direct link shows the no-access state', async () => {
    api.getGenieOneEvalAvailability.mockRejectedValue(new ApiError('Genie One Eval access requires a workspace admin or the configured group', 403))
    await mount('/?view=genie-one-eval')
    expect(navButton()).toBeNull()
    expect(text()).toContain("You don't have access to Genie One Eval. Ask a workspace admin for access.")
    expect(text()).not.toContain('configured group')
  })
})

describe('wi_ux2_10 the tab and the view while /config loads (AC-WI-UX2-10.4, W2)', () => {
  it('W2 the header entry shows as soon as /availability says ready, before /config answers', async () => {
    const config = pendingOf(api.getGenieOneEvalConfig)
    await mount('/?view=genie-one-eval&run=r1')
    expect(text()).toContain('genie-one-eval-page:r1')
    expect(navButton()).not.toBeNull()
    await act(async () => config.resolve(CONFIG_EXAMPLE))
    expect(text()).toContain('genie-one-eval-page:r1')
    expect(navButton()).not.toBeNull()
  })

  it('wi_ux2_10 the flag found off after the view rendered falls back to the list', async () => {
    const gate = pendingOf(api.getGenieOneEvalAvailability)
    await mount('/?view=genie-one-eval')
    await act(async () => gate.reject(new ApiError('Not Found', 404)))
    expect(text()).toContain('space-list')
    expect(text()).not.toContain('genie-one-eval-page')
  })

  it('wi_ux2_10 no access found after the view rendered shows the no-access state', async () => {
    const gate = pendingOf(api.getGenieOneEvalAvailability)
    await mount('/?view=genie-one-eval')
    await act(async () => gate.reject(new ApiError('Forbidden', 403)))
    expect(text()).toContain("You don't have access to Genie One Eval.")
    expect(text()).not.toContain('genie-one-eval-page')
  })
})

describe('q19 each page loads at its own boundary', () => {
  const loading = () => host.querySelector('[data-testid="page-loading"]')

  it('q19 a page shows the shared loading state until its module arrives, then the page', async () => {
    window.history.replaceState(null, '', '/?view=how-it-works')
    act(() => root.render(<App />))
    expect(loading()).not.toBeNull()
    expect(text()).not.toContain('how-it-works')
    await settle()
    expect(loading()).toBeNull()
    expect(text()).toContain('how-it-works')
  })

  it('q19 Create loads only once visited, and keeps its state after you leave it', async () => {
    api.getGenieOneEvalConfig.mockResolvedValue(CONFIG_EXAMPLE)
    await mount('/')
    expect(text()).not.toContain('create-agent')
    window.history.pushState(null, '', '/?view=create')
    await act(async () => { window.dispatchEvent(new PopStateEvent('popstate')) })
    await settle()
    expect(text()).toContain('create-agent')
    const agents = [...host.querySelectorAll('nav button')].find((b) => b.textContent?.includes('Agents')) as HTMLButtonElement
    await act(async () => agents.click())
    expect(text()).toContain('space-list')
    expect(text()).toContain('create-agent')
  })
})

describe('wi_m1_17 setup recheck (WI-M1-17)', () => {
  it('wi_m1_17 Check again refetches /config with refresh=true', async () => {
    api.getGenieOneEvalConfig.mockResolvedValue(CONFIG_EXAMPLE)
    await mount('/?view=genie-one-eval')
    expect(api.getGenieOneEvalConfig).toHaveBeenLastCalledWith(false)
    await act(async () => (host.querySelector('[data-testid="stub-recheck"]') as HTMLButtonElement).click())
    expect(api.getGenieOneEvalConfig).toHaveBeenLastCalledWith(true)
  })

  it('wi_m1_17 the client sends ?refresh=true only on a recheck', async () => {
    const { getGenieOneEvalConfig } = await vi.importActual<typeof import('@/lib/api')>('@/lib/api')
    const fetchMock = vi.fn(async () => new Response(JSON.stringify(CONFIG_EXAMPLE), { status: 200 }))
    vi.stubGlobal('fetch', fetchMock)
    try {
      await getGenieOneEvalConfig()
      await getGenieOneEvalConfig(true)
      expect(fetchMock.mock.calls.map((c) => (c as unknown[])[0])).toEqual([
        '/api/genie-one-eval/config',
        '/api/genie-one-eval/config?refresh=true',
      ])
    } finally {
      vi.unstubAllGlobals()
    }
  })
})

describe('lane Q26i (pre-walk review 2 A25): a created scope replaces New scope in the history', () => {
  it('opens the scope in the New scope entry, so Back leaves the wizard rather than reopening a blank New scope', async () => {
    api.getGenieOneEvalConfig.mockResolvedValue(CONFIG_EXAMPLE)
    await mount('/?view=genie-one-eval&new_scope=1')
    const before = window.history.length
    await act(async () => (host.querySelector('[data-testid="stub-created"]') as HTMLButtonElement).click())
    const params = new URLSearchParams(window.location.search)
    expect(params.get('new_scope')).toBeNull()
    expect(window.location.search).toContain('synthetic-scope')
    expect(window.history.length).toBe(before)
  })
})

describe('How It Works has a Genie One Eval tab, shown only when Genie One Eval is visible', () => {
  it('the top nav opens How It Works on its Agents tab', async () => {
    await mount('/?view=list')
    const nav = host.querySelector('nav[aria-label="Main"]')!
    const how = [...nav.querySelectorAll('button')].find((b) => b.getAttribute('aria-label') === 'How It Works') as HTMLButtonElement
    await act(async () => how.click())
    await settle()
    expect(window.location.search).toBe('?view=how-it-works&tab=agents')
    expect(text()).toContain('how-it-works:agents:g1e')
  })

  it('with Genie One Eval visible, the tab is handed to the page, and its deep link opens the tab', async () => {
    await mount('/?view=how-it-works&tab=genie-one-eval')
    expect(text()).toContain('how-it-works:genie-one-eval:g1e')
  })

  it('with Genie One Eval off, the page is told it is not visible, and the tab shows as Agents', async () => {
    api.getGenieOneEvalAvailability.mockResolvedValue({ enabled: false, configured: false })
    await mount('/?view=how-it-works&tab=genie-one-eval')
    await settle()
    expect(text()).toContain('how-it-works:genie-one-eval:no-g1e')
  })

  it('the old ?view=genie-one-eval&tab=how link redirects to How It Works on its Genie One Eval tab', async () => {
    api.getGenieOneEvalConfig.mockResolvedValue(CONFIG_EXAMPLE)
    await mount('/?view=genie-one-eval&tab=how')
    expect(window.location.search).toBe('?view=how-it-works&tab=genie-one-eval')
    expect(text()).toContain('how-it-works:genie-one-eval:g1e')
    expect(navButton()).not.toBeNull()
  })
})
