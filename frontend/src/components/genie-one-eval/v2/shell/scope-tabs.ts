/**
 * A scope's tabs (prototype frame 03), in the frame's order. Every one is open: Fixes, Map and
 * Settings opened on their screens with W2-1 (a2).
 */
export const SCOPE_PAGE_TABS = ["overview", "runs", "benchmark", "fixes", "map", "settings"] as const
export type ScopePageTab = (typeof SCOPE_PAGE_TABS)[number]

export const SCOPE_PAGE_TAB_LABEL: Record<ScopePageTab, string> = {
  overview: "Overview", runs: "Runs", benchmark: "Benchmark", fixes: "Fixes", map: "Map", settings: "Settings",
}

export const isScopePageTab = (step: string | undefined): step is ScopePageTab =>
  step != null && (SCOPE_PAGE_TABS as readonly string[]).includes(step)

export const scopeTabId = (tab: ScopePageTab) => `g1e-scope-tab-${tab}`
