/**
 * A scope row's rules (WK2's approved mock; a answers, in
 * `.harness/requests/human/2026-12-02-lead-human-slice-1-2--notes.md`), first the Scopes list's and, since UI-2
 * removed that list, the Benchmarks screen's and the scope pages'. Each row reads one `ScopeSummary`. The optional
 * fields are absent from an older backend, and a row then shows what it has, never a guess.
 *
 * - Status words: Ready, Thin, Can't plan, Not resolved and Not checked are glossary terms (pre-walk
 *   review 2 A17); Running and Generating say what is happening.
 * - The headline is the by-level scorecard's Certified-or-Defined score, and its change is that same headline's,
 *   in points against the run's baseline.
 */
import type { ScopeSummary } from "@/types"
import { domainPathText } from "@/lib/genie-one-eval-display"
import { scopeRefusalText } from "./scope-copy"
import { pointsBetween, type Tone } from "@/lib/genie-one-eval-v2"

// Lane Q26i (not_checked, a resolved scope with no scope check (resolved before the check
// existed, or a row from a backend that doesn't send it), which never reads Ready.
export type ScopeStatus = "ready" | "thin" | "cant_plan" | "not_resolved" | "not_checked" | "running" | "generating"

export const STATUS_DISPLAY: Readonly<Record<ScopeStatus, { word: string; tone: Tone; icon: string }>> = {
  cant_plan: { word: "Can't plan", tone: "wrong", icon: "✕" },
  thin: { word: "Thin", tone: "warning", icon: "⚠" },
  ready: { word: "Ready", tone: "right", icon: "✓" },
  not_resolved: { word: "Not resolved", tone: "neutral", icon: "–" },
  not_checked: { word: "Not checked", tone: "neutral", icon: "–" },
  running: { word: "Running", tone: "info", icon: "◐" },
  generating: { word: "Generating", tone: "info", icon: "◐" },
}

export const NOT_RESOLVED_HOLDS_TEXT = "Not resolved yet, so nothing is counted. Resolve to see what it holds."
export const NOT_READ_TEXT = "Not read yet"
export const NO_RUN_TEXT = "No run yet"

const plural = (n: number, one: string, many: string) => `${n.toLocaleString("en-US")} ${n === 1 ? one : many}`

/** The scope's name, else its key (a backend before the list's fields). */
export const scopeName = (row: ScopeSummary): string => (row.name && row.name.trim() !== "" ? row.name : row.scope_id)

export function scopeStatus(row: ScopeSummary): ScopeStatus {
  if (row.active?.kind === "run") return "running"
  if (row.active?.kind === "generate") return "generating"
  if (!row.resolved) return "not_resolved"
  if (row.scope_check?.verdict === "not_plannable") return "cant_plan"
  if (row.scope_check?.verdict === "thin") return "thin"
  if (row.scope_check == null) return "not_checked"
  return "ready"
}

/** What a scope with no check needs. */
export const NOT_CHECKED_DETAIL_TEXT = "Resolved before the scope check existed. Resolve it again to check it."

/** "Domains: Finance, Sales · demo_retail.sales": where the scope reaches, by domain then catalog or schema. */
export function reachText(row: ScopeSummary): string | null {
  // "Example Airline Commercial › Loyalty", from the tag key; the resource path is never shown.
  const domains = (row.domains ?? []).map((d) => domainPathText(d.tag_key))
  const places = [...(row.contains?.catalogs ?? []), ...(row.contains?.schemas ?? [])]
  const parts = [
    ...(domains.length > 0 ? [`${domains.length === 1 ? "Domain" : "Domains"}: ${domains.join(", ")}`] : []),
    ...(places.length > 0 ? [domains.length > 0 ? places.join(", ") : `${places.length === 1 ? "Catalog" : "Catalogs"}: ${places.join(", ")}`] : []),
  ]
  return parts.length > 0 ? parts.join(" · ") : null
}

export interface HoldsChip { label: string; found: boolean; note?: boolean }

/**
 * The resolution's assets by kind, as counted chips. Genie Agents and dashboards are found from the tables a scope
 * reads, so their chips are drawn dashed. Counts from an older resolution end with "as of version N".
 */
export function holdsChips(row: ScopeSummary): HoldsChip[] {
  const c = row.asset_counts
  if (c == null) return []
  const chips: HoldsChip[] = [
    { label: plural(c.table, "table", "tables"), found: false },
    { label: plural(c.view, "view", "views"), found: false },
    { label: plural(c.metric_view, "metric view", "metric views"), found: false },
    ...(c.genie_agent > 0 ? [{ label: plural(c.genie_agent, "Genie Agent", "Genie Agents"), found: true }] : []),
    ...(c.dashboard > 0 ? [{ label: plural(c.dashboard, "dashboard", "dashboards"), found: true }] : []),
  ]
  if (c.scope_version < row.version) chips.push({ label: `as of version ${c.scope_version}`, found: false, note: true })
  return chips
}

/** What the holds cell says when there are no counts. */
export function holdsFallbackText(row: ScopeSummary): string | null {
  if (row.asset_counts != null) return null
  return row.resolved ? (row.asset_counts === undefined ? NOT_READ_TEXT : null) : NOT_RESOLVED_HOLDS_TEXT
}

export interface ResultParts {
  percent: string
  ofText: string
  levelsText: string | null
  changeText: string | null
  changeTone: "up" | "down" | "flat" | null
}

const right = (value: number, evaluable: number) => Math.round(value * evaluable)

/** The latest run's Certified-or-Defined headline, as the mock draws it; null when there's no headline to show. */
export function resultParts(row: ScopeSummary, run: ScopeSummary["latest_run"] = row.latest_run): ResultParts | null {
  return runResultParts(run)
}

/** A run's headline parts as a list row shows them (the Scopes list's and, the Benchmarks list's). */
export function runResultParts(run: ScopeSummary["latest_run"]): ResultParts | null {
  const head = run?.headline
  if (run == null || head == null || typeof head.value !== "number") return null
  const level = (word: string, s: typeof run.certified) =>
    (s != null && typeof s.value === "number" && s.evaluable > 0 ? `${word} ${right(s.value, s.evaluable)} of ${s.evaluable}` : null)
  const levels = [level("Certified", run.certified), level("Defined", run.defined)].filter(Boolean)
  // The pre-walk review 3.7: the one rule (G-JDG-09), the shown percentages' difference; the baseline's value is the
  // headline's less the change the API sends in points
  const pts = typeof run.change_pts === "number" ? pointsBetween(head.value, head.value - run.change_pts / 100) : null
  return {
    percent: `${Math.round(head.value * 100)}%`,
    ofText: `${right(head.value, head.evaluable)} of ${head.evaluable}`,
    levelsText: levels.length > 0 ? levels.join(" · ") : null,
    changeText: pts == null ? null : pts > 0 ? `▲ ${pts} pts vs baseline` : pts < 0 ? `▼ ${-pts} pts vs baseline` : "● no change vs baseline",
    changeTone: pts == null ? null : pts > 0 ? "up" : pts < 0 ? "down" : "flat",
  }
}

/** The line under the status pill: the check's figures, the refusal's own words, or what is waiting. */
export function statusDetail(row: ScopeSummary): string | null {
  const status = scopeStatus(row)
  const check = row.scope_check
  if (status === "cant_plan") return check?.refusal ? scopeRefusalText(check.refusal, null) : null
  if (status === "thin" && check != null) {
    const parts = [
      ...(typeof check.questions === "number" ? [plural(check.questions, "question", "questions")] : []),
      ...(typeof check.held_out === "number" ? [`${check.held_out} held out`] : []),
    ]
    return parts.length > 0 ? parts.join(", ") : null
  }
  if (status === "not_checked") return NOT_CHECKED_DETAIL_TEXT
  if (status === "running") return "A run is asking Genie One"
  if (status === "generating") return "Generating questions"
  if (status === "ready") {
    const fixes = row.latest_run?.fixes_waiting
    return typeof fixes === "number" && fixes > 0 ? plural(fixes, "fix waiting", "fixes waiting") : null
  }
  return null
}
