/**
 * how the Scope check names and groups
 * the assets it lists, one rule for its action groups and its Excluded list.
 * - An asset is named by its name when any read has it (a table's from its ref; a dashboard's or Genie Agent's from the
 *   picker's options, which list them as the app sees them), else by its kind and a short, stable form of its ID, never
 *   by its kind word alone. Where the workspace's host is known, a dashboard or Genie Agent links to its page.
 * - Rows that read the same are one group: one line per kind (and per reason, in Excluded) with its count.
 */
import { assetDisplayName } from "@/lib/genie-one-eval-display"
import type { Resolution, ScopeCheck } from "@/types"

/** ref -> the name a read gave it (the picker's options). */
export type AssetNames = ReadonlyMap<string, string>
export const NO_NAMES: AssetNames = new Map()

const DATA_KINDS: ReadonlySet<string> = new Set(["table", "view", "metric_view", "catalog", "schema"])

const KIND_NOUN: Readonly<Record<string, [string, string]>> = {
  table: ["table", "tables"], view: ["view", "views"], metric_view: ["metric view", "metric views"],
  catalog: ["catalog", "catalogs"], schema: ["schema", "schemas"], dashboard: ["dashboard", "dashboards"],
  genie_agent: ["Genie Agent", "Genie Agents"], page: ["Page", "Pages"], domain: ["domain", "domains"],
}

/** "dashboard" or "dashboards", by count; an unknown kind reads "asset". */
export function kindNoun(kind: string, n: number): string {
  const [one, many] = Object.hasOwn(KIND_NOUN, kind) ? KIND_NOUN[kind] : ["asset", "assets"]
  return n === 1 ? one : many
}

const capital = (s: string) => (s ? s[0].toUpperCase() + s.slice(1) : s)

/** An ID's short, stable form: its last 8 characters after an ellipsis when it is longer. The end, not the start:
 *  a workspace's dashboard IDs share their leading characters (01f0…), so only the end tells two apart. */
export function shortId(ref: string): string {
  return ref.length > 10 ? `…${ref.slice(-8)}` : ref
}

/** The asset as the Scope check names it: its name when a read gave one, else its kind and its short ID. */
export function scopeAssetLabel(ref: string, kind: string, names: AssetNames = NO_NAMES): string {
  if (DATA_KINDS.has(kind)) return assetDisplayName(ref, kind)
  if (kind === "domain" && ref) return names.get(ref)?.trim() || ref  // a domain's ref is its tag key, its own name
  const named = names.get(ref)
  if (named && named.trim()) return named.trim()
  return `${capital(kindNoun(kind, 1))} ${shortId(ref)}`
}

/** A dashboard's or Genie Agent's page on the workspace, or a table's in Catalog Explorer; null without the host. */
export function workspaceAssetUrl(ref: string, kind: string, host: string | null): string | null {
  if (host == null || !ref) return null
  const id = encodeURIComponent(ref)
  if (kind === "dashboard") return `https://${host}/dashboardsv3/${id}`
  if (kind === "genie_agent") return `https://${host}/genie/rooms/${id}`
  const parts = ref.split(".")
  if ((kind === "table" || kind === "view" || kind === "metric_view") && parts.length === 3) {
    return `https://${host}/explore/data/${parts.map(encodeURIComponent).join("/")}`
  }
  return null
}

export interface KindGroup<T> {
  kind: string
  items: T[]
}

/** Items grouped by kind, in first-seen order, each group's items in their own order. */
export function groupByKind<T extends { kind: string }>(items: readonly T[]): KindGroup<T>[] {
  const out = new Map<string, T[]>()
  for (const item of items) out.set(item.kind, [...(out.get(item.kind) ?? []), item])
  return [...out].map(([kind, list]) => ({ kind, items: list }))
}

/** A request_access group's line for one kind: "27 dashboards the app can't read". */
export function cantReadText(kind: string, n: number): string {
  return `${n} ${kindNoun(kind, n)} the app can't read`
}

/** What the owner grants, by kind: a dashboard's Can View, a Genie Agent's Can run, a data asset's SELECT (its catalog's BROWSE). */
export function grantWhatText(kind: string): string {
  if (kind === "dashboard") return "Can View"
  if (kind === "genie_agent") return "Can run"
  if (kind === "catalog" || kind === "schema") return "BROWSE"
  return "SELECT"
}

/** Who grants, by kind: the asset's owner, named as the kind reads. */
export function grantWhoText(kind: string, n: number): string {
  return n === 1 ? `the ${kindNoun(kind, 1)}'s owner` : `each ${kindNoun(kind, 1)}'s owner`
}

/** A sharing grant's steps (a dashboard or Genie Agent has no GRANT statement): once for the group. */
export function shareStepsText(kind: string): string[] {
  const noun = kindNoun(kind, 1)
  return [`Open each ${noun} below (its link opens it in the workspace).`, "Choose Share.",
    `Add the app's service principal with ${grantWhatText(kind)}.`]
}

/** Where a statement sits in a grant block: comments first, then USE CATALOG, USE SCHEMA, then the rest. */
function grantRank(line: string): number {
  if (line.startsWith("--")) return 0
  if (/^GRANT USE CATALOG\b/i.test(line)) return 1
  if (/^GRANT USE SCHEMA\b/i.test(line)) return 2
  return 3
}

/**
 * the one rule for a block of several assets' grants. Each grant may
 * hold several statements, one per line (a table's USE CATALOG, USE SCHEMA and SELECT); the block lists each statement
 * once, each USE CATALOG and USE SCHEMA once per catalog and schema, before the SELECTs, otherwise in the order given.
 */
export function grantLinesOf(grants: readonly (string | null | undefined)[]): string[] {
  const lines = [...new Set(grants.flatMap((g) => (g ?? "").split("\n")).map((l) => l.trim()).filter((l) => l !== ""))]
  return lines.map((line, i) => ({ line, i })).sort((a, b) => grantRank(a.line) - grantRank(b.line) || a.i - b.i).map((x) => x.line)
}

const fieldsOf = (value: unknown): Record<string, unknown> => (value != null && typeof value === "object" ? value as Record<string, unknown> : {})
const listOf = (value: unknown): unknown[] => (Array.isArray(value) ? value : [])
const stringOf = (value: unknown): string => (typeof value === "string" ? value : "")

/**
 * what the app's own service principal can't read, as the scope
 * check lists it (its request_access actions, scope 1.60), one row per asset, its kind from the resolution where it
 * lists the ref, else a three-part ref is a table. The Access step renders these, the one place for a scope's grants.
 */
export function appReadRowsOf(check: ScopeCheck | null | undefined, resolution: Resolution | null | undefined): { ref: string; kind: string; grant: string | null }[] {
  const kinds = new Map<string, string>()
  for (const entry of [...listOf(resolution?.excluded), ...listOf(resolution?.assets)]) {
    const e = fieldsOf(entry)
    if (typeof e.ref === "string" && typeof e.kind === "string") kinds.set(e.ref, e.kind)
  }
  const rows = new Map<string, { ref: string; kind: string; grant: string | null }>()
  for (const reason of listOf(check?.reasons)) {
    for (const raw of listOf(fieldsOf(reason).actions)) {
      const a = fieldsOf(raw)
      const ref = stringOf(a.asset_ref)
      if (a.action !== "request_access" || ref === "" || rows.has(ref)) continue
      rows.set(ref, { ref, kind: kinds.get(ref) ?? (ref.split(".").length === 3 ? "table" : "asset"), grant: stringOf(a.grant) || null })
    }
  }
  return [...rows.values()]
}

/** An Excluded group's line: "27 dashboards", with its reason beside it. */
export function excludedGroupText(kind: string, n: number): string {
  return `${n} ${kindNoun(kind, n)}`
}
