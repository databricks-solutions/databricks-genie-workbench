/**
 * chat-3ag (a), CM-3: what the expected sources picker offers, and what a pick
 * becomes. A workspace asset becomes an expected source by its kind (ASSET_SOURCE_KIND). An MCP server and a skill are
 * expected sources too (question_set 1.32: mcp_server and skill). A tool a run has called is offered as the kind it is:
 * a service as an MCP server, a skill as a skill, and (2026-12-22) a plain tool as a Tool, an expected tool of its own
 * (question_set 1.20), never relabelled a skill. Where only sources can be picked, a plain tool isn't offered.
 *
 * The asset-kind to source-kind mapping is the package's (genie_one_eval.contracts.source_kinds.ASSET_SOURCE_KIND, the
 * one home). Request ab asks for its mirror in lib, with a parity test. Until then this is that mapping. A dashboard
 * is a question_set 1.12 source.
 */
import type { DraftSource, DraftTool, ScopeAssetOption } from "@/types"

export const ASSET_SOURCE_KIND: Readonly<Record<string, DraftSource["kind"]>> = {
  table: "table_or_metric_view", view: "table_or_metric_view", metric_view: "table_or_metric_view",
  genie_agent: "agent", dashboard: "dashboard",
}

/** A tool a run called, as the expected source kind it becomes (question_set 1.32): a service is an MCP server, a
 * skill a skill. A plain tool is no source kind: it's picked as an expected tool (ToolPick). */
export const TOOL_SOURCE_KIND: Readonly<Record<Exclude<DraftTool["kind"], "tool">, DraftSource["kind"]>> = {
  mcp: "mcp_server", skill: "skill",
}

/** Whether a kind's path is a name a person reads (a Unity Catalog name); a Genie Agent's or dashboard's is an ID,
 * never shown (the display rule: an ID is named, not printed). */
export const PATH_SHOWN: ReadonlySet<string> = new Set(["table", "view", "metric_view", "table_or_metric_view"])

/** The tool kinds an expected source can be (its ref is the service or the skill's name). */
const TOOL_SOURCE_KINDS: ReadonlySet<string> = new Set(["mcp_server", "skill"])

/** The asset kinds offered, in the order they're listed: Table, Metric view, Genie Agent, Dashboard. */
const ASSET_ORDER = ["table", "view", "metric_view", "genie_agent", "dashboard"] as const

/** One pick: a workspace asset, a skill or an MCP server, saved as an expected source. `typed` is a name typed with no
 * match, offered as a skill or an MCP server by that name. */
export interface SourcePick { as: "source"; kind: string; name: string; path: string; source: DraftSource; typed?: boolean }
/** A plain tool a run called, saved as an expected tool (kind tool). */
export interface ToolPick { as: "tool"; kind: "tool"; name: string; path: string; tool: DraftTool; typed?: false }
export type Pick = SourcePick | ToolPick

/** Whether a pick's path shows beside its name: a Unity Catalog name always; a tool source's when it differs from its
 * name. A typed pick's path never shows (it is the name). */
export function pathShown(p: Pick): boolean {
  return p.as === "tool" || TOOL_SOURCE_KINDS.has(p.kind) ? p.path !== p.name : PATH_SHOWN.has(p.kind)
}

const asSource = (a: ScopeAssetOption): Pick | null => {
  const kind = ASSET_SOURCE_KIND[a.kind]
  return kind ? { as: "source", kind: a.kind, name: a.name || a.ref, path: a.ref, source: { kind, ref: a.ref, ...(a.name ? { name: a.name } : {}) } } : null
}

/** A tool the user's runs have called, as the kind it is: an MCP server by its service, a skill by its name, a plain
 * tool as a Tool (only where tools can be picked; null otherwise). */
const asTool = (t: DraftTool, toolsPickable: boolean): Pick | null => {
  const name = t.display_name || t.name
  if (t.kind === "tool") {
    return toolsPickable ? { as: "tool", kind: "tool", name, path: t.name, tool: { name: t.name, kind: "tool", ...(t.display_name ? { display_name: t.display_name } : {}) } } : null
  }
  const kind = TOOL_SOURCE_KIND[t.kind]
  return { as: "source", kind, name, path: t.name, source: { kind, ref: t.name, ...(t.display_name ? { name: t.display_name } : {}) } }
}

/** What a search offers: the matching assets by kind, then the matching skills and MCP servers seen; with no match at
 * all, the name as typed, as a skill and as an MCP server. Anything already expected is left out (a legacy expected tool
 * of the same name counts as expected). */
export function picksFor(typed: string, assets: readonly ScopeAssetOption[], seen: readonly DraftTool[],
  sources: readonly DraftSource[], tools: readonly DraftTool[], toolsPickable = false): Pick[] {
  const q = typed.trim()
  const lower = q.toLowerCase()
  const has = (p: Pick) => p.as === "tool"
    ? tools.some((t) => t.name === p.path)
    : sources.some((s) => s.kind === p.source.kind && s.ref === p.source.ref)
      || (TOOL_SOURCE_KINDS.has(p.kind) && tools.some((t) => t.name === p.path))
  const fromAssets = [...assets].sort((a, b) => ASSET_ORDER.indexOf(a.kind as never) - ASSET_ORDER.indexOf(b.kind as never))
    .map(asSource).filter((p): p is Pick => p != null)
  const fromSeen = seen.filter((t) => !lower || t.name.toLowerCase().includes(lower) || (t.display_name ?? "").toLowerCase().includes(lower)).map((t) => asTool(t, toolsPickable)).filter((p): p is Pick => p != null)
  const seenKeys = new Set<string>()
  const fresh = (p: Pick) => {
    const key = `${p.kind}:${p.path}`
    if (seenKeys.has(key) || has(p)) return false
    seenKeys.add(key)
    return true
  }
  const found = [...fromAssets, ...fromSeen].filter(fresh)
  if (found.length > 0 || !q) return found
  return (["skill", "mcp_server"] as const)
    .map((kind): SourcePick => ({ as: "source", kind, name: q, path: q, source: { kind, ref: q }, typed: true }))
    .filter(fresh)
}
