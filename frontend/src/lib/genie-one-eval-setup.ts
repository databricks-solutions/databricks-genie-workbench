/**
 * Setup and access (ux-spec Screen 11): the checks of `GET /config`
 * grouped as Needed to run, Improves results and Not used, each open only when
 * it needs attention, by the same rule as the page's setup indicator.
 */
import {
  GENIE_ONE_API_PREVIEW_GRANT,
  GENIE_ONE_MCP_GRANT,
  UNKNOWN_GRANT_TEXT,
  formatRelative,
  grantStatusOf,
  sortGrants,
} from "@/lib/genie-one-eval"
import { assetDisplayName } from "@/lib/genie-one-eval-display"
import type { GenieOneEvalConfig, GrantStatus, NotUsedCheck } from "@/types"

export type SetupGroupId = "needed" | "improves" | "not_used"

export const SETUP_GROUP_TITLES: Record<SetupGroupId, string> = {
  needed: "Needed to run",
  improves: "Improves results",
  not_used: "Not used by this install",
}

export const COULDNT_CHECK_PREFIX = "? Couldn't check: "

export const GRANT_WAIT_TEXT = "Grants can take a few minutes to apply. Check again in 5 min"

/** Rows GET /config never probes, since it holds no asset to probe them on (x-grant-ids x-probe "unknown"). */
const NO_ASSET_TO_PROBE = new Set(["app_sp.scope_catalog.browse", "app_sp.effective_permissions.read_metadata"])

/** A row Not used by this install: the app's own list (NotUsedCheck), or an optional check with no asset to check it against. */
export type NotUsedItem = NotUsedCheck | { id: string; needed_for: string[]; why: "no_asset" }

export interface SetupGroups {
  needed: GrantStatus[]
  improves: GrantStatus[]
  notUsed: NotUsedItem[]
}

/** An optional row the app has no asset to check (x-probe unknown): unknown, and never a thing to look at. */
function hasNoAsset(grant: GrantStatus): boolean {
  return !grant.required && NO_ASSET_TO_PROBE.has(grant.id) && grantStatusOf(grant) === "unknown"
}

export function setupGroups(config: GenieOneEvalConfig): SetupGroups {
  const optional = sortGrants(config.grants.filter((g) => !g.required))
  return {
    needed: sortGrants(config.grants.filter((g) => g.required)),
    improves: optional.filter((g) => !hasNoAsset(g)),
    notUsed: [
      ...(config.not_used ?? []),
      ...optional.filter(hasNoAsset).map((g) => ({ id: g.id, needed_for: g.needed_for, why: "no_asset" as const })),
    ],
  }
}

/**
 * Needed to run opens when a run can't start, a required row is missing, or the
 * app couldn't check one of its own; checks only a run settles don't open it.
 * Improves results opens on an optional row missing or unchecked; Not used only
 * when whether a row is needed is unknown.
 */
export function groupNeedsAttention(config: GenieOneEvalConfig, group: SetupGroupId): boolean {
  return attentionCount(config, group) > 0
}

/**
 * How many of the group's items need attention: its "N to look at". The header's
 * optional count is the improves count, so both read this function.
 */
export function attentionCount(config: GenieOneEvalConfig, group: SetupGroupId): number {
  if (group === "not_used") {
    return setupGroups(config).notUsed.filter((n) => n.why !== "m2_not_installed" && n.why !== "no_asset").length
  }
  if (group === "improves") {
    // A row waiting on the first run isn't one to look at.
    return setupGroups(config).improves.filter((g) => grantStatusOf(g) === "missing" || (grantStatusOf(g) === "unknown" && !isNotCheckedYet(g))).length
  }
  const rows = config.grants.filter((g) => {
    if (!g.required) return false
    const status = grantStatusOf(g)
    return status === "missing" || (status === "unknown" && g.identity === "app_sp" && g.source !== "run")
  }).length + (config.configured ? 0 : 1)
  return rows === 0 && !config.can_start ? 1 : rows
}

function joinPhrases(phrases: readonly string[]): string {
  return phrases.length <= 1 ? phrases.join("") : `${phrases.slice(0, -1).join(", ")} and ${phrases[phrases.length - 1]}`
}

/**
 * The system tables the grant list names (openapi x-grant-ids), in words: the name a person reads, never the path. The
 * exact object stays in each row's GRANT statement (`grant_sql`), which an admin's Show SQL and Request access copy.
 */
const SYSTEM_OBJECT_WORDS: Readonly<Record<string, string>> = {
  "system.access.audit": "the audit log table",
  "system.ai_gateway.usage": "the AI Gateway usage table",
  "system.query.history": "the query history table",
  "system.billing.usage, system.billing.list_prices": "the billing usage and list prices tables",
  "system.access.table_lineage": "the table lineage table",
  "system.information_schema.table_tags": "the table tags table",
}

/**
 * Rows whose object isn't a table, named by their grant: the backend sends the securable itself (the contract's
 * x-grant-ids `object`), and a folder's path holds the app's user ID (parity P1 4). The path stays in the row's SQL.
 */
const GRANT_OBJECT_WORDS: Readonly<Record<string, string>> = {
  "app_sp.experiment_folder.can_manage": "the evaluation's MLflow experiment folder",
}

/**
 * A grant's object in words: a row named by its grant id above; a system table by its entry above; any other
 * three-part path by its table name (the display lib's rule), each part of a ", "-joined list so; anything else as
 * the backend sent it (a two-part schema, a warehouse, a job).
 */
export function grantObjectWords(object: string, grantId?: string): string {
  if (grantId != null && Object.hasOwn(GRANT_OBJECT_WORDS, grantId)) return GRANT_OBJECT_WORDS[grantId]
  if (Object.hasOwn(SYSTEM_OBJECT_WORDS, object)) return SYSTEM_OBJECT_WORDS[object]
  // A row naming several objects joins them with ", " (the reference-data row): each is named by this rule.
  const parts = object.split(", ")
  if (parts.length > 1) return joinPhrases(parts.map((part) => grantObjectWords(part)))
  return object.split(".").length === 3 ? assetDisplayName(object, "table") : object
}

/** What the row lets you do: what needs it, as a phrase; the grant's privilege and object in words when nothing is listed. */
export function grantLetsText(grant: Pick<GrantStatus, "needed_for" | "privilege" | "object"> & { id?: string }): string {
  const phrase = joinPhrases(grant.needed_for.filter((p) => p.trim() !== ""))
  if (phrase === "") return `${grant.privilege} on ${grantObjectWords(grant.object, grant.id)}`
  return phrase.charAt(0).toUpperCase() + phrase.slice(1)
}

export interface CouldntCheck {
  /** Read after "? Couldn't check: ". */
  reason: string
  /** What would let it run. */
  next: string
  /** The reason names the run that recorded it (`recorded_run_id`), shown with its time. */
  run: boolean
}

/** A row only a run proves, before any run has checked it: not a check that failed. */
export const NOT_CHECKED_YET_WORD = "Not checked yet"
export const NOT_CHECKED_YET_TEXT = "Not checked yet: your first run checks it"

/**
 * An `unknown` row only a run proves (`source: run`) that no run has recorded yet. It reads "Not checked
 * yet: your first run checks it" with a neutral mark, never "? Couldn't check", which is for a check that ran and
 * couldn't decide.
 */
export function isNotCheckedYet(grant: GrantStatus): boolean {
  return grantStatusOf(grant) === "unknown" && grant.source === "run" && (grant.recorded_run_id == null || grant.recorded_run_id === "")
}

/** Why an `unknown` row couldn't be checked and what would let it run; null for any other status, and for a row not checked yet. */
export function couldntCheckOf(grant: GrantStatus): CouldntCheck | null {
  if (grantStatusOf(grant) !== "unknown" || isNotCheckedYet(grant)) return null
  if (grant.source === "run") {
    const preview = grant.id === GENIE_ONE_API_PREVIEW_GRANT
    const genieOne = grant.id === GENIE_ONE_MCP_GRANT
    return {
      reason: preview ? "the last run couldn't check the Genie One API preview"
        : genieOne ? "the last run couldn't check Genie One" : "the last run didn't check this",
      next: preview || genieOne ? "The next run checks it again before asking anything." : "The next run checks it again.",
      run: true,
    }
  }
  if (NO_ASSET_TO_PROBE.has(grant.id)) {
    return { reason: "there's no asset here to check it against", next: grant.required ? UNKNOWN_GRANT_TEXT : "It doesn't block a run.", run: false }
  }
  return {
    reason: "the app's check didn't give an answer",
    next: grant.required ? UNKNOWN_GRANT_TEXT : "It doesn't block a run. Check again to retry.",
    run: false,
  }
}

/** Why a row isn't used (NotUsedItem.why); a need the app couldn't settle reads as a check that couldn't run. */
export function notUsedText(why: NotUsedItem["why"]): string {
  switch (why) {
    case "m2_not_installed": return "Not part of this install: the run job has no M2 settings."
    // api 1.146: a run's traces are built at grade as the job's run_as
    case "runs_trace_as_app": return "Not used: evaluation runs write their traces as the app's service principal, so the app's trace tables row is the one that counts."
    case "no_asset": return "Not used: there's no asset here to check it against."
    case "install_unknown": return `${COULDNT_CHECK_PREFIX}the app couldn't read the run job, so whether this is needed is unknown.`
    default: return `${COULDNT_CHECK_PREFIX}why this isn't used is unknown.`
  }
}

/** whether an answer's trace can be saved. No grant fixes it: the app's egress. */
export const TRACE_STORE_GRANT = "app_sp.trace_store.write"
/** the Domains API row. A domain has no SQL GRANT, so its instruction is the Discover steps. */
export const DOMAINS_GRANT = "app_sp.domains_api.read"
/** Rows no GRANT fixes: their `grant_sql` is an instruction, shown as text, never as SQL to run or request. */
const NO_GRANT_ROWS: ReadonlySet<string> = new Set([TRACE_STORE_GRANT, DOMAINS_GRANT])

export function isNoGrantRow(grant: Pick<GrantStatus, "id">): boolean {
  return NO_GRANT_ROWS.has(grant.id)
}

/** One piece of a row's instruction: a paragraph, or the numbered steps it lists. */
export type InstructionPart = { kind: "text"; text: string } | { kind: "steps"; steps: string[] }

/**
 * a no-grant row's instruction, by line: consecutive "1. " lines are one numbered list (their
 * numbers dropped, the list numbers them), every other line its own paragraph. A one-line instruction is one paragraph.
 */
export function instructionParts(text: string): InstructionPart[] {
  const parts: InstructionPart[] = []
  for (const line of text.split("\n").map((l) => l.trim()).filter((l) => l !== "")) {
    const step = /^\d+\.\s+(.*)$/.exec(line)
    const last = parts[parts.length - 1]
    if (step == null) parts.push({ kind: "text", text: line })
    else if (last?.kind === "steps") last.steps.push(step[1])
    else parts.push({ kind: "steps", steps: [step[1]] })
  }
  return parts
}

/** A missing row's reason in words, where the backend names one (GrantStatus.reason); null otherwise. */
export function grantReasonText(grant: GrantStatus): string | null {
  if (grantStatusOf(grant) !== "missing") return null
  if (grant.reason === "trace_store_unreachable") {
    return "This app can't reach the workspace's trace storage, so an answer's trace isn't saved and a Right or Wrong can't be recorded."
  }
  // MLflow's trace tables in the engine schema, shared by every experiment.
  if (grant.reason === "trace_tables_not_created") {
    return "MLflow hasn't created the trace tables in the engine schema yet: the first trace couldn't be bound there. Check the row above, then check again."
  }
  if (grant.reason === "trace_tables_no_grant") {
    return "A trace table lacks MODIFY or SELECT granted on the table itself (ALL PRIVILEGES isn't enough), so traces can't be written or read there."
  }
  return null
}

/** The rows a GRANT would fix: missing, and probed by GET /config (a run-recorded row's text is no grant). */
export function grantableMissing(config: GenieOneEvalConfig): GrantStatus[] {
  return sortGrants(config.grants).filter((g) => grantStatusOf(g) === "missing" && g.source !== "run" && !isNoGrantRow(g))
}

/** Request access: those rows' GRANT statements, filled in, one per line, to send to an admin. */
export function requestAccessSql(config: GenieOneEvalConfig): string {
  return grantableMissing(config).map((g) => g.grant_sql).join("\n")
}

/** The read-only line a non-admin sees under Setup. */
export const READ_ONLY_TEXT = "Read-only: only a workspace admin can change setup. Ask a workspace admin."

/**
 * The header's line under Setup: when its probes last ran (api 1.54 `checked_at`, the cache's probe, never the
 * request) and the viewer's role. With no probe time, no time is named.
 */
export function setupViewerText(checkedAt: string | null | undefined, admin: boolean): string {
  if (!checkedAt) return admin ? "As a workspace admin" : READ_ONLY_TEXT
  return `Last checked ${formatRelative(checkedAt)} · ${admin ? "as workspace admin" : READ_ONLY_TEXT}`
}
