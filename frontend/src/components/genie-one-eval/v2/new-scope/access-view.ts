import { assetLabelsOf, excludedReasonText, isReadableAsset, readableCountsOf, unreadableAssetsOf } from "@/lib/genie-one-eval-scope"
import { COULDNT_CHECK_PREFIX } from "@/lib/genie-one-eval-setup"
import type { AccessBlock, AccessPrivilege, AssetAccess, AssetOwnerKind, GrantStatement, RunGrant, Scope, ScopeAccess } from "@/types"
import {
  ACCESS_UNAVAILABLE_TEXT, GENERATION_BLOCKED_TEXT, NOT_CONFIRMED_RECORD_TEXT, SHARE_AGENT_TEXT,
  assetKindText, kindCountText, recordedAgoText, scopeNextStepText, scopeRefusalText,
} from "../../scope/scope-copy"

/** Step 2's copy, one home (the mock `.harness/human/ux/mocks/access.html`). */
export const NOT_CONFIRMED_TEXT = "Not confirmed yet"
/** While the access read runs: a large scope's grants read takes a while, so the step says what it's doing. */
export const ACCESS_CHECKING_TEXT = "Checking access. Large selections can take a minute."
/** "Couldn't check", read from the Setup prefix so the two screens word it the same way. */
export const COULDNT_CHECK_LABEL = COULDNT_CHECK_PREFIX.replace(/^\?\s*/, "").replace(/:\s*$/, "")
export const COULDNT_CHECK_REASON = "its grants couldn't be read"
export const COULDNT_CHECK_TEXT = `${COULDNT_CHECK_LABEL}: ${COULDNT_CHECK_REASON}`
export const NOT_A_MISSING_GRANT_TEXT = "Access is unknown, not denied."
export const OWNER_NOT_KNOWN_TEXT = "Not known"
export const SERVICE_PRINCIPAL_TEXT = "A service principal"
/** The asking group a scope is checked as, in words: its name when the access read names one. */
export function askingGroupWords(access: Pick<ScopeAccess, "asking_group"> | null | undefined): string {
  const name = access?.asking_group?.name
  return typeof name === "string" && name.trim() !== "" ? `the asking group ${name.trim()}` : "the asking group"
}
/** No name can mean no default or an unsuccessful lookup. */
export const NO_ASKING_GROUP_TEXT = "No asking group identified. Choose one before running."
export const ANSWERS_AS_TEXT = "Genie One answers for the group you choose at Run. You must be a member. The app calculates expected results."
export const GROUP_ONLY_TEXT = "You can’t run a benchmark as yourself."
export const GROUP_HISTORY_TEXT = "Each run clears earlier Genie One chats for every group it uses."
export const GROUP_GRANT_TEXT = "A grant gives every group member access, even outside this evaluation. Copying SQL doesn’t change permissions."
export const QUICK_START_TEXT = "Quick start (retired) used the app's own identity."
export const QUICK_START_WARNING_TEXT = "Earlier scores may look better if the app could read more than your group."
/** Only confirmed missing data access can refuse a start. A plan, a run and a grant are different actions. */
export const CONTINUE_GUIDE = {
  now: "Continue opens the plan without changing access.",
  shows: "You can’t start a run as this group while it lacks data access.",
  later: "Ask the owners, then check again.",
} as const
export const DRAFTS_TEXT = " · one email draft per person"
export const COPY_ONLY_TEXT = "No email address for these owners. Copy their statements."
export const NOT_RESOLVED_ACCESS_TEXT = "Go back to Choose data and select Save and check data."
export const ACCESS_ERROR_TEXT = "Couldn’t check the group’s access. Try again or continue to the plan."
/** The identity line when the access read can't observe the asking group's identity yet (ScopeAccess.identity). */
export const IDENTITY_NOT_OBSERVED_TEXT = "No run has recorded this group’s identity yet."
export const IDENTITY_UNKNOWN_TEXT = "The group’s identity couldn’t be verified."
/** The words for a scope's identity state, when it isn't observed. */
export function identityNotCheckedText(state: "not_yet_observed" | "unknown"): string {
  return state === "unknown" ? IDENTITY_UNKNOWN_TEXT : IDENTITY_NOT_OBSERVED_TEXT
}
export const RECHECK_FAILED_TEXT = "Couldn’t check again. Showing the previous result."
export const MAX_ROWS_PER_OWNER = 3

/** The first privilege the chain lacks names the reason: a catalog before a schema before the rows. */
const MISSING_TEXT: Record<AccessPrivilege, string> = {
  USE_CATALOG: "Can't use its catalog",
  USE_SCHEMA: "Can't use its schema",
  SELECT: "Can't read its rows",
}
const CHAIN: readonly AccessPrivilege[] = ["USE_CATALOG", "USE_SCHEMA", "SELECT"]

export interface AccessRow {
  key: string
  /** The asset's ref and kind, so rows that read the same group into one, each named by its short ID. */
  ref: string
  kind: string
  /** The asset in words (the display rule): its name, a Genie Agent's words, never its ID or path. */
  name: string
  type: string
  why: string
  unconfirmed: boolean
  /** Only the access check can establish a missing privilege, never a suggested statement. */
  missing?: AccessPrivilege[]
  /** The schema a table, view or metric view is in (the middle part of its name), when it can be read off the ref. */
  schema: string | null
  /** This asset's own GRANT statements. */
  statements: string[]
  /** The same statements with the IDs the run takes; [] when none (a copy-only or unread row). */
  runnable: GrantStatement[]
}

/** The assets of one owner: named once in the group, with that owner's GRANT statements. */
export interface AccessGroup {
  key: string
  /** The owner as the group names it: the owner value the API gives (it may be an address), or the words for a kind. */
  owner: string
  /** A person owner is the only one an email can reach: its address, else null. */
  address: string | null
  rows: AccessRow[]
  /** The distinct schemas the rows are in. */
  schemas: string[]
  statements: string[]
  /** The group's statements with their IDs, each once. */
  runnable: GrantStatement[]
  /** Statements that go to a group, a service principal or no known owner: copy only. */
  copyOnly: boolean
}

export interface AccessView {
  /** No usable response: don't display any of its rows, group name or actions. */
  unavailable: boolean
  /** Only tables, views and metric views have an asking-group read. */
  readable: number
  total: number
  notConfirmed: number
  /** Only confirmed missing data privileges. */
  need: number
  /** A partial or different set of results isn't confirmation, even when the row counts match. */
  incomplete: boolean
  /** The app's source snapshots aren't a check of the asking group. */
  sourceIssues: string
  missingSources: number
  /** Excluded definitions are never part of the asking group's read. */
  unresolved: AccessRow[]
  /**
   * Of the assets in the count, those the resolve listed no_metadata_access (isReadableAsset, the one
   * read model). The count stays the asking group's own read (each figure says whose read it is; Genie One asks
   * as the group), and these are labelled on their own (appUnreadText), never folded into "readable" unsaid.
   */
  appUnread: number
  /** Assets whose grants couldn't be read: never counted as needing grants. */
  couldnt: number
  /** The known owners of the assets that need access. */
  owners: number
  /** Rows that need access, grouped under each owner. */
  groups: AccessGroup[]
  /** Rows whose grants couldn't be read, in their own group. */
  couldntRows: AccessRow[]
  /** Each GRANT once, in the order the rows need them. */
  statements: string[]
  /** Every statement the rows need, each once by ID, in the same order as statements. */
  runnable: GrantStatement[]
  /** Same evidence as the owner blocks, plus the server's separate persona grants and manual shares. */
  combined?: RunGrant[]
  /** Assets with a confirmed missing privilege and a statement to copy. */
  grantable: number
  /** The owners who are people, so an email can reach them. */
  sendTo: string[]
  /** Assets with statements whose owner is a group, a service principal or not known: Copy only. */
  copyOnly: number
}

function whyOf(a: AssetAccess, now: number): string {
  if (a.kind === "genie_agent") {
    // The app's last complete listing and the definition read are independent.
    const ago = recordedAgoText(a.recorded_at, now)
    const record = a.status === "missing" ? `Missing from the app’s list${ago ? `, ${ago}` : ""}.`
      : a.status === "readable" ? "The agent was listed, but its definition couldn’t be read."
        : `${NOT_CONFIRMED_TEXT}. ${NOT_CONFIRMED_RECORD_TEXT}`
    return a.status === "missing" || a.app_read === "share_needed" ? `${record} ${SHARE_AGENT_TEXT}` : record
  }
  if (a.status === "cant_tell") return COULDNT_CHECK_TEXT
  if (a.status !== "missing") return NOT_CONFIRMED_TEXT
  const first = CHAIN.find((p) => a.missing.includes(p))
  return first ? MISSING_TEXT[first] : NOT_CONFIRMED_TEXT
}

function ownerNameOf(owner: string | null, kind: AssetOwnerKind | null): string {
  if (owner == null || owner === "") return OWNER_NOT_KNOWN_TEXT
  if (kind === "service_principal") return SERVICE_PRINCIPAL_TEXT
  return kind === "group" ? `${owner} (group)` : owner
}

/** A table, view or metric view's schema: the middle part of catalog.schema.name. */
function schemaOf(ref: string, kind: string): string | null {
  if (kind !== "table" && kind !== "view" && kind !== "metric_view") return null
  const parts = ref.split(".")
  return parts.length === 3 ? parts[1] : null
}

const plural = (n: number, one: string, many = `${one}s`) => `${n} ${n === 1 ? one : many}`

const isData = (a: { kind: string }) => a.kind === "table" || a.kind === "view" || a.kind === "metric_view"
const assetKey = (a: { kind: string; ref: string }) => `${a.kind}:${a.ref}`
const hasText = (value: unknown) => typeof value === "string" && value.trim() !== ""
const uniqueKeys = (rows: readonly { kind: string; ref: string }[]) => new Set(rows.map(assetKey)).size === rows.length

/** The wire types are not runtime checks. Reject a malformed read before counting, rendering or confirming it.
 * Older replies can omit grant_statements and run_grants, but never missing or grant_sql. */
function validAsset(a: AssetAccess): boolean {
  return a != null && (isData(a) || a.kind === "genie_agent") && hasText(a.ref)
    && ["readable", "missing", "cant_tell", "not_confirmed"].includes(a.status)
    && (a.owner === null || typeof a.owner === "string")
    && (a.owner_kind === null || ["user", "group", "service_principal"].includes(a.owner_kind))
    && (a.app_read === null || a.app_read === "ok" || a.app_read === "share_needed")
    && Array.isArray(a.missing) && a.missing.every((p) => CHAIN.includes(p))
    && (!isData(a) || a.status !== "readable" || a.missing.length === 0)
    && (!isData(a) || a.status !== "missing" || a.missing.length > 0)
    && Array.isArray(a.grant_sql) && a.grant_sql.every(hasText)
    && (a.grant_statements === undefined || (Array.isArray(a.grant_statements) && a.grant_statements.every((s) =>
      s != null && hasText(s.id) && hasText(s.sql) && hasText(s.grantee) && hasText(s.securable) && CHAIN.includes(s.privilege))))
}

function validRead(read: ScopeAccess | null | undefined): read is ScopeAccess {
  return read != null && ["observed", "not_yet_observed", "unknown"].includes(read.identity)
    && (read.asking_group == null || (hasText(read.asking_group.name)
      && (read.asking_group.group_id == null || typeof read.asking_group.group_id === "string")))
    && Array.isArray(read.assets) && read.assets.every(validAsset)
    && (read.run_grants === undefined || (Array.isArray(read.run_grants) && read.run_grants.every((g) =>
      g != null && hasText(g.id) && hasText(g.asset) && hasText(g.grantee)
      && ((g.kind === "sql" && hasText(g.sql)) || g.kind === "genie_agent_share"))))
}

/** After opening a draft, disappearance from the missing list isn't evidence of a successful grant. */
export function recheckOutcome(before: ScopeAccess, after: ScopeAccess) {
  if (!validRead(after) || !uniqueKeys(after.assets) || before.scope_id !== after.scope_id || before.scope_version !== after.scope_version) return "unknown"
  const group = before.asking_group
  if (group?.name !== after.asking_group?.name || (group?.group_id && group.group_id !== after.asking_group?.group_id)
      || after.identity === "unknown") return "unknown"
  if (after.assets.some((a) => isData(a) && a.status === "missing")) return "still"
  const readable = new Set(after.assets.filter((a) => a.status === "readable").map(assetKey))
  return before.assets.some((a) => isData(a) && a.status === "missing" && !readable.has(assetKey(a))) ? "unknown" : "confirmed"
}

/** A definition read as the person checking the scope isn't evidence of app or group access. */
export function definitionReadsOf(resolution: Scope["resolution"]) {
  const assets = Array.isArray(resolution?.assets) ? resolution.assets : []
  const distinct = uniqueKeys(assets) ? assets : []
  const app = distinct.filter((a) => a.read_as === "app_sp" && (a.status === "ok" || a.status === "no_metadata_access"))
  const user = distinct.filter((a) => a.read_as === "user").length
  // Exclusions have no read_as: scope 1.54 assigns these definitions to the app, but agents to the person checking.
  const excluded = Array.isArray(resolution?.excluded) ? resolution.excluded.filter((e) =>
    isData(e) || e.kind === "dashboard" || e.kind === "catalog" || e.kind === "schema") : []
  return {
    ...readableCountsOf({ assets: app, excluded }),
    personal: user ? `${plural(user, "definition")} checked with personal access.` : null,
    unknown: assets.length - app.length - user,
  }
}

function sourceIssuesText(sources: AssetAccess[]): string {
  const counts = new Map<string, number>()
  for (const row of sources) {
    const reason = row.status === "missing" || row.status === "readable" ? "access missing" : "check unconfirmed"
    const key = `${assetKindText(row.kind)} ${reason}`
    counts.set(key, (counts.get(key) ?? 0) + 1)
  }
  return [...counts].map(([key, n]) => `${n} ${n === 1 ? key : key.replace("check ", "checks ")}`).join(" · ")
}

/** The access read of the scope as resolved: what's readable, what needs access (grouped by owner), and what couldn't be checked. */
export function accessViewOf(read: ScopeAccess | null | undefined, scope: Pick<Scope, "resolution"> | null, now: number = Date.now()): AccessView {
  const access = validRead(read) ? read : null
  const rows = access?.assets ?? []
  const checked = new Set(rows.map(assetKey))
  // Two rows for one asset can disagree on its owner, privileges or status. Never pick a winner.
  const duplicate = checked.size !== rows.length
  const assets = duplicate ? [] : rows
  const resolution = scope?.resolution
  const excluded = (Array.isArray(resolution?.excluded) ? resolution.excluded : []).filter((e) => e.reason === "no_metadata_access")
  const expected = Array.isArray(resolution?.assets) ? resolution.assets : []
  const incomplete = !access || duplicate || !uniqueKeys(expected)
    || expected.length !== assets.length || expected.some((a) => !checked.has(assetKey(a)))
  const unreadByApp = new Set(expected.filter((a) => a.read_as === "app_sp" && !isReadableAsset(a)).map(assetKey))
  const data = assets.filter(isData)
  const open = assets.filter((a) => a.status !== "readable" || a.app_read === "share_needed")
  const sources = open.filter((a) => !isData(a))
  const missing = data.filter((a) => a.status === "missing")
  const needing = open.filter((a) => a.status !== "cant_tell")
  const cant = open.filter((a) => a.status === "cant_tell")
  // Each row's asset is named in words; two tables of one name in different schemas say which schema.
  const labels = assetLabelsOf([
    ...open.map((a) => ({ key: `open:${a.kind}:${a.ref}`, ref: a.ref, kind: a.kind })),
    ...excluded.map((e) => ({ key: `excluded:${e.kind}:${e.ref}`, ref: e.ref, kind: e.kind })),
  ])
  const rowOf = (key: string, name: string, kind: string, ref: string, why: string, statements: string[],
    runnable: GrantStatement[] = [], unconfirmed = false): AccessRow => ({
    key, ref, kind, name, type: assetKindText(kind), why, schema: schemaOf(ref, kind), statements, runnable, unconfirmed,
  })
  const needRows = needing.map((a) => {
    // An inconclusive probe can still carry placeholder SQL. Never offer it as a grant.
    const confirmed = isData(a) && a.status === "missing"
    return {
      owner: a.owner, ownerKind: a.owner_kind,
      row: {
        ...rowOf(assetKey(a), labels.get(`open:${assetKey(a)}`) ?? "", a.kind, a.ref, whyOf(a, now),
          confirmed ? [...new Set(a.grant_sql)] : [], confirmed ? onceById(a.grant_statements ?? []) : [], a.status === "not_confirmed"),
        missing: confirmed ? CHAIN.filter((privilege) => a.missing.includes(privilege)) : undefined,
      },
    }
  })
  const unresolved = excluded.map((e) =>
    rowOf(`excluded:${e.kind}:${e.ref}`, labels.get(`excluded:${e.kind}:${e.ref}`) ?? "", e.kind, e.ref, excludedReasonText(e.reason), []))
  // Rows group under their owner in the order the owners first appear; a row with no owner is the "Not known" group.
  const byOwner = new Map<string, { owner: string | null; ownerKind: AssetOwnerKind | null; rows: AccessRow[]; statements: string[] }>()
  for (const { owner, ownerKind, row } of needRows) {
    const key = owner ? `owner:${owner}` : "owner:none"
    const group = byOwner.get(key) ?? { owner, ownerKind, rows: [], statements: [] }
    group.rows.push(row)
    group.statements.push(...row.statements)
    byOwner.set(key, group)
  }
  const groups: AccessGroup[] = [...byOwner.values()].map((g) => {
    const statements = [...new Set(g.statements)]
    const canEmail = g.owner != null && g.ownerKind === "user"
    return {
      key: g.owner ? `owner:${g.owner}` : "owner:none",
      owner: ownerNameOf(g.owner, g.ownerKind),
      address: canEmail ? g.owner : null,
      rows: g.rows,
      schemas: [...new Set(g.rows.flatMap((r) => (r.schema ? [r.schema] : [])))],
      statements,
      runnable: onceById(g.rows.flatMap((r) => r.runnable)),
      copyOnly: statements.length > 0 && !canEmail,
    }
  })
  const grantRows = missing.filter((a) => a.grant_sql.length > 0)
  const statements = new Set(grantRows.flatMap((a) => a.grant_sql))
  // The server's combined list can also contain SQL for an inconclusive group probe.
  // Only keep this group's confirmed SQL. Persona groups are probed separately.
  const group = access?.asking_group?.name
  const combined = duplicate ? undefined : access?.run_grants?.filter((g) => g.kind === "genie_agent_share"
    || (g.sql && (statements.has(g.sql) || (group && g.grantee !== group))))
  return {
    unavailable: !access,
    runnable: onceById(needRows.flatMap((n) => n.row.runnable)),
    combined,
    readable: data.filter((a) => a.status === "readable").length,
    total: data.length,
    notConfirmed: data.filter((a) => a.status === "not_confirmed").length,
    need: missing.length,
    incomplete,
    sourceIssues: sourceIssuesText(sources),
    missingSources: sources.filter((a) => a.status === "missing" || a.status === "readable").length,
    unresolved,
    appUnread: data.filter((a) => unreadByApp.has(assetKey(a))).length,
    couldnt: cant.filter(isData).length,
    owners: [...byOwner.values()].filter((g) => g.owner != null && g.statements.length > 0).length,
    groups,
    couldntRows: cant.map((a) => rowOf(`${a.kind}:${a.ref}`, labels.get(`open:${a.kind}:${a.ref}`) ?? "", a.kind, a.ref, COULDNT_CHECK_TEXT, [])),
    statements: [...statements],
    grantable: grantRows.length,
    sendTo: [...new Set(grantRows.flatMap((a) => (a.owner && a.owner_kind === "user" ? [a.owner] : [])))],
    copyOnly: grantRows.filter((a) => !(a.owner && a.owner_kind === "user")).length,
  }
}

/** "N of M assets": what the asking group can read of the scope (the figure says whose read it is). */
export function countText(view: AccessView): string {
  return view.readable + view.need > 0 ? `${view.readable} of ${plural(view.total, "asset")}` : "Unknown"
}

/**
 * "1 the app can't read", the counted assets the resolve listed no_metadata_access, said beside the
 * asking group's figure wherever it shows (the Access step's breakdown and Your scope), in the Assets figure's words;
 * null when there are none.
 */
export function appUnreadText(view: Pick<AccessView, "appUnread">): string | null {
  return view.appUnread > 0 ? `${view.appUnread} the app can't read` : null
}

/**
 * Walk 3 L3-49: "27 dashboards couldn't be read when the scope was resolved" (one kind named, else "assets"); null
 * when the resolve read everything.
 */
export function unresolvedText(view: Pick<AccessView, "unresolved">): string | null {
  const n = view.unresolved.length
  if (n === 0) return null
  const kinds = new Set(view.unresolved.map((r) => r.kind))
  const what = kinds.size === 1 ? kindCountText([...kinds][0], n) : plural(n, "asset")
  return `${what} couldn't be read when the scope was resolved`
}

/** Keep the Plan link's anchor even for source checks that need no SQL. */
export const APP_GRANTS_ID = "g1e-access-app-grants"
export const APP_READ_HEADING = "Source access steps"
export function appReadLineText(rows: readonly { kind: string }[]): string {
  const kinds = new Set(rows.map((r) => r.kind))
  const what = kinds.size === 1 ? kindCountText([...kinds][0], rows.length) : plural(rows.length, "asset")
  return `Check access to ${what}, then Re-check on Choose data.`
}

/** Only exceptions: the read count already appears beside this line. */
export function breakdownText(view: AccessView): string {
  const owners = view.owners ? ` from ${plural(view.owners, "owner")}` : ""
  return [
    view.need ? `${plural(view.need, "asset")} ${view.need === 1 ? "needs" : "need"} grants${owners}` : null,
    view.notConfirmed ? `${view.notConfirmed} unconfirmed` : null,
    view.couldnt ? `${view.couldnt} couldn't be checked` : null,
    appUnreadText(view),
  ].filter(Boolean).join(" · ")
}

/** A summary of existing checks only. It never decides whether Continue, Generate or Run is enabled. */
export function accessDecisionOf(
  scope: Scope, access: ScopeAccess | null, view: AccessView | null, app: ReturnType<typeof definitionReadsOf>,
  requests: readonly { kind: string }[],
): { title: string; next?: string; tone: "ready" | "warning" | "blocked" } {
  const { resolution, readiness } = scope
  const check = readiness?.scope_check
  if (!resolution) return { title: "Can’t plan yet", tone: "blocked" }
  const refusal = check?.verdict === "not_plannable" ? check.refusal : null
  const reason = refusal ? scopeRefusalText(refusal, resolution.error) : ""
  if (unreadableAssetsOf(readiness) != null) {
    return {
      title: GENERATION_BLOCKED_TEXT, tone: "blocked",
      next: [reason, "Ask the data owners for access, then Re-check on Choose data."].filter(Boolean).join(" "),
    }
  }
  if (check?.verdict === "not_plannable") {
    const next = scopeNextStepText(refusal ?? "", resolution.error?.cap ?? null)
    return { title: "Can’t plan yet", next: [reason, next].filter(Boolean).join(" "), tone: "blocked" }
  }
  if (app.unreadable || requests.some((r) => r.kind !== "domain") || view?.unresolved.length || view?.missingSources) {
    return { title: "Some data won’t be covered", next: "Ask the owners for access or change the selection.", tone: "warning" }
  }
  if (!access || !view || view.unavailable) return { title: ACCESS_UNAVAILABLE_TEXT, tone: "warning" }
  if (Array.isArray(resolution.excluded) && resolution.excluded.some((e) => e.reason === "tags_unreadable" || e.reason === "no_visible_tagged_assets")) {
    return { title: ACCESS_UNAVAILABLE_TEXT, next: "Check the domain’s tags with a workspace admin.", tone: "warning" }
  }
  if (view.incomplete || !access.asking_group?.name?.trim() || access.identity === "unknown"
      || !view.total || view.readable + view.need !== view.total || view.sourceIssues || !app.total || app.unknown
      || !Array.isArray(resolution.excluded)) {
    return { title: ACCESS_UNAVAILABLE_TEXT, next: "Check again or continue to the plan. A run checks the chosen group.", tone: "warning" }
  }
  if ((check?.verdict !== "adequate" && check?.verdict !== "thin")
      || readiness?.assets !== resolution.assets.length || readiness.no_metadata_access !== 0) {
    return { title: "Coverage not checked", next: "Go back to Choose data and select Re-check.", tone: "warning" }
  }
  if (view.need) return { title: "You can plan, but this group can’t run yet", tone: "warning" }
  return { title: "Ready to plan", next: "Continue to plan questions.", tone: check.verdict === "thin" ? "warning" : "ready" }
}

/** "k grant statements for n owners", the owners left out when none is known. */
export function grantsLineText(view: AccessView): string {
  const statements = plural(view.statements.length, "grant statement")
  return view.owners > 0 ? `${statements} for ${plural(view.owners, "owner")}` : statements
}

/** A share's parts as the words name them: the agent's name, or the agent by its ID; the app by its name. */
export type ShareLine = Partial<Pick<RunGrant, "grantee" | "grantee_name" | "agent_name" | "agent_id">> & { asset: string }
const agentWordsOf = (line: ShareLine) => line.agent_name || `the Genie Agent ${line.agent_id ?? line.asset}`
const appWordsOf = (line: ShareLine) => line.grantee_name || "the app's service principal"
const APPLICATION_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i
const appIdOf = (line: ShareLine) => (line.grantee && APPLICATION_ID.test(line.grantee) ? line.grantee : "<app application ID>")

/** SH-1 (api 1.201): a Genie Agent share as its headline, the same copy wherever it shows. */
export const shareLineText = (line: ShareLine) => `Share ${agentWordsOf(line)} with ${appWordsOf(line)}: Can Manage`

/**
 * SH-1 (api 1.201): a share is a manual step the app never runs. Its lines for a copy block: the headline, where to click
 * (the Genie Agent's Share dialog), and the exact CLI command with the app's application ID. Prose lines are SQL comments.
 */
export function shareStepLines(line: ShareLine): string[] {
  const agent = agentWordsOf(line)
  const app = appWordsOf(line)
  const access = `{"access_control_list":[{"service_principal_name":"${appIdOf(line)}","permission_level":"CAN_MANAGE"}]}`
  return [
    `-- Manual step, not run by the app: ${shareLineText(line)}`,
    `-- Where: open ${agent}, then Share, and give ${app} Can Manage.`,
    `databricks permissions update genie ${line.agent_id ?? line.asset} --json '${access}'`,
  ]
}

/** The SQL lines of a run's combined list, in the list's order (catalog, schema, tables). */
export function runGrantSqlLines(grants: readonly RunGrant[] | undefined): string[] {
  return (grants ?? []).flatMap((g) => (g.kind === "sql" && g.sql ? [g.sql] : []))
}

/** The one combined block's lines: the SQL GRANTs, then each share as its manual steps. */
export function combinedBlockLines(grants: readonly RunGrant[] | undefined): string[] {
  return (grants ?? []).flatMap((g) => (g.kind === "sql" ? (g.sql ? [g.sql] : []) : shareStepLines(g)))
}

/** L2 (2b): the Blocked label, "Blocked: <group> can't read <asset>"; the asset is named as the scope names it. */
export const blockedText = (group: string, block: Pick<AccessBlock, "asset">) =>
  `Blocked: ${group} can't read ${block.asset ?? "a data asset"}`

/** L2 (2b): how many questions in a list are access-blocked, for the Blocked filter's count. */
export function blockedCount(rows: readonly { access_blocked?: AccessBlock | null }[]): number {
  return rows.filter((r) => r.access_blocked != null).length
}

/** One line a run runs: its run ID, the line in words, and the line's SQL. Only SQL lines run. */
export interface RunItem {
  id: string
  words: string
  sql: string
}

/** L2b (api 1.199), SH-1 (api 1.201): the SQL lines of a run block, each with the ID POST .../access/grants/run takes. */
export function runItemsOf(grants: readonly RunGrant[] | undefined): RunItem[] {
  return (grants ?? []).flatMap((g) => (g.kind === "sql"
    ? [{ id: g.id, words: `Let ${g.grantee} ${sqlPhraseOf(g)}`, sql: g.sql ?? "" }]
    : []))
}

/** The run items of a scope's per-group statements (the SQL-only list the Access step ran before api 1.198). */
export function runItemsOfStatements(statements: readonly GrantStatement[]): RunItem[] {
  return statements.map((s) => ({ id: s.id, words: statementWordsOf(s), sql: s.sql }))
}

/** The verb and object a SQL line grants, in words: "read main.demo.orders", "use catalog main". */
function sqlPhraseOf(g: RunGrant): string {
  const sql = g.sql ?? ""
  const verb = sql.startsWith("GRANT SELECT") ? "read" : sql.startsWith("GRANT USE CATALOG") ? "use catalog" : "use schema"
  return `${verb} ${g.asset}`
}

/** L2b (api 1.199), SH-1: what the run's SQL lines leave behind, one line per group. A share isn't run, so it leaves nothing. */
export function runGrantAfterwards(grants: readonly RunGrant[] | undefined): string[] {
  const CLOSING = "Nothing else changes, and no access is taken away."
  const byGrantee = new Map<string, string[]>()
  for (const g of grants ?? []) {
    if (g.kind !== "sql") continue
    byGrantee.set(g.grantee, [...(byGrantee.get(g.grantee) ?? []), sqlPhraseOf(g)])
  }
  return [...byGrantee].map(([grantee, phrases]) =>
    `After these run, ${grantee} will be able to ${[...new Set(phrases)].join(", ")}. ${CLOSING}`)
}

/**
 * L2b (step 3): the group a Blocked label names. A persona's question names that persona's role group (the run's
 * personas, by persona ID); a base question names the run's asking group.
 */
export function blockedByOf(askingGroup: string | null | undefined, runPersonas: readonly { persona_id: string; role_group: string }[] | null | undefined,
  persona: string | null | undefined): string {
  if (persona && persona !== "base") {
    const role = runPersonas?.find((p) => p.persona_id === persona)?.role_group
    return role ?? "the persona's group"
  }
  const name = askingGroup?.trim()
  return name ? name : "the asking group"
}

/** L2b (step 5): the Questions list's filters, Blocked counted apart from Not evaluable. */
export type ListFilterId = "all" | "wrong" | "right" | "not_evaluable" | "blocked"

/** Whether a question shows under a filter: Blocked is the access-blocked ones; Not evaluable leaves them out. */
export function matchesListFilter(filter: ListFilterId, state: string, accessBlocked: AccessBlock | null | undefined): boolean {
  const blocked = accessBlocked != null
  if (filter === "blocked") return blocked
  if (filter === "not_evaluable") return state === "not_evaluable" && !blocked
  return filter === "all" || state === filter
}

/** L2b (step 5): each filter's count over the list's questions. */
export function listFilterCounts(rows: readonly { state: string; access_blocked?: AccessBlock | null }[]): Record<ListFilterId, number> {
  const ids: ListFilterId[] = ["all", "wrong", "right", "not_evaluable", "blocked"]
  return Object.fromEntries(ids.map((id) => [id, rows.filter((r) => matchesListFilter(id, r.state, r.access_blocked)).length])) as Record<ListFilterId, number>
}

/** A start refusal's unreadable list as the one block's lines: each SQL block's GRANTs, then each share's manual steps. */
export function refusalBlockLines(unreadable: readonly AccessBlock[] | undefined): string[] {
  return (unreadable ?? []).flatMap((b) => (b.kind === "genie_agent_share"
    ? shareStepLines({ asset: b.asset ?? "", agent_id: b.agent_id ?? b.asset, agent_name: b.agent_name })
    : b.grant_sql))
}

/** One person owner's entry in the Request access list. */
export const sendToText = (owner: string, statements: number) => `Draft email to ${owner} (${plural(statements, "statement")})`
/** One owner the request can't reach: its statements to copy for them. */
export const copyForText = (owner: string, statements: number) => `Copy for ${owner} (${plural(statements, "statement")})`

/** Each statement once, by its ID, in the order given. */
export function onceById(list: readonly GrantStatement[]): GrantStatement[] {
  const out: GrantStatement[] = []
  for (const s of list) if (!out.some((o) => o.id === s.id)) out.push(s)
  return out
}

/** The verb and object a statement grants, in words: "read main.demo.orders", "use catalog main". */
function grantPhrase(s: GrantStatement): string {
  const verb = s.privilege === "SELECT" ? "read" : s.privilege === "USE_CATALOG" ? "use catalog" : "use schema"
  return `${verb} ${s.securable}`
}

/** One statement in words, "Let <group> read <table>". */
export function statementWordsOf(s: GrantStatement): string {
  return `Let ${s.grantee} ${grantPhrase(s)}`
}

/** Who will be able to do what afterwards, one line per group the statements name. */
export function afterwardsLines(statements: readonly GrantStatement[]): string[] {
  const byGrantee = new Map<string, string[]>()
  for (const s of statements) byGrantee.set(s.grantee, [...(byGrantee.get(s.grantee) ?? []), grantPhrase(s)])
  return [...byGrantee].map(([grantee, phrases]) => `After these run, ${grantee} will be able to ${[...new Set(phrases)].join(", ")}. Nothing else changes, and no access is taken away.`)
}

/** The run button's words, by how many grants it runs. */
export const runAsMeText = (n: number) => `Run ${plural(n, "grant")} as me`

/** A mailto link hands off to a mail client; the app cannot tell whether the email was sent. */
export function sentText(owners: readonly string[]): string {
  const names = owners.length < 2 ? owners[0] ?? "the owners" : `${owners.slice(0, -1).join(", ")} and ${owners[owners.length - 1]}`
  return `Send the email to ${names}. Continue checks access again.`
}

/** Past this a mail client may cut the link, so the statements stay in the app and the email points there. */
export const MAILTO_LIMIT = 1800

/** An email to the person owners with the statements filled in, opened in the viewer's own mail client. */
export function requestAccessHref(sendTo: readonly string[], scopeName: string, statements: readonly string[],
  askingGroup?: Pick<ScopeAccess, "asking_group"> | null): string {
  const subject = `Access for Genie One Eval: ${scopeName}`
  // The owner is told whose access it is: the asking group the scope is checked as.
  const ask = `For the scope "${scopeName}", Genie One Eval checked ${askingGroupWords(askingGroup)}. It can't read some of the assets you own.`
  const full = `${ask} Could you run these grants?\n\n${statements.join("\n")}\n`
  const short = `${ask} The grants it needs are in Genie One Eval, on the scope's Access step.\n`
  const to = sendTo.map(encodeURIComponent).join(",")
  const href = (body: string) => `mailto:${to}?subject=${encodeURIComponent(subject)}&body=${encodeURIComponent(body)}`
  const long = href(full)
  return long.length <= MAILTO_LIMIT ? long : href(short)
}
