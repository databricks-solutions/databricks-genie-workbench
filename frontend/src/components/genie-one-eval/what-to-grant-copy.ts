// SU-1 (c): "What to grant" in Setup. The SQL is never written here: it comes from the existing
// generators (GET /config's grant rows and grant_sql, GET /settings/trace-table's statements). This module holds the words
// and the one rule for which lines are SQL.
import { grantStatusOf } from "@/lib/genie-one-eval"
import type { GenieOneEvalConfig, GrantStatus, TraceTableSetting } from "@/types"

export const WHAT_TO_GRANT_TITLE = "What to grant"
export const APP_GRANTS_HEAD = "The app's service principal"
export const ASKING_GROUP_HEAD = "The default asking group"
export const SQL_HEAD = "SQL lines, run as an admin"
export const SQL_NEEDS_ADMIN_TEXT = "Only a workspace admin sees the SQL. Ask one to run these lines."
export const SQL_COPY_LABEL = "Copy the SQL lines"
export const NO_DEFAULT_TEXT = "No default asking group is set: a run names its group, or the scope's Access step names one."

/** Act as, as words: an account-console step the app can't take for itself. */
export const ACT_AS_STEP_TEXT =
  "Act as: in the account console, open the group and give Genie One Eval's service principal the Act as permission on it. The app can't do this step for you."
/** The entitlements a group needs to run Genie One, as words. */
export const ENTITLEMENTS_STEP_TEXT =
  "Workspace access and Databricks SQL access: the group must have both, to use Genie One and the SQL warehouse. The installer gives them when it creates the group; otherwise an account admin adds them in the account console."
export const SCOPE_LINKS_TEXT =
  "Each scope's data grants (its tables, views and Genie Agents) are one combined block on its Access step. Open it there; it isn't repeated here."

/**
 * The app's per-catalog rows (BROWSE, READ METADATA) leave the catalog as this placeholder: their
 * generator (GET /config's grant rows, also the installer's printout) has no scopes to read. The note says which catalogs.
 */
export const SCOPE_CATALOG_PLACEHOLDER = "<scope-catalog>"
export const SCOPE_CATALOG_NOTE =
  "Run each line that names <scope-catalog> once for every catalog a scope reads (the catalogs its tables, views and metric views are in), with that catalog's name in its place. Each scope's Access step lists its assets."

export function namesScopeCatalog(lines: string[]): boolean {
  return lines.some((line) => line.includes(SCOPE_CATALOG_PLACEHOLDER))
}

/** A line that is SQL: a GRANT or a CREATE, as the generators write them. Words never start with these. */
const SQL_LINE = /^\s*(GRANT|CREATE)\b/i

export function isSqlLine(text: string | null | undefined): boolean {
  return typeof text === "string" && SQL_LINE.test(text)
}

/** The app service principal's rows that aren't in place yet, as the generators name them. */
export function appGrantRows(config: GenieOneEvalConfig): GrantStatus[] {
  return config.grants.filter((g) => g.identity === "app_sp" && grantStatusOf(g) !== "ok")
}

/**
 * Copy-all's lines: the app's SQL lines from the grant rows, then the trace table's statements when a person may see them,
 * each text once (the app's USE CATALOG and the view's own USE CATALOG are one statement).
 */
export function sqlLinesOf(config: GenieOneEvalConfig, trace: TraceTableSetting | null, admin: boolean): string[] {
  const grants = appGrantRows(config).map((g) => g.grant_sql).filter(isSqlLine)
  const statements = admin && trace != null ? trace.statements.map((s) => s.sql).filter(isSqlLine) : []
  return [...new Set([...grants, ...statements])]
}
