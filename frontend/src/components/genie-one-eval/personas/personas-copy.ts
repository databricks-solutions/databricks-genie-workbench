/**
 * The Personas section's copy and its plain-word rules (slice 5's increment 5.1). Setup shows a
 * scope's persona suggestions, its saved personas and each one's setup status, step by step, with the SQL to copy for
 * a missing data grant, the one step that has SQL (api 1.79). This checklist is copy-only.
 * Kept out of the component file so react-refresh sees components only.
 */
import { ApiError, scopeErrorOf } from "@/lib/api"
import { domainPathText } from "@/lib/genie-one-eval-display"
import type {
  PersonaSetupState,
  PersonaSetupStepName,
  PersonaStepStatus,
  PersonaSuggestion,
  PersonaSuggestionsReason,
  ScopeDomain,
} from "@/types"

export const PERSONAS_HEADING = "Personas"
export const PERSONAS_INTRO = "Choose a scope to see which other groups its runs use."

/** The run includes every saved persona. Expanding setup doesn't select or disable a group. */
export const PERSONAS_WHY: readonly string[] = [
  "Each saved persona adds its account group to every run so you can compare answers by role.",
  "You must be a member of each group. The app needs Act as on each one.",
]
export const EVAL_ONLY_STATE_TEXT = "No personas saved. Runs use the asking group only."
export const lockedScopeText = (scopeName: string) => scopeName ? `This scope only: ${scopeName}` : "This scope only"
export const AS_ME_TEXT = "Runs use group access and clear each group's Genie One history. Use Chat to ask as yourself."
export const CHECK_AGAIN_LABEL = "Check again"
export const CHECKING_LABEL = "Checking…"
/** What to do when no suggestion can be made: add a persona by hand. */
export const ADD_BY_HAND_TEXT = "Select Add a persona and enter its name and exact account group name."

/** The guided checklist, in the order a person sets a persona up. The group step is two of them: an account group is
 * created in the account console, then assigned to this workspace, and this workspace sees it only once both are done. */
export const CHECKLIST_TITLES: Readonly<Record<PersonaSetupStepName, string>> = {
  group: "1–2. Account group in this workspace",
  data_grant: "3. Group read access",
  assume: "4. Act as this group",
}
export const GROUP_SUBSTEPS: readonly string[] = [
  "In the account console, under User management → Groups, find or create an account group with this exact name.",
  "Under Workspaces → Permissions, assign it to this workspace.",
]

/** Every reason a step can't be decided (api 1.129), in plain words, with what to do. */
export const GROUP_REASON_TEXT: Readonly<Record<string, string>> = {
  members_unread: "The group exists but its members couldn't be read. Verify membership before running.",
  lookup_refused: "The app can't list workspace groups. Ask a workspace admin to check this group.",
  lookup_timeout: "The group check took too long. Check again.",
  lookup_incomplete: "The group check was incomplete. Check again.",
  lookup_failed: "The group check failed. Try again or check Workspace settings → Identity and access → Groups.",
  ambiguous: "More than one group has this name. Ask an admin which account group to use.",
  kind_unread: "Databricks didn't return the group type. Ask an admin to verify it's an account group.",
  unknown_kind: "Unrecognized group type. Ask an admin to verify it's an account group.",
}
export const DATA_REASON_TEXT: Readonly<Record<string, string>> = {
  no_assets: "No table, view or metric view to check. Check the selected data first.",
  too_many_assets: "Only the first 20 assets were checked. Ask the data owners to verify the rest.",
  unsafe_name: "An asset name couldn't be checked safely. Ask the owner to verify access.",
  lookup_refused: "Couldn't check what the role can read. Ask the data owner to verify access.",
  lookup_timeout: "The access check took too long. Check again.",
  lookup_incomplete: "The access check was incomplete. Check again.",
  lookup_failed: "The access check failed. Check again.",
}
export const SCOPE_CHOOSER_LABEL = "Scope"
export const NO_SCOPES_FOR_PERSONAS_TEXT = "No scope yet. Create a scope, then set up its personas here."
export const NEW_SCOPE_FOR_PERSONAS_LABEL = "New scope" // the empty state's way there
// "version" means a scope's or a benchmark's here, never the app's build
export const PERSONAS_NOT_BUILT_TEXT = "The app can't set up personas yet."
export const SCOPES_LOAD_FAILED_TEXT = "Couldn't load scopes."
export const SUGGESTIONS_LOAD_FAILED_TEXT = "Couldn't load the suggested personas."
export const PERSONAS_LOAD_FAILED_TEXT = "Couldn't load the saved personas."
export const SCOPE_GONE_TEXT = "Couldn't find this scope."
export const TRY_AGAIN_LABEL = "Try again"

// ── suggestions ──

export const SUGGESTIONS_HEADING = "Suggested personas"
export const SUGGESTIONS_INTRO = "A starting point from the scope's domains. Nothing is saved until you save it."
export const NO_SUGGESTIONS_TEXT = "No suggestions for this scope."
/** One plain sentence per empty reason; the registry is still edited by hand either way. */
export const SUGGESTIONS_REASON_TEXT: Readonly<Record<PersonaSuggestionsReason, string>> = {
  domains_unreadable: "No suggestions: the Domains list couldn't be read.",
  no_domains: "No suggestions: no domains match this scope.",
}
export const SAVE_SUGGESTION_LABEL = "Save persona"
export const SAVING_LABEL = "Saving…"
export const SAVED_TEXT = "Saved"

/** What a suggestion is, by its kind: one per domain, an exec spanning them, an outsider with none. */
export function suggestionKindText(suggestion: PersonaSuggestion, domainName: (key: string) => string): string {
  if (suggestion.kind === "exec") return "Exec: spans every suggested domain"
  if (suggestion.kind === "outsider") return "Outsider: no domain, no grants"
  if (suggestion.kind === "domain") return `One domain: ${domainsText(suggestion.domains, domainName)}`
  return "A suggested persona"
}

export const roleGroupText = (roleGroup: string) => `Role group ${roleGroup}`
export const proposedRoleGroupText = (roleGroup: string) => `Proposed role group ${roleGroup}`

/** A persona's domains as names, the scope's own name for each tag key where it has one. */
export function domainsText(keys: readonly string[], domainName: (key: string) => string): string {
  return keys.length === 0 ? "No domain" : keys.map(domainName).join(", ")
}

/**
 * A domain's words from its tag key: its path ("Example Airline Commercial › Loyalty"), never the stored name,
 * which a scope saved before it may hold as the Domains API's resource path. `domains` is kept for its callers.
 */
export function domainNamer(domains: readonly ScopeDomain[] | null | undefined): (key: string) => string {
  void domains
  return (key) => domainPathText(key)
}

// ── saved personas and their setup status ──

export const SAVED_HEADING = "Saved personas"
export const SQL_NEVER_RUN_TEXT =
  "Copy only. This SQL gives every group member read access to the whole schema, even outside this scope."
export const NOT_CHECKED_TEXT = "Setup hasn't been checked yet."
export const CHECKED_PREFIX = "Checked "

/** The persona's state as a whole, in words. Never "Setup needed": that's the checklist's verdict above it. */
export const SETUP_STATE_WORDS: Readonly<Record<PersonaSetupState, string>> = {
  ok: "Checks passed",
  missing: "Steps missing",
  unknown: "Not fully checked",
  shared_role: "Shared role",
}

export const SHARED_ROLE_TEXT =
  "Do not run until a workspace admin confirms this group is for evaluation only. A run clears the whole group's Genie One history."

export const STEP_TITLES: Readonly<Record<PersonaSetupStepName, string>> = {
  group: "Role group",
  data_grant: "Data grant",
  assume: "Act as",
}

/** Steps in the order a person sets them up. */
export const STEP_ORDER: readonly PersonaSetupStepName[] = ["group", "data_grant", "assume"]

export const STEP_STATUS_WORDS: Readonly<Record<PersonaStepStatus, string>> = {
  ok: "In place",
  missing: "Missing",
  unknown: "Not checked",
}

// The saved check is historical. The app doesn't read the group's rule set.
export const ASSUME_OK_TEXT = "The app could act as this group at the last check."
export const ASSUME_MISSING_TEXT =
  "The app couldn't act as this group at the last check. Ask the group manager to verify access."

/** The grant, step by step, in the workspace's group settings. */
export function assumeFlowSteps(): string[] {
  return [
    "In Workspace settings, open Identity and access → Groups, then the role group.",
    "Open Permissions, then Grant access.",
    "Choose the app's service principal.",
    "Pick Assume, then Save.",
    "Allow a few minutes for access to take effect.",
  ]
}
export const ASSUME_CONSOLE_TEXT = "Or do the same in the account console, under User management → Groups."
export const ASSUME_WHO_TEXT = "Only the group's managers or an account admin can grant it."
export const ASSUME_NOT_CHECKED_TEXT = "No result recorded here. To run, the app must be able to act as this group."
export const ASSUME_CHECK_FAILED_TEXT =
  "The last check failed. Ask the group manager to verify whether the app can act as this group."
export const CHECK_FAILED_WORD = "Couldn't check"
/** a data grant the check read and found the role can't read: a step to do, not a failed check. */
export const NOT_DONE_WORD = "Not done yet"

/** The job's last check couldn't run (uc 1.37 reason `check_failed:<ErrorClass>`); the reason itself is never shown. */
export const isCheckFailed = (reason: unknown) => typeof reason === "string" && reason.startsWith("check_failed:")

/** A partial data probe isn't a missing grant. A stored Act as result isn't a live check. */
export function stepStatusWord(step: PersonaSetupStepName, status: PersonaStepStatus, reason?: unknown): string {
  if (step === "data_grant" && status === "missing") return NOT_DONE_WORD
  if (step === "data_grant" && status === "unknown" && reason === "too_many_assets") return "Partly checked"
  if (step === "assume" && status === "ok") return "Passed last check"
  if (status !== "unknown") return STEP_STATUS_WORDS[status]
  if (step === "assume") return isCheckFailed(reason) ? CHECK_FAILED_WORD : STEP_STATUS_WORDS.unknown
  const tried = typeof reason === "string" && reason !== "" && reason !== "no_assets"
  return tried ? CHECK_FAILED_WORD : STEP_STATUS_WORDS.unknown
}

// A workspace lookup alone can't distinguish an unassigned account group from one that doesn't exist.
export const GROUP_MISSING_TEXT =
  "No group with this name was found in this workspace. Ask an admin to check the account group."
export const GROUP_WORKSPACE_LOCAL_TEXT =
  "This group exists only in this workspace. It isn't an account group, so Unity Catalog can't grant it access. Ask an admin to use an account group."

/** What a step's state means, in plain words, with `hasSql` saying whether SQL to copy follows; `reason` is the
 * assume step's (api 1.76), read only to tell a failed check from no check, and the group step's (api 1.79),
 * read only to tell a workspace-local group from none. */
export function stepText(step: PersonaSetupStepName, status: PersonaStepStatus, hasSql: boolean, reason?: unknown): string {
  const why = typeof reason === "string" ? reason : ""
  if (step === "group") {
    if (status === "ok") return why === "members_unread" ? GROUP_REASON_TEXT.members_unread : "The role group exists."
    if (status === "missing") return reason === "workspace_local" ? GROUP_WORKSPACE_LOCAL_TEXT : GROUP_MISSING_TEXT
    return GROUP_REASON_TEXT[why] ?? "Couldn't check whether the role group exists. Check again."
  }
  if (step === "data_grant") {
    if (status === "ok") return "The group can read all checked data."
    if (status === "missing") {
      return hasSql
        ? "The group lacks read access. Ask the data owner to review this SQL."
        : "The group lacks read access to at least one asset. Ask the data owner for access."
    }
    return DATA_REASON_TEXT[why] ?? "Couldn't check what the role can read. Check again."
  }
  if (status === "ok") return ASSUME_OK_TEXT
  if (status === "missing") return ASSUME_MISSING_TEXT
  return isCheckFailed(reason) ? ASSUME_CHECK_FAILED_TEXT : ASSUME_NOT_CHECKED_TEXT
}

/** A status a newer backend sends reads as not checked, never as in place. */
export function stepStatusOf(status: unknown): PersonaStepStatus {
  return status === "ok" || status === "missing" ? status : "unknown"
}

export function setupStateOf(status: unknown): PersonaSetupState {
  return status === "ok" || status === "missing" || status === "shared_role" ? status : "unknown"
}

// ── adding and editing by hand ──

export const ADD_PERSONA_LABEL = "Add a persona"
export const EDIT_PERSONA_LABEL = "Edit"
export const CANCEL_LABEL = "Cancel"
export const SAVE_LABEL = "Save"
export const NAME_LABEL = "Name"
export const ROLE_GROUP_LABEL = "Role group"
export const DOMAINS_LABEL = "Domains"
export const NO_SCOPE_DOMAINS_TEXT = "This scope names no domain, so this persona has none."
export const NAME_PROBLEM_TEXT = "Give the persona a name that starts with a letter or digit."
export const NAME_TAKEN_TEXT = "A persona with this name is already saved. Edit it instead."
export const ROLE_GROUP_PROBLEM_TEXT =
  "A role group is letters, digits, spaces, dots, dashes and underscores, starting with a letter or digit."
/** api 1.15 upsertScopePersona's 403: the contract's words, shown as they are. */
export const ADMIN_ONLY_TEXT = "Only a workspace admin can edit personas."
export const NON_ADMIN_TEXT = ADMIN_ONLY_TEXT
export const DOMAIN_OUTSIDE_SCOPE_TEXT = "A domain this persona names isn't one of the scope's domains."
export const PERSONA_INVALID_TEXT = "Check the persona's name and role group."
export const SAVE_FAILED_TEXT = "Couldn't save the persona."
export const SAVE_UPSTREAM_TEXT = "Couldn't save the persona: a Databricks call failed. Try again."
export const SAVE_NOT_BUILT_TEXT = "The app can't save personas yet." // S10, as PERSONAS_NOT_BUILT_TEXT

/** A failed save in words; the upstream message never reaches the screen. */
export function saveErrorText(error: unknown): string {
  if (!(error instanceof ApiError)) return SAVE_FAILED_TEXT
  if (error.status === 403) return ADMIN_ONLY_TEXT
  if (error.status === 404) return SCOPE_GONE_TEXT
  if (error.status === 422) return scopeErrorOf(error)?.code === "domain_outside_scope" ? DOMAIN_OUTSIDE_SCOPE_TEXT : PERSONA_INVALID_TEXT
  if (error.status === 502) return SAVE_UPSTREAM_TEXT
  return SAVE_FAILED_TEXT
}

/** The contract's PersonaId pattern; `base` is the evaluation identity's own role. */
const PERSONA_ID = /^[a-z0-9][a-z0-9_-]{0,63}$/
const ROLE_GROUP = /^[A-Za-z0-9][A-Za-z0-9 ._-]{0,127}$/

/** A persona_id from a name, as the backend slugs a suggestion's; null when none can be made. */
export function personaIdFrom(name: string): string | null {
  const slug = name.toLowerCase().replace(/[^a-z0-9_-]+/g, "-").replace(/^[-_]+|[-_]+$/g, "").slice(0, 48).replace(/[-_]+$/, "")
  return slug !== "" && slug !== "base" && PERSONA_ID.test(slug) ? slug : null
}

export const isRoleGroup = (value: string) => ROLE_GROUP.test(value)
