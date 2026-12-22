/**
 * The asking group in plain words. Every screen, row and message about a group's
 * Act-as uses these; the Databricks terms (Assume, role-based access control) appear only behind the learn-more link.
 * Pure functions: the components render them, and the tests pin them.
 */
import { HISTORY_ERROR_TEXT } from "@/lib/genie-one-eval"
import type { ActAsRow, AskingRun, AskingRunHistory, GroupCheck, ManagerRequest, MissingGrantsError } from "@/types"

export const ACT_AS_LABEL = "Act as this group"
export const ACT_AS_PLAIN = "Choose a group you belong to. Genie One answers with the group’s access, not your personal access."
export const ACT_AS_LEARN_MORE_URL = "https://docs.databricks.com/aws/en/security/auth/rbac"
export const WAITING_FOR_MANAGER = "Waiting for its manager"

/** The built-in groups a run can't ask as, whatever their members (the server's rule, api 1.158). */
const BUILT_IN_GROUPS = new Set(["admins", "users", "account users"])

/** One Setup row's state, in words: ok, the fix, or unknown until a run. */
export type ActAsState = "ok" | "missing" | "unknown"

export interface ActAsPair {
  /** "app" is about Genie One Eval; "you" is about the person. */
  kind: "app" | "you"
  testId: string
  /** The headline follows the state: it never says "can act" while the state says it can't. */
  headline: string
  /** The detail under it, in the same state. */
  detail: string
  state: ActAsState
  /** The Fix when the state isn't ok: the manager request, text only. */
  fix: ManagerRequest | null
}

/**
 * The two Setup rows for one group in use (ID-2 item 6). FD-8: the headline and the detail are both chosen by the
 * state, so a row can't say "You can act as" and then "You can't act as" under it.
 */
export function actAsPairs(row: ActAsRow): ActAsPair[] {
  const group = row.group_name
  const slug = group.replace(/[^A-Za-z0-9_-]+/g, "-").toLowerCase()
  const pair = (kind: "app" | "you", state: ActAsState): ActAsPair => {
    const words = actAsWords(kind, state, group)
    return {
      kind,
      testId: `g1e-act-as-${kind}-${slug}`,
      headline: words.headline,
      detail: words.detail,
      state,
      fix: state === "ok" ? null : row.manager_request ?? null,
    }
  }
  return [pair("app", row.app_can_act), pair("you", row.you_can_act)]
}

/** One row's headline and detail, from its state alone. */
export function actAsWords(kind: "app" | "you", state: ActAsState, group: string): { headline: string; detail: string } {
  if (kind === "app") {
    if (state === "ok") return { headline: `Genie One Eval can act as ${group}.`, detail: "Checked from the group's last run." }
    if (state === "unknown") {
      return { headline: `Genie One Eval's Act-as on ${group} is checked when the next run starts.`, detail: "" }
    }
    return {
      headline: `Genie One Eval can't act as ${group} yet.`,
      detail: "Its last run to ask as the group was refused. Ask the group's manager: the request is below.",
    }
  }
  // A person's row is membership, read from their own sign-in. Never an Assume for a person.
  if (state === "ok") return { headline: `You're a member of ${group}.`, detail: "Read from your own sign-in." }
  if (state === "unknown") return { headline: `Whether you're a member of ${group} isn't known yet.`, detail: "It's checked again when you check, or start a run." }
  return { headline: `You're not a member of ${group}.`, detail: "Ask its manager to add you: the request is below." }
}

/** The line under "This run will ask Genie One as": no group yet, the server has none (step 4). */
export const ASKING_LINE_NONE = "No group yet: a run needs one to ask Genie One as. Choose a group below."

/** Chosen is the newest group any run or generate run of the scope recorded; default is the shared default group. */
const LINE_SOURCE_WORDS: Record<"chosen" | "default", string> = {
  chosen: "the group this scope last asked as",
  default: "the shared default group",
}

/** The line in words: the group the person checked, else the server's choice, else no group. */
export function askingLineWords(
  choice: { name: string; source: "chosen" | "default" } | null,
  picked: string | null,
): string {
  if (picked) return `This run will ask Genie One as ${picked}.`
  if (choice) return `This run will ask Genie One as ${choice.name}, ${LINE_SOURCE_WORDS[choice.source]}.`
  return ASKING_LINE_NONE
}

/** The picker's line for one checked group, in words. */
export function groupCheckWords(check: GroupCheck): string {
  const name = check.name
  switch (check.status) {
    case "ready":
      return `Ready: you're a member of ${name}, and Genie One Eval can act as it.`
    case "waiting_for_manager":
      return `${WAITING_FOR_MANAGER}. Ask the manager to let Genie One Eval act as ${name}, then check again.`
    case "cannot_act":
      return check.you_can_act === "missing"
        ? `You're not a member of ${name}. Ask its manager to add you, then check again.`
        : `Genie One Eval can't act as ${name} yet. Ask its manager, then check again.`
    case "unknown_until_run":
      return `${name} is checked at the next run.`
    case "not_found":
      return `No group named ${name} is assigned to this workspace. Check the name.`
    case "not_eligible":
      if (BUILT_IN_GROUPS.has(name.trim().toLowerCase())) return `${name} can't be an asking group. Name a group of its own.`
      // A workspace-local group is never read: its you_can_act is unknown (ID-5 item 7).
      if (check.you_can_act === "unknown") return `${name} is a workspace group, which can't be an asking group. Name an account group.`
      return `You're not a member of ${name}, so it can't be checked for you. Ask its manager to add you.`
  }
}

/** A refused start, in words: the server's own words (they name the reason and the fix); a fallback per code. */
export function startRefusalWords(error: MissingGrantsError): string {
  if (error.detail) return error.detail
  switch (error.code) {
    case "no_asking_group":
      return "This run has no group to ask Genie One as. Name one, or ask an admin to set the default role at install."
    case "act_as_missing":
      return "You're not a member of the group this run asks as, or Genie One Eval can't act as it yet. Ask its manager: the request is in Setup."
    case "run_going":
      return "A run is already asking Genie One as this group. Wait for it to finish, or open it."
    case "asking_group_cannot_read":  // NIGHT-1 item 2a; the server's detail names the asset and its grant
      return "The group this run asks as can't read some of its scope's data. Grant it access, then try again."
    default:
      return "The run can't start yet. Fix what Setup lists, then try again."
  }
}

/**
 * A start's 409 in words, when its body is one of the asking group's refusals; null for any other error, so the
 * caller's own words stay. The server's detail names the reason and the fix.
 */
export function askingRefusal(error: unknown): string | null {
  const body = (error as { body?: unknown } | null)?.body
  if (!body || typeof body !== "object") return null
  const refusal = body as MissingGrantsError
  if (refusal.code !== "act_as_missing" && refusal.code !== "no_asking_group" && refusal.code !== "run_going"
    && refusal.code !== "asking_group_cannot_read") return null
  return startRefusalWords(refusal)
}

/** The asking refusal code of a 409 (no_asking_group or act_as_missing), or null for any other error. */
export function askingRefusalCode(error: unknown): "no_asking_group" | "act_as_missing" | null {
  const code = (error as { body?: { code?: unknown } } | null)?.body?.code
  return code === "no_asking_group" || code === "act_as_missing" ? code : null
}

/**
 * The link to Genie One with `aid=<group_id>`, so the results open as the group (ID-2 item 5): every "Open in Genie
 * One" link the app makes carries it. An unparseable link, or no group, returns the link unchanged.
 */
export function withAssumeId(href: string, groupId: string | null | undefined): string {
  if (!groupId) return href
  try {
    const url = new URL(href)
    url.searchParams.set("aid", groupId)
    return url.toString()
  } catch {
    return href
  }
}

/** The first asking run's group ID: the `aid` a run's Genie One links carry (ID-2 item 5). */
export function primaryAskingGroupId(runs: AskingRun[] | null | undefined): string | null {
  return runs?.find((run) => run.group_id)?.group_id ?? null
}

/** The ready request for the group's manager, as text to copy or send (ID-2 item 3). The app sends nothing. */
export function managerRequestText(request: ManagerRequest): string {
  return [
    `To: ${request.to}`,
    `Subject: ${request.subject}`,
    "",
    request.what,
    request.why,
    "",
    `Group's permissions page: ${request.permissions_url}`,
    // A person is added as a member; the app's Act-as is the only Assume, and only when the submit needs it.
    ...(/as a member/.test(request.what) ? ["Then: add me to the group's members, and Save."] : []),
    ...(request.one_command
      ? ["Then, for Genie One Eval: Grant access, choose the app, choose Assume, and Save."]
      : []),
    ...(request.one_command ? ["", `For a manager at a terminal: ${request.one_command}`] : []),
  ].join("\n")
}

/** A run's asking run, in words for the run page: its status, its error, and whether its page link is shown. */
/**
 * An asking run's clearing in words, from the run progress's own words: a count as the Clear history stage
 * counts it, a stop's reason as its error text (HISTORY_ERROR_TEXT). Null when the asking run never reached its clearing.
 */
export function askingClearingWords(history: AskingRunHistory | null | undefined): string | null {
  if (!history) return null
  if (history.status === "cleared") {
    const n = history.deleted
    if (n == null) return "Cleared"
    return n === 0 ? "Cleared, nothing to delete" : `Cleared ${n} earlier ${n === 1 ? "chat" : "chats"}`
  }
  const why = history.reason ? HISTORY_ERROR_TEXT[history.reason] : undefined
  return why ? `Couldn't clear: ${why}` : "Couldn't clear"
}

export function askingRunWords(run: AskingRun): { title: string; status: string; error: string | null; clearing: string | null } {
  const title = `Asking as ${run.group_name}`
  const clearing = askingClearingWords(run.history)
  if (run.asking_run_id === null || run.asking_run_id === undefined) {
    return { title, status: "Not submitted: Genie One Eval couldn't submit it as this group.", error: run.error ?? null, clearing }
  }
  if (!run.status) return { title, status: "Running.", error: null, clearing }
  return { title, status: `Finished: ${run.status}.`, error: run.error ?? null, clearing }
}

// The request sent to a manager lives for this session only (ID-2 item 3): never stored, never in the app's tables.
const acknowledged = new Set<string>()

/** Copy or Send was used for this group in this session. A session-only acknowledgement; it changes no status. */
export function acknowledgeManagerRequest(groupName: string): void {
  acknowledged.add(groupName.trim().toLowerCase())
}

export function isManagerRequestAcknowledged(groupName: string): boolean {
  return acknowledged.has(groupName.trim().toLowerCase())
}

export function clearManagerRequestAcknowledgements(): void {
  acknowledged.clear()
}
