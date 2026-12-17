/**
 * Pure helpers for the Genie One Eval view: the launch estimate, polling
 * backoff, labels and dates. Copy follows the UX spec's copy rules.
 */
import type {
  Artifact,
  CheckOutcomeValue,
  Citation,
  DeepLinksState,
  Diagnosis,
  EvalLayer,
  EvalPhase,
  EvalRunStatus,
  EvalSublayer,
  GenieOneEvalConfig,
  GrantProbeStatus,
  GrantStatus,
  LayerCount,
  Measure,
  Recommendation,
  RunCost,
  RunDetail,
  RunMlflowStep,
  RunRecommendations,
  RunSummary,
} from "@/types"
import { ApiError } from "@/lib/api"

export const PHASES: EvalPhase[] = ["prepare", "ask", "grade", "publish"]

export const DEFAULT_REPEATS = 2

// Calls per minute with 4 in flight on demo data (PRD Appendix B). Proposed
// until the timing run replaces it.
export const CALLS_PER_MINUTE = 7.6

export interface RunEstimate {
  calls: number
  minutes: number
}

/** Calls = questions × repeats; time before grading ≈ calls ÷ 7.6 minutes. */
export function estimateRun(questionCount: number, repeats: number): RunEstimate {
  const calls = Math.max(0, questionCount) * Math.max(0, repeats)
  const minutes = calls === 0 ? 0 : Math.max(1, Math.round(calls / CALLS_PER_MINUTE))
  return { calls, minutes }
}

export function estimateText(questionCount: number, repeats: number): string {
  const { calls, minutes } = estimateRun(questionCount, repeats)
  return `${calls} ${calls === 1 ? "call" : "calls"}, about ${minutes} min before grading`
}

const TERMINAL: ReadonlySet<EvalRunStatus> = new Set(["succeeded", "failed", "cancelled", "partial"])

export function isTerminalStatus(status: EvalRunStatus): boolean {
  return TERMINAL.has(status)
}

export const POLL_INTERVAL_MS = 5_000
const BACKOFF_MS = [10_000, 20_000, 40_000]
const BACKOFF_CAP_MS = 60_000

/** Delay before the next poll after `failures` consecutive failed polls. */
export function nextPollDelay(failures: number): number {
  if (failures <= 0) return POLL_INTERVAL_MS
  return BACKOFF_MS[failures - 1] ?? BACKOFF_CAP_MS
}

/** "Lost contact, retrying" shows from the second consecutive failure. */
export function isLostContact(failures: number): boolean {
  return failures >= 2
}

export const STATUS_VARIANT: Record<EvalRunStatus, "success" | "warning" | "danger" | "info" | "secondary"> = {
  queued: "secondary",
  running: "info",
  succeeded: "success",
  partial: "warning",
  failed: "danger",
  cancelled: "secondary",
}

export const OUTCOME_LABEL: Record<CheckOutcomeValue, string> = {
  pass: "pass",
  fail: "fail",
  not_evaluable: "not evaluable",
  // JUDGE-1 (api 1.195): never returned; an older run's row reaches the page as its verdict, else not evaluable
  uncalibrated: "not evaluable",
}

export const OUTCOME_VARIANT: Record<CheckOutcomeValue, "success" | "danger" | "secondary" | "info"> = {
  pass: "success",
  fail: "danger",
  not_evaluable: "secondary",
  uncalibrated: "secondary",
}

export const CHECK_LABEL: Record<string, string> = {
  rows_match: "Answer",  // lane Q17 (HG1): the rows check is the answer check; one word on every face
  facts_match: "Facts",
  citation_match: "Sources",
  consistency: "Consistency",
}

/** Every other check the drawer can list (package/diagnosis.yaml check_ids); an unknown ID shows as itself. */
export const DRAWER_CHECK_LABEL: Record<string, string> = {
  ...CHECK_LABEL,
  correctness: "Correctness",
  defined_term_cited: "Defined term cited",
  context_sufficiency: "Context sufficiency",
  groundedness: "Groundedness",
  reference_wrong: "Reference query",
  freshness: "Freshness",
  definition_agreement: "Definition agreement",
  source_exists: "Source exists",
  route_match: "Route",
  recommendation: "Recommendation",
  earlier_conversation: "Earlier conversation",
  // diagnosis 1.12: a scripted conversation's two session judges (MLflow's KnowledgeRetention and
  // ConversationCompleteness), in the glossary's words for a follow-up
  knowledge_retention: "Follow-ups remembered",
  conversation_completeness: "Every request answered",
  // diagnosis 1.13: the expected tools, a check of its own shown beside Sources
  right_tool: "Tools",
  // diagnosis 1.16: an out-of-scope question's and an ambiguous question's own checks
  data_unavailable: "Says the data isn't available",
  intent_clarify: "Asks what's meant",
  // Every check of diagnosis.yaml's check_ids in words, never its ID
  source_certified: "Certified source",
  scope_match: "In scope",  // diagnosis 1.19 (lane Q26j, ADR-116)
  deprecated_cited: "Deprecated source",
  relay_match: "Hand-off passed on",
  // diagnosis 1.24: a persona's own row, graded for access (diagnosis persona_outcome)
  persona_outcome: "A persona's own answer, graded for access",
  conversation: "Conversation",
}

export function checkLabel(checkId: string): string {
  return Object.hasOwn(DRAWER_CHECK_LABEL, checkId) ? DRAWER_CHECK_LABEL[checkId] : checkId
}


/** The only confidence labels shown (ux-spec copy rules). */
export type ConfidenceLabel = "Likely" | "Possible"

/** A recommendation's label, or null for any value doesn't show. */
export function recommendationLabel(confidence: unknown): ConfidenceLabel | null {
  return confidence === "Likely" || confidence === "Possible" ? confidence : null
}

/**
 * A diagnosis's label from `package/diagnosis.yaml` 1.4.
 * Likely when an exact check placed it, Possible when only an AI grader did. A
 * facts-only miss (unsupported_claim) is always Possible. Anything else
 * is Possible: a label is never stronger than the evidence.
 */
export function diagnosisLabel(diagnosis: Pick<Diagnosis, "confidence" | "category">): ConfidenceLabel {
  return diagnosis.confidence === "exact" && diagnosis.category !== "unsupported_claim" ? "Likely" : "Possible"
}

export const OWNER_ROLE_LABEL: Record<string, string> = {
  curator: "Curator",
  metric_view_author: "Metric view author",
  domain_curator: "Domain curator",
  source_owner: "Source owner",
  platform_admin: "Platform admin",
  agent_author: "Agent author",
  question_set_author: "Question set author",
  admin: "Admin",
}

/** Why the owner lookup fell back to the platform admin (package/recommendation.yaml owner_fallback_reasons). */
const OWNER_FALLBACK_TEXT: Record<string, string> = {
  no_audit_access: "the audit log can't be read",
  no_domain: "the asset has no domain",
  agent_permissions_unreadable: "the agent's permissions can't be read",
  lookup_error: "the owner lookup failed",
  no_owner_visible: "no owner is visible",
  // recommendation 1.10: a domain's own owner fields, never a guess
  no_domain_owner: "the domain has no Business or Technical owner set; whoever holds MANAGE DOMAIN on it can set one",
  domain_owners_unreadable: "the domain's owners couldn't be read; whoever holds MANAGE DOMAIN on it curates it",
  // recommendation 1.12: a Page with no visible author or curator; the named privilege is MANAGE DISCOVER
  no_manage_discover_holder: "no curator of this Page is visible; whoever holds MANAGE DISCOVER on it can name one",
}

/** "Curator · finance-curators", or "Platform admin (no owner found: no owner is visible)" for a fallback. */
export function ownerText(ownerRole: string, ownerRef: string): string {
  const role = Object.hasOwn(OWNER_ROLE_LABEL, ownerRole) ? OWNER_ROLE_LABEL[ownerRole] : ownerRole
  const fallback = ownerRef.match(/^platform_admin:(.+)$/)?.[1]
  if (fallback != null) {
    const why = Object.hasOwn(OWNER_FALLBACK_TEXT, fallback) ? OWNER_FALLBACK_TEXT[fallback] : fallback
    return `${role} (no owner found: ${why})`
  }
  return `${role} · ${ownerRef}`
}

export const LEVER_LABEL: Record<string, string> = {
  comment: "Comments",
  page: "Pages",
  domain: "Domains",
  access: "Access",
  auto_optimize_seeds: "Auto-Optimize seeds",
  benchmark_fix: "Benchmark fixes",
  access_removal: "Revoke access",  // a drafted REVOKE for the asset's owner
  gso_handoff: "Agent instructions (GSO)",
  repeatability_note: "Repeatability note",
}

export function leverLabel(lever: string): string {
  return Object.hasOwn(LEVER_LABEL, lever) ? LEVER_LABEL[lever] : lever
}

/** The card title's verb, by action (package/recommendation.yaml levers). */
const ACTION_TEXT: Record<string, string> = {
  extend_comment: "Extend the comment on",
  add_comment: "Add a comment to",
  create_page: "Create a Page for",
  update_page: "Update the Page",
  consolidate_pages: "Consolidate the Pages behind",
  assign_domain: "Assign a domain to",
  create_subdomain: "Create a subdomain for",
  grant_access: "Grant access to",
  confirm_intent: "Confirm access is intentional for",
  seed_benchmark: "Seed Auto-Optimize benchmarks for",
  fix_reference: "Fix the reference for",
  revoke_access: "Revoke access to",  // the drafted REVOKE, never run by the app
  update_instruction_section: "Hand off the instructions of",
  review_repeatability: "Review the repeatability of",
}

/** The asset part of a `<kind>:<ref>`, for example `main.finance.mv_churn`. */
export function refName(ref: string): string {
  const at = ref.indexOf(":")
  return at < 0 ? ref : ref.slice(at + 1)
}

/** An agent's or a Page's name by its ID, as Genie One's answers cite it: an `agent:` or `page:` ref is an ID, never a name. */
export type AgentNames = ReadonlyMap<string, string>

export const NO_AGENT_NAMES: AgentNames = new Map()

export const UNNAMED_AGENT_TEXT = "this agent"

/** The ref kinds whose ref is an ID, and what one without a cited name is called. */
// A question target is called "this question", never its ID.
const ID_REF_NOUN: Record<string, string> = { agent: "agent", page: "Page", question: "question" }

function idRefNoun(ref: string): string | null {
  const kind = ref.slice(0, Math.max(0, ref.indexOf(":")))
  return Object.hasOwn(ID_REF_NOUN, kind) ? ID_REF_NOUN[kind] : null
}

/** The label a run's answers cite each agent and Page by most often, the first seen on a tie; a label that is the ID names nothing. */
export function agentNamesOf(detail: Pick<RunDetail, "questions"> | null): AgentNames {
  const counts = new Map<string, Map<string, number>>()
  for (const question of detail?.questions ?? []) {
    for (const repeat of question.repeats) {
      for (const c of repeat.citations) {
        const label = c.label.trim()
        if (!Object.hasOwn(ID_REF_NOUN, c.kind) || label === "" || label.toLowerCase() === c.ref.toLowerCase()) continue
        const labels = counts.get(c.ref) ?? new Map<string, number>()
        labels.set(label, (labels.get(label) ?? 0) + 1)
        counts.set(c.ref, labels)
      }
    }
  }
  const names = new Map<string, string>()
  for (const [ref, labels] of counts) {
    let best = ""
    for (const [label, n] of labels) if (n > (labels.get(best) ?? 0)) best = label
    names.set(ref, best)
  }
  return names
}

/** The names a recommendations response gives (api 1.29, by `agentNamesOf`'s rule); null when it gives none. */
export function givenAgentNames(recs: Pick<RunRecommendations, "agent_names">): AgentNames | null {
  return recs.agent_names == null ? null : new Map(Object.entries(recs.agent_names))
}

/** What a card calls its target: an agent or Page by its cited name, else "this agent" or "this Page"; any other asset by its ref. */
export function targetName(ref: string, names: AgentNames = NO_AGENT_NAMES): string {
  if (ref === WITHHELD_PLACEHOLDER) return CANT_READ  // a withheld fix's target (api 1.123) is never shown as text
  const name = refName(ref)
  const noun = idRefNoun(ref)
  return noun === null ? name : names.get(name) ?? `this ${noun}`
}

function listText(parts: readonly string[]): string {
  return parts.length < 2 ? parts.join("") : `${parts.slice(0, -1).join(", ")} and ${parts[parts.length - 1]}`
}

/** Several targets in one sentence, each named once; agents and Pages with no cited name are counted, never shown by ID. */
export function assetsText(refs: readonly string[], names: AgentNames = NO_AGENT_NAMES): string {
  const named: string[] = []
  const unnamed = new Map<string, Set<string>>()
  for (const ref of new Set(refs)) {
    const noun = idRefNoun(ref)
    if (noun !== null && !names.has(refName(ref))) unnamed.set(noun, (unnamed.get(noun) ?? new Set()).add(ref))
    else {
      const name = targetName(ref, names)
      if (!named.includes(name)) named.push(name)
    }
  }
  const counted = [...unnamed].map(([noun, set]) => named.length === 0
    ? set.size === 1 ? `this ${noun}` : `these ${set.size} ${noun}s`
    : set.size === 1 ? `one more ${noun}` : `${set.size} more ${noun}s`)
  return listText([...named, ...counted])
}

/** What an asset is called in "Open <noun> (new tab)", by ref kind. */
const REF_KIND_NOUN: Record<string, string> = {
  table: "table",
  column: "column",
  metric_view: "metric view",
  page: "Page",
  agent: "agent",
  domain: "domain",
}

export function openAssetText(targetRef: string): string {
  const kind = targetRef.slice(0, Math.max(0, targetRef.indexOf(":")))
  return `Open ${Object.hasOwn(REF_KIND_NOUN, kind) ? REF_KIND_NOUN[kind] : "asset"} (new tab)`
}

export const HIDDEN_CATEGORY = "hidden_from_identity"

export const HIDDEN_CARD_TEXT = "Grant access, or confirm it's intentional."

/** the placeholder the backend puts in a withheld fix's text and target. */
export const WITHHELD_PLACEHOLDER = "withheld: cites an asset you can't read"
const CANT_READ = "an asset you can't read"
/** The report holds every answer, so it can't be cut per viewer. */
export const REPORT_WITHHELD_TEXT =
  `The report isn't shown to you: it quotes answers that cite ${CANT_READ}. The run's questions still show, each as you may see it.`
/** A fix whose questions are redacted for the caller, withheld as its download is. */
export const FIX_WITHHELD_TEXT = `This fix isn't shown to you: it cites ${CANT_READ}.`

/** The backend withheld this fix's text and target for the caller (api 1.123). */
export function isWithheldFix(rec: Pick<Recommendation, "proposed_content" | "target_ref">): boolean {
  return rec.proposed_content === WITHHELD_PLACEHOLDER || rec.target_ref === WITHHELD_PLACEHOLDER
}

/**
 * A card's title. A Hidden from this identity card is named by its category,
 * whatever its action: the asset exists, so it never says "create".
 */
export function recommendationTitle(rec: Pick<Recommendation, "category" | "action" | "target_ref">, names: AgentNames = NO_AGENT_NAMES): string {
  const target = targetName(rec.target_ref, names)
  if (rec.category === HIDDEN_CATEGORY) return `Hidden from this identity: ${target}`
  if (rec.action === "update_page" && target === "this Page") return "Update this Page"
  const verb = Object.hasOwn(ACTION_TEXT, rec.action) ? ACTION_TEXT[rec.action] : rec.action
  return `${verb} ${target}`
}

/** "Download .md", by the artifact's extension, else its media type. */
export function downloadText(artifact: Pick<Artifact, "filename" | "media_type">): string {
  const ext = artifact.filename.match(/\.([A-Za-z0-9]+)$/)?.[1]
    ?? { "text/markdown": "md", "application/sql": "sql", "application/json": "json" }[artifact.media_type]
  return ext ? `Download .${ext}` : "Download"
}

/** A repeat that errored: its checks are not evaluable (ux-spec shared states, Partial). */
export function isErroredRepeat(observation: { status: string }): boolean {
  return observation.status === "error" || observation.status === "failed"
}

/** Saves text as a file through a temporary object URL (artifact and report downloads). */
export function saveTextFile(body: string, mediaType: string, filename: string) {
  const url = URL.createObjectURL(new Blob([body], { type: mediaType }))
  const link = document.createElement("a")
  link.href = url
  link.download = filename
  document.body.appendChild(link)
  link.click()
  link.remove()
  URL.revokeObjectURL(url)
}

/** "1 question", "3 questions". */
export function questionCount(n: number): string {
  return `${n} ${n === 1 ? "question" : "questions"}`
}

/** The Questions tab's check columns, in ux-spec order (package/diagnosis.yaml check_ids). */
export const QUESTION_CHECKS = ["rows_match", "facts_match", "citation_match", "consistency"] as const

/** What a scorecard tile says: the figure, and its coverage line when there is one. */
export interface TileText {
  figure: string
  coverage: string | null
}

export const NO_MISSES_TEXT = "No misses"

/** A tab's body while the run is running, or its results aren't published yet. */
export const RESULTS_PENDING_TEXT = "Results appear when grading finishes"

/** Text shown for a failed run that published no question results. */
export const NO_RESULTS_PUBLISHED_TEXT = "No results were published for this run."

/** The Recommendations tab while the run is running, or `ready` is false (ux-spec Recommendations tab). */
export const RECOMMENDATIONS_PENDING_TEXT = "Recommendations appear when grading finishes"

/** The Report tab only while the run is queued or running (ux-spec Report tab, "Running"). */
export const REPORT_PENDING_TEXT = "The report is written when the run finishes"

/** A finished run whose `report` is null (ux-spec Report tab, "Finished, no report"). */
export const REPORT_NONE_TEXT = "No report was written for this run."

/** Each tab's body when its route answers 501 (ux-spec Run detail, "Not built yet"). */
export const RECOMMENDATIONS_NOT_BUILT_TEXT = "Recommendations aren't in this version yet."
export const REPORT_NOT_BUILT_TEXT = "The report isn't in this version yet."

/**
 * A measure's tile (ux-spec Run detail and copy rules): a percentage always
 * with its coverage; zero evaluable never shows a number; not run says so.
 * Question measures read "p of n evaluable", the questions that passed of the
 * evaluable ones the percentage is over (the run overview's other
 * rows read so, and "1 of 1 evaluable" beside 0% read as one right). Fix
 * confidence counts misses, and every miss is evaluable, so it reads "of N
 * misses" ("of 1 miss"), and "No misses" when the run has none. The numbers are
 * the API's: an AI judge's verdict counts in them as any check's (JUDGE-1).
 */
export function measureTileText(measure: Pick<Measure, "status" | "unit" | "value" | "evaluable" | "total">): TileText {
  if (measure.status === "not_run") return { figure: "not run", coverage: null }
  const misses = measure.unit === "misses"
  if (measure.status === "no_evaluable" || measure.evaluable <= 0) {
    return { figure: misses ? NO_MISSES_TEXT : NO_EVALUABLE_TEXT, coverage: null }
  }
  const coverage = misses
    ? `of ${measure.total} ${measure.total === 1 ? "miss" : "misses"}`
    : measure.value == null
      ? `${measure.evaluable} of ${measure.total} evaluable`
      : `${Math.round(measure.value * measure.evaluable)} of ${measure.evaluable} evaluable`
  if (measure.value == null) return { figure: "-", coverage }
  return { figure: `${Math.round(measure.value * 100)}%`, coverage }
}

/** Whether a tile has questions behind it to open. */
export function isSelectableMeasure(measure: Pick<Measure, "status" | "evaluable">): boolean {
  return measure.status === "computed" && measure.evaluable > 0
}

export const LAYER_LABEL: Record<EvalLayer, string> = {
  context: "Context",
  routing: "Routing",
  agent: "Agent",
  access: "Access",
}

export const SUBLAYER_LABEL: Record<EvalSublayer, string> = {
  pages: "Pages",
  metric_views: "Metric views",
  comments: "Comments",
  domains: "Domains",
}

/** "Context · Pages", or "Routing" when there is no sublayer. */
export function layerLabel(count: Pick<LayerCount, "layer" | "sublayer">): string {
  const layer = LAYER_LABEL[count.layer] ?? count.layer
  return count.sublayer ? `${layer} · ${SUBLAYER_LABEL[count.sublayer] ?? count.sublayer}` : layer
}

/**
 * Plain words for `CheckOutcome.reason` codes.
 * `reason` is a free string, so a code not listed here shows as the code itself.
 */
export const REASON_TEXT: Record<string, string> = {
  // The answer inventory's own (api 1.59, 1.60)
  no_check: "No check looks at this yet",
  shown_only: "Shown for what it is, not graded: a snippet is a step, not a source",
  // Not evaluable
  no_reference_sql: "The question has no reference query",
  reference_failed: "The reference query failed",
  no_result: "The answer has SQL, but no result rows were recorded",
  no_expected_sources: "The question has no expected sources to compare citations with",
  repeat_error: "The repeat errored before the check could run",
  guardrail_refused: "The Genie One MCP route's policy refused this repeat (its data-exfiltration guardrail), so the check couldn't run",
  tool_calls_unobserved: "Not observable yet: the calls to this MCP server aren't read, so it isn't judged",
  skill_unobserved: "Not observable yet: Genie One's use of a skill isn't recorded, so it isn't judged",
  // reference_no_access has its own sentence: referenceNoAccessText.
  projection_too_large: "The answer has more rows than its 200-row sample and a different number of columns from the reference, so its rows can't be matched",
  handoff_unread: "The answer cites a Genie Agent, but no completed hand-off has been read, so the agent's rows are unknown",
  handoff_result_incomplete: "The Genie Agent's query is known, but its result isn't shown to be complete",
  repeat_not_completed: "A repeat didn't finish, so there's no full answer to compare",
  no_answer_evidence: "A repeat has no headline value, so agreement can't be shown",
  page_time_unknown: "A cited or expected Page has no recorded change, so its update time is unknown",
  handoff_ambiguous: "The answer cites a Genie Agent, but which of the agent's conversations answered can't be told, so the agent's rows are unknown",
  // Diagnosis 1.9
  handoff_no_sql: "Genie One handed the question to a Genie Agent, which asked back or answered without a query, so there are no rows to compare",
  no_sql_reference_empty: "No SQL in the answer or a hand-off, and the reference returns no rows, so rows can't show whether the answer is right",
  // Diagnosis 1.137: an out-of-scope or ambiguous question is graded by its own check, not by rows
  expect_no_data: "This question asks about data outside the scope, so the answer is checked for saying the data isn't available, not by its rows",
  expect_clarify: "This question leaves out what it means, so the answer is checked for asking or stating an assumption, not by its rows",
  number_stated: "The answer states a number for data that isn't in the scope",
  availability_unstated: "The answer doesn't say the data isn't available",
  no_answer: "The repeat has no answer to check",
  rows_matched: "The rows match the reference, so the reference isn't in question",
  single_repeat: "The run asked each question once, so there's no second answer to compare",
  no_baseline: "There's no earlier run to compare with",
  not_built: "This check isn't built yet",
  quick_verdict_m3: "This check needs a quick verdict, which isn't available yet",
  leakage: "The proposed text would have carried benchmark content, so no fix was proposed",
  result_set_incomplete: "Genie One's query results aren't shown to be complete, so the rows can't be checked",
  column_count: "Fewer columns than the reference, or a different number where the question asks for an exact match",
  row_count: "Different number of rows from the reference",
  rows_differ: "No set of the answer's columns reproduces the reference rows",
  // A fail since diagnosis 1.8, and the reason reference_wrong doesn't run on it
  no_sql: "No SQL in the answer or a hand-off, where the reference returns rows",
  no_answer_sql: "The answer has no SQL to set against the reference, so the reference isn't in question",
  expected_value_missing: "The answer doesn't state a value the expected facts name.",
  // The Correctness judge's verdict on human facts counts directly; facts
  // with nothing to look for leave the answer unchecked.
  values_found: "Every expected value appears in the answer. That alone doesn't show the facts are right, so the Correctness judge decides.",
  no_expected_values: "The expected facts name no number or quoted text to look for, so the answer isn't checked against them.",
  no_expected_facts: "The question has no expected facts to check against.",
  no_ground_truth: "The question has no saved expected answer or expected facts to check against.",
  no_expected_answer: "The question has no saved expected answer or expected facts to check against.",
  no_llm_endpoint: "No AI grader is set up for this run, so this check didn't run",
  grader_error: "The AI grader didn't give a usable answer, so this check didn't run",
  no_trace: "The repeat has no verified trace for the AI grader to judge, so this check didn't run",
  // observation 1.26: the live ask's trace couldn't be saved
  trace_store_unreachable: "The app couldn't reach the workspace's trace storage, so this answer's trace wasn't saved (Setup and access: Answer traces can be saved)",
  prompt_registry_unavailable: "The AI grader's prompt couldn't be read from the Prompt Registry (setup checklist: app_sp.engine_schema.prompt_registry), so this check didn't run",
  prompt_mismatch: "The Prompt Registry holds different text for this grader prompt's version, so this check didn't run",
  no_key_terms: "The question has no key terms to look for",
  no_citations: "The answer cites no source, so there's nothing to check it against",
  no_citation_for_defined_term: "The answer cites nothing for the question's key terms",
  hidden_from_identity: "The defining source exists, but the asking group can't read it",
  missing_context: "No source defines what the question needs",
  hidden_or_missing_undecided: "A source is missing, and whether the question's term is hidden from this identity can't be told until a Page can be read",
  no_metadata_access: "The metadata reader can't look the asset up",
  source_text_unreadable: "The cited source's text can't be read (for example a Page, until a Pages read API exists)",
  earlier_conversation_cited: "This answer cites an earlier Genie One conversation of this identity, so earlier answers may have shaped it.",
  not_graded: "The question has no row check result",
  deprecated_cited: "The answer cites a deprecated source",
  no_certified_source: "No source the answer cites is certified",
  off_route: "The answer reached its data through another source than the expected route",
  route_differs: "Genie One handed the question to a different Genie Agent than the expected one",
  expected_source_not_cited: "The answer doesn't cite the expected source",
  stale: "A cited source changed or is older than the expected one",
  // diagnosis 1.19: scope_match's reasons
  out_of_scope_agent: "Genie One handed the question to a Genie Agent outside this scope",
  out_of_scope_source: "The answer read a source outside this scope",
  too_much_access: "The persona's answer used an asset its expectations say it shouldn't see",
  no_scope: "This run has no scope to check the answer's sources against",
}

/** A check's own words for a reason several checks share, where the shared words mislead. */
const CHECK_REASON_TEXT: Readonly<Record<string, Readonly<Record<string, string>>>> = {
  // freshness reads only sources that have an update time: an answer citing a Genie Agent, a snippet or a query
  // result still cites something
  freshness: { no_citations: "Nothing the answer cites has an update time (it cites only a Genie Agent, a snippet or a query result), so freshness can't be checked" },
}

/**
 * On a question whose reference query decided the answer, the checks that look for expected
 * facts didn't run because they weren't needed, and say so in the person's terms. Where nothing decided the answer,
 * they keep "no expected facts".
 */
export const ROWS_DECIDED_TEXT = "Not needed: the reference query's rows decided this answer"
const FACT_CHECKS: ReadonlySet<string> = new Set(["correctness", "facts_match", "context_sufficiency"])

/** Whether the reference query's rows decided the answer: the answer check (rows_match) passed or failed. */
export function rowsDecided(checks: readonly { check_id: string | null; outcome: string }[]): boolean {
  return checks.some((c) => c.check_id === "rows_match" && (c.outcome === "pass" || c.outcome === "fail"))
}

/** A check's reason in words: the check's own words for it when it has them, else the shared ones. */
export function checkReasonText(checkId: string | null, code: string | null, evidence: ReasonEvidence | null = null,
  context: { rowsDecided?: boolean } = {}): string | null {
  if (context.rowsDecided === true && code === "no_expected_facts" && checkId != null && FACT_CHECKS.has(checkId)) return ROWS_DECIDED_TEXT
  const own = checkId != null && code != null && Object.hasOwn(CHECK_REASON_TEXT, checkId) && Object.hasOwn(CHECK_REASON_TEXT[checkId], code)
    ? CHECK_REASON_TEXT[checkId][code] : null
  return own ?? reasonText(code, evidence)
}

/** The evidence key `package/diagnosis.yaml` 1.4 pins for `expected_value_missing`'s missing values. */
export const MISSING_VALUES_KEY = "missing_values"

/**
 * `facts_match`'s missing values for `expected_value_missing`: the score's
 * `evidence.missing_values` (pinned in diagnosis 1.4). The api types evidence
 * as a free object, so anything but a list of strings lists nothing.
 */
export function missingFactValues(evidence: Record<string, unknown> | null): string[] {
  const values = evidence?.[MISSING_VALUES_KEY]
  return Array.isArray(values) ? values.filter((v): v is string => typeof v === "string" && v !== "") : []
}

/**
 * `reference_no_access`: the row check's reference query can't run
 * as the app service principal. Names the identity, the object and the grants;
 * the raw error never reaches the API. `object` is `CheckOutcome.object`
 * (api 1.5), as the question set's reference_sql names it; without it the
 * sentence says "the reference data".
 */
export function referenceNoAccessText(object: string | null): string {
  if (object == null || object === "") {
    return "The reference query can't run as the app service principal: it can't read the reference data. Grant it USE CATALOG, USE SCHEMA and SELECT on the objects the query reads, or fix the query."
  }
  return `The reference query can't run as the app service principal: it can't read ${object}. Grant it USE CATALOG, USE SCHEMA and SELECT on that object, or fix the query.`
}

/** What a check can add to its reason's words: a `CheckOutcome` or `CheckScore.evidence`. */
export interface ReasonEvidence {
  object?: string | null
}

export function reasonText(code: string | null, evidence: ReasonEvidence | null = null): string | null {
  if (code == null || code === "") return null
  if (code === "reference_no_access") return referenceNoAccessText(evidence?.object ?? null)
  // Own keys only: `constructor`, `__proto__` and the like are codes too.
  return Object.hasOwn(REASON_TEXT, code) ? REASON_TEXT[code] : code
}

export const NO_ACCESS_PREFIX = "no_access:"

/**
 * The grant row a stored `no_access:<grant id>` reason names, from `GET /config`
 * (ux-spec copy rules, missing-grant reasons). Null for any other code, and for
 * an ID with no grant row: that one shows as stored.
 */
export function missingGrantOf(code: string | null, grants: readonly GrantStatus[]): GrantStatus | null {
  if (code == null || !code.startsWith(NO_ACCESS_PREFIX)) return null
  const raw = code.slice(NO_ACCESS_PREFIX.length)
  const id = LEGACY_GRANT_IDS[raw] ?? raw
  return grants.find((g) => g.id === id) ?? null
}

/**
 * Maps retired grant IDs to current ones. The app service principal reads hand-offs now.
 */
export const LEGACY_GRANT_IDS: Readonly<Record<string, string>> = {
  "eval_sp.genie_agents.can_view": "app_sp.genie_agents.can_manage",
}

/** The DOM id of a grant's setup-checklist row; a missing-grant reason links to it. */
export function grantRowId(grantId: string): string {
  return `g1e-setup-grant-${grantId}`
}

/** A grant that is `unknown`: prepare's probe records it on the first run. */
export const UNKNOWN_GRANT_TEXT = "Can't verify yet; the first run checks it"

export const NO_ACCESS_TEXT = "You don't have access to Genie One Eval. Ask a workspace admin for access."

export const NO_EVALUABLE_TEXT = "No evaluable questions"

/**
 * Accuracy reads `answer_accuracy` only: questions with an evaluable
 * answer check, over those that pass. `questions_passed` and
 * `questions_evaluable` roll up every check and are never labelled accuracy.
 * Zero evaluable never shows a score; "-" means not graded yet, or a backend
 * that doesn't send the figure.
 */
export function accuracyText(run: Pick<RunSummary, "answer_accuracy">): string {
  const accuracy = run.answer_accuracy
  if (accuracy == null) return "-"
  // Zero evaluable first: it holds whatever the value is, null included.
  if (accuracy.evaluable <= 0) return NO_EVALUABLE_TEXT
  if (accuracy.value == null) return "-"
  const passed = Math.round(accuracy.value * accuracy.evaluable)
  return `${Math.round(accuracy.value * 100)}% (${passed} of ${accuracy.evaluable} evaluable)`
}

/** The run's actual cost covers these two only, so it is never labelled "Total" (ux-spec "Run cost", api 1.14). */
export const COST_ACTUAL_LABEL = "Job compute and Genie One"

/** Warehouse compute and grader calls: counted, never priced (uc 1.15 `not_attributable`). */
export const COST_NOT_ATTRIBUTABLE_TEXT = "Not evaluable: can't be tied to one run"

export const COST_NONE_TEXT = "No cost was recorded for this run."

/** `actual_reason`'s component, before its first colon (uc 1.15 `runs.cost_json.components`). */
export const COST_COMPONENT_LABEL: Record<string, string> = {
  job_compute: "Job compute",
  genie: "Genie One",
}

/**
 * uc 1.15's cost reasons, in the ux-spec's "Run cost reasons" phrases (architect
 * 3c92153f), and uc 1.16 and 1.22's. `no_access:<grant id>` isn't here: it follows the
 * missing-grant rule. `genie-one-eval-cost.test.ts` checks every reason `report/cost.py` writes.
 */
export const COST_REASON_TEXT: Record<string, string> = {
  // The value is read once, when the run publishes (report/cost.py job_cost), and is never read again: not "hasn't landed".
  billing_not_landed: "not joined at publish, never re-read",
  genie_usage_shared: "shared with another run in the same hour",
  genie_identity_shared: "the run asked as the app, so its usage can't be told apart from the app's own",
  no_job_run_id: "the run has no job run",
  billing_read_failed: "billing couldn't be read",
  list_price_missing: "no list price",
  not_attributable: "can't be tied to one run",
  run_not_finished: "the run hasn't finished",
  run_window_unknown: "the run's asking hours weren't recorded",
  runs_read_failed: "the other runs couldn't be read, so sharing an hour can't be ruled out",
}

export const COST_NO_REASON_TEXT = "No reason recorded"

/** The part `actual_reason` names: its component's label, the phrase, and the grant row a `no_access:` names. */
export interface CostReason {
  /** Null for a reason not in `<component>:<code>` form, shown as sent. */
  component: string | null
  /** The phrase or code; for a missing grant, the grant row's object, read "no access to <object>". */
  text: string
  /** The grant row a `no_access:` names: the text links to its checklist row. */
  grant: GrantStatus | null
}

/**
 * `actual_reason` as "<component>: <phrase>" (ux-spec "Run cost reasons"): for
 * example `genie:genie_usage_shared` reads "Genie One: shared with another run
 * in the same hour". `no_access:<grant id>` reads "no access to <object>" from
 * the grant row in `GET /config`, and an ID with no grant row shows as stored.
 * An unknown component or code shows as sent, inherited property names
 * included; so does a reason not in that form. Null when there is no reason.
 */
export function costReasonOf(reason: string | null, grants: readonly GrantStatus[] = []): CostReason | null {
  if (reason == null || reason.trim() === "") return null
  const match = /^([a-z_]+):(.+)$/.exec(reason)
  if (!match) return { component: null, text: Object.hasOwn(COST_REASON_TEXT, reason) ? COST_REASON_TEXT[reason] : reason, grant: null }
  const [, key, code] = match
  // Own keys only: `constructor`, `__proto__` and the like are codes too.
  const component = Object.hasOwn(COST_COMPONENT_LABEL, key) ? COST_COMPONENT_LABEL[key] : key
  const grant = missingGrantOf(code, grants)
  if (grant != null) return { component, text: grant.object, grant }
  const text = Object.hasOwn(COST_REASON_TEXT, code) ? COST_REASON_TEXT[code] : code
  return { component, text, grant: null }
}

/**
 * Every part `actual_reason` names: the engine joins one `<component>:<code>`
 * per open part with ", " (`report/cost.py`), so a comma starts a new part only
 * when a `<component>:` follows it. Null when there is no reason.
 */
export function costReasonsOf(reason: string | null, grants: readonly GrantStatus[] = []): CostReason[] | null {
  if (reason == null || reason.trim() === "") return null
  return reason.split(/,\s*(?=[a-z_]+:)/).map((part) => costReasonOf(part, grants) ?? { component: null, text: part, grant: null })
}

/** What the "Job compute and Genie One" line says: the amount when joined, else the status and its parts. */
export interface CostActualText {
  amount: string
  reasons: CostReason[]
}

/** Never a 0 for a cost that isn't joined: no number shows unless `dbus` is joined. */
export function costActualText(
  cost: Pick<RunCost, "actual_status" | "actual_reason" | "dbus" | "list_cost_usd">,
  grants: readonly GrantStatus[] = [],
): CostActualText {
  if (cost.actual_status === "joined") {
    if (cost.dbus == null) return { amount: "No amount recorded", reasons: [] }
    const usd = cost.list_cost_usd == null ? "" : ` · $${cost.list_cost_usd.toFixed(2)} at list price`
    return { amount: `${cost.dbus.toFixed(2)} DBUs${usd}`, reasons: [] }
  }
  const amount = cost.actual_status === "pending" ? "Pending" : "Not evaluable"
  const reasons = costReasonsOf(cost.actual_reason, grants) ?? [{ component: null, text: COST_NO_REASON_TEXT, grant: null }]
  return { amount, reasons }
}

/** "51 statements", "1 statement". */
export function statementCount(n: number): string {
  return `${n} ${n === 1 ? "statement" : "statements"}`
}

/** "17 grader calls" over every grader kind; "1 grader call". */
export function graderCallCount(calls: Record<string, number>): string {
  const n = Object.values(calls).reduce((sum, c) => sum + c, 0)
  return `${n} ${n === 1 ? "grader call" : "grader calls"}`
}

/** Repeats as typed: only a whole integer of at least 1, never "1.5", "1e1" or "". */
export function parseRepeats(input: string): number | null {
  const trimmed = input.trim()
  if (!/^\d+$/.test(trimmed)) return null
  const value = Number(trimmed)
  return Number.isSafeInteger(value) && value >= 1 ? value : null
}

/** An `asking_group` row before a finished run as the group recorded its identity. */
export const NOT_YET_OBSERVED_TEXT = "Not yet observed: the first run as the group records its identity"

const GRANT_STATUSES: readonly GrantProbeStatus[] = ["ok", "missing", "unknown", "not_yet_observed", "not_configured", "not_applicable"]

/** The row's status, with any value a newer backend sends read as `unknown`, never `ok`. */
export function grantStatusOf(grant: Pick<GrantStatus, "status">): GrantProbeStatus {
  return GRANT_STATUSES.includes(grant.status) ? grant.status : "unknown"
}

/** The asking group's ID on an `asking_group` row, or null when there's none to show. */
export function grantPrincipalOf(grant: Pick<GrantStatus, "identity" | "principal">): string | null {
  if (grant.identity !== "asking_group") return null
  return typeof grant.principal === "string" && grant.principal !== "" ? grant.principal : null
}

/**
 * api 1.51: the Domains row's count on ok, as words; null on every other row
 * and status, or a count off the contract. Never "every domain": the grant itself can't be read.
 */
export function grantDomainsText(grant: Pick<GrantStatus, "id" | "status" | "domains_readable">): string | null {
  const n = grant.domains_readable
  if (grant.id !== "app_sp.domains_api.read" || grant.status !== "ok") return null
  if (typeof n !== "number" || !Number.isInteger(n) || n < 0) return null
  return n === 0 ? "Granted, no domain readable" : `Some domains (${n})`
}

/**
 * The Domains row's status word, from its answered probe only: granted (ok), refused (missing,
 * the admin's opt-in refused), not checked (unknown). Null on every other row, which keeps its own words.
 */
export function domainsStatusWord(grant: Pick<GrantStatus, "id" | "status">): string | null {
  if (grant.id !== "app_sp.domains_api.read") return null
  if (grant.status === "ok") return "granted"
  if (grant.status === "missing") return "refused"
  if (grant.status === "unknown") return "not checked"
  return null
}

/** Missing first, then unknown, then not yet observed, then ok, then an optional setting left off (api 1.161); required
 * before optional inside each group. */
export function sortGrants(grants: GrantStatus[]): GrantStatus[] {
  const rank = { missing: 0, unknown: 1, not_yet_observed: 2, ok: 3, not_configured: 4, not_applicable: 5 } as const satisfies Record<GrantProbeStatus, number>
  return [...grants].sort((a, b) =>
    rank[grantStatusOf(a)] - rank[grantStatusOf(b)] || Number(b.required) - Number(a.required))
}

export interface SetupState {
  /** The checklist collapses. */
  ready: boolean
  /** Required grants still `unknown`, and any `not_yet_observed` one: the first run checks them. */
  pending: GrantStatus[]
}

/**
 * The Setup verdict, the one rule every screen reads (the
 * ux-spec's "Setup needed" row): ready when the install is configured, `can_start`
 * is true, and no required grant is `missing`. Only required grants decide it: an
 * optional grant that is `missing` or `unknown` shows under Improves results and in
 * the header's optional count, and never says "Setup needed".
 */
export function setupState(config: GenieOneEvalConfig): SetupState {
  const isPending = (g: GrantStatus) => {
    const status = grantStatusOf(g)
    return status === "not_yet_observed" || (status === "unknown" && g.required)
  }
  const pending = config.grants.filter(isPending)
  const requiredMissing = config.grants.some((g) => g.required && grantStatusOf(g) === "missing")
  const ready = config.configured && config.can_start && !requiredMissing
  return { ready, pending: ready ? pending : [] }
}

/** The verdict's title when Setup is ready (the prototype's screen 11: "✓ Ready to run"). */
export const READY_TO_RUN_TEXT = "Ready to run"

/** "1 check runs with the first run" under the verdict, or null when no check waits for a run. */
export function setupPendingText(pending: number): string | null {
  if (pending <= 0) return null
  return `${pending} ${pending === 1 ? "check runs" : "checks run"} with the first run`
}

/** "Not recorded in MLflow" and its reason, per `RunMlflow`'s view copy. */
export interface MlflowLine {
  /** Null when the reason is `unknown`, null, or one this view doesn't know: the backend's reason, never our own. */
  reason: string | null
}

/** Each prepare step MLflow can stop, in words (a step is never shown as its code). */
export const MLFLOW_STEP_WORDS: Readonly<Record<RunMlflowStep, string>> = {
  experiment: "setting up the experiment",
  dataset_import: "importing the evaluation dataset",
  dataset_pin: "pinning the dataset's version",
  run: "starting the MLflow run",
}

/**
 * The "Not recorded in MLflow" line for a run, or null when there's none:
 * `recorded`, `pending` (the run's state is the plain state), an absent field
 * (a pre-1.12 backend) or a status this view doesn't know.
 */
export function mlflowLineOf(run: Pick<RunSummary, "mlflow">): MlflowLine | null {
  const mlflow = run.mlflow
  if (mlflow == null || mlflow.status !== "not_recorded") return null
  switch (mlflow.reason) {
    case "no_experiment_folder":
      return { reason: "No experiment folder was set for this run." }
    case "mlflow_unavailable":
      return mlflow.step != null && Object.hasOwn(MLFLOW_STEP_WORDS, mlflow.step)
        ? { reason: `MLflow wasn't available while ${MLFLOW_STEP_WORDS[mlflow.step as RunMlflowStep]}, so the run stopped before asking.` }
        : { reason: "MLflow wasn't available, so the run stopped before asking." }
    case "stopped_before_mlflow":
      return { reason: "The run stopped before it reached MLflow. See the run's error." }
    default:
      return { reason: null }
  }
}

/** api 1.13's version label at the end of a name: ` (v` + the first 8 hex of a SHA-256 + `)`. */
const VERSION_LABEL = / \(v[0-9a-f]{8}\)$/

/**
 * True when the backend's name carries a YAML version's label.
 * The label is then the version the view shows; the digest beside it would be a
 * second, different "v" (uc 1.12: with a folder, the dataset digest).
 */
export function hasVersionLabel(name: string): boolean {
  return VERSION_LABEL.test(name)
}

export function sortRunsNewestFirst(runs: RunSummary[]): RunSummary[] {
  return [...runs].sort((a, b) => Date.parse(b.started_at) - Date.parse(a.started_at))
}

export function formatRelative(iso: string, now: number = Date.now()): string {
  const then = Date.parse(iso)
  if (Number.isNaN(then)) return iso
  const seconds = Math.max(0, Math.round((now - then) / 1000))
  if (seconds < 60) return seconds < 10 ? "just now" : `${seconds} s ago`
  const minutes = Math.round(seconds / 60)
  if (minutes < 60) return `${minutes} min ago`
  const hours = Math.round(minutes / 60)
  if (hours < 24) return `${hours} h ago`
  const days = Math.round(hours / 24)
  if (days === 1) return "yesterday"
  return `${days} days ago`
}

export function formatAbsolute(iso: string): string {
  const date = new Date(iso)
  return Number.isNaN(date.getTime()) ? iso : date.toLocaleString()
}

export function isForbidden(error: unknown): boolean {
  return error instanceof ApiError && error.status === 403
}

export function isNotFound(error: unknown): boolean {
  return error instanceof ApiError && error.status === 404
}

/** 502 Upstream (openapi 1.1): a Databricks call the route depends on failed. */
export function isUpstream(error: unknown): boolean {
  return error instanceof ApiError && error.status === 502
}

/** A connection failure, timeout or server error doesn't by itself prove a write failed. */
export function confirmationLost(error: unknown): boolean {
  return !(error instanceof ApiError) || error.status === 0 || error.status === 408 || error.status >= 500
}

export const UPSTREAM_TITLE = "A Databricks call failed."

export const START_UPSTREAM_NOTE = "The run was marked failed and no job started. Starting it again is safe."

export function errorMessage(error: unknown, fallback: string): string {
  return error instanceof Error && error.message ? error.message : fallback
}

/** A URL or an API path: never shown on a screen. */
const URL_OR_PATH = /https?:\/\/|\/api\/|\/serving-endpoints\//i

/** Each status class in words, for an error whose own words can't be shown. */
const STATUS_WORDS: readonly [(status: number) => boolean, string][] = [
  [(s) => s === 401 || s === 403, "You don't have access to this."],
  [(s) => s === 404, "It wasn't found."],
  [(s) => s === 408, "The request timed out. Try again."],
  [(s) => s === 409, "It changed while you were looking. Reload and try again."],
  [(s) => s === 429, "Too many requests just now. Try again shortly."],
  [(s) => s === 502, UPSTREAM_TITLE],
  [(s) => s === 503, "The service isn't available just now. Try again shortly."],
  [(s) => s >= 500, "The server couldn't complete this. Try again."],
  [(s) => s >= 400, "The request was refused."],
]
const UNREACHABLE = "The app couldn't be reached. Check your connection and try again."
const SOMETHING_FAILED = "Something went wrong. Try again."

/** A trailing exception class a route appends to its detail ("…failed: RuntimeError"), or a detail that is only one. */
const TRAILING_CLASS = /(?:^|:)\s*[A-Z][A-Za-z0-9]*(?:Error|Exception|Exhausted|Timeout)\s*\.?$/

/**
 * An error in plain words, for a screen (the one helper): an ApiError's own detail
 * (extractDetailMessage's words, as apiErrorOf built them) with any trailing exception class dropped, when it names
 * no URL or API path; else its status in words. Any other error (a fetch that never reached the app) in words of its
 * own; anything else thrown, the caller's fallback or a fixed sentence. Never a URL, a path, a class or a stack.
 */
export function plainErrorWords(error: unknown, fallback: string): string {
  if (error instanceof ApiError) {
    const detail = error.message.replace(TRAILING_CLASS, "").trim()
    if (detail && !URL_OR_PATH.test(detail)) return detail
    return STATUS_WORDS.find(([match]) => match(error.status))?.[1] ?? (fallback || UNREACHABLE)
  }
  if (error instanceof Error) return UNREACHABLE
  return fallback || SOMETHING_FAILED
}

/** `MissingGrantsError.code` (openapi 1.9) when clearing history was refused. */
export const CLEAR_HISTORY_NOT_DECLARED = "clear_history_not_declared"
/** POST /runs' 409 when a run of the same set is queued or running. */
export const RUN_GOING = "run_going"
export const RUN_GOING_TEXT = "A run of this benchmark is already going. Wait for it to finish, or open it."

/** Grant IDs from a missing-grants 409 `MissingGrantsError` body, or null for any other error, the clearing and run-going 409s included. */
export function missingGrantsFrom(error: unknown): string[] | null {
  if (!(error instanceof ApiError) || error.status !== 409) return null
  const body = error.body as { missing_grants?: unknown; code?: unknown } | null
  if (body?.code === CLEAR_HISTORY_NOT_DECLARED || body?.code === RUN_GOING) return null
  return Array.isArray(body?.missing_grants) ? body.missing_grants.map(String) : []
}

/** The run-going 409's words (its detail, else ours), or null for any other error. */
export function runGoingText(error: unknown): string | null {
  if (!(error instanceof ApiError) || error.status !== 409) return null
  const body = error.body as { detail?: unknown; code?: unknown } | null
  if (body?.code !== RUN_GOING) return null
  return typeof body.detail === "string" && body.detail !== "" ? body.detail : RUN_GOING_TEXT
}

export const CLEAR_HISTORY_LABEL = "Clear the asking group's Genie One history first"

export const CLEAR_HISTORY_OFF_TEXT = "Earlier answers of this identity can shape this run's answers. Compare it with other runs with care."

export const CLEAR_HISTORY_REFUSED_TEXT = "This deployment can't start a run without clearing history yet. Leave the box checked, or ask an admin to deploy the update."

/**
 * The 409 that refuses `clear_history: false` (openapi 1.9):
 * its `detail` holds the ux-spec text, which is the fallback. Null for any
 * other error, the missing-grants 409 included.
 */
export function clearHistoryRefusedText(error: unknown): string | null {
  if (!(error instanceof ApiError) || error.status !== 409) return null
  const body = error.body as { code?: unknown; detail?: unknown } | null
  if (body?.code !== CLEAR_HISTORY_NOT_DECLARED) return null
  return typeof body.detail === "string" && body.detail !== "" ? body.detail : CLEAR_HISTORY_REFUSED_TEXT
}

/** In place of "Open in Genie One" when `deep_links` is expired. */
export const DEEP_LINK_EXPIRED_TEXT = "Genie One link expired: a later run cleared this identity's history."

/** After "Open in Genie One" when `deep_links` is unknown (openapi 1.10's copy). */
export const DEEP_LINK_UNKNOWN_TEXT = "This link may have expired: the run records can't show whether a later run cleared this identity's history."

/**
 * `deep_links` (openapi 1.10). Absent, or any value the contract doesn't name,
 * is unknown: never live or expired on a guess. The deprecated
 * `deep_links_expired` is not read, since its false doesn't mean live.
 */
export function deepLinksState(value: unknown): DeepLinksState {
  return value === "live" || value === "expired" ? value : "unknown"
}

/** Under the disabled history-clearing box when the caller isn't an admin (openapi 1.10). */
export const CLEAR_HISTORY_ADMIN_ONLY_TEXT = "Only a workspace admin can turn off history clearing."

/** POST /runs' 403 for a non-admin `clear_history: false` (openapi 1.10), when its detail is empty. */
export const CLEAR_HISTORY_FORBIDDEN_TEXT = "Only a workspace admin can start a run with history clearing off."

/** A citation's text: kind `conversation` (openapi 1.9) reads "Earlier conversation", any other its label. */
export function citationText(citation: Citation): string {
  return citation.kind === "conversation" ? "Earlier conversation" : citation.label
}

/**
 * The citation kinds that name a source the answer used, the port of `genie_one_eval.rules.citations`
 * A knowledge snippet names a source (the
 * human's ruling). A query result is Genie One's own step, an earlier conversation shows as its own flag, and an
 * `unknown` link is one the parser couldn't place, so none of them is listed as a source; a kind not on this list
 * fails closed (parity P1 2).
 */
const SOURCE_CITATION_KINDS: ReadonlySet<string> = new Set(["agent", "table_or_metric_view", "page", "web", "dashboard", "snippet"])

/** True only for a citation whose kind names a source; Cited lists these and nothing else. */
export function namesASource(citation: Citation): boolean {
  return SOURCE_CITATION_KINDS.has(citation.kind)
}

/** Overview's line for `Scorecard.earlier_conversation_answers`; null at 0. */
export function earlierConversationText(answers: number | undefined): string | null {
  if (answers == null || answers <= 0) return null
  if (answers === 1) {
    return "1 answer cites an earlier Genie One conversation of this identity, so earlier answers may have shaped it."
  }
  return `${answers} answers cite an earlier Genie One conversation of this identity, so earlier answers may have shaped them.`
}

const HISTORY_ERROR_CANT_CLEAR = "The run stopped before asking anything: it couldn't clear the asking group's Genie One history. Nothing was asked."

/**
 * delete_failed is nearly always Genie One's listing lagging the deletes
 * (serving/genie_one_api 1.3). Clearing waits 10 minutes (history.py VERIFY_BOUND_S), then stops, as a
 * A run counts the chats already deleted and waits out the rest, so it can work.
 */
export const HISTORY_STILL_REMOVING_TITLE = "Stopped before asking: Genie One is still removing the asking group's earlier chats. Nothing was asked."
const HISTORY_ERROR_STILL_REMOVING = "The run deletes the asking group's earlier Genie One chats before it asks, and asks only once Genie One no longer lists them. After 10 minutes Genie One still listed some (it can take several minutes to remove them), or a delete failed. Run again in a few minutes; if it stops the same way again, open the job run."

/** Run detail's error card text per `prepare: genie_one_history <reason>` (ux-spec "Failed before asking"). */
export const HISTORY_ERROR_TEXT: Record<string, string> = {
  preview_off: "The run stopped before asking anything: the Genie One API preview is off, so it couldn't clear the asking group's history. A workspace admin can turn on the preview, or start the run with history clearing off.",
  run_in_progress: "The run stopped before asking anything: another run on the same identity was still running, and clearing would have deleted its conversations. Start this one again when that run finishes.",
  forbidden: HISTORY_ERROR_CANT_CLEAR,
  delete_failed: HISTORY_ERROR_STILL_REMOVING,
  error: HISTORY_ERROR_CANT_CLEAR,
}

/** The ux-spec text for a run failed by history clearing, or null for any other error (shown as stored). */
export function historyErrorText(error: string | null): string | null {
  const reason = error?.match(/^prepare: genie_one_history (\w+)$/)?.[1]
  return reason != null && Object.hasOwn(HISTORY_ERROR_TEXT, reason) ? HISTORY_ERROR_TEXT[reason] : null
}

/** The setup row for the Genie One API preview (openapi 1.9). */
export const GENIE_ONE_API_PREVIEW_GRANT = "eval_identity.genie_one_api.preview"

/** The setup row for the Genie One MCP probe prepare records. */
export const GENIE_ONE_MCP_GRANT = "eval_identity.genie_one_mcp.access"

/** "N of M repeats errored. Measures use the rest." */
export function partialBannerText(detail: RunDetail): string {
  const fromRun = detail.run.questions_total != null ? detail.run.questions_total * detail.run.repeats : null
  const total = fromRun ?? detail.questions.reduce((sum, q) => sum + q.repeats.length, 0)
  return `${detail.asks_failed} of ${total} repeats errored. Measures use the rest.`
}
