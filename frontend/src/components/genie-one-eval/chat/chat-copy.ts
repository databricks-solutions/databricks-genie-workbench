/** The Chat face's words, in one place. chat-3u: a term the Screens also use is the Screens' word, imported where they
 * keep it as a constant (benchmarks-view), so the two faces have one source. */
import { GRADED_BY_YOU_TEXT, UPLOAD_CSV_TEXT, WRONG_GRADED_BY_YOU_TEXT } from "@/components/genie-one-eval/v2/benchmarks/benchmarks-view"
import { GROUND_TRUTH_LABELS } from "@/lib/genie-one-eval-questions"

export const PLACEHOLDER_TEXT = "Message the assistant…"
export const PANEL_TITLE = "Fixes"

// chat-3ag one picker for a question's expected sources and tools. "Genie Agent" is the product's
// word (the Screens' and Workbench's), never "Genie Space".
/** A pick's kind as people think of it, by the workspace asset's kind or the tool's: its chip. */
export const EXPECT_KIND_WORD: Readonly<Record<string, string>> = {
  table: "Table", view: "Table", metric_view: "Metric view", genie_agent: "Genie Agent", dashboard: "Dashboard",
  skill: "Skill", mcp: "MCP", tool: "Tool", mcp_server: "MCP server",
}
/** An expected source's kind in the Screens' words (source-words.ts), for one already set. */
export const SOURCE_KIND_WORD: Readonly<Record<string, string>> = {
  agent: "Genie Agent", table_or_metric_view: "Table or metric view", page: "Page", dashboard: "Dashboard", snippet: "Snippet",
  mcp_server: "MCP server", skill: "Skill",
}
export const SEARCH_SOURCES_TEXT = "Search or change sources"
export const EXPECT_SEARCH_LABEL = "Find a source or tool"
export const EXPECT_SEARCH_PLACEHOLDER = "Search by name"
export const EXPECT_RESULTS_LABEL = "Sources and tools to expect"
export const EXPECT_SEARCHING_TEXT = "Searching your workspace…"
export const EXPECT_NONE_TEXT = "Nothing by that name. Type a skill's or an MCP server's name to add it as one."
export const EXPECT_UNSEARCHED_TEXT = "Couldn't search the workspace just now; skills and MCP servers can still be added by name."
export const EXPECT_SAVED_TEXT = "Saved to the draft."
export const EXPECT_HELP = "What a right answer cites (a table, metric view, Genie Agent or dashboard) or uses (a tool, skill or MCP server)."
/** A typed name, offered as a tool of that kind: "Add “pricing” as a skill". */
export const typedAsText = (name: string, kind: "skill" | "mcp") => `Add “${name}” as ${kind === "skill" ? "a skill" : "an MCP server"}`

// chat-3af: a conversation held live, saved, and asked again.
export const turnText = (n: number) => `Turn ${n}`
export const FOLLOW_UP_LABEL = "A follow-up, in the same conversation"
export const FOLLOW_UP_PLACEHOLDER = "Ask a follow-up…"
export const FOLLOW_UP_TEXT = "Ask the follow-up"
export const CONVERSATION_GOAL_LABEL = "The conversation's goal (optional)"
export const CONVERSATION_GOAL_PLACEHOLDER = "What the person wants out of it, in their words"
export const SAVE_CONVERSATION_TEXT = "Save as a conversation"
export const saveConversationHelp = (n: number) => `Saves these ${n} turns into the draft as one question, each turn with its grade.`
export const CONVERSATION_SAVED_TEXT = "Saved into the draft as one conversation."
export const conversationLimitText = (max: number) => `A conversation holds at most ${max} turns.`
/** A turn's earlier grade, beside the answer asked again. */
export const EARLIER_GRADE_TEXT: Record<"right" | "wrong" | "none", string> = {
  right: "Earlier: Right", wrong: "Earlier: Wrong", none: "Earlier: not graded",
}
/** The draft's view of a conversation. */
export const conversationText = (n: number) => `Conversation · ${n} turns`
export const GOAL_LABEL = "Goal:"

// chat-3ac (lane M18 finding 2): the writes the person presses on the agent's card.
export const removeAskText = (question: string) => `Remove "${question}" from the draft?`
export const REMOVED_TEXT = "Removed from the draft."
export const addAskText = (n: number) => `Add these ${n} questions to the draft?`
export const addText = (n: number) => `Add ${n} questions`
export const addedText = (n: number) => `Added ${n} questions to the draft.`
export const PICK_RUN_TEXT = "Pick a run to see its fixes, or ask the chat about one."
export const NO_RUNS_TEXT = "No runs yet. Once a saved benchmark is re-run, its fixes show here."
export const RUN_GONE_TEXT = "That run isn't among the newest runs. Pick another."
export const RUNS_ERROR_TEXT = "Couldn't load the runs."
export const OPEN_IN_SCREENS_TEXT = "Switch to Benchmarks to open these questions."

// chat-3aa: the side panel, one card with two tabs. Sentence case throughout.
export const PANEL_TABS_LABEL = "The chat's workspace"
export const BENCHMARK_TAB_TEXT = "Benchmark"
export const FIXES_TAB_TEXT = "Fixes"
export const BENCHMARK_EMPTY_TEXT = "Your questions gather here as you go, ready to try live, grade and save."
/** "3 questions · 2 graded · 1 needs facts": the draft at a glance; a part with nothing in it is left out. */
export function draftSummaryText(questions: number, graded: number, needsFacts: number): string {
  const parts = [questions === 1 ? "1 question" : `${questions} questions`]
  if (graded > 0) parts.push(`${graded} graded`)
  if (needsFacts > 0) parts.push(`${needsFacts} ${needsFacts === 1 ? "needs" : "need"} facts`)
  return parts.join(" · ")
}
/** A kept correct answer counts, not just a correction, and the grade alone never starts a run. */
export function rerunLineText(graded: number, min: number, saved: boolean): string {
  if (!saved) return "Re-runs use the grades in the saved version."
  if (graded < min) return `A re-run needs at least ${min} ${min === 1 ? "question" : "questions"} with an answer kept as correct.`
  return `${graded} ${graded === 1 ? "question meets" : "questions meet"} the re-run grading requirement.`
}
/** The draft's target, as its chip: "→ Q4 sales, v2"; a benchmark with no version yet has its name only. */
export function targetChipText(name: string, version: number | null | undefined): string {
  return version ? `→ ${name}, v${version}` : `→ ${name}`
}
export const CHANGE_TARGET_LABEL = "Change where this draft saves"
export const SAVE_NEW_TEXT = "Save as a new benchmark"
export const SAVING_BENCHMARK_TEXT = "Saving benchmark…"
export const FINISHING_REVIEWS_TEXT = "Finishing reviews…"
export const ADD_EXISTING_TEXT = "or add to an existing benchmark"
/** A targeted draft's save: "Save to Q4 sales". */
export function saveToText(name: string): string {
  return `Save to ${name}`
}
// W23 Chat lists the benchmarks written in Chat or uploaded as CSV (both authored). A generated
// benchmark changes through its scope, so it is never listed here; the picker says so, in its own words.
export const PICKER_LABEL = "Choose a benchmark from Chat or CSV. Generated benchmarks follow their scope, so edit them there."
export const PICKER_SEARCH_LABEL = "Find a benchmark"
export const PICKER_SEARCH_PLACEHOLDER = "Find a benchmark by name"
export const PICKER_NEW_TEXT = "A new benchmark instead"
export const PICKER_NONE_TEXT = "No benchmarks match your search. Try another name."
export const PICKER_EMPTY_TEXT = "No benchmarks from Chat or CSV are available."
export const PICKER_LOADING_TEXT = "Reading your benchmarks…"
export const PICKER_LOAD_FAILED_TEXT = "Couldn't load benchmarks."
export const PICKER_ACCESS_TEXT = "You don’t have access to these benchmarks."
export const PICKER_OPEN_FAILED_TEXT = "Couldn't open the benchmark. Try again."
export const PICKER_FAILED_TEXT = "Couldn't move the draft. Try again."
/** A benchmark's line in the picker: "v2 · 14 questions · saved 3 Dec". */
export function benchmarkLineText(version: number | null, questions: number | null, savedAt: string | null | undefined): string {
  const parts = [version ? `v${version}` : "No versions yet"]
  if (questions != null) parts.push(questions === 1 ? "1 question" : `${questions} questions`)
  const when = savedAt ? new Date(savedAt) : null
  if (when && !Number.isNaN(when.getTime())) parts.push(`saved ${when.toLocaleDateString("en-GB", { day: "numeric", month: "short" })}`)
  return parts.join(" · ")
}
export const FIXES_EMPTY_TITLE = "No fixes yet"
export const FIXES_EMPTY_TEXT = "Fixes come from a run. Save your benchmark and re-run it, or ask the chat about one of your runs."
export const RUN_SWITCHER_LABEL = "Change the run"
export const RUN_SWITCHER_LIST_LABEL = "Runs"
export const CONVERSATION_RUNS_LABEL = "In this conversation"
export const OTHER_RUNS_LABEL = "Your other runs"
/** A run's score in the switcher: its answer accuracy, "82%"; none until it's graded. */
export function runScoreText(value: number | null | undefined): string {
  return value == null ? "" : `${Math.round(value * 100)}%`
}
/** "Run of 5 Dec, 14:20": the switcher's time, the runs table's words. */
export function runWhenText(startedAt: string): string {
  const d = new Date(startedAt)
  if (Number.isNaN(d.getTime())) return ""
  return `${d.toLocaleDateString("en-GB", { day: "numeric", month: "short" })}, ${d.toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit", hour12: false })}`
}

/** Each of the agent's tools as a step in words: a round of them reads as one line, "Read the runs and 1 more step". */
const TOOL_WORDS: Readonly<Record<string, string>> = {
  list_runs: "Read the runs",
  run_results: "Read the results",
  run_fixes: "Read the fixes",
  run_changes: "Compared with the baseline",
  read_draft: "Read the draft",
  add_questions: "Added questions to the draft",
  edit_question: "Edited a question",
  remove_question: "Removed a question",
  propose_facts: "Proposed facts to confirm",
  ask_to_save: "Asked you to save",
  ask_to_run: "Asked you to run",
  suggest_sources: "Looked for assets to answer it",
  set_expected_sources: "Set the expected sources",
  set_expected_tools: "Set the expected tools",
  offer_action: "Checked a button to offer you",
  offer_try: "Checked the question to try",
}

/** Tools shown another way, never as a step: the agent's choices are the chips above the composer. */
const NOT_STEPS = new Set(["offer_choices"])

const count = (n: number, one: string, many: string) => `${n} ${n === 1 ? one : many}`
const len = (v: unknown): number | null => (Array.isArray(v) ? v.length : null)
const rec = (v: unknown): Record<string, unknown> => (v != null && typeof v === "object" && !Array.isArray(v) ? (v as Record<string, unknown>) : {})

function changedQuestion(result: Record<string, unknown>, args?: Record<string, unknown>) {
  const change = rec(result.changed)
  const draft = rec(result.draft)
  if (!change.draft_id || change.draft_id !== draft.draft_id || !Number.isSafeInteger(change.revision)
    || change.revision !== draft.revision || !Array.isArray(draft.questions) || typeof args?.question_id !== "string") return null
  const rows = draft.questions.filter((row) => rec(row).id === args.question_id)
  if (rows.length !== 1) return null
  const row = rec(rows[0])
  if (args.turn == null) return row
  if (!Array.isArray(row.turns)) return null
  const turns = row.turns.filter((turn) => rec(turn).turn === args.turn)
  return turns.length === 1 ? rec(turns[0]) : null
}

/** What a finished step found. An edit may have deduplicated the request. */
export function toolSummary(item: { tool?: string; args?: Record<string, unknown>; result?: unknown }): string | null {
  const r = rec(item.result)
  if ("error" in r || "refused" in r || "warning" in r) return null
  switch (item.tool) {
    case "list_runs": { const n = len(r.runs); return n == null ? null : count(n, "run", "runs") }
    case "run_results": { const n = len(r.questions); return n == null ? null : count(n, "question", "questions") }
    case "run_fixes": {
      const owners = Array.isArray(r.owners) ? r.owners : null
      if (!owners || ("ready" in r && r.ready !== true) || ("review" in r && rec(r.review).state !== "complete")
        || ("benchmark_fixes" in r && len(r.benchmark_fixes) !== 0)) return null
      let n = 0
      for (const owner of owners) {
        const levers = rec(owner).levers
        if (!Array.isArray(levers)) return null
        for (const lever of levers) {
          const fixes = len(rec(lever).fixes)
          if (fixes == null) return null
          n += fixes
        }
      }
      if (!n && r.ready !== true) return null
      return count(n, "fix", "fixes")
    }
    case "read_draft": { const n = len(rec(r.draft).questions); return n == null ? null : count(n, "question", "questions") }
    case "add_questions": { const n = len(item.args?.questions); return n == null ? null : `${count(n, "question", "questions")} added` }
    case "propose_facts": { const n = len(r.proposed); return n == null ? null : count(n, "fact", "facts") }
    case "suggest_sources": {
      // A catalog gives its schemas to look into, not assets.
      const schemas = len(r.schemas)
      if (schemas != null && !len(r.assets)) return count(schemas, "schema", "schemas")
      const n = len(r.assets)
      return n == null ? null : count(n, "asset", "assets")
    }
    case "set_expected_sources": {
      const n = len(changedQuestion(r, item.args)?.expected_sources)
      return n == null ? null : count(n, "source", "sources")
    }
    case "set_expected_tools": {
      const row = changedQuestion(r, item.args)
      if (!row) return null
      // The compact tool view omits an empty list. Require an explicit clear.
      if (!("expected_tools" in row) && len(item.args?.tools) === 0) return "cleared"
      const n = len(row.expected_tools)
      return n == null ? null : n === 0 ? "cleared" : count(n, "tool", "tools")
    }
    default: return null
  }
}

/** The agent's choices for its question, a named group of buttons above the composer. */
export const SUGGESTED_ANSWERS_LABEL = "Suggested answers"

/** A step's words; a tool this list doesn't name reads as a plain step, never as its code name; null leaves it out. */
export function toolLabel(tool: string): string | null {
  if (NOT_STEPS.has(tool)) return null
  return TOOL_WORDS[tool] ?? "A step"
}

export const EMPTY_TITLE = "What would you like Genie One to get right?"
export const EMPTY_TEXT = "The assistant helps you prepare a question. You choose when to ask Genie One."
export const EXAMPLE_QUESTION = "What were net sales last quarter?"
export const WAY_BENCHMARK_TEXT = "Add to a benchmark"

// H2 (PREPARED): the draft in the panel.
export const DRAFT_PANEL_TITLE = "Your draft benchmark"
export const DRAFT_EMPTY_TEXT = "Questions you add in the chat show here, ready to try live, grade and save."
export const DRAFT_UNAVAILABLE_TEXT = "Drafts need Lakebase, which isn't connected, so nothing is kept."
export const DRAFT_CHANGED_TEXT = "The draft changed in the meantime; here's the latest. Try again."
export const FACT_REFUSED_TEXT = "Genie One can't check that fact: only a number or an exact value in double quotes can be checked."
export const ASKED_SAVE_TEXT = "The chat suggests saving the draft as a version."
export const ASKED_RUN_TEXT = "The chat suggests running the saved version."

export function factsText(n: number): string {
  return n === 0 ? "No facts yet" : n === 1 ? "1 fact" : `${n} facts`
}

export const OPEN_RUN_TEXT = "Open in Benchmarks"

/** "1 of 2 questions graded". */
export function gradedText(graded: number, total: number): string {
  return `${graded} of ${total} ${total === 1 ? "question" : "questions"} graded`
}

// chat-3w: the ground-truth field names are lane Q17's GROUND_TRUTH_LABELS, the question workspace's own: one source.
export const EXPECTED_ANSWER_LABEL = `${GROUND_TRUTH_LABELS.answer}:`
export const EXPECTED_SOURCES_LABEL = `${GROUND_TRUTH_LABELS.sources}:`

// chat-3w: a new benchmark's name at its first save, and the way to it once saved.
export const BENCHMARK_NAME_LABEL = "Benchmark name"
export const BENCHMARK_NAME_PLACEHOLDER = "Leave blank for a dated name"
export const OPEN_BENCHMARK_TEXT = "Open the benchmark"

// Slice 5 (api 1.114): a question's per-persona expectations, read-only in Chat. Their words are the shared
// PERSONA_EXPECT_WORDS (@/lib/genie-one-eval-questions), so both faces say the same.
export const PERSONAS_LABEL = "For each persona"

/** chat-3t, chat-3u, chat-3w: a draft question's own grade, in the panel, in the Benchmarks screen's words
 * (GRADED_BY_YOU_TEXT and lane Q17's WRONG_GRADED_BY_YOU_TEXT: a draft is its owner's, so the grader is always you). */
export function gradedWord(grade: "right" | "wrong"): string {
  return grade === "right" ? GRADED_BY_YOU_TEXT : WRONG_GRADED_BY_YOU_TEXT
}
/** A persona's overrides, in a few words: "expected answer · 2 facts · 1 source". */
export function personaOverridesText(e: { expected_answer?: string | null; expected_facts?: readonly string[] | null; expected_sources?: readonly unknown[] | null }): string {
  const parts: string[] = []
  if (e.expected_answer) parts.push(`expected answer: ${e.expected_answer}`)
  if (e.expected_facts?.length) parts.push(e.expected_facts.length === 1 ? "1 fact" : `${e.expected_facts.length} facts`)
  if (e.expected_sources?.length) parts.push(e.expected_sources.length === 1 ? "1 source" : `${e.expected_sources.length} sources`)
  return parts.join(" · ")
}

// TL1 (api 1.112): the tools a right answer must use, graded by the Tools check beside Sources.
export const EXPECTED_TOOLS_LABEL = `${GROUND_TRUTH_LABELS.tools}:`
export const REMOVE_TEXT = "Remove"
export const TOOL_KIND_WORD: Readonly<Record<"mcp" | "skill" | "tool", string>> = { mcp: "MCP server", skill: "Skill", tool: "Tool" }
// 2026-12-22: the tools and MCP servers a live answer used, from its trace (GET /ask/{ref} tool_calls).
export const LIVE_TOOLS_LEAD = "Used:"
export const LIVE_TOOLS_NONE_TEXT = "Used no tools or MCP servers."
export const LIVE_TOOLS_PENDING_TEXT = "Tool calls not confirmed yet."
export const LIVE_TOOLS_CHECKING_TEXT = "Checking which tools it used…"
export const LIVE_TOOLS_RECHECK_TEXT = "Check again"
/** One call as people read it: "MCP server sales_mcp (tool lookup)", or "Tool lookup" for a call with no server. */
export function toolCallText(call: { service: string | null; tool: string }): string {
  return call.service ? `MCP server ${call.service} (tool ${call.tool})` : `Tool ${call.tool}`
}
/** A conversation's tools on its card, across its turns: "No tools expected", or "Tools expected on 2 of 3 turns". */
export function turnToolsText(counts: readonly number[]): string {
  const withTools = counts.filter((n) => n > 0).length
  return withTools === 0 ? "No tools expected" : `Tools expected on ${withTools} of ${counts.length} turns`
}
export const TOOLS_NONE_EXPECTED_TEXT = "None expected"
export const TOOLS_FROM_ANSWER_TEXT = "Saved from the answer you kept. Remove any a right answer doesn't need."
export const removeToolLabel = (name: string) => `Remove ${name} from the expected tools`
/** A skill is declared but never graded: no trace records which skill Genie One used. */
export const SKILL_UNGRADED_TEXT = "Skills aren't graded yet: traces don't record skill use."
/** A tool as people know it: its display name, else its name. */
export function toolName(t: { name: string; display_name?: string }): string {
  return t.display_name?.trim() || t.name
}

/** Lane B7a (api 1.108): an expected source as the user knows it, its name; its ref when it has none. */
export function sourceName(src: { ref: string; name?: string }): string {
  return src.name?.trim() || src.ref
}

/** "Cited: sales.orders, Revenue glossary", or "Cited no sources". */
/** The words before a list of cited sources, which CitationList links one by one. */
export const CITED_LEAD = "Cited"
export const SOURCES_LEAD = "Sources"

export function citedText(labels: readonly string[]): string {
  return labels.length ? `${CITED_LEAD}: ${labels.join(", ")}` : "Cited no sources"
}

/** chat-3v: a session that ended mid-chat (it expires after an hour): the notice, and the failed turn's line. */
export const SESSION_ENDED_MID_TEXT = "This chat's session ended, so your next message starts a new one. Your draft goes on with it."
export const SESSION_ENDED_RETRY_TEXT = "The chat's session ended. Press Retry to send your message in a new one."
export const SESSION_ENDED_TEXT ="Your earlier chat has ended, so this is a new one. Your saved benchmarks are still in Benchmarks."
export const SESSION_UNREADABLE_TEXT = "Couldn't reopen your earlier chat. Try again or send a message to start fresh."

/** "Also asked as Finance analyst and Store manager. …": a run's personas, whose answers are their own. */
export function personasText(names: readonly string[]): string {
  const list = names.length <= 1 ? names.join("") : `${names.slice(0, -1).join(", ")} and ${names.at(-1)}`
  return `Also asked as ${list}. Their answers are their own, and aren't shown here yet.`
}

export const DRAFT_TROUBLE_TEXT = "Something went wrong with the draft. Try again."
export const SAVE_CHANGED_TEXT = "The draft changed in the meantime; here's the latest. Save again."
export const SAVE_REFUSED_TEXT = "The draft can't be saved yet: a question doesn't meet the question-set rules. Ask the chat to check it."
// Keeping a Right answer (accept_answer), a Wrong one waiting for facts, and the benchmark a draft saves into.
// A keep is pressed only on the verdict just written, so verdict_not_right is that verdict not read back yet.
export const ACCEPT_NOT_YET_TEXT = "Your Right is saved, but the answer couldn't be kept yet. Try again in a moment."
export const KEEP_RETRY_TEXT = "Keep the answer"
export const ACCEPT_NO_TRACE_TEXT = "The answer wasn't kept: it has no trace to keep it from."
export const ACCEPT_NOT_FOUND_TEXT = "The answer wasn't kept: it couldn't be found."
// a Right answer's tool calls are kept as the question's expected tools too.
export const ACCEPTED_TEXT = "Kept as the question's expected answer, sources and tools."
export const NEEDS_FACTS_TEXT = "Needs facts"
export const NEEDS_FACTS_HINT = "Add the right value with Fix facts. Until then, Save leaves this question out."
export const SAVE_INTO_LABEL = "Save into"
export const NEW_BENCHMARK_TEXT = "New benchmark"
// ADR-112 BM3: a CSV of questions, added to the draft from the composer.
export const CSV_BUTTON_LABEL = UPLOAD_CSV_TEXT
export const CSV_ADDING_TEXT = "Adding questions…"
export const CSV_CHANGED_TEXT = "The draft changed while the file was read; nothing was added. Add the file again."
export const CSV_FAILED_TEXT = "Couldn't add the file just now. Try again."

/** "Added 12 questions from orders.csv." */
export function csvAddedText(added: number, file: string): string {
  return `Added ${added === 1 ? "1 question" : `${added} questions`} from ${file}.`
}

/** "Row 4: question is empty" */
export function csvRefusedText(row: number, reason: string): string {
  return `Row ${row}: ${reason}`
}

/** "Left out: Web page example.com/q, Dashboard Sales": the cited sources accept_answer didn't keep. */
/** A dropped citation's kind in words. */
export function droppedKindWord(kind: string): string {
  return ({ web: "Web page", dashboard: "Dashboard", query_result: "Query result", conversation: "Conversation", snippet: "Knowledge snippet" } as Record<string, string>)[kind] ?? "Source"
}
// W4-3, W4-5 (a4): each source that can't be kept, in words: its name or first line, never an anchor.
export const NOT_KEPT_LEAD = "Not kept:"
/** A knowledge snippet: no lasting ID, so a later answer can't be checked against it. */
export function snippetNotKeptText(firstLine: string | null): string {
  const what = firstLine ? `A knowledge snippet ("${firstLine}")` : "A knowledge snippet"
  return `${what}: Genie One gives it no lasting ID, so a later answer can't be checked against it.`
}
/** A source Genie One named without including it (no type, ID or text in its block). */
export function unavailableNotKeptText(name: string): string {
  return `${name || "A source"}: Genie One named it but didn't include it in this answer, so it can't be kept.`
}
/** A kind a question can't expect yet (a web page, a conversation, a query result). */
export function kindNotKeptText(name: string, kind: string): string {
  return `${name} (${droppedKindWord(kind).toLowerCase()}): a question can't expect this kind of source yet.`
}

/** A run answer's checks, in the glossary's words ("Rows: fail · Sources: pass"); empty with none. */
export function checksText(checks: readonly { label: string; outcome: string }[]): string {
  return checks.length ? `Checks: ${checks.map((c) => `${c.label} ${c.outcome}`).join(" · ")}` : ""
}

/** An ask's own answer, as the run recorded it. */
export const NO_ANSWER_TEXT = "No answer recorded for this ask."

/** "Saved as version 3 of the benchmark. 2 questions were left out until they have facts." */
export function savedVersionText(version: number | undefined, skipped: number | undefined): string {
  const saved = version != null ? `Saved as version ${version} of the benchmark.` : "Saved"
  if (!skipped) return saved
  return `${saved} ${skipped === 1 ? "1 question was" : `${skipped} questions were`} left out until ${skipped === 1 ? "it has" : "they have"} facts.`
}

/** The save didn't answer in time; it may have been written. The panel reads the draft again, so another Save
 * goes into the benchmark the draft now names, never a new one. */
export const SAVE_TIMED_OUT_TEXT = "We couldn’t confirm the save. It may have finished. Check the latest version before saving again."
export const RUN_GRANTS_TEXT = "The run can't start: the asking group is missing grants. Setup in Benchmarks lists them."
export const RUN_REFUSED_TEXT = "The run couldn't start. Try again, or start it from Benchmarks."

/** "The run stopped: every ask failed." (runErrorWords' reason). */
export function runStoppedText(reason: string): string {
  return `The run stopped: ${reason}.`
}

/** The question list's name for the keyboard and screen readers. */
export function listLabel(n: number): string {
  return n === 1 ? "The draft's question" : `The draft's ${n} questions`
}

/** 'Confirm the fact 12 for "How many stores opened?"'. */
export function confirmLabel(fact: string, question: string): string {
  return `Confirm the fact ${fact} for "${question}"`
}

export const JUMP_TO_LATEST_TEXT = "Jump to latest"

// An action's button in the agent's message, the same action as the panel's button.
export const MESSAGE_SAVE_TEXT = "Save the draft as a version."
export const MESSAGE_RUN_TEXT = "Run the saved version."
export const MESSAGE_SAVED_TEXT = "Saved."
export const MESSAGE_RUN_STARTED_TEXT = "Run started. Its progress shows beside the chat."
export const MESSAGE_OPEN_RUN_TEXT = "This run's page in Benchmarks."
export const MESSAGE_FIX_READING_TEXT = "Reading the fix…"
export const MESSAGE_FIX_GONE_TEXT = "This fix isn't in the run's list any more."
export const MESSAGE_FIX_UNREADABLE_TEXT = "Couldn't read this fix just now."
export const MARK_APPLIED_TEXT = "Mark applied"
export const MARK_APPLIED_AGAIN_TEXT = "Mark applied again"
export const RETEST_TEXT = "Retest now"
export const MARKED_APPLIED_TEXT = "Marked applied. A retest gives its verdict. Applied fixes may take a few minutes to reach Genie One, so wait about 10 minutes before retesting."
export const MARK_FAILED_TEXT = "Couldn't mark it applied."

/** 'Retest started: "Retest 1 fix" is in Runs.' (the Screens list's words). */
export function retestStartedText(label: string): string {
  return `Retest started: "${label}" is in Runs.`
}

// Chat 3: the live answer card. Genie One answers as the user; the verdict and the corrections are theirs.
export const LIVE_TITLE = "Genie One's answer, as you"
export const LIVE_FIRST_ASK_TEXT = "Genie One answers as you, with your access, and saves this question in your history. Later runs as you are marked as possibly influenced."
export const LIVE_ASK_TEXT = "Ask Genie One"
export const LIVE_ASK_AGAIN_TEXT = "Ask again"
export const LIVE_CONTAMINATED_TEXT = "You’ve asked this before. Genie One may remember it, so this answer may not be independent."
export const LIVE_WORKING_TEXT = "Genie One is working…"
/** chat-3s: what a screen reader hears once a live answer is done, before the answer itself. */
export const LIVE_ANSWERED_TEXT = "Genie One answered:"
/** A fresh live answer's next step, under it until it's graded. */
export const GRADE_NEXT_TEXT = "Next: is this answer right? Grade it with Right or Wrong."
export const LIVE_STEPS_TEXT = "How Genie One worked it out"
export const LIVE_INCOMPLETE_TEXT = "Genie One stopped before finishing, so this answer is incomplete."
/** chat-3r: a live answer that failed with words no one should see (a raw server message); Ask again is beside it. */
export const LIVE_FAILED_TEXT = "Genie One couldn't finish this answer. Press Ask again for a new one."
export const LIVE_REFUSED_TEXT ="Genie One couldn't be asked: the request failed before an answer began. Try again, or check you're still signed in."
export const LIVE_SIGN_IN_TEXT = "Genie One couldn't be asked: your sign-in has lapsed. Reload the page to sign in again."
export const LIVE_NOT_FOUND_TEXT = "Genie One couldn't be asked: this draft or its run isn't yours, or no longer exists."
export const LIVE_INVALID_TEXT = "Genie One couldn't be asked: the question wasn't one it can take. Check its wording and try again."
/** chat-3ab: a question over the one question bound, before it is sent or as the route's 422. */
export const LIVE_TOO_LONG_TEXT = "Genie One couldn't be asked: the question is over 2,000 characters. Shorten it in the draft, then ask again."
export const LIVE_NO_WAREHOUSE_TEXT = "Genie One couldn't be asked: no SQL warehouse is set for Genie One Eval. Setup in Benchmarks shows how."
export const LIVE_DROPPED_TEXT = "The answer stopped coming. Ask again, or check you're still signed in."
export const LIVE_NO_SOURCES_TEXT = "Cited no sources"
export const RIGHT_TEXT = "Right"
export const WRONG_TEXT = "Wrong"
export const FIX_SOURCES_TEXT = "Fix sources"
export const FIX_FACTS_TEXT = "Fix facts"
export const VERDICT_LABEL = "Your verdict on this answer"
export const VERDICT_NOT_YOURS_TEXT = "Only the person who asked can judge this answer."
// chat-3n: the trace is being fixed (it fails on dev), so this is said as a passing problem.
export const VERDICT_NO_TRACE_TEXT = "This answer has no trace to grade, so your verdict has nowhere to go. Ask again for a new answer, and grade that one."
// chat-3ah what happened, then what to do next, in words.
export const VERDICT_FAILED_TEXT = "Your verdict wasn't recorded: the request didn't get through. Press Right or Wrong again; if it fails again, ask again for a new answer."
export const VERDICT_NOT_WRITTEN_TEXT = "Your verdict wasn't recorded: MLflow didn't take it just now. Press Right or Wrong again in a moment."
// chat-3ai (api 1.130): a 409's reason (answer_has_no_trace: <code>), in words.
// chat-3aj (a, W1b): what happened and who can fix it; trying again never helps.
export const VERDICT_STORE_UNREACHABLE_TEXT = "Your grade can't be saved: this app can't reach the workspace's trace storage. A workspace admin can fix it; Setup and access shows how."
export const OPEN_SETUP_TEXT = "Open Setup and access"
// chat-3ak New chat, and the chats it leaves.
export const NEW_CHAT_TEXT = "Started a new chat. Your last chat is kept: open it again from Recent chats."
/** One line when the last chat's draft held questions not yet saved: they stay with that chat, nothing is lost. */
export const newChatUnsavedText = (n: number) =>
  `Started a new chat. Your last chat and its ${n === 1 ? "1 unsaved question" : `${n} unsaved questions`} are kept: open it again from Recent chats.`
export const NEW_CHAT_LABEL = "New chat"
export const RECENT_CHATS_LABEL = "Recent chats"
export const UNTITLED_CHAT_TEXT = "A chat with no question yet"
/** A recent chat's line: when it was left. */
export const leftAtText = (at: string) => {
  const d = new Date(at)
  return Number.isNaN(d.getTime()) ? "" : `Left ${d.toLocaleDateString("en-GB", { day: "numeric", month: "short" })}, ${d.toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit", hour12: false })}`
}

// chat-3ak a refused tool step's own line, for a person: what happened and what to do.
export const TOOL_NO_LAKEBASE_TEXT = "Drafts can't be saved: this install has no Lakebase database. An admin adds one by rerunning the install with Lakebase; Setup and access shows how."
export const TOOL_UPSTREAM_TEXT = "A Databricks call failed for this step. Check your draft before repeating any change."
export const VERDICT_TRACE_PENDING_TEXT = "Still saving this answer; try again in a moment."
/** With the trace store out of reach: a Wrong still waits for facts in the draft (that edit needs no trace)... */
export const WRONG_KEPT_UNTRACED_TEXT = "Your Wrong is kept in the draft: the question waits for the facts a right answer must contain."
/** But a Right isn't kept yet: keeping its answer reads the recorded verdict back. */
export const RIGHT_NOT_KEPT_UNTRACED_TEXT = "Your Right isn't kept in the draft yet: keeping the answer needs the verdict recorded. You can still change facts and sources."
/** chat-3ah: the pressed verdict's button while it's recorded. */
export const RECORDING_TEXT = "Recording…"
export const FIX_SOURCES_HELP = "Which sources should Genie One use?"
export const FIX_FACTS_HELP = "Add the value a right answer must contain: a number, or an exact value in double quotes."
/** api 1.228: the facts form offered after a Right, with facts proposed from the answer itself. */
export const AFTER_RIGHT_HELP = "Proposed from this answer: confirm the facts a right answer must contain, or add your own. "
  + "Later answers must state these facts and mean the same as this answer, but needn't repeat its side notes. "
  + "Choose Use only these facts under Review requirements to compare the facts alone."
export const FIX_FACTS_LABEL = "The right value"
export const SAVE_SOURCES_TEXT = "Save sources"
export const SAVING_SOURCES_TEXT = "Saving sources…"
export const SAVING_CORRECTION_TEXT = "Saving correction…"
export const CONFIRMING_FACT_TEXT = "Confirming fact…"
export const SAVE_FACT_TEXT = "Save fact"
export const CANCEL_TEXT = "Cancel"
export const DONE_TEXT = "Done"

/** The facts a question holds, under the Fix facts box. */
export function heldFactsText(facts: readonly string[]): string {
  return `Facts: ${facts.join(", ")}`
}
export const SOURCES_SAVED_TEXT = "Expected sources saved to your draft."
export const FACT_SAVED_TEXT = "Fact saved. Save to make it part of the benchmark's next version."

// C3W6: a run's answers in the chat, each with the user's own buttons.
export const RUN_ANSWERS_TITLE = "The run's answers"
export const RUN_ANSWERS_READING_TEXT = "Reading the run's answers…"
export const RUN_ANSWERS_UNREADABLE_TEXT = "Couldn't read the run's answers just now."
export const TRY_AGAIN_TEXT = "Try again"

// RM1 (approved): no Run while writing; an automatic re-run once enough questions are graded.
export const RERUN_TEXT = "Re-run this benchmark automatically"
/** Under the re-run: what it does, in the user's terms. W7 (JUDGE-1): AI verdicts count and no run
 * calibrates a judge, so it offers no judges' check. */
export function rerunHelpText(graded: number): string {
  return `${graded} graded ${graded === 1 ? "question" : "questions"}. A re-run asks Genie One each of them again and shows its results beside your grades.`
}
/** Below the threshold: no dead end, how many more it waits for (the threshold is RERUN_MIN_GRADED). */
export function rerunWaitText(graded: number, min: number): string {
  const have = Math.min(graded, min)
  const left = min - have
  return `${have} of ${min} graded. Mark ${left} more ${left === 1 ? "answer" : "answers"} Right, then Chat offers the automatic re-run.`
}
export const ASK_AGAIN_LIVE_TEXT = "Ask again live"
/** chat-3t: a question no saved version holds yet (a CSV's row, say), tried live from the panel; its card grades it. */
export const TRY_LIVE_TEXT = "Try live"
export const ASK_AGAIN_LIVE_HELP = "Its saved grade stays its ground truth: your verdict here is feedback on this answer only."
/** chat-3u: the judges' result beside your own, in the question workspace's words (its "AI verdict" and "Your
 * verdict" columns). The grade at save and a disagreement are the Screens' SavedGrade; "Not graded" is
 * benchmarks-view's. */
export const AI_VERDICT_LABEL = "AI verdict"
export const YOUR_VERDICT_LABEL = "Your verdict"

// Polish item 4: a run answer opens in Chat's question workspace.
export const OPEN_QUESTION_TEXT = "Open"
export const BACK_TO_CHAT_TEXT = "Back to the chat"
export const OPENING_QUESTION_TEXT = "Opening the question…"

/** The Open button's name for a screen reader: which question it opens. */
export function openQuestionLabel(question: string): string {
  return `Open "${question}"`
}

/** "Ask 1 of 2": one of a question's repeats. */
export function askText(repeat: number, of: number): string {
  return `Ask ${repeat} of ${of}`
}

/** "Recorded: Right.", or "You'd already said Right." when the verdict repeats the last one. */
export function verdictText(verdict: "right" | "wrong", recorded: boolean): string {
  const word = verdict === "right" ? RIGHT_TEXT : WRONG_TEXT
  return recorded ? `Recorded: ${word}.` : `You'd already said ${word}.`
}

/** "Sources: sales.orders, Sales agent". */
export function liveSourcesText(labels: readonly string[]): string {
  return labels.length ? `${SOURCES_LEAD}: ${labels.join(", ")}` : LIVE_NO_SOURCES_TEXT
}

/** Why a message's fix button is gone: the fix moved on since the agent offered it. */
export function fixMovedOnText(state: string): string {
  if (state === "retesting") return "Retesting."
  if (state === "applied" || state === "not_enough_evidence") return "Marked applied."
  if (state === "proposed") return "Not marked applied yet."
  return "Retested."
}
