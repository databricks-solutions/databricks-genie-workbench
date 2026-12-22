/**
 * The glossary behind every ⓘ: the UX spec's "Glossary and info
 * icons" table, word for word, in its order. `names` are the words an ⓘ can be
 * labelled with ("What is Regressed?"); `pattern` finds a use in screen text.
 */

export interface GlossaryEntry {
  key: string
  term: string
  explanation: string
  names: readonly string[]
  pattern: RegExp
}

const entry = (key: string, term: string, explanation: string, pattern: RegExp, names: readonly string[] = [term]): GlossaryEntry =>
  ({ key, term, explanation, names, pattern })

/** The review card's heading for the expected answer inventory; its one home (the review imports it). */
export const RIGHT_ANSWER_TEXT = "What a right answer uses"

export const GLOSSARY: readonly GlossaryEntry[] = [
  // Match the older terms too, but use current names for the glossary and accessible labels.
  entry("answer_key", "Expected answer", "What you expect Genie One to say. If a calculation decides the score, this text doesn't replace it", /\b(?:expected answers?|answer[ -]keys?)\b/i),
  entry("key_strength", "Ground truth level", "What the ground truth is based on: Certified, Defined or Inferred. The level doesn't guarantee the answer is right", /\b(?:(?:ground[ -]truth|answer[ -]key)[ -]levels?|(?:answer[ -])?key strength)\b/i),
  entry("certified", "Certified", "Based on a certified definition: a certified metric view or a calculation shown to match one", /\bCertified\b(?! metric views?\b)(?! in Unity Catalog\b)/),
  entry("certified_in_unity_catalog", "Certified in Unity Catalog", "An owner marked the asset as certified in Unity Catalog, and Genie One prefers it. On its own it never sets a question's level", /\bCertified in Unity Catalog\b/),
  entry("defined", "Defined", "Based on an owner's definition that isn't certified, such as a metric view, a Genie Agent's measure or calculation, or a dashboard field", /\bDefined\b/),
  entry("inferred", "Inferred", "The calculation or source needs confirmation. Shown apart from the headline", /\bInferred\b/),
  entry("not_scored", "Not scored", "Not a level: the answer isn't checked and doesn't count toward answer accuracy", /\b[Nn]ot scored\b/),
  entry("handoff_check", "Hand-off check", "Not a level: it checks that Genie One handed off to the right Genie Agent and relayed its answer, not whether the agent is right", /\b[Hh]and-off checks?\b/),
  entry("certified_or_defined", "Certified or Defined", "The headline counts only Certified or Defined questions that could be checked and weren't held out", /\bCertified or Defined\b/),
  entry("held_out", "Held out", "Questions kept aside and never used to choose fixes, so you can tell whether fixes really help or just fit the benchmark", /\b[Hh]eld[ -]out\b/),
  entry("held_rotation", "Held-out rotation", "Generating questions again can change which ones are held out. Saving corrections keeps the same questions held out", /\b[Hh]eld-out rotation\b/),
  entry("not_evaluable", "Not evaluable", "We couldn't check this question, for the reason shown. It's left out of the percentage, never counted as wrong", /\b[Nn]ot evaluable\b/),
  // JUDGE-1: the Uncalibrated and Agreement entries are gone; an AI judge's verdict counts, and
  // judge quality is a release test, never a per-run figure.
  entry("baseline", "Baseline", "The earlier run every change is measured against. You choose it; it's never changed silently", /\b[Bb]aselines?\b/),
  entry("regressed_improved", "Regressed, Improved", "Regressed: right on the baseline, wrong now. Improved: wrong on the baseline, right now", /\b(Regressed|Improved)\b/, ["Regressed", "Improved"]),
  entry("must_never_break", "Must never break", "A small set of questions that must stay right. Every fix is retested against them", /\b[Mm]ust[ -]never[ -]break\b/),
  entry("off_route", "Off-route", "Genie One answered from a source other than the Certified or Defined source. On-route means it reached that source. The route is a requirement: an off-route answer is wrong, even when what it says is right", /\b[Oo]ff-route\b/),
  entry("golden_route", "Golden route", "The path Genie One should have taken to the Certified or Defined source", /\b[Gg]olden route\b/),
  entry("path_observed", "Path, as observed", "Built from what Genie One showed: its steps, citations, hand-offs and SQL. Not its internal reasoning", /\bPath, as observed\b/),
  entry("evaluation_role", "Typical user group", "A group whose access matches a typical user of this scope. Genie One answers as this group, so results don't depend on who runs them", /\bTypical user groups?\b/),
  entry("open_in_genie_one", "Open in Genie One", "Members of the asking group can open its conversations in Genie One. Chats they start there are remembered until the next run clears them", /\bOpen in Genie One\b/, ["Open in Genie One"]),
  entry("evaluation_identity", "Asking group", "A group you belong to. Genie One answers with the group’s access, not your personal access", /\bAsking group\b/),
  entry("quick_start", "Quick start", "Asks as the app's own identity. It can usually see more than your users, so scores may look better than reality", /\b[Qq]uick start\b/),
  entry("likely_possible", "Likely, Possible", "How sure the diagnosis is. Likely: an exact check placed it. Possible: only an AI judge did, so treat it as a lead", /\b(Likely|Possible)\b/, ["Likely", "Possible"]),
  entry("redacted", "Redacted", "Hidden because it cites data you can't read. Counts still include it", /\bRedacted\b/),
  entry("route", "Route", "A Genie Agent Genie One may hand off to. Agents are routes, never scored on their own here", /\bRoutes?\b(?! flow)/),
  entry("pattern", "Pattern", "Questions built the same way. Approval applies to the whole pattern but doesn't confirm the calculation or change the ground truth level", /\b[Pp]atterns?\b/),
  entry("clear_history", "Clear history", "Before each run, the asking group's earlier Genie One chats are deleted so old answers can't shape new ones. A scope's runs always clear them", /\b[Cc]lear history\b/),
  entry("repeats", "Repeats", "How many times each question is asked. Answers can vary between asks; two catches most of that at half the cost of five", /\bRepeats\b/),
  entry("verified_no_effect", "Verified, No effect", "After a fix is applied and retested. If any must-never-break question breaks, the fix is Worse, even if its own questions improved. The fix's questions are compared with a control: the same number of questions that failed before the fix and that it doesn't touch, read in the same two runs. Verified needs the fix to recover clearly more than its control (a one-sided exact Fisher test, p ≤ 0.10), at least 4 questions of each group read in both runs, more of its own questions improved than regressed, and no must-never-break break. Worse (stored as regressed) when a must-never-break question breaks, when the fix recovers clearly less than its control, or when more of its own questions went wrong than right. Held-out questions are reported and never decide the verdict; Inferred questions are shown apart and not counted. Otherwise No effect, or Not enough evidence yet", /\b(Verified|No effect)\b/, ["Verified", "No effect"]),
  entry("benchmark", "Benchmark", "A set of questions and their ground truth. Saving a new version leaves earlier versions and results unchanged", /\b[Bb]enchmarks?\b(?! fix)/),
  entry("persona", "Persona", "A further role Genie One answers as, to see how results differ for another kind of user, such as an analyst who sees finance only (M3-A)", /\b[Pp]ersonas?\b/),
  entry("owner_role", "Owner role", "Who a fix goes to: an asset's owner (shown by name), the scope's curator, or a Genie Agent's author", /\b[Oo]wner roles?\b/),
  entry("page", "Page, Pages seen", "A Page holds business context Genie One reads, such as definitions. \"Pages seen\" are the Pages Genie One cited in this scope's runs", /\bPages seen\b|\bPages?\b/, ["Page", "Pages seen"]),
  entry("fiscal_calendar", "Fiscal calendar", "When your organisation's financial year starts and how its quarters fall. \"Last quarter\" and fixes that name a period depend on it", /\b[Ff]iscal calendar\b/),
  entry("certified_sources", "From certified sources", "The share of answers that cited a certified metric view or table", /\b[Ff]rom certified sources\b/),
  entry("consistent_repeats", "Consistent across repeats", "The share of evaluable questions whose repeats agree on the verdict, the headline figures and the sources cited", /\b[Cc]onsistent across repeats\b/),
  entry("grounded", "Grounded", "An AI judge's check that the answer only states what its sources support. Its verdict counts, with its reason shown", /\bGrounded(ness)?\b/),
  entry("out_of_scope", "Out-of-scope", "A question this scope can't answer. Genie One should say so, not guess", /\b[Oo]ut[- ]of[- ]scope\b/),
  entry("ambiguous", "Ambiguous", "A question that can be read two ways. Genie One should ask which you mean", /\b[Aa]mbiguous\b/),
  entry("follow_up", "Follow-up", "A second question that builds on the first, asked in the same chat", /\b[Ff]ollow-ups?\b/),
  entry("what_we_want", "What we want", "Your own questions, scored with the generated ones", /\bWhat we want\b/),
  entry("rubric", "Rubric", "Rules every answer must follow. Each adds one AI judge call per answer when you run", /\b[Rr]ubrics?\b/),
  entry("set_aside", "Set aside", "A generated question we couldn't check well enough to ask, for the reason shown. It's kept, never asked", /\b[Ss]et aside\b/),
  entry("couldnt_check", "Couldn't check", "We couldn't confirm either way whether Genie One can read it, for the reason shown. It isn't counted as a missing grant", /\b[Cc]ouldn't (?:be )?check(?:ed)?\b/),
  entry("answer_inventory", "Answer inventory", "What an answer uses, line by line: facts stated, Pages cited, snippets returned, tables and metric views read, queries run, Genie Agents handed to, tools called, and whether it answers, asks or declines. The same lines say what we expect and what Genie One did", new RegExp(`\\b[Aa]nswer inventory\\b|\\b${RIGHT_ANSWER_TEXT}\\b`),
    ["Answer inventory", RIGHT_ANSWER_TEXT]),
  entry("shape_lookup", "Lookup", "A question that asks for specific values or a list, such as which regions there are", /\bLookups?\b/),
  entry("shape_aggregation", "Aggregation", "A question that asks for one total, count or average, such as total revenue last quarter", /\bAggregations?\b/),
  entry("shape_comparison", "Comparison", "A question that sets two periods or groups side by side, such as this quarter against last", /\bComparisons?\b/),
  entry("shape_top_n", "Top N", "A question that asks for the largest or smallest few, such as the five carriers with the most delays", /\bTop N\b/),
  entry("shape_time_filter", "Time filter", "A question about a figure within a time window or per period, such as orders per month", /\bTime filters?\b/),
  entry("rejected", "Rejected", "A pattern you rejected in review. Its questions are retired: never asked or scored again, and kept for the record", /\b[Rr]ejected\b/),
  entry("retired", "Retired", "A question kept for the record but no longer asked or scored. For example, its calculation may have stopped working or its pattern was rejected", /\b[Rr]etired\b/),
  // Terms the screens show that had no entry.
  entry("cost_limit", "Cost limit", "The most a plan may ask: a limit on asks and on AI model calls. A plan over it isn't generated. Only an admin changes it, in the scope's Settings", /\b[Cc]ost limits?\b/),
  entry("coverage_gap", "Coverage gap", "An asset in the scope that no question in the run touched, marked Not tested on the estate map. It shows where the benchmark doesn't reach", /\b[Cc]overage gaps?\b|\bNot tested\b/, ["Coverage gap", "Not tested"]),
  entry("estate_map", "Estate map", "The scope's domains, sub-domains and assets on one map, from its newest run that has one, with the coverage gaps marked. Only the scope's owners and admins see it", /\b[Ee]state map\b/),
  entry("path_map", "Path map", "One run's map: the assets its questions touched and each question's path, as observed", /\bPath map\b/),
  entry("retest", "Retest", "A run of only the questions a fix should change, plus the must-never-break questions, to see whether the fix worked", /\bRetest(?:s|ed|ing)?\b/),
  entry("ground_truth", "Ground truth", "What the benchmark expects from Genie One. It can include an expected answer, facts, a calculation, sources or how Genie One should respond", /\bground[ -]truth\b/i),
  // Scope status words, each on its word only.
  entry("scope_ready", "Ready", "A Ready scope has enough data to plan questions. A Ready question needs no further approval but may still be skipped or left out of the score", /\bReady\b(?!\s+to\b)/),
  entry("scope_thin", "Thin", "A scope whose scope check found only a few questions to plan. It still runs, but its results rest on few questions", /\bThin\b/),
  entry("scope_cant_plan", "Can't plan", "A scope the scope check can't plan questions for, for the reason shown. Change the scope, then resolve it again", /\bCan['’]t plan\b/),
  entry("scope_not_resolved", "Not resolved", "A scope whose domains and assets haven't been read yet, so nothing in it is counted. Resolve it to see what it holds", /\bNot resolved\b/),
  entry("scope_not_checked", "Not checked", "A scope resolved before the scope check existed, so whether it can be planned isn't known. Resolve it again to check it", /\bNot checked\b(?!\s+yet\b)/),
  // A benchmark question's origin, in the From column.
  entry("real_question", "A real question", "A question someone asked Genie One, taken from the workspace's usage rather than generated. It's checked the same way", /\b[Aa] real question\b/),
]

/** ADR-058's ground truth terms: the three levels, the headline, and the two that aren't levels. */
export const LEVEL_TERM_KEYS = ["certified", "defined", "inferred", "certified_or_defined", "handoff_check", "not_scored"] as const

/** ADR-044's terms and the word each now reads as: stored versions are relabelled, never re-graded. */
export const LEVEL_TERM_OF: Readonly<Record<string, string>> = {
  governed: "certified",
  trusted: "certified",
  corroborated: "inferred",
  gov_or_trusted: "certified_or_defined",
  routing: "handoff_check",
  draft: "not_scored",
}

/** Every term an ⓘ can explain: the spec's table. */
export const TERMS: readonly GlossaryEntry[] = GLOSSARY

const BY_KEY = new Map(TERMS.map((e) => [e.key, e]))

const control = (key: string, pattern: RegExp): GlossaryEntry => ({ ...BY_KEY.get(key)!, pattern })

/** The terms a button or link can name, with its ⓘ right after the control (the prototype's `CTRL_DEFS`). */
export const CONTROL_TERMS: readonly GlossaryEntry[] = [
  control("held_out", /\bHeld out\b/i),
  control("not_evaluable", /\bNot evaluable\b/i),
  control("regressed_improved", /\bRegressed\b/),
  control("open_in_genie_one", /\bOpen in Genie One\b/i),
]

export function glossaryEntry(key: string): GlossaryEntry | undefined {
  return BY_KEY.get(key)
}

/** The name an ⓘ after `matched` is labelled with: the longest of the entry's names the match starts with. */
export function nameFor(entry: GlossaryEntry, matched: string): string {
  const text = matched.toLowerCase()
  const fits = entry.names.filter((n) => text.startsWith(n.toLowerCase()))
  return fits.sort((a, b) => b.length - a.length)[0] ?? entry.names[0]
}

export interface TermToken {
  key: string
  index: number
  text: string
}

/** Non-overlapping term uses in `text`: the earliest match first, the longest at a tie ("Certified or Defined" over "Certified"). */
export function termTokens(text: string, entries: readonly GlossaryEntry[] = TERMS): TermToken[] {
  const out: TermToken[] = []
  let at = 0
  while (at < text.length) {
    const rest = text.slice(at)
    let best: TermToken | null = null
    for (const e of entries) {
      const m = e.pattern.exec(rest)
      if (m == null) continue
      if (best == null || m.index < best.index || (m.index === best.index && m[0].length > best.text.length)) {
        best = { key: e.key, index: m.index, text: m[0] }
      }
    }
    if (best == null) break
    out.push({ ...best, index: at + best.index })
    at += best.index + best.text.length
  }
  return out
}
